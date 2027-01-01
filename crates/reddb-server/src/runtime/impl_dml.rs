#[cfg(feature = "ai")]
use crate::ai::{AiConnection, AiProvider};
use crate::application::collection_contract_enforcer::{
    row_constraint_lock, CollectionContractWriteEnforcer as WriteEnforcer, RowConstraintGuard,
    RowConstraintLock,
};
use crate::application::entity::{
    AppliedEntityMutation, CreateDocumentInput, CreateEdgeInput, CreateEntityOutput, CreateKvInput,
    CreateNodeInput, CreateRowInput, CreateRowsBatchInput, CreateVectorInput, RowUpdateColumnRule,
    RowUpdateContractPlan,
};
use crate::application::ports::{
    build_row_update_contract_plan, entity_row_fields_snapshot,
    normalize_row_update_assignment_with_plan, normalize_row_update_value_for_rule,
    RuntimeEntityPort,
};
use crate::application::ttl_payload::has_internal_ttl_metadata;
use crate::auth::policies::Decision;
use crate::catalog::CollectionModel;
#[cfg(feature = "ai")]
use crate::runtime::ai::batch_client::AiBatchClient;
use crate::runtime::blockchain_kind::ChainTipFull;
use crate::runtime::collection_contract::{CollectionContractGate, MutationKind};
use crate::runtime::dml_target_scan::DmlTargetScan;
use crate::runtime::impl_core::{CurrentSnapshotGuard, SnapshotContext};
use crate::runtime::memory_admission::MutationMemoryReservations as MemRes;
use crate::runtime::mvcc::current_connection_id;
use crate::runtime::write_gate::WriteKind;
use crate::storage::memory_pools::MemoryPool;
use crate::storage::query::unified::{UnifiedRecord, UnifiedResult};
use crate::storage::unified::MetadataValue;
use crate::storage::Metadata;
use crate::{bail, bail_if, err};
use reddb_rql::ast::{
    BinOp, CompareOp, Expr, FieldRef, Filter, OnConflictAction, PolicyAction, ReturningItem,
    UpdateQuery, UpdateTarget,
};
use reddb_rql::sql_lowering::{
    constant_value, effective_delete_filter, effective_insert_rows, effective_update_filter,
    failed_constant_cast, fold_expr_to_value,
};
use reddb_types::DataType;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use super::identity_columns::{identity_columns, SqlIdentityRange};
use super::impl_core_outer_scope::{written_table, OuterScope};
use super::impl_dml_claim::*;
use super::impl_dml_returning::*;
use super::impl_dml_support::*;
pub(super) use super::impl_dml_ttl::{canonicalize_sql_ttl_metadata, resolve_sql_ttl_metadata_key};
use super::impl_dml_update_analysis::*;
use super::impl_dml_update_target::*;
use super::insert_table_lock::{InsertTableLock, TableLockReason};
use super::lock_order::{CollectionLocks, TopologyRead};
use super::record_search::StoredRows;
use super::text_comparison::refuse_filled;
use super::*;

pub(super) const UPDATE_APPLY_CHUNK_SIZE: usize = 2048;
pub(super) const TREE_CHILD_EDGE_LABEL: &str = "TREE_CHILD";
pub(super) const TREE_METADATA_PREFIX: &str = "red.tree.";

#[derive(Clone)]
pub(super) struct CompiledUpdateAssignment {
    column: String,
    expr: Expr,
    compound_op: Option<BinOp>,
    metadata_key: Option<&'static str>,
    row_rule: Option<RowUpdateColumnRule>,
}

pub(super) struct CompiledUpdatePlan {
    pub(super) static_field_assignments: Vec<(String, Value)>,
    pub(super) static_metadata_assignments: Vec<(String, MetadataValue)>,
    dynamic_assignments: Vec<CompiledUpdateAssignment>,
    post_image_policy: Option<Filter>,
    row_contract_plan: Option<RowUpdateContractPlan>,
    row_modified_columns: Vec<String>,
    row_touches_unique_columns: bool,
    touches_unique_index: bool,
}

#[derive(Default)]
pub(super) struct MaterializedUpdateAssignments {
    pub(super) dynamic_field_assignments: Vec<(String, Value)>,
    pub(super) dynamic_metadata_assignments: Vec<(String, MetadataValue)>,
}

fn resolve_excluded_assignment(expr: &Expr, excluded: &[(String, Value)]) -> RedDBResult<Expr> {
    let mut resolved = expr.clone();
    having_exists::rewrite_expr(&mut resolved, &mut |part| match part {
        Expr::Column {
            field: FieldRef::TableColumn { table, column },
            span,
        } if table.eq_ignore_ascii_case("excluded") => {
            let value = excluded
                .iter()
                .find(|(n, _)| n.eq_ignore_ascii_case(column))
                .map(|(_, v)| v.clone())
                .ok_or_else(|| {
                    err!(
                        Query,
                        "ON CONFLICT EXCLUDED references unknown insert column '{column}'"
                    )
                })?;
            *part = Expr::Literal { value, span: *span };
            Ok(true)
        }
        Expr::Subquery { .. } | Expr::WindowFunctionCall { .. } => Ok(true),
        _ => Ok(false),
    })?;
    Ok(resolved)
}

fn rid_eq_filter(id: EntityId) -> Filter {
    Filter::Compare {
        field: FieldRef::column("", "rid"),
        op: CompareOp::Eq,
        value: Value::UnsignedInteger(id.raw()),
    }
}

fn dml_ok(raw: &str, n: u64, op: &'static str) -> RuntimeQueryResult {
    RuntimeQueryResult::dml_result(raw.to_string(), n, op, "runtime-dml")
}

fn push_ttl_meta(
    out: &mut Vec<(String, MetadataValue)>,
    key: &'static str,
    val: &Value,
) -> RedDBResult<()> {
    let raw = sql_literal_to_metadata_value(key, val)?;
    let (k, v) = canonicalize_sql_ttl_metadata(key, raw);
    out.push((k.to_string(), v));
    Ok(())
}

fn empty_update_result(raw: &str) -> (RuntimeQueryResult, Vec<EntityId>) {
    (dml_ok(raw, 0, "update"), Vec::new())
}

fn conflict_columns_match(index_columns: &[String], target_columns: &[String]) -> bool {
    index_columns.len() == target_columns.len()
        && index_columns
            .iter()
            .all(|i| target_columns.iter().any(|t| t.eq_ignore_ascii_case(i)))
}

fn conflict_index_key(fields: &[(String, Value)], columns: &[String]) -> Option<Vec<Value>> {
    columns
        .iter()
        .map(|col| {
            index_store::index_field_value(fields, col)
                .filter(|v| !matches!(v.as_ref(), Value::Null))
                .map(|v| v.into_owned())
        })
        .collect()
}

fn check_insert_row_width(query: &InsertQuery, row: &[Value]) -> RedDBResult<()> {
    bail_if!(
        row.len() != query.columns.len(),
        Query,
        "INSERT column count ({}) does not match value count ({})",
        query.columns.len(),
        row.len()
    );
    Ok(())
}

fn build_conflict_update_query(
    insert: &InsertQuery,
    target: UpdateTarget,
    filter: Filter,
    excluded: &[(String, Value)],
    assignments: &[(String, Expr)],
    fold_literals: bool,
) -> RedDBResult<UpdateQuery> {
    let exprs = assignments
        .iter()
        .map(|(col, e)| Ok((col.clone(), resolve_excluded_assignment(e, excluded)?)))
        .collect::<RedDBResult<Vec<_>>>()?;
    let literals = exprs
        .iter()
        .filter_map(|(col, e)| {
            let v = if fold_literals {
                fold_expr_to_value(e.clone()).ok()
            } else {
                constant_value(e)
            };
            v.map(|v| (col.clone(), v))
        })
        .collect();
    Ok(UpdateQuery {
        table: insert.table.clone(),
        target,
        compound_assignment_ops: vec![None; exprs.len()],
        assignment_exprs: exprs,
        assignments: literals,
        filter: Some(filter),
        returning: insert.returning.clone(),
        suppress_events: insert.suppress_events,
        ..Default::default()
    })
}

fn empty_rls_dml_result(
    raw: &str,
    op: &'static str,
    returning: Option<&[ReturningItem]>,
) -> RuntimeQueryResult {
    let mut res = RuntimeQueryResult::dml_result(raw.to_string(), 0, op, "runtime-dml-rls");
    if let Some(items) = returning {
        res.result = build_returning_result(items, &[], None);
    }
    res
}

fn validate_vector_insert_columns(table: &str, columns: &[String]) -> RedDBResult<()> {
    let (mut dense, mut content, mut meta) = (false, false, false);
    for col in columns {
        if resolve_sql_ttl_metadata_key(col).is_some() {
            continue;
        }
        let (flag, kind) = match col.to_ascii_lowercase().as_str() {
            "dense" | "embedding" => (&mut dense, "embedding column"),
            "content" => (&mut content, "column"),
            "metadata" => (&mut meta, "column"),
            _ => bail!(
                InvalidOperation,
                "INSERT INTO {table} VECTOR does not persist column '{col}'; supported vector columns are dense/embedding, content, and metadata"
            ),
        };
        bail_if!(
            *flag,
            InvalidOperation,
            "INSERT INTO {table} VECTOR specifies duplicate {kind} '{col}'"
        );
        *flag = true;
    }
    Ok(())
}

fn apply_chain_mode_insert(
    fields: &mut Vec<(String, Value)>,
    tip: &mut Option<ChainTipFull>,
) -> RedDBResult<()> {
    use blockchain_kind::{
        chain_conflict_error, COL_BLOCK_HEIGHT, COL_HASH, COL_PREV_HASH, COL_TIMESTAMP,
        RESERVED_COLUMNS,
    };
    let get = |c: &str| fields.iter().find(|(k, _)| k == c).map(|(_, v)| v.clone());
    let [s_h, s_p, s_t] = [COL_BLOCK_HEIGHT, COL_PREV_HASH, COL_TIMESTAMP].map(get);
    let s_hash = fields.iter().any(|(k, _)| k == COL_HASH);
    let user = s_h.is_some() || s_p.is_some() || s_t.is_some() || s_hash;
    fields.retain(|(k, _)| !RESERVED_COLUMNS.contains(&k.as_str()));
    let payload = blockchain_kind::canonical_payload(fields);
    let (prev, next) = tip
        .as_ref()
        .map_or((crate::storage::blockchain::GENESIS_PREV_HASH, 0u64), |t| {
            (t.hash, t.height + 1)
        });
    let now = blockchain_kind::now_ms();
    let tip_ts = tip.as_ref().map_or(0, |t| t.timestamp_ms);
    let err_c = |m: &str| chain_conflict_error(next.saturating_sub(1), prev, tip_ts, now, m);
    let u64v = |v: &Option<Value>| match v {
        Some(Value::UnsignedInteger(n)) => Some(*n),
        Some(Value::Integer(n)) if *n >= 0 => Some(*n as u64),
        _ => None,
    };
    let (use_prev, use_h, use_ts) = if user {
        bail_if!(
            s_hash,
            err_c("hash column is engine-computed and cannot be supplied")
        );
        let cp = match &s_p {
            Some(Value::Blob(b)) if b.len() == 32 => b.as_slice().try_into().unwrap(),
            Some(Value::Text(s)) if s.len() == 64 => {
                let mut a = [0u8; 32];
                for (i, slot) in a.iter_mut().enumerate() {
                    let b = &s.as_ref()[i * 2..i * 2 + 2];
                    *slot = u8::from_str_radix(b, 16)
                        .map_err(|_| err_c("prev_hash is not valid hex"))?;
                }
                a
            }
            _ => return Err(err_c("prev_hash missing or not a 32-byte Blob")),
        };
        bail_if!(cp != prev, err_c("prev_hash does not match current tip"));
        let h =
            u64v(&s_h).ok_or_else(|| err_c("block_height missing or not an unsigned integer"))?;
        bail_if!(h != next, err_c("block_height does not match tip+1"));
        let ts = u64v(&s_t).ok_or_else(|| err_c("timestamp missing or not an unsigned integer"))?;
        bail_if!(
            ((ts as i128) - (now as i128)).abs() > 60_000,
            err_c("timestamp outside ±60s of server_time")
        );
        (cp, h, ts)
    } else {
        (prev, next, now)
    };
    let (res, hash) =
        blockchain_kind::make_block_reserved_fields(use_prev, use_h, use_ts, &payload);
    fields.extend(res);
    *tip = Some(ChainTipFull {
        height: use_h,
        hash,
        timestamp_ms: use_ts,
    });
    Ok(())
}

fn apply_signed_mode_insert(
    store: &UnifiedStore,
    table: &str,
    fields: Vec<(String, Value)>,
) -> RedDBResult<Vec<(String, Value)>> {
    #[cfg(not(feature = "signed-writes"))]
    {
        let _ = (store, table, fields);
        return Err(crate::RedDBError::FeatureNotEnabled(
            "inserting into a SIGNED_BY collection requires the `signed-writes` feature"
                .to_string(),
        ));
    }
    #[cfg(feature = "signed-writes")]
    {
        use crate::storage::signed_writes::{RESERVED_SIGNATURE_COL, RESERVED_SIGNER_PUBKEY_COL};
        let (pk, sig, mut residual) = signed_writes_kind::split_signature_fields(fields);
        let payload = blockchain_kind::canonical_payload(&residual);
        let reg = signed_writes_kind::try_registry(store, table)?;
        signed_writes_kind::verify_row(
            &reg,
            pk.as_ref().map(|c| c.bytes.as_slice()),
            sig.as_ref().map(|c| c.bytes.as_slice()),
            &payload,
        )
        .map_err(signed_writes_kind::map_error)?;
        for (name, col) in [
            (RESERVED_SIGNER_PUBKEY_COL, pk),
            (RESERVED_SIGNATURE_COL, sig),
        ] {
            if let Some(col) = col {
                residual.push((name.to_string(), col.raw_value));
            }
        }
        Ok(residual)
    }
}

fn document_on_conflict_fields(
    stored: &[(String, Value)],
    body: &crate::json::Value,
) -> RedDBResult<Vec<(String, Value)>> {
    let mut fields = stored.to_vec();
    if let crate::json::Value::Object(obj) = body {
        for (k, v) in obj {
            fields.push((
                k.clone(),
                crate::application::entity::json_to_storage_value(v)?,
            ));
        }
    }
    Ok(fields)
}

fn zip_cols(cols: &[String], row: &[Value]) -> Vec<(String, Value)> {
    cols.iter().cloned().zip(row.iter().cloned()).collect()
}

fn record_fields(r: &UnifiedRecord) -> Vec<(String, Value)> {
    r.iter_fields()
        .map(|(k, v)| (k.as_ref().to_string(), v.clone()))
        .collect()
}

enum RowConflictOutcome {
    Insert,
    Skip,
    Return(Box<RuntimeQueryResult>),
}

struct InsertCtx<'a> {
    raw: &'a str,
    query: &'a InsertQuery,
    store: &'a UnifiedStore,
    secrets: &'a [bool],
    identity: &'a [SqlIdentityRange],
    batch_upsert: bool,
    branch_published: bool,
    select_returning: Option<&'a [ReturningItem]>,
    conflict_pred: Option<&'a Expr>,
    inserted: u64,
    conflicts: ChangedConflicts,
    embed_ids: Vec<EntityId>,
    returning: Option<UnifiedResult>,
}

struct UpdateBatch<'a> {
    res: MemRes<'a>,
    touched: Vec<EntityId>,
    prepared: Vec<AppliedEntityMutation>,
}

impl<'a> UpdateBatch<'a> {
    fn new(rt: &'a RedDBRuntime) -> Self {
        Self {
            res: MemRes::new(rt),
            touched: Vec::new(),
            prepared: Vec::new(),
        }
    }
}

impl RedDBRuntime {
    fn dml_store(&self) -> Arc<UnifiedStore> {
        self.inner.db.snapshot().store()
    }
    fn dml_contract(&self, t: &str) -> Option<Arc<crate::physical::CollectionContract>> {
        self.db().collection_contract_arc(t)
    }
    #[cfg(test)]
    fn dml_test_hook(&self, table: &str, phase: index_store::MutationTestPhase) {
        self.index_store_ref().mutation_test_hook(table, phase);
    }
    fn check_conflict_key_owner(&self, collection: &str, xid: u64) -> RedDBResult<()> {
        bail_if!(
            self.snapshot_manager().is_active(xid) && !self.own_transaction_xids().contains(&xid),
            insert_wait::key_owned_by(
                xid,
                format!(
                    "serialization conflict: ON CONFLICT key in '{collection}' is owned by active transaction {xid}; retry the statement after that transaction resolves"
                )
            )
        );
        Ok(())
    }
    fn fresh_read_snapshot_ctx(&self) -> SnapshotContext {
        let manager = self.snapshot_manager();
        SnapshotContext {
            branch: None,
            snapshot: manager.fresh_read_snapshot(),
            manager,
            own_xids: HashSet::new(),
            requires_index_fallback: false,
            hidden_writers_only: false,
            is_as_of: false,
            serializable_reader: None,
            hlc_read: None,
        }
    }
    fn branch_locks_if_needed(&self, table: &str) -> RedDBResult<Option<CollectionLocks>> {
        Ok(
            (self.vcs_is_versioned(table)? || self.needs_constraint_publication(table))
                .then(|| self.locks_to_change(table)),
        )
    }
    fn ensure_not_chain_immutable(&self, table: &str, verb: &str) -> RedDBResult<()> {
        bail_if!(
            blockchain_kind::try_is_chain_for_db(&self.inner.db.snapshot(), table)?,
            InvalidOperation,
            "BlockchainCollectionImmutable: {verb} not allowed on '{table}'"
        );
        Ok(())
    }
    fn rls_dml_filter(
        &self,
        table: &str,
        action: PolicyAction,
        with_select: bool,
    ) -> RedDBResult<Option<(Filter, Filter)>> {
        let Some(primary) = impl_core::rls_policy_filter(self, table, action)? else {
            return Ok(None);
        };
        let combined = if with_select {
            let Some(read) = impl_core::rls_policy_filter(self, table, PolicyAction::Select)?
            else {
                return Ok(None);
            };
            Filter::And(Box::new(read), Box::new(primary.clone()))
        } else {
            primary.clone()
        };
        Ok(Some((primary, combined)))
    }
    fn attach_dml_returning(
        &self,
        table: &str,
        items: &[ReturningItem],
        snaps: &mut [Vec<(String, Value)>],
        res: &mut RuntimeQueryResult,
    ) -> RedDBResult<()> {
        virtual_columns::add_virtual_values(
            self,
            table,
            items,
            snaps,
            virtual_columns::null_if_failed,
        )?;
        res.result = build_returning_result(items, snaps, None);
        masking::mask_records_for_table(table, &mut res.result.records);
        res.engine = "runtime-dml-returning";
        Ok(())
    }
    fn load_chain_tip_full(
        &self,
        store: &UnifiedStore,
        table: &str,
    ) -> RedDBResult<Option<ChainTipFull>> {
        let mut cache = self.inner.chain_tip_cache.lock();
        if let Some(existing) = cache.get(table) {
            return Ok(Some(existing.clone()));
        }
        let Some(scanned) = blockchain_kind::try_chain_tip_full(store, table)? else {
            return Ok(None);
        };
        cache.insert(table.to_string(), scanned.clone());
        Ok(Some(scanned))
    }
    fn compile_conflict_target_predicate(
        &self,
        collection: &str,
        clause: &reddb_rql::ast::OnConflictClause,
    ) -> Option<Filter> {
        let expr = clause.target_predicate.as_deref()?;
        let mut filter = reddb_rql::sql_lowering::expr_to_filter(expr);
        if let Some(contract) = self.db().collection_contract_arc(collection) {
            super::partial_index::bind_filter_with_contract(&contract, &mut filter);
        }
        Some(filter)
    }
    fn conflict_unique_indexes(
        &self,
        collection: &str,
        target: Option<&[String]>,
        target_predicate: Option<&Filter>,
    ) -> RedDBResult<Vec<index_store::RegisteredIndex>> {
        let indexes: Vec<_> = self
            .index_store_ref()
            .list_indices(collection)
            .into_iter()
            .filter(|i| {
                i.unique
                    && target.is_none_or(|t| {
                        conflict_columns_match(&i.columns, t)
                            && (!i.is_partial() || i.predicate_implied_by(target_predicate))
                    })
            })
            .collect();
        if let Some(target) = target {
            bail_if!(
                indexes.is_empty(),
                Query,
                "no unique index on collection '{collection}' matches ON CONFLICT ({})",
                target.join(", ")
            );
        }
        Ok(indexes)
    }
    fn unique_index_conflict_id(
        &self,
        col: &str,
        fields: &[(String, Value)],
        target: Option<&[String]>,
        target_predicate: Option<&Filter>,
    ) -> RedDBResult<Option<EntityId>> {
        let indexes = self.conflict_unique_indexes(col, target, target_predicate)?;
        let Some(manager) = self.dml_store().get_collection(col) else {
            return Ok(None);
        };
        let is_document = self.index_store_ref().is_document_collection(col);
        let stored = StoredRows::of(&self.db(), col);
        let check = |entity: UnifiedEntity,
                     idx: &index_store::RegisteredIndex,
                     key: &[Value]|
         -> RedDBResult<Option<EntityId>> {
            let Some(rec) = runtime_any_record_from_entity_ref(&stored.read(&entity)) else {
                return Ok(None);
            };
            let existing = record_fields(&rec);
            if self.snapshot_manager().is_aborted(entity.xmin) {
                self.index_store_ref()
                    .index_entity_delete(col, entity.id, &existing)
                    .map_err(RedDBError::Internal)?;
                return Ok(None);
            }
            if !idx.matches_fields(&existing, is_document, entity.id) {
                return Ok(None);
            }
            if conflict_index_key(&existing, &idx.columns).as_deref() == Some(key) {
                self.check_conflict_key_owner(col, entity.xmin)?;
                return Ok(Some(entity.logical_id()));
            }
            Ok(None)
        };
        for idx in indexes {
            if !idx.matches_fields(fields, is_document, EntityId::new(0)) {
                continue;
            }
            let Some(key) = conflict_index_key(fields, &idx.columns) else {
                continue;
            };
            if let Some(bytes) = index_store::unique_index_key(&idx.columns, fields) {
                let pocket = idx.hash_lookup_name();
                if let Ok(cands) = self.index_store_ref().hash_lookup(col, &pocket, &bytes) {
                    for cid in cands {
                        if let Some(e) = self.dml_store().get(col, cid) {
                            if let Some(hit) = check(e, &idx, &key)? {
                                return Ok(Some(hit));
                            }
                        }
                    }
                    continue;
                }
            }
            for entity in manager.query_all(|_| true) {
                if let Some(hit) = check(entity, &idx, &key)? {
                    return Ok(Some(hit));
                }
            }
        }
        Ok(None)
    }
    fn on_conflict_unique_index_conflict_id(
        &self,
        col: &str,
        fields: &[(String, Value)],
        target: Option<&[String]>,
        target_predicate: Option<&Filter>,
    ) -> RedDBResult<Option<EntityId>> {
        let hit = self.unique_index_conflict_id(col, fields, target, target_predicate)?;
        if hit.is_none() {
            if let Some(t) = target {
                bail_if!(
                    self.unique_index_conflict_id(col, fields, None, None)?.is_some(),
                    Query,
                    "unique index conflict on collection '{col}' is not covered by ON CONFLICT ({})",
                    t.join(", ")
                );
            }
        }
        Ok(hit)
    }
    fn has_unique_index_conflict_with_fields(
        &self,
        col: &str,
        fields: &[(String, Value)],
        existing: &[Vec<(String, Value)>],
        target: Option<&[String]>,
        target_predicate: Option<&Filter>,
    ) -> RedDBResult<bool> {
        let is_document = self.index_store_ref().is_document_collection(col);
        for idx in self.conflict_unique_indexes(col, target, target_predicate)? {
            if !idx.matches_fields(fields, is_document, EntityId::new(0)) {
                continue;
            }
            let Some(key) = conflict_index_key(fields, &idx.columns) else {
                continue;
            };
            if existing.iter().any(|e| {
                idx.matches_fields(e, is_document, EntityId::new(0))
                    && conflict_index_key(e, &idx.columns).as_ref() == Some(&key)
            }) {
                return Ok(true);
            }
        }
        Ok(false)
    }
    fn has_on_conflict_unique_index_conflict_with_fields(
        &self,
        col: &str,
        fields: &[(String, Value)],
        existing: &[Vec<(String, Value)>],
        target: Option<&[String]>,
        target_predicate: Option<&Filter>,
    ) -> RedDBResult<bool> {
        let hit = self.has_unique_index_conflict_with_fields(
            col,
            fields,
            existing,
            target,
            target_predicate,
        )?;
        if !hit {
            if let Some(t) = target {
                bail_if!(
                    self.has_unique_index_conflict_with_fields(col, fields, existing, None, None)?,
                    Query,
                    "unique index conflict on collection '{col}' is not covered by ON CONFLICT ({})",
                    t.join(", ")
                );
            }
        }
        Ok(hit)
    }
    fn execute_unique_index_conflict_update(
        &self,
        raw_query: &str,
        insert: &InsertQuery,
        conflict_id: EntityId,
        target: UpdateTarget,
        excluded_fields: &[(String, Value)],
        assignments: &[(String, Expr)],
    ) -> RedDBResult<RuntimeQueryResult> {
        let update = build_conflict_update_query(
            insert,
            target,
            rid_eq_filter(conflict_id),
            excluded_fields,
            assignments,
            false,
        )?;
        self.execute_update(raw_query, &update)
    }
    fn resolve_non_row_on_conflict(
        &self,
        ctx: &mut InsertCtx<'_>,
        fields: &[(String, Value)],
        target: UpdateTarget,
        accepted: Option<&[Vec<(String, Value)>]>,
    ) -> RedDBResult<bool> {
        let q = ctx.query;
        let Some(clause) = &q.on_conflict else {
            return Ok(false);
        };
        let (t, cols) = (&q.table, clause.target.as_deref());
        let target_pred = self.compile_conflict_target_predicate(t, clause);
        if let Some(cid) =
            self.on_conflict_unique_index_conflict_id(t, fields, cols, target_pred.as_ref())?
        {
            match &clause.action {
                OnConflictAction::DoNothing => return Ok(true),
                OnConflictAction::DoSelect => unreachable!("DO SELECT requires a relational table"),
                OnConflictAction::DoUpdate { assignments, .. } => {
                    let upd = self.execute_unique_index_conflict_update(
                        ctx.raw,
                        q,
                        cid,
                        target,
                        fields,
                        assignments,
                    )?;
                    ctx.inserted += upd.affected_rows;
                    ctx.conflicts.add(upd.result);
                    return Ok(true);
                }
            }
        }
        if matches!(&clause.action, OnConflictAction::DoNothing) {
            if let Some(rows) = accepted {
                return self.has_on_conflict_unique_index_conflict_with_fields(
                    t,
                    fields,
                    rows,
                    cols,
                    target_pred.as_ref(),
                );
            }
        }
        Ok(false)
    }
    fn split_and_merge_insert_row(
        &self,
        query: &InsertQuery,
        secrets: &[bool],
        row_values: &[Value],
    ) -> RedDBResult<(Vec<(String, Value)>, Vec<(String, MetadataValue)>)> {
        check_insert_row_width(query, row_values)?;
        let (fields, mut metadata) =
            split_insert_metadata(self, &query.table, secrets, &query.columns, row_values)?;
        merge_with_clauses(
            &mut metadata,
            query.ttl_ms,
            query.expires_at_ms,
            &query.with_metadata,
        );
        Ok((fields, metadata))
    }
    fn prepare_kv_insert_input(
        &self,
        ctx: &InsertCtx<'_>,
        row_values: &[Value],
        snaps: Option<&mut Vec<Vec<(String, Value)>>>,
    ) -> RedDBResult<CreateKvInput> {
        let (kv_values, metadata) =
            self.split_and_merge_insert_row(ctx.query, ctx.secrets, row_values)?;
        let (columns, values) = pairwise_columns_values(&kv_values);
        let key = find_column_value_string(&columns, &values, "key")?;
        let value = find_column_value(&columns, &values, "value")?;
        if let Some(snaps) = snaps {
            snaps.push(kv_values);
        }
        Ok(CreateKvInput {
            collection: ctx.query.table.clone(),
            key,
            value,
            metadata,
        })
    }
    #[cfg(feature = "ai")]
    fn resolve_auto_embed<'a>(
        &self,
        query: &'a InsertQuery,
    ) -> RedDBResult<Option<(AiProvider, String, Option<AiConnection>, &'a [String])>> {
        let Some(ref cfg) = query.auto_embed else {
            return Ok(None);
        };
        let provider = crate::ai::resolve_embeddings_provider_from_runtime(self, &cfg.provider)?;
        ai::provider_gate::enforce(self, &provider)?;
        let conn = if matches!(provider, AiProvider::Local) {
            ai::local_embedding::ensure_local_embedding_available()?;
            let name = cfg.model.as_deref().map(str::trim).unwrap_or("");
            bail_if!(
                name.is_empty(),
                RedDBError::query(
                    "AUTO EMBED with provider=local requires MODEL '<registered-model-name>'; \
                     the local provider does not have an implicit default model"
                )
            );
            ai::local_embedding::preflight_local_embedding(&self.inner.db.snapshot(), name)?;
            None
        } else {
            #[cfg(target_os = "wasi")]
            if std::env::var("REDDB_BROWSER_PROVIDER_REQUESTS").as_deref() != Ok("1") {
                return Err(RedDBError::query("browser provider requests are disabled"));
            }
            Some(crate::ai::resolve_connection_from_runtime(
                &provider, None, self,
            )?)
        };
        let model =
            crate::ai::resolve_embeddings_model_from_runtime(self, &provider, cfg.model.as_deref());
        Ok(Some((provider, model, conn, &cfg.fields)))
    }
    #[cfg(feature = "ai")]
    fn run_auto_embed(
        &self,
        table: &str,
        ids: &[EntityId],
        provider: &AiProvider,
        model: &str,
        conn: Option<&AiConnection>,
        fields: &[String],
    ) -> RedDBResult<()> {
        let store = self.dml_store();
        let (key, base) = conn.map_or(("", ""), |c| (c.api_key.as_str(), c.api_base.as_str()));
        let texts: Vec<String> = ids
            .iter()
            .filter_map(|&id| store.get(table, id))
            .filter_map(|e| match e.data {
                EntityData::Row(ref row) => {
                    let parts: Vec<_> = fields
                        .iter()
                        .filter_map(|f| match row.get_field(f) {
                            Some(Value::Text(t)) if !t.is_empty() => Some(t.to_string()),
                            _ => None,
                        })
                        .collect();
                    (!parts.is_empty()).then(|| parts.join(" "))
                }
                _ => None,
            })
            .collect();
        if texts.is_empty() {
            return Ok(());
        }
        let embeddings = if matches!(provider, AiProvider::Local) {
            ai::local_embedding::embed_local_with_db(
                &self.inner.db.snapshot(),
                model,
                texts.clone(),
            )?
            .embeddings
        } else {
            ai::block_on_provider(AiBatchClient::from_runtime(self).embed_batch_at(
                provider,
                model,
                key,
                base,
                texts.clone(),
            ))
            .ok_or_else(|| RedDBError::query("AUTO EMBED requires a Tokio runtime context"))?
            .map_err(RedDBError::query)?
        };
        for (content, dense) in texts.into_iter().zip(embeddings) {
            if !dense.is_empty() {
                self.create_vector(CreateVectorInput {
                    collection: table.to_string(),
                    dense,
                    content: Some(content),
                    ..Default::default()
                })?;
            }
        }
        Ok(())
    }
    fn route_hypertable_rows(&self, table: &str, columns: &[String], rows: &[Vec<Value>]) {
        let db = self.inner.db.snapshot();
        let Some(idx) = db
            .hypertables()
            .get(table)
            .and_then(|spec| columns.iter().position(|c| c == &spec.time_column))
        else {
            return;
        };
        for row in rows {
            if let Some(ts) = match row.get(idx) {
                Some(Value::Integer(n) | Value::BigInt(n)) if *n >= 0 => Some(*n as u64),
                Some(Value::UnsignedInteger(n)) => Some(*n),
                _ => None,
            } {
                let _ = db.hypertables().route(table, ts);
            }
        }
    }
    fn execute_graph_insert(
        &self,
        ctx: &mut InsertCtx<'_>,
        effective_rows: &[Vec<Value>],
        entity_outputs: &mut Vec<CreateEntityOutput>,
        returning_snaps: &mut Vec<Vec<(String, Value)>>,
    ) -> RedDBResult<()> {
        enum Item {
            Node(CreateNodeInput),
            Edge(CreateEdgeInput),
        }
        let q = ctx.query;
        let (t, is_node) = (&q.table, q.entity_type == InsertEntityType::Node);
        let (target, exclude, kname, kind): (_, &[&str], _, _) = if is_node {
            (
                UpdateTarget::Nodes,
                &["label", "node_type"],
                "node",
                "graph_node",
            )
        } else {
            (
                UpdateTarget::Edges,
                &["label", "from_rid", "to_rid", "from", "to", "weight"],
                "edge",
                "graph_edge",
            )
        };
        let ep = |cs: &[String], vs: &[Value], ns: &[&str]| {
            resolve_edge_endpoint_any(self, t, cs, vs, ns).map(EntityId::new)
        };
        let (mut prep, mut accepted) = (Vec::with_capacity(effective_rows.len()), Vec::new());
        for row in effective_rows {
            let (fields, mut metadata) =
                self.split_and_merge_insert_row(ctx.query, ctx.secrets, row)?;
            if self.resolve_non_row_on_conflict(ctx, &fields, target, Some(&accepted))? {
                continue;
            }
            ensure_non_tree_reserved_metadata_entries(&metadata)?;
            apply_collection_default_ttl_metadata(self, t, &mut metadata);
            let (cols, vals) = pairwise_columns_values(&fields);
            let label = find_column_value_string(&cols, &vals, "label")?;
            accepted.push(fields.clone());
            let properties = extract_remaining_properties(&cols, &vals, exclude);
            let item = if is_node {
                let node_type = cols
                    .iter()
                    .position(|n| n.eq_ignore_ascii_case("node_type"))
                    .map(|i| match &vals[i] {
                        Value::Text(v) => Ok(v.to_string()),
                        _ => Err(RedDBError::query("node_type must be one text value")),
                    })
                    .transpose()?;
                Item::Node(CreateNodeInput {
                    collection: t.clone(),
                    label,
                    node_type,
                    properties,
                    metadata,
                    ..Default::default()
                })
            } else {
                ensure_non_tree_structural_edge_label(&label)?;
                let (from, to) = (
                    ep(&cols, &vals, &["from_rid", "from"])?,
                    ep(&cols, &vals, &["to_rid", "to"])?,
                );
                let weight = find_column_value_f32_opt(&cols, &vals, "weight");
                Item::Edge(CreateEdgeInput {
                    collection: t.clone(),
                    label,
                    from,
                    to,
                    weight,
                    properties,
                    metadata,
                })
            };
            let props = match &item {
                Item::Node(n) => &n.properties,
                Item::Edge(e) => &e.properties,
            };
            let keys = props.iter().map(|(k, _)| k.as_str());
            crate::reserved_fields::ensure_no_reserved_public_item_fields(
                keys,
                &format!("{kname} '{t}'"),
            )?;
            prep.push((fields, item));
        }
        ensure_graph_insert_contract(self, t)?;
        let growth = prep
            .iter()
            .map(|(f, _)| memory_admission::estimate_row_growth(f))
            .sum();
        self.check_memory_line(t, growth)?;
        let mut batch = self.inner.db.snapshot().batch();
        let mut idx_fields = Vec::with_capacity(prep.len());
        for (fields, item) in prep {
            idx_fields.push(fields);
            match item {
                Item::Node(i) => {
                    crate::application::ports::ensure_insert_node_rls(self, &i)?;
                    let nt = i.node_type.unwrap_or_else(|| i.label.clone());
                    let (p, m) = (
                        i.properties.into_iter().collect(),
                        i.metadata.into_iter().collect(),
                    );
                    batch = batch.add_node_with_type(i.collection, i.label, nt, p, m);
                }
                Item::Edge(i) => {
                    crate::application::ports::ensure_insert_edge_rls(self, &i)?;
                    let (w, p, m) = (
                        i.weight.unwrap_or(1.0),
                        i.properties.into_iter().collect(),
                        i.metadata.into_iter().collect(),
                    );
                    batch = batch.add_edge(i.collection, i.label, i.from, i.to, w, p, m);
                }
            }
        }
        let batch = batch
            .with_graph_xmin(self.write_xid(t).or_else(|| self.graph_insert_xid()))
            .with_graph_branch(self.vcs_writer_epoch(t)?);
        let (ids, records) = self.add_rows(t, kind, idx_fields.len(), true, None, || {
            let added = batch.execute().map_err(|e| err!(Internal, "{e:?}"))?;
            Ok(if is_node { added.nodes } else { added.edges })
        })?;
        #[cfg(test)]
        self.dml_test_hook(t, index_store::MutationTestPhase::StoragePublished);
        if !idx_fields.is_empty() {
            let idx_rows: Vec<_> = ids.iter().copied().zip(idx_fields).collect();
            self.inner
                .index_store
                .index_entity_insert_batch(t, &idx_rows)
                .map_err(RedDBError::Internal)?;
        }
        let store = self.dml_store();
        if ctx.query.returning.is_some() {
            *returning_snaps = graph_insert_returning_snapshots(store.as_ref(), t, &ids);
        }
        self.announce_new_rows(t, kind, &ids, records)?;
        entity_outputs.extend(ids.iter().map(|&id| CreateEntityOutput {
            id,
            entity: store.get(t, id),
        }));
        ctx.inserted += ids.len() as u64;
        Ok(())
    }
    fn execute_vector_insert(
        &self,
        ctx: &mut InsertCtx<'_>,
        effective_rows: &[Vec<Value>],
        entity_outputs: &mut Vec<CreateEntityOutput>,
        returning_snaps: &mut Vec<Vec<(String, Value)>>,
    ) -> RedDBResult<()> {
        let t = &ctx.query.table;
        validate_vector_insert_columns(t, &ctx.query.columns)?;
        let mut prepared = Vec::with_capacity(effective_rows.len());
        for row_values in effective_rows {
            let (vals_vec, mut metadata) =
                self.split_and_merge_insert_row(ctx.query, ctx.secrets, row_values)?;
            let (cols, vals) = pairwise_columns_values(&vals_vec);
            let dense = find_column_value_vec_f32_any(&cols, &vals, &["dense", "embedding"])?;
            merge_vector_metadata_column(&mut metadata, &cols, &vals)?;
            let input = CreateVectorInput {
                collection: t.clone(),
                dense,
                content: find_column_value_opt_string(&cols, &vals, "content"),
                metadata,
                ..Default::default()
            };
            prepared.push((input, ctx.query.returning.is_some().then_some(vals_vec)));
        }
        if Self::is_vector_batch(ctx.query) {
            self.check_collection_privilege(PolicyAction::Insert, t)?;
            let db = self.db();
            let contract = WriteEnforcer::new(self, &db, t);
            contract.ensure_model(CollectionModel::Vector)?;
            for (input, _) in &prepared {
                contract.ensure_vector_dimension(input.dense.len())?;
            }
        }
        for (input, snap) in prepared {
            entity_outputs.push(self.create_vector(input)?);
            if let Some(snap) = snap {
                returning_snaps.push(snap);
            }
            ctx.inserted += 1;
            #[cfg(test)]
            tests::after_batch_insert(ctx.inserted);
        }
        Ok(())
    }
    fn infer_unmarked_document_insert(
        &self,
        query: &InsertQuery,
    ) -> RedDBResult<Option<InsertQuery>> {
        if !matches!(query.entity_type, InsertEntityType::Row) || !query.columns.is_empty() {
            return Ok(None);
        }
        let table = &query.table;
        match self
            .db()
            .collection_contract_arc(table)
            .map(|c| c.declared_model)
        {
            Some(CollectionModel::Document) => {
                let mut rewritten = query.clone();
                rewritten.entity_type = InsertEntityType::Document;
                rewritten.columns = vec!["body".to_string()];
                Ok(Some(rewritten))
            }
            Some(other) => Err(err!(
                InvalidOperation,
                "collection '{table}' is declared as '{model}'; the bare \
                 `INSERT INTO {table} VALUES (…)` form is the document body shorthand — \
                 write an explicit column list (`INSERT INTO {table} (col, …) VALUES (…)`) \
                 to insert into a {model} collection",
                model = crate::runtime::ddl::polymorphic_resolver::model_name(other),
            )),
            None => Err(err!(
                InvalidOperation,
                "collection '{table}' does not exist and the INSERT carries no model marker; \
                 write `INSERT INTO {table} DOCUMENT VALUES ({{…}})` to create it as a document \
                 (idempotent), or run `CREATE DOCUMENT {table}` first",
            )),
        }
    }
    fn resolve_unmarked_update_target(
        &self,
        query: &UpdateQuery,
    ) -> RedDBResult<Option<UpdateQuery>> {
        if matches!(query.target, UpdateTarget::Nodes | UpdateTarget::Edges) {
            ensure_update_dotted_targets_allowed(query, false)?;
            return Ok(None);
        }
        let model = self
            .db()
            .collection_contract_arc(&query.table)
            .map(|c| c.declared_model);
        ensure_update_dotted_targets_allowed(
            query,
            matches!(model, Some(CollectionModel::Document)),
        )?;
        let inferred = match model {
            Some(CollectionModel::Document) => UpdateTarget::Documents,
            Some(CollectionModel::KV) => UpdateTarget::Kv,
            _ => return Ok(None),
        };
        let mut rewritten = query.clone();
        rewritten.target = inferred;
        Ok(Some(rewritten))
    }
    pub fn execute_insert(
        &self,
        raw: &str,
        query: &InsertQuery,
    ) -> RedDBResult<RuntimeQueryResult> {
        use reddb_rql::sql_lowering::is_insert_current_timestamp;
        let t = &query.table;
        let upd = match query.on_conflict.as_ref().map(|c| &c.action) {
            Some(OnConflictAction::DoUpdate { assignments, .. }) => assignments.as_slice(),
            _ => &[],
        };
        let cols = query.columns.iter().chain(upd.iter().map(|(c, _)| c));
        if let Err(e) = self.refuse_generated_columns(t, cols) {
            self.check_insert_column_policy(query)?;
            return Err(e);
        }
        let mut from_select;
        let query = if let Some(source) = &query.source {
            self.check_write(WriteKind::Dml)?;
            let (width, rows) = self.rows_to_insert(source)?;
            from_select = query.clone();
            if from_select.columns.is_empty() {
                let c = self
                    .db()
                    .collection_contract_arc(t)
                    .ok_or_else(|| RedDBError::NotFound(t.clone()))?;
                let td = c.table_def.as_ref().ok_or_else(|| {
                    RedDBError::invalid_op(
                        "INSERT SELECT without a target column list requires a declared table",
                    )
                })?;
                from_select.columns = td
                    .columns
                    .iter()
                    .filter(|col| !insert_select::is_set_by_server(&c, &col.name))
                    .take(width)
                    .map(|col| col.name.clone())
                    .collect();
            }
            bail_if!(
                width != from_select.columns.len(),
                Query,
                "INSERT column count ({}) does not match SELECT column count ({})",
                from_select.columns.len(),
                width
            );
            from_select.source = None;
            from_select.values = rows;
            if from_select.values.len() > 1
                && matches!(
                    from_select.on_conflict.as_ref().map(|c| &c.action),
                    Some(OnConflictAction::DoUpdate { .. })
                )
            {
                return self.execute_insert_batch_transaction(raw, &from_select, true);
            }
            &from_select
        } else {
            query
        };
        let mut resolved;
        let query = if query
            .value_exprs
            .iter()
            .flatten()
            .any(is_insert_current_timestamp)
        {
            resolved = query.clone();
            let ts = Value::TimestampMs(super::sql_transaction_timestamp_ms());
            for e in resolved
                .value_exprs
                .iter_mut()
                .flatten()
                .filter(|e| is_insert_current_timestamp(e))
            {
                *e = Expr::Literal {
                    value: ts.clone(),
                    span: e.span(),
                };
            }
            resolved.values = effective_insert_rows(&resolved).map_err(RedDBError::Query)?;
            &resolved
        } else {
            query
        };
        let vec_auto = Self::is_vector_batch(query) && self.current_xid().is_none();
        let _turbo = vec_auto
            .then(|| self.begin_turbo_batch(t))
            .transpose()?
            .flatten();
        if (vec_auto || (self.is_document_batch(query) && self.current_xid().is_none()))
            && self.primary_replication().is_some()
        {
            return self.execute_insert_batch_transaction(raw, query, false);
        }
        let identity = self.allocate_sql_identity_ranges(query)?;
        self.insert_after_key_owner(query, || {
            self.with_graph_insert_for_dml(query, || {
                self.execute_insert_inner(raw, query, false, &identity)
            })
        })
    }
    fn allocate_sql_identity_ranges(
        &self,
        query: &InsertQuery,
    ) -> RedDBResult<Vec<SqlIdentityRange>> {
        let Some(contract) = self.dml_contract(&query.table) else {
            return Ok(Vec::new());
        };
        let mut generated = Vec::new();
        for (col, mode) in identity_columns(&contract) {
            if query.columns.contains(&col.name) {
                bail_if!(
                    mode == "ALWAYS" && !self.importing_dump(&query.table),
                    Query,
                    "cannot insert a non-default value into identity column '{}'",
                    col.name
                );
            } else {
                generated.push(col);
            }
        }
        let n = if query.value_exprs.is_empty() {
            query.values.len()
        } else {
            query.value_exprs.len()
        };
        if generated.is_empty() || n == 0 {
            return Ok(Vec::new());
        }
        self.check_write(WriteKind::Dml)?;
        self.check_insert_column_policy(query)?;
        self.allocate_identity_ranges(&query.table, &generated, n)
    }
    pub(super) fn has_multiple_insert_rows(query: &InsertQuery) -> bool {
        let n = if query.value_exprs.is_empty() {
            query.values.len()
        } else {
            query.value_exprs.len()
        };
        n > 1
    }
    pub(super) fn is_vector_batch(query: &InsertQuery) -> bool {
        matches!(query.entity_type, InsertEntityType::Vector)
            && Self::has_multiple_insert_rows(query)
    }
    pub(super) fn is_document_batch(&self, query: &InsertQuery) -> bool {
        Self::has_multiple_insert_rows(query)
            && (matches!(query.entity_type, InsertEntityType::Document)
                || (matches!(query.entity_type, InsertEntityType::Row)
                    && query.columns.is_empty()
                    && self
                        .db()
                        .collection_contract_arc(&query.table)
                        .is_some_and(|c| c.declared_model == CollectionModel::Document)))
    }
    fn execute_insert_batch_transaction(
        &self,
        raw: &str,
        query: &InsertQuery,
        batch_upsert: bool,
    ) -> RedDBResult<RuntimeQueryResult> {
        let conn = current_connection_id();
        let auto = self.current_xid().is_none();
        let sp = format!(
            "reddb_upsert_{}",
            crate::crypto::uuid::Uuid::new_v4()
                .to_string()
                .replace('-', "")
        );
        let begin_sql = if auto {
            "BEGIN".to_string()
        } else {
            format!("SAVEPOINT {sp}")
        };
        self.execute_query_inner(&begin_sql)?;
        let res = row_reservation::undone_on_error(|| {
            let id = self.allocate_sql_identity_ranges(query)?;
            self.with_graph_insert_for_dml(query, || {
                self.execute_insert_inner(raw, query, batch_upsert, &id)
            })
        });
        match res {
            Ok(r) => {
                let end_sql = if auto {
                    "COMMIT".to_string()
                } else {
                    format!("RELEASE SAVEPOINT {sp}")
                };
                self.execute_query_inner(&end_sql)?;
                Ok(r)
            }
            Err(e) => {
                if auto {
                    self.rollback_connection(conn)?;
                } else {
                    self.execute_query_inner(&format!("ROLLBACK TO SAVEPOINT {sp}"))?;
                    self.execute_query_inner(&format!("RELEASE SAVEPOINT {sp}"))?;
                }
                Err(e)
            }
        }
    }
    fn insert_row_with_key_lock(
        &self,
        raw: &str,
        query: &InsertQuery,
    ) -> Result<RedDBResult<RuntimeQueryResult>, TableLockReason> {
        bail_if!(self.current_xid().is_some(), TableLockReason::Transaction);
        let t = &query.table;
        let is_stream = self
            .db()
            .collection_contract_arc(t)
            .is_some_and(|c| c.declared_model == CollectionModel::Stream);
        bail_if!(
            execution_context::VisitorInsert::active() || is_stream,
            TableLockReason::Other
        );
        let plan = self.bound_row_insert_plan(query)?;
        if let Err(e) = CollectionContractGate::check(self, t, MutationKind::Insert)
            .and_then(|()| self.check_insert_column_policy(query))
        {
            return Ok(Err(e));
        }
        let mut rows = effective_insert_rows(query).map_err(|_| TableLockReason::Other)?;
        let row = rows
            .pop()
            .filter(|r| {
                rows.is_empty()
                    && r.len() == query.columns.len()
                    && !r
                        .iter()
                        .any(crate::storage::unified::store::secret_guard::has_plaintext_marker)
            })
            .ok_or(TableLockReason::Other)?;
        let (_sql, _lock, ret) = (
            execution_context::SqlInsertScope::enter(t),
            InsertTableLock::because(plan.table_lock),
            query.returning.as_deref(),
        );
        let given = vec![ret.map_or_else(Vec::new, |_| zip_cols(&query.columns, &row))];
        Ok(self
            .create_single_row_columnar_fast(&plan, row, ret.is_some())
            .map(|(n, out)| {
                if n > 0 {
                    self.note_table_write(t);
                }
                let mut res = dml_ok(raw, n as u64, "insert");
                if let (Some(items), Some(out)) = (ret, out) {
                    let outs = [out];
                    let rows = row_insert_returning_snapshots(&outs, given);
                    res.result = build_returning_result(items, &rows, Some(&outs));
                }
                res
            }))
    }
    fn handle_row_on_conflict(
        &self,
        ctx: &mut InsertCtx<'_>,
        clause: &reddb_rql::ast::OnConflictClause,
        fields: &mut Vec<(String, Value)>,
        accepted: &[Vec<(String, Value)>],
        updated_ids: &mut HashSet<EntityId>,
    ) -> RedDBResult<RowConflictOutcome> {
        let t = &ctx.query.table;
        if ctx.select_returning.is_some() {
            self.authorize_insert_conflict_row(ctx.query, fields)?;
        }
        let target_pred = self.compile_conflict_target_predicate(t, clause);
        let cid = WriteEnforcer::new(self, &self.db(), t)
            .row_uniqueness_conflict_id_with_predicate(
                fields,
                clause.target.as_deref(),
                target_pred.as_ref(),
            )?;
        if let (Some(cid), Some(ret)) = (cid, ctx.select_returning) {
            return Ok(RowConflictOutcome::Return(Box::new(
                self.return_insert_conflict(ctx.raw, ctx.query, cid, ret)?,
            )));
        }
        if let Some(hit) = cid
            .and_then(|id| ctx.store.get(t, id))
            .filter(|e| !self.snapshot_manager().is_aborted(e.xmin))
        {
            self.check_conflict_key_owner(t, hit.xmin)?;
            let lid = hit.logical_id();
            #[cfg(all(feature = "server", not(target_family = "wasm")))]
            if matches!(clause.action, OnConflictAction::DoNothing) {
                crate::cluster::live_coordinator::record_skipped_row(ctx.query, lid);
            }
            match &clause.action {
                OnConflictAction::DoNothing => return Ok(RowConflictOutcome::Skip),
                OnConflictAction::DoSelect => unreachable!("DO SELECT was handled above"),
                OnConflictAction::DoUpdate {
                    assignments,
                    predicate,
                } => {
                    bail_if!(
                        ctx.batch_upsert && updated_ids.contains(&lid),
                        RedDBError::query("ON CONFLICT DO UPDATE cannot affect a row twice")
                    );
                    let mut proposed = [std::mem::take(fields)];
                    virtual_columns::add_virtual_values(
                        self,
                        t,
                        &[ReturningItem::All],
                        &mut proposed,
                        Err,
                    )?;
                    let [proposed] = proposed;
                    let id_f = rid_eq_filter(lid);
                    let filter = match ctx.conflict_pred.or(predicate.as_ref()) {
                        Some(pred) => Filter::And(
                            Box::new(id_f),
                            Box::new(reddb_rql::sql_lowering::expr_to_filter(
                                &resolve_excluded_assignment(pred, &proposed)?,
                            )),
                        ),
                        None => id_f,
                    };
                    let update = build_conflict_update_query(
                        ctx.query,
                        UpdateTarget::Rows,
                        filter,
                        &proposed,
                        assignments,
                        true,
                    )?;
                    let upd = self.execute_update(ctx.raw, &update)?;
                    if ctx.batch_upsert && upd.affected_rows != 0 {
                        updated_ids.insert(lid);
                    }
                    ctx.inserted += upd.affected_rows;
                    ctx.conflicts.add(upd.result);
                    return Ok(RowConflictOutcome::Skip);
                }
            }
        }
        if (ctx.batch_upsert || matches!(&clause.action, OnConflictAction::DoNothing))
            && WriteEnforcer::new(self, &self.db(), t)
                .has_row_uniqueness_conflict_with_rows_with_predicate(
                    fields,
                    accepted,
                    clause.target.as_deref(),
                    target_pred.as_ref(),
                )?
        {
            bail_if!(
                ctx.batch_upsert,
                RedDBError::query("ON CONFLICT DO UPDATE cannot affect a row twice")
            );
            return Ok(RowConflictOutcome::Skip);
        }
        Ok(RowConflictOutcome::Insert)
    }
    fn execute_row_inserts<'a>(
        &self,
        ctx: &mut InsertCtx<'_>,
        contract: Option<&crate::physical::CollectionContract>,
        effective_rows: Vec<Vec<Value>>,
        outer_guard: &mut Option<RowConstraintGuard<'_>>,
        lock_topology: impl Fn() -> mutation::RowIndexTopologyGuard<'a>,
    ) -> RedDBResult<Option<RuntimeQueryResult>> {
        let (q, store, select_returning) = (ctx.query, ctx.store, ctx.select_returning);
        let (identity, branch_published) = (ctx.identity, ctx.branch_published);
        let t = &q.table;
        let model = contract.map(|c| c.declared_model);
        let chain_mode = blockchain_kind::try_is_chain_for_db(&self.inner.db.snapshot(), t)?;
        let signed_mode = signed_writes_kind::try_is_signed(store, t)?;
        let _chain_topology = chain_mode.then(lock_topology);
        let _chain_lock = chain_mode.then(|| self.inner.rmw_locks.lock_for(t, "__chain__"));
        let _chain_guard = _chain_lock.as_ref().map(|m| m.lock());
        bail_if!(
            chain_mode && self.is_chain_integrity_broken(t)?,
            InvalidOperation,
            "ChainIntegrityBroken: collection '{t}' is locked until POST /collections/{t}/clear-integrity-flag is called by an admin"
        );
        let mut chain_tip = chain_mode
            .then(|| self.load_chain_tip_full(store, t))
            .transpose()?
            .flatten();
        let can_columnar = effective_rows.len() > 1
            && model == Some(CollectionModel::TABLE)
            && !chain_mode
            && !signed_mode
            && q.on_conflict.is_none()
            && (q.returning.is_none()
                || contract
                    .is_some_and(|c| !virtual_columns::contract_has_virtual_generated_columns(c)))
            && q.auto_embed.is_none()
            && q.ttl_ms.is_none()
            && q.expires_at_ms.is_none()
            && q.with_metadata.is_empty()
            && identity.is_empty()
            && !ctx.secrets.iter().any(|&s| s)
            && !execution_context::VisitorInsert::active()
            && !q.columns.is_empty()
            && q.columns
                .iter()
                .all(|c| resolve_sql_ttl_metadata_key(c).is_none());
        if can_columnar {
            for row in &effective_rows {
                check_insert_row_width(q, row)?;
            }
            let given = q.returning.as_ref().map(|_| {
                effective_rows
                    .iter()
                    .map(|r| zip_cols(&q.columns, r))
                    .collect()
            });
            let mut outputs = Vec::new();
            let ids = self.create_rows_batch_columnar_ids(
                t.clone(),
                Arc::new(q.columns.clone()),
                effective_rows,
                q.suppress_events,
                given.is_some().then_some(&mut outputs),
            )?;
            ctx.inserted += ids.len() as u64;
            if let (Some(items), Some(given)) = (q.returning.as_deref(), given) {
                let rows = row_insert_returning_snapshots(&outputs, given);
                ctx.returning = Some(build_returning_result(items, &rows, Some(&outputs)));
            }
            return Ok(None);
        }
        let mut ret_snaps = q
            .returning
            .as_ref()
            .map(|_| Vec::with_capacity(effective_rows.len()));
        let mut rows = Vec::with_capacity(effective_rows.len());
        let (mut accepted, mut updated_ids) = (Vec::new(), HashSet::new());
        let visitor = execution_context::VisitorInsert::active();
        for (pos, row_values) in effective_rows.iter().enumerate() {
            let (mut fields, metadata) =
                self.split_and_merge_insert_row(q, ctx.secrets, row_values)?;
            for r in identity {
                fields.push((r.column.clone(), Value::Integer(r.first + pos as i64)));
            }
            if visitor || q.on_conflict.is_some() {
                fields = WriteEnforcer::new(self, &self.db(), t).normalize_insert_fields(fields)?;
            }
            if visitor {
                self.check_collection_privilege(PolicyAction::Insert, t)?;
                self.mutation_engine().check_insert_row_policy(t, &fields)?;
            }
            if let Some(clause) = &q.on_conflict {
                match self.handle_row_on_conflict(
                    ctx,
                    clause,
                    &mut fields,
                    &accepted,
                    &mut updated_ids,
                )? {
                    RowConflictOutcome::Insert => {}
                    RowConflictOutcome::Skip => continue,
                    RowConflictOutcome::Return(result) => return Ok(Some(*result)),
                }
            }
            if chain_mode {
                apply_chain_mode_insert(&mut fields, &mut chain_tip)?;
            }
            if signed_mode {
                fields = apply_signed_mode_insert(store, t, fields)?;
            }
            bail_if!(
                has_internal_ttl_metadata(&metadata)
                    && self.dml_contract(t).is_some_and(|c| c.is_ledger()),
                InvalidOperation,
                "ledger collection '{t}' does not allow per-row TTL metadata because deleting a block breaks the hash chain"
            );
            if let Some(snaps) = ret_snaps.as_mut() {
                snaps.push(fields.clone());
            }
            if q.on_conflict.is_some() {
                accepted.push(fields.clone());
            }
            rows.push(CreateRowInput {
                collection: t.clone(),
                fields,
                metadata,
                ..Default::default()
            });
        }
        if select_returning.is_some() {
            let db = self.db();
            let enforcer = WriteEnforcer::new(self, &db, t);
            for row in &rows {
                enforcer.enforce_row_uniqueness(&row.fields, None)?;
            }
        }
        let (stream_guards, stream_coords) = if model == Some(CollectionModel::Stream) {
            self.prepare_stream_sql_insert_rows(t, &mut rows)?
        } else {
            (Vec::new(), Vec::new())
        };
        let returning = select_returning.or(q.returning.as_deref());
        let batch = CreateRowsBatchInput {
            collection: t.clone(),
            rows,
            suppress_events: q.suppress_events,
        };
        #[cfg(all(feature = "server", not(target_family = "wasm")))]
        let capture_ids =
            q.on_conflict.is_some() && crate::cluster::live_coordinator::capture_insert_ids(q);
        #[cfg(any(not(feature = "server"), target_family = "wasm"))]
        let capture_ids = false;
        let needs_out = returning.is_some() || q.auto_embed.is_some() || capture_ids;
        let mut stream_ids = Vec::new();
        let prevalidated = select_returning.is_some()
            || q.on_conflict.as_ref().is_some_and(|c| c.target.is_none());
        let single_def = !chain_mode
            && !signed_mode
            && q.on_conflict.is_none()
            && !branch_published
            && batch.rows.len() == 1;
        let outputs = if prevalidated || needs_out {
            let out = if prevalidated {
                self.create_rows_batch_prevalidated_with_outputs(batch)?
            } else {
                self.create_rows_batch(batch)?
            };
            ctx.inserted += out.len() as u64;
            Some(out)
        } else if model == Some(CollectionModel::Stream) {
            stream_ids = self.create_rows_batch_ids(batch)?;
            ctx.inserted += stream_ids.len() as u64;
            None
        } else if single_def {
            let (cnt, pending_wal) = self.create_rows_batch_count_deferred(batch)?;
            ctx.inserted += cnt as u64;
            drop(outer_guard.take());
            if let Some(pending) = pending_wal {
                self.complete_pending_single_row_commit(pending)?;
            }
            None
        } else {
            ctx.inserted += self.create_rows_batch_count(batch)? as u64;
            None
        };
        if let Some(ref out) = outputs {
            let ids = || out.iter().map(|o| o.id);
            if !stream_coords.is_empty() && stream_ids.is_empty() {
                stream_ids = ids().collect();
            }
            #[cfg(all(feature = "server", not(target_family = "wasm")))]
            if capture_ids {
                crate::cluster::live_coordinator::record_insert_ids(ids());
            }
            if q.auto_embed.is_some() {
                ctx.embed_ids.extend(ids());
            }
        }
        if !stream_coords.is_empty() {
            self.register_stream_sql_insert_ids(t, &stream_coords, &stream_ids);
        }
        if !stream_guards.is_empty() {
            self.commit_stream_sql_insert_guards(t, stream_guards, ctx.inserted);
        }
        if chain_mode {
            if let Some(new_tip) = chain_tip {
                self.inner.chain_tip_cache.lock().insert(t.clone(), new_tip);
            }
        }
        self.route_hypertable_rows(t, &q.columns, &effective_rows);
        if let (Some(items), Some(snaps), Some(out)) =
            (returning, ret_snaps.take(), outputs.as_ref())
        {
            let mut snaps = row_insert_returning_snapshots(out, snaps);
            virtual_columns::add_virtual_values(
                self,
                t,
                items,
                &mut snaps,
                virtual_columns::null_if_failed,
            )?;
            let mut res = build_returning_result(items, &snaps, Some(out));
            std::mem::take(&mut ctx.conflicts).put_before(&mut res);
            ctx.returning = Some(res);
        }
        Ok(None)
    }
    fn execute_non_row_inserts(
        &self,
        ctx: &mut InsertCtx<'_>,
        effective_rows: &[Vec<Value>],
    ) -> RedDBResult<()> {
        let q = ctx.query;
        let t = &q.table;
        let mut outputs = Vec::with_capacity(effective_rows.len());
        let mut ret_snaps = Vec::with_capacity(if q.returning.is_some() {
            effective_rows.len()
        } else {
            0
        });
        match q.entity_type {
            InsertEntityType::Node | InsertEntityType::Edge => {
                self.execute_graph_insert(ctx, effective_rows, &mut outputs, &mut ret_snaps)?;
            }
            InsertEntityType::Vector => {
                self.execute_vector_insert(ctx, effective_rows, &mut outputs, &mut ret_snaps)?;
            }
            InsertEntityType::Kv => {
                let mut kvs = Vec::with_capacity(effective_rows.len());
                for row in effective_rows {
                    let s = q.returning.is_some().then_some(&mut ret_snaps);
                    kvs.push(self.prepare_kv_insert_input(ctx, row, s)?);
                }
                if kvs.len() > 1 {
                    let need = q.returning.is_some() || q.auto_embed.is_some();
                    let out = kv_write::create_batch(self, t, kvs, need)?;
                    ctx.inserted += out.len() as u64;
                    outputs.extend(out);
                } else if let Some(inp) = kvs.pop() {
                    outputs.push(self.create_kv(inp)?);
                    ctx.inserted += 1;
                }
            }
            InsertEntityType::Document => {
                for row in effective_rows {
                    let (doc_vals, metadata) =
                        self.split_and_merge_insert_row(q, ctx.secrets, row)?;
                    let (cols, vals) = pairwise_columns_values(&doc_vals);
                    let body = find_document_body_json(&cols, &vals)?;
                    if q.on_conflict.is_some() {
                        let cf = document_on_conflict_fields(&doc_vals, &body)?;
                        if self.resolve_non_row_on_conflict(
                            ctx,
                            &cf,
                            UpdateTarget::Documents,
                            None,
                        )? {
                            continue;
                        }
                    }
                    let inp = CreateDocumentInput {
                        collection: t.clone(),
                        body,
                        metadata,
                        ..Default::default()
                    };
                    let out = self.create_document_inner(inp, true, q.suppress_events)?;
                    if q.returning.is_some() {
                        let fields = out
                            .entity
                            .as_ref()
                            .map(|e| {
                                entity_row_fields_snapshot(&StoredRows::of(&self.db(), t).read(e))
                            })
                            .filter(|f| !f.is_empty())
                            .unwrap_or(doc_vals);
                        ret_snaps.push(fields);
                    }
                    outputs.push(out);
                    ctx.inserted += 1;
                }
            }
            InsertEntityType::Row => {
                let mut batch = (effective_rows.len() > 1)
                    .then(impl_timeseries::TimeseriesInsertBatch::default);
                for row in effective_rows {
                    check_insert_row_width(q, row)?;
                    bail_if!(
                        q.returning.is_some(),
                        RedDBError::query(
                            "RETURNING is not yet supported for this INSERT path (TimeSeries)"
                        )
                    );
                    let (fields, metadata) =
                        self.split_and_merge_insert_row(q, ctx.secrets, row)?;
                    self.insert_timeseries_point_in_batch(t, fields, metadata, batch.as_mut())?;
                    #[cfg(test)]
                    tests::after_batch_insert(ctx.inserted + 1);
                    ctx.inserted += 1;
                }
            }
        }
        if q.auto_embed.is_some() {
            ctx.embed_ids.extend(outputs.iter().map(|o| o.id));
        }
        if let Some(items) = q.returning.as_ref() {
            let mut res = build_returning_result(items, &ret_snaps, Some(&outputs));
            std::mem::take(&mut ctx.conflicts).put_before(&mut res);
            ctx.returning = Some(res);
        }
        Ok(())
    }
    fn execute_insert_inner(
        &self,
        raw_query: &str,
        query: &InsertQuery,
        batch_upsert: bool,
        identity: &[SqlIdentityRange],
    ) -> RedDBResult<RuntimeQueryResult> {
        self.check_write(WriteKind::Dml)?;
        let _row_policies = self.prepare_insert_policies(query)?;
        let table_lock = if identity.is_empty() {
            match self.insert_row_with_key_lock(raw_query, query) {
                Ok(result) => return result,
                Err(reason) => reason,
            }
        } else {
            TableLockReason::Identity
        };
        let _table_lock = InsertTableLock::because(table_lock);
        let t0 = &query.table;
        let _indexed_mutation = query
            .on_conflict
            .is_some()
            .then(|| self.index_store_ref().begin_indexed_mutation(t0));
        let versioned = self.vcs_is_versioned(t0)?;
        let keyed = query.entity_type == InsertEntityType::Kv;
        let branch_locks = (!keyed && (versioned || self.needs_constraint_publication(t0)))
            .then(|| self.locks_to_change(t0));
        let _branch_publication = branch_locks.as_ref().map(|locks| locks.lock());
        let constraint_lock = (!keyed || query.on_conflict.is_some())
            .then(|| row_constraint_lock(self, t0))
            .flatten();
        let keeps_table = !matches!(query.entity_type, InsertEntityType::Row)
            || query.on_conflict.is_some()
            || query.auto_embed.is_some()
            || _branch_publication.is_some()
            || blockchain_kind::try_is_chain_for_db(&self.inner.db.snapshot(), t0)?;
        let mut outer_guard = constraint_lock
            .as_ref()
            .filter(|_| keeps_table)
            .map(|l| l.lock());
        CollectionContractGate::check(self, t0, MutationKind::Insert)?;
        bail_if!(
            (query.ttl_ms.is_some() || query.expires_at_ms.is_some())
                && self.dml_contract(t0).is_some_and(|c| c.is_ledger()),
            InvalidOperation,
            "ledger collection '{t0}' does not allow per-row TTL or EXPIRES AT because deleting a block breaks the hash chain"
        );
        let inferred = self.infer_unmarked_document_insert(query)?;
        let query = inferred.as_ref().unwrap_or(query);
        let augmented = self.maybe_inject_tenant_column(query)?;
        let query = augmented.as_ref().unwrap_or(query);
        let t = &query.table;
        bail_if!(
            query.on_conflict.is_some()
                && !matches!(
                    query.entity_type,
                    InsertEntityType::Row
                        | InsertEntityType::Document
                        | InsertEntityType::Node
                        | InsertEntityType::Edge
                ),
            RedDBError::invalid_op(
                "ON CONFLICT is supported for table rows, documents, graph nodes, and graph edges"
            )
        );
        let select_conflict = query
            .on_conflict
            .as_ref()
            .filter(|c| matches!(c.action, OnConflictAction::DoSelect));
        let select_returning = select_conflict
            .map(|c| self.validate_insert_conflict_select(query, c))
            .transpose()?
            .map(|cols| {
                cols.into_iter()
                    .map(ReturningItem::Column)
                    .collect::<Vec<_>>()
            });
        bail_if!(
            query.entity_type != InsertEntityType::Row
                && matches!(
                    query.on_conflict.as_ref().map(|c| &c.action),
                    Some(OnConflictAction::DoUpdate {
                        predicate: Some(_),
                        ..
                    })
                ),
            RedDBError::invalid_op("ON CONFLICT DO UPDATE WHERE requires a table")
        );
        let conflict_pred = self.resolve_conflict_subqueries(query)?;
        self.check_insert_column_policy(query)?;
        let _sql_insert = execution_context::SqlInsertScope::enter(t);
        #[cfg(feature = "ai")]
        let resolved_embed = self.resolve_auto_embed(query)?;
        #[cfg(not(feature = "ai"))]
        if query.auto_embed.is_some() {
            return Err(RedDBError::query(
                "AUTO EMBED requires RedDB built with the `ai` feature",
            ));
        }
        let mut effective_rows = effective_insert_rows(query).map_err(RedDBError::query)?;
        bail_if!(
            select_conflict.is_some() && effective_rows.len() != 1,
            RedDBError::invalid_op("ON CONFLICT DO SELECT requires a single table row")
        );
        bail_if!(
            !batch_upsert
                && effective_rows.len() > 1
                && matches!(query.on_conflict.as_ref().map(|c| &c.action), Some(OnConflictAction::DoUpdate { .. })),
            RedDBError::invalid_op("multi-row ON CONFLICT DO UPDATE is not supported atomically; execute one proposed row per statement")
        );
        self.resolve_crypto_sentinels(effective_rows.iter_mut().flatten())?;
        let store = self.dml_store();
        let _ = store.get_or_create_collection(t);
        let contract = self.dml_contract(t);
        let model = contract.as_ref().map(|c| c.declared_model);
        let secrets: Vec<bool> = query
            .columns
            .iter()
            .map(|col| {
                contract.as_ref().is_some_and(|c| {
                    c.declared_columns
                        .iter()
                        .any(|d| d.name == *col && d.data_type.eq_ignore_ascii_case("secret"))
                })
            })
            .collect();
        bail_if!(
            query.on_conflict.is_some() && matches!(model, Some(CollectionModel::TIME_SERIES)),
            RedDBError::invalid_op("ON CONFLICT is not supported for time-series collections")
        );
        let topology = self.index_store_ref().collection_topology_lock(t);
        let lock_topology = || {
            mutation::RowIndexTopologyGuard::for_insert(&topology, || {
                (query.columns.iter().any(|c| c == "id") || self.declares_column(t, "id"))
                    && self.index_store_ref().needs_auto_id_index_for_schema(
                        t,
                        &["id".to_string()],
                        store.config().auto_index_id,
                    )
            })
        };
        let _conflict_topology = query.on_conflict.is_some().then(lock_topology);
        let conflict_rmw = query.on_conflict.as_ref().map(|_| {
            self.inner
                .rmw_locks
                .lock_for(t, "__collection_on_conflict_insert__")
        });
        let _conflict_rmw_guard = conflict_rmw.as_ref().map(|lock| lock.lock());
        let (_conflict_snap, _conflict_ret) =
            if select_conflict.is_some() && self.current_xid().is_none() {
                let manager = self.snapshot_manager();
                let (snapshot, retention) = manager.fresh_retained_snapshot();
                let branch = if versioned {
                    self.vcs_branch_read_view(&snapshot, None)?
                } else {
                    None
                };
                let ctx = SnapshotContext {
                    branch,
                    snapshot,
                    manager,
                    own_xids: self.own_transaction_xids(),
                    requires_index_fallback: true,
                    hidden_writers_only: false,
                    is_as_of: false,
                    serializable_reader: None,
                    hlc_read: None,
                };
                (Some(CurrentSnapshotGuard::install(ctx)), Some(retention))
            } else {
                (None, None)
            };
        let mut ctx = InsertCtx {
            raw: raw_query,
            query,
            store: &store,
            secrets: &secrets,
            identity,
            batch_upsert,
            branch_published: _branch_publication.is_some(),
            select_returning: select_returning.as_deref(),
            conflict_pred: conflict_pred.as_ref(),
            inserted: 0,
            conflicts: ChangedConflicts::default(),
            embed_ids: Vec::new(),
            returning: None,
        };
        if matches!(query.entity_type, InsertEntityType::Row)
            && !matches!(model, Some(CollectionModel::TIME_SERIES))
        {
            if let Some(hit) = self.execute_row_inserts(
                &mut ctx,
                contract.as_deref(),
                effective_rows,
                &mut outer_guard,
                lock_topology,
            )? {
                return Ok(hit);
            }
        } else {
            self.execute_non_row_inserts(&mut ctx, &effective_rows)?;
        }
        #[cfg(feature = "ai")]
        if let Some((provider, model, conn, fields)) = resolved_embed.as_ref() {
            self.run_auto_embed(t, &ctx.embed_ids, provider, model, conn.as_ref(), fields)?;
        }
        if ctx.inserted > 0 {
            if matches!(query.entity_type, InsertEntityType::Row) {
                self.record_custom_table_fields(t, &query.columns);
                if let Some(OnConflictAction::DoUpdate { assignments, .. }) =
                    query.on_conflict.as_ref().map(|c| &c.action)
                {
                    let cols: Vec<_> = assignments.iter().map(|(c, _)| c.clone()).collect();
                    self.record_custom_table_fields(t, &cols);
                }
            }
            self.note_table_write(t);
        }
        let mut result = dml_ok(raw_query, ctx.inserted, "insert");
        if let Some(returning) = ctx.returning {
            result.result = returning;
        }
        Ok(result)
    }
    pub(crate) fn record_custom_table_fields(&self, table: &str, columns: &[String]) {
        if columns.is_empty() || table.starts_with("red.") {
            return;
        }
        let db = self.inner.db.snapshot();
        let Some(contract) = db.collection_contract_arc(table) else {
            return;
        };
        if !contract.declared_model.is_table()
            || contract.schema_mode != crate::catalog::SchemaMode::SemiStructured
            || contract.declared_columns.is_empty()
        {
            return;
        }
        let declared = |n: &str| contract.declared_columns.iter().any(|d| d.name == n);
        let custom: Vec<String> = columns
            .iter()
            .filter(|c| {
                !c.starts_with('_') && resolve_sql_ttl_metadata_key(c).is_none() && !declared(c)
            })
            .cloned()
            .collect();
        if custom.is_empty() {
            return;
        }
        let store = db.store();
        let Some(mgr) = store.get_collection(table) else {
            return;
        };
        mgr.register_observed_row_fields(custom.iter().cloned());
        if !mgr.mark_custom_fields_persisted(&custom) {
            return;
        }
        let key = format!("table_custom_fields.{table}");
        let mut merged: std::collections::BTreeSet<String> =
            mgr.persisted_custom_fields_snapshot().into_iter().collect();
        if let Ok(Some(Value::Array(existing))) = store.try_get_storage_metadata(&key) {
            merged.extend(existing.into_iter().filter_map(|v| match v {
                Value::Text(n) => Some(n.to_string()),
                _ => None,
            }));
        }
        merged.retain(|n| !declared(n));
        let _ = store.try_set_storage_metadata_value(
            &key,
            Value::Array(merged.into_iter().map(Value::text).collect()),
        );
    }
    pub(crate) fn validate_insert_conflict_select(
        &self,
        query: &InsertQuery,
        clause: &reddb_rql::ast::OnConflictClause,
    ) -> RedDBResult<Vec<String>> {
        let t = &query.table;
        self.check_collection_privilege(PolicyAction::Insert, t)?;
        self.check_collection_privilege(PolicyAction::Select, t)?;
        let db = self.db();
        let table = db
            .collection_contract_arc(t)
            .filter(|c| {
                query.entity_type == InsertEntityType::Row
                    && c.declared_model == CollectionModel::TABLE
            })
            .ok_or_else(|| {
                RedDBError::invalid_op("ON CONFLICT DO SELECT requires a relational table")
            })?;
        let target = clause
            .target
            .as_deref()
            .filter(|c| !c.is_empty())
            .ok_or_else(|| RedDBError::query("ON CONFLICT DO SELECT requires a column target"))?;
        let returning = query
            .returning
            .as_deref()
            .filter(|i| !i.is_empty())
            .ok_or_else(|| RedDBError::query("ON CONFLICT DO SELECT requires RETURNING"))?;
        let target_pred = self.compile_conflict_target_predicate(t, clause);
        bail_if!(
            !WriteEnforcer::new(self, &db, t)
                .has_row_uniqueness_target_with_predicate(target, target_pred.as_ref()),
            Query,
            "no unique or primary-key constraint on collection '{t}' matches ON CONFLICT ({})",
            target.join(", ")
        );
        let mut columns = Vec::new();
        if returning.iter().any(|i| matches!(i, ReturningItem::All)) {
            columns.extend(
                [
                    "rid",
                    "collection",
                    "kind",
                    "tenant",
                    "created_at",
                    "updated_at",
                ]
                .map(str::to_string),
            );
            columns.extend(table.declared_columns.iter().map(|c| c.name.clone()));
        } else {
            columns.extend(returning.iter().filter_map(|i| match i {
                ReturningItem::Column(n) => Some(n.clone()),
                ReturningItem::All => None,
            }));
        }
        let mut seen = HashSet::new();
        columns.retain(|c| seen.insert(c.clone()));
        let mut read_cols = target.to_vec();
        for c in &columns {
            authz::policy_columns::push_returning_policy_column(&mut read_cols, c);
        }
        self.check_insert_conflict_select_columns(t, read_cols)?;
        Ok(columns)
    }
    fn authorize_insert_conflict_row(
        &self,
        query: &InsertQuery,
        fields: &mut Vec<(String, Value)>,
    ) -> RedDBResult<()> {
        let t = &query.table;
        mutation::enforce_tenant_fields(self, t, fields)?;
        let engine = self.mutation_engine();
        engine.check_insert_row_policy(t, fields)?;
        bail_if!(
            !engine.proposed_row_passes_policy(t, fields, PolicyAction::Select)?,
            Query,
            "permission denied by row-level security on collection '{t}'"
        );
        Ok(())
    }
    fn return_insert_conflict(
        &self,
        raw: &str,
        query: &InsertQuery,
        cid: EntityId,
        returning: &[ReturningItem],
    ) -> RedDBResult<RuntimeQueryResult> {
        let t = &query.table;
        let ser_err = || {
            err!(
                Query,
                "serialization conflict: ON CONFLICT row in '{t}' is not visible to this transaction; retry the transaction"
            )
        };
        let store = self.db().store();
        let mgr = store.get_collection(t).ok_or_else(ser_err)?;
        let ws = mgr
            .has_backing()
            .then(|| self.reserve_index_scan(&mgr))
            .transpose()?;
        let entity = mgr
            .try_get(cid, ws.as_ref().map_or(usize::MAX, |(_, l)| *l))?
            .ok_or_else(ser_err)?;
        let (snap, _ret) = self.native_read_snapshot()?;
        let _guard = CurrentSnapshotGuard::install(snap);
        bail_if!(
            table_row_mvcc_resolver::TableRowMvccReadResolver::current_statement()
                .resolve_candidate(&entity)
                .is_none(),
            ser_err()
        );
        let now_ms = u64::try_from(crate::auth::now_ms()).unwrap_or(u64::MAX);
        bail_if!(
            self.db().try_entity_expired_at(t, &entity, now_ms)?,
            ser_err()
        );
        let rid = entity.logical_id();
        bail_if!(
            !rls_injection::entity_passes_rls_action(self, t, PolicyAction::Select, &entity)?
                || (self.ensure_integrity_tombstones_loaded()?
                    && self
                        .inner
                        .integrity_tombstones
                        .lock()
                        .iter()
                        .any(|r| r.covers_rid(rid.raw()))),
            Query,
            "permission denied to read conflicting row in collection '{t}'"
        );
        let mut rows = [entity_row_fields_snapshot(&entity)];
        virtual_columns::add_virtual_values(self, t, returning, &mut rows, Err)?;
        let outputs = [CreateEntityOutput {
            id: rid,
            entity: Some(entity),
        }];
        let mut result = dml_ok(raw, 1, "insert");
        result.result = build_returning_result(returning, &rows, Some(&outputs));
        masking::mask_records_for_table(t, &mut result.result.records);
        Ok(result)
    }
    pub(super) fn refuse_generated_columns<'a>(
        &self,
        table: &str,
        mut columns: impl Iterator<Item = &'a String>,
    ) -> RedDBResult<()> {
        if self.importing_dump(table) || copy_from::storing_a_file() {
            return Ok(());
        }
        let Some(contract) = self.db().collection_contract_arc(table) else {
            return Ok(());
        };
        let gen_cols: Vec<&String> = contract
            .declared_columns
            .iter()
            .filter(|c| c.generated.is_some())
            .map(|c| &c.name)
            .collect();
        if let Some(col) = (!gen_cols.is_empty())
            .then(|| columns.find(|c| gen_cols.contains(c)))
            .flatten()
        {
            bail!(Query, "generated column '{col}' cannot be assigned");
        }
        Ok(())
    }
    pub(super) fn check_insert_column_policy(&self, query: &InsertQuery) -> RedDBResult<()> {
        let Some((user, out)) =
            self.write_column_outcome("insert", &query.table, || query.columns.clone())
        else {
            return Ok(());
        };
        bail_if!(
            !matches!(
                out.table_decision,
                Decision::Allow { .. } | Decision::AdminBypass
            ),
            Query,
            "principal=`{user}` action=`insert` resource=`{}:{}` denied by IAM policy",
            out.table_resource.kind,
            out.table_resource.name
        );
        if let Some(denied) = out.first_denied_column() {
            bail!(
                Query,
                "principal=`{user}` action=`insert` resource=`{}:{}` denied by IAM policy",
                denied.resource.kind,
                denied.resource.name
            );
        }
        self.check_fields_inserted(
            &query.table,
            query
                .values
                .iter()
                .flat_map(|row| query.columns.iter().map(String::as_str).zip(row)),
        )
    }
    pub(crate) fn insert_timeseries_point(
        &self,
        collection: &str,
        fields: Vec<(String, Value)>,
        metadata: Vec<(String, MetadataValue)>,
    ) -> RedDBResult<EntityId> {
        self.insert_timeseries_point_in_batch(collection, fields, metadata, None)
    }
    fn insert_timeseries_point_in_batch(
        &self,
        c: &str,
        fields: Vec<(String, Value)>,
        metadata: Vec<(String, MetadataValue)>,
        batch: Option<&mut impl_timeseries::TimeseriesInsertBatch>,
    ) -> RedDBResult<EntityId> {
        if self.vcs_is_versioned(c)? {
            let store = self.db().store();
            let _pub = store.vault_publication_lock.lock();
            self.with_versioned_graph_insert(|| {
                self.insert_timeseries_point_inner(c, fields, metadata, batch)
            })
        } else {
            self.insert_timeseries_point_inner(c, fields, metadata, batch)
        }
    }
    fn insert_timeseries_point_inner(
        &self,
        c: &str,
        mut fields: Vec<(String, Value)>,
        mut metadata: Vec<(String, MetadataValue)>,
        batch: Option<&mut impl_timeseries::TimeseriesInsertBatch>,
    ) -> RedDBResult<EntityId> {
        self.check_collection_privilege(PolicyAction::Insert, c)?;
        mutation::enforce_tenant_fields(self, c, &mut fields)?;
        apply_collection_default_ttl_metadata(self, c, &mut metadata);
        let (cols, vals) = pairwise_columns_values(&fields);
        validate_timeseries_insert_columns(&cols)?;
        let ev = find_column_value_opt_string(&cols, &vals, "event_name");
        let pl = find_column_value_opt_string(&cols, &vals, "payload");
        if let Some(name) = ev.as_deref() {
            let store = self.dml_store();
            if analytics_schema_registry::latest(store.as_ref(), name).is_some() {
                analytics_schema_registry::validate(
                    store.as_ref(),
                    name,
                    pl.as_deref().unwrap_or("{}"),
                )
                .map_err(analytics_schema_registry::validation_error_to_reddb)?;
            }
        }
        let metric = find_column_value_opt_string(&cols, &vals, "metric")
            .or_else(|| ev.clone())
            .ok_or_else(|| {
                RedDBError::query("timeseries INSERT requires either `metric` or `event_name`")
            })?;
        let value = find_timeseries_value(&cols, &vals, &metric)?.unwrap_or(1.0);
        let ts = find_timeseries_timestamp_ns(&cols, &vals)?.unwrap_or_else(current_unix_ns);
        let prepared = match batch {
            Some(b) if ev.is_none() && pl.is_none() => b.prepare(fields)?,
            _ => None,
        };
        let mut row_tags;
        let (tags, key) = if let Some(p) = prepared {
            (&p.tags, Some(&mut p.key))
        } else {
            row_tags = find_timeseries_tags(&cols, &vals)?;
            if let Some(name) = ev {
                row_tags.entry("event_name".into()).or_insert(name);
            }
            if let Some(payload) = pl {
                row_tags.entry("payload".into()).or_insert(payload);
            }
            (&row_tags, None)
        };
        let fields = extract_remaining_properties(
            &cols,
            &vals,
            &[
                "metric",
                "value",
                "tags",
                "timestamp",
                "timestamp_ns",
                "time",
                "event_name",
                "payload",
            ],
        );
        let mut idx_fields = fields.clone();
        let growth = memory_admission::estimate_timeseries_point_growth(&metric, tags, &fields);
        self.check_memory_line(c, growth)?;
        let _seg = self.admit_non_evictable_growth(
            MemoryPool::SegmentArena,
            &format!("insert into {c}"),
            growth,
        )?;
        let idx_cols: Vec<_> = self
            .inner
            .index_store
            .list_indices(c)
            .into_iter()
            .flat_map(|i| i.columns)
            .collect();
        for col in &idx_cols {
            let own = match col.as_str() {
                "metric" => Value::text(metric.as_str()),
                "timestamp_ns" | "timestamp" | "time" => Value::UnsignedInteger(ts),
                "value" => Value::Float(value),
                _ => continue,
            };
            if !idx_fields.iter().any(|(n, _)| n == col) {
                idx_fields.push((col.clone(), own));
            }
        }
        let _idx_res = (!idx_cols.is_empty())
            .then(|| {
                let g = memory_admission::estimate_index_growth(
                    std::slice::from_ref(&idx_fields),
                    &idx_cols,
                );
                self.admit_non_evictable_growth(
                    MemoryPool::IndexMemory,
                    &format!("index insert into {c}"),
                    g,
                )
            })
            .transpose()?;
        let series_id = impl_timeseries::intern_timeseries_insert(
            self.dml_store().as_ref(),
            c,
            &metric,
            tags,
            key,
        )?;
        let kind = EntityKind::TimeSeriesPoint(Box::new(crate::storage::TimeSeriesPointKind {
            series: c.to_string(),
            metric: metric.clone(),
        }));
        let data = EntityData::TimeSeries(Box::new(crate::storage::TimeSeriesData {
            metric,
            series_id: Some(series_id),
            timestamp_ns: ts,
            value,
            tags: HashMap::new(),
            fields: fields.into_iter().collect(),
        }));
        let mut entity = UnifiedEntity::new(EntityId::new(0), kind, data);
        bail_if!(
            !rls_injection::entity_passes_rls_action(self, c, PolicyAction::Insert, &entity)?,
            Query,
            "insert into collection '{c}' denied by row-level security"
        );
        let xid = self
            .write_xid(c)
            .or_else(|| self.graph_insert_xid())
            .unwrap_or_else(|| {
                let mgr = self.snapshot_manager();
                let xid = mgr.begin();
                mgr.commit(xid);
                xid
            });
        entity.set_xmin(xid);
        self.stamp_vcs_creation(c, &mut entity)?;
        let db = self.inner.db.snapshot();
        chunk_list::list_chunks_of_new_rows(&db, c, [&entity]);
        let store = db.store();
        let meta =
            (!metadata.is_empty()).then(|| Metadata::with_fields(metadata.into_iter().collect()));
        let (id, records) = self.add_row(c, "timeseries", meta.is_some(), || {
            store
                .insert_auto_with_metadata(c, entity, meta)
                .map_err(RedDBError::internal)
        })?;
        self.inner
            .index_store
            .index_entity_insert(c, id, &idx_fields)
            .map_err(RedDBError::Internal)?;
        let _ = self.inner.db.snapshot().hypertables().route(c, ts);
        self.announce_new_row(c, "timeseries", id, records)?;
        Ok(id)
    }
    fn prepare_insert_policies(
        &self,
        query: &InsertQuery,
    ) -> RedDBResult<Option<rls_injection::RowPolicyScope>> {
        let scope = self.row_policy_scope();
        self.prepare_entity_policies(&query.table, &[PolicyAction::Insert])?;
        match query.on_conflict.as_ref().map(|c| &c.action) {
            Some(OnConflictAction::DoSelect) => {
                self.prepare_entity_policies(&query.table, &[PolicyAction::Select])?;
            }
            Some(OnConflictAction::DoUpdate { .. }) => {
                self.prepare_row_policies(&query.table, &[PolicyAction::Update])?;
            }
            Some(OnConflictAction::DoNothing) | None => {}
        }
        Ok(scope)
    }
    fn resolve_conflict_subqueries(&self, query: &InsertQuery) -> RedDBResult<Option<Expr>> {
        let Some(OnConflictAction::DoUpdate {
            predicate: Some(pred),
            ..
        }) = query.on_conflict.as_ref().map(|c| &c.action)
        else {
            return Ok(None);
        };
        if !where_subquery::contains_subquery(pred) {
            return Ok(None);
        }
        self.check_subquery_privileges(pred)?;
        let target = written_table(&query.table, None);
        let mut outer = OuterScope::of([&target]);
        outer.names.push("excluded".to_string());
        self.refuse_wrong_subqueries(pred, &outer.names)?;
        let pred = self.resolve_where_subqueries(pred.clone(), &outer, &self.ai_scope())?;
        refuse_filled(&self.db(), &query.table, &pred).map_or(Ok(Some(pred)), Err)
    }
    fn resolve_update_subqueries(&self, query: &UpdateQuery) -> RedDBResult<Option<UpdateQuery>> {
        if !query
            .where_expr
            .as_ref()
            .is_some_and(where_subquery::contains_subquery)
        {
            return Ok(None);
        }
        let Some(filter) = effective_update_filter(query) else {
            return Ok(None);
        };
        let pred = reddb_rql::sql_lowering::filter_to_expr(&filter);
        let target = written_table(&query.table, None);
        let outer = OuterScope::of([&target]);
        self.refuse_wrong_subqueries(&pred, &outer.names)?;
        let pred = self.resolve_where_subqueries(pred, &outer, &self.ai_scope())?;
        if let Some(refusal) = refuse_filled(&self.db(), &query.table, &pred) {
            return Err(refusal);
        }
        let mut resolved = query.clone();
        resolved.filter = Some(reddb_rql::sql_lowering::expr_to_filter(&pred));
        resolved.where_expr = Some(pred);
        Ok(Some(resolved))
    }
    pub fn execute_update(
        &self,
        raw: &str,
        query: &UpdateQuery,
    ) -> RedDBResult<RuntimeQueryResult> {
        crate::reserved_fields::ensure_not_moderation_mark(
            query.assignment_exprs.iter().map(|(n, _)| n.as_str()),
            &query.table,
        )?;
        self.refuse_generated_columns(&query.table, query.assignment_exprs.iter().map(|(c, _)| c))?;
        if let Some(source) = &query.source {
            return self.execute_joined_update(raw, query, source);
        }
        self.check_write(WriteKind::Dml)?;
        let resolved = self.resolve_update_subqueries(query)?;
        let query = resolved.as_ref().unwrap_or(query);
        let expanded = virtual_columns::expand_virtual_columns_in_update(self, query)?;
        let query = expanded.as_ref().unwrap_or(query);
        let t = &query.table;
        let _policies = self.prepare_row_policies(
            t,
            if query.claim_limit.is_some() {
                &[PolicyAction::Update, PolicyAction::Select]
            } else {
                &[PolicyAction::Update]
            },
        )?;
        let branch_locks = self.branch_locks_if_needed(t)?;
        let _branch_pub = branch_locks.as_ref().map(|l| l.lock());
        let constraint_lock = row_constraint_lock(self, t);
        self.ensure_not_chain_immutable(t, "UPDATE")?;
        if query.claim_limit.is_some() && self.is_queue_collection(t) {
            return self.execute_queue_shaped_claim(raw, query);
        }
        let inferred = self.resolve_unmarked_update_target(query)?;
        let query = inferred.as_ref().unwrap_or(query);
        CollectionContractGate::check(self, t, MutationKind::Update)?;
        ensure_update_target_contract(self, t, query.target)?;
        ensure_kv_key_update_target_allowed(query)?;
        ensure_graph_identity_update_target_allowed(query)?;
        bail_if!(
            self.current_xid().is_some()
                && matches!(query.target, UpdateTarget::Nodes | UpdateTarget::Edges)
                && !self.update_keeps_old_version(t)?,
            RedDBError::invalid_op(
                "graph node/edge UPDATE is not supported inside an explicit transaction unless \
                 the graph is VERSIONED"
            )
        );
        if let Some(contract) = self.dml_contract(t) {
            if let Some((col, _)) = identity_columns(&contract).find(|(c, mode)| {
                *mode == "ALWAYS"
                    && (query.assignment_exprs.iter().any(|(n, _)| n == &c.name)
                        || query.assignments.iter().any(|(n, _)| n == &c.name))
            }) {
                bail!(
                    Query,
                    "cannot update identity column '{}' to a non-default value",
                    col.name
                );
            }
        }
        let rls_gated = impl_core::rls_is_enabled(self, t);
        let mut post_policy = None;
        let augmented_q: UpdateQuery;
        let q: &UpdateQuery = if rls_gated {
            let Some((primary, combined)) =
                self.rls_dml_filter(t, PolicyAction::Update, query.claim_limit.is_some())?
            else {
                return Ok(empty_rls_dml_result(
                    raw,
                    "update",
                    query.returning.as_deref(),
                ));
            };
            post_policy = Some(primary);
            let mut aug = query.clone();
            aug.filter = Some(rls_injection::with_row_policy(aug.filter.take(), combined));
            augmented_q = aug;
            &augmented_q
        } else {
            query
        };
        if !rls_gated && _branch_pub.is_none() {
            if let Some(lock) = &constraint_lock {
                if let Some(res) = self.try_execute_point_update(raw, q, lock)? {
                    return Ok(res);
                }
            }
        }
        let _constraint_guard = constraint_lock.as_ref().map(|l| l.lock());
        if let Some(items) = q.returning.clone() {
            let mut inner = q.clone();
            inner.returning = None;
            let (mut res, touched) = self.execute_update_inner_tracked(raw, &inner, post_policy)?;
            let mut snaps = if matches!(q.target, UpdateTarget::Nodes | UpdateTarget::Edges) {
                graph_update_returning_snapshots(self, t, &touched)
            } else {
                DmlTargetScan::new(self, t, None, None).row_snapshots(&touched)?
            };
            if matches!(q.target, UpdateTarget::Kv) {
                restore_kv_returning_keys(self, t, &touched, &mut snaps);
            }
            self.attach_dml_returning(t, &items, &mut snaps, &mut res)?;
            return Ok(res);
        }
        self.execute_update_inner_tracked(raw, q, post_policy)
            .map(|(r, _)| r)
    }
    fn try_execute_point_update(
        &self,
        raw: &str,
        query: &UpdateQuery,
        constraint_lock: &RowConstraintLock,
    ) -> RedDBResult<Option<RuntimeQueryResult>> {
        let t = &query.table;
        if query.target != UpdateTarget::Rows
            || query.returning.is_some()
            || query.claim_limit.is_some()
            || query.limit.is_some()
            || !query.order_by.is_empty()
            || self.current_xid().is_some()
            || self.update_may_emit_events(query)
            || function_budget::stored_function_active()
            || !self.db().store().can_group_same_table_updates()
            || !query
                .assignment_exprs
                .iter()
                .all(|(_, e)| point_update_expr(e))
        {
            return Ok(None);
        }
        #[cfg(all(feature = "server", not(target_family = "wasm")))]
        if crate::cluster::live_coordinator::is_cluster_range_write_scoped(t) {
            return Ok(None);
        }
        let Some(filter) = effective_update_filter(query) else {
            return Ok(None);
        };
        let Filter::Compare {
            field,
            op: CompareOp::Eq,
            value: Value::Integer(_) | Value::BigInt(_) | Value::UnsignedInteger(_),
        } = &filter
        else {
            return Ok(None);
        };
        let Some(_point_guard) = constraint_lock.lock_for_point_update() else {
            return Ok(None);
        };
        let topo_lock = self.index_store_ref().collection_topology_lock(t);
        let topo_guard = topo_lock.read();
        let ok_gate = self
            .db()
            .store()
            .get_collection(t)
            .is_some_and(|m| constraint_lock.protects(&m.row_update_gate()));
        let Some(contract) = ok_gate.then(|| self.dml_contract(t)).flatten() else {
            return Ok(None);
        };
        let int_pk = contract.table_def.as_ref().is_some_and(|td| {
            let [key] = td.primary_key.as_slice() else {
                return false;
            };
            field_ref_matches_update_column(field, t, key)
                && td.columns.iter().any(|c| {
                    c.name == *key
                        && matches!(
                            c.data_type,
                            DataType::Integer | DataType::BigInt | DataType::UnsignedInteger
                        )
                })
        });
        if contract.declared_model != CollectionModel::TABLE
            || !int_pk
            || self.vcs_is_versioned(t)?
        {
            return Ok(None);
        }
        let plan = self.compile_update_plan(query)?;
        let complex = plan.row_touches_unique_columns
            || plan.touches_unique_index
            || plan
                .row_contract_plan
                .as_ref()
                .is_some_and(|p| p.has_expressions || p.timestamps_enabled);
        if complex {
            return Ok(None);
        }
        let _snap = CurrentSnapshotGuard::install(self.fresh_read_snapshot_ctx());
        let scan =
            DmlTargetScan::with_update_target(self, t, Some(&filter), None, UpdateTarget::Rows);
        let Some(id) = scan.indexed_point_update_target()? else {
            return Ok(None);
        };
        let ids = self.filter_claim_locked_target_ids(t, vec![id])?;
        let _indexed = self.begin_row_mutation(t);
        let (res, _) = self.execute_update_inner_tracked_locked(
            raw,
            query,
            &plan,
            &ids,
            Some(&filter),
            topo_guard,
        )?;
        Ok(Some(res))
    }
    fn enforce_claim_order_by_index_gate(&self, query: &UpdateQuery) -> RedDBResult<()> {
        if query.claim_limit.is_none()
            || !matches!(query.target, UpdateTarget::Rows | UpdateTarget::Documents)
        {
            return Ok(());
        }
        let idxs: Vec<_> = self
            .index_store_ref()
            .list_indices(&query.table)
            .into_iter()
            .map(|i| i.columns)
            .collect();
        reddb_rql::planner::check_claim_order_by_index_gate(query, &idxs)
            .map_err(RedDBError::InvalidOperation)
    }
    fn prepare_entity_update(
        &self,
        query: &UpdateQuery,
        entity: UnifiedEntity,
        plan: &CompiledUpdatePlan,
        denied: Option<&authz::denied_columns::DeniedColumns>,
        batch: &mut UpdateBatch<'_>,
    ) -> RedDBResult<()> {
        let assignments = self.materialize_update_assignments_for_entity(query, &entity, plan)?;
        if let Some(denied) = denied {
            denied.check_results(&assignments.dynamic_field_assignments)?;
        }
        let applied =
            self.apply_materialized_update_for_entity(query, entity, plan, assignments)?;
        batch.res.admit(&applied)?;
        batch.touched.push(applied.id);
        batch.prepared.push(applied);
        Ok(())
    }
    fn finish_update_mutations(
        &self,
        raw: &str,
        query: &UpdateQuery,
        plan: &CompiledUpdatePlan,
        batch: UpdateBatch<'_>,
        topo: TopologyRead<'_>,
        check_multi: bool,
    ) -> RedDBResult<(RuntimeQueryResult, Vec<EntityId>)> {
        let t = &query.table;
        let prepared = &batch.prepared;
        let replaced: Vec<_> = prepared
            .iter()
            .map(|i| i.replaced_entity.as_ref().map_or(i.id, |e| e.id))
            .collect();
        let ents: Vec<_> = prepared.iter().map(|i| &i.entity).collect();
        self.validate_entity_changes(t, &ents, &replaced)?;
        let affected = prepared.len() as u64;
        let mut published = 0;
        let _pub = self.begin_update_publication(t, prepared);
        let mut records = self.statement_records(prepared.len());
        let mut _durable = None;
        let persistence = (|| -> RedDBResult<()> {
            query_budget::charge(0)?;
            self.enforce_unique_update_post_images(t, plan, prepared)?;
            _durable = Some(query_budget::begin_durable_publication()?);
            let _ckpts = self.chunk_checkpoints_for(t, prepared.len());
            let multi_auto = check_multi
                && prepared.len() > UPDATE_APPLY_CHUNK_SIZE
                && prepared.iter().any(|i| i.autocommit_update.is_some());
            let store = multi_auto.then(|| self.dml_store());
            let _vault = store.as_ref().map(|s| s.vault_publication_lock.lock());
            if let Some(store) = store.as_ref() {
                let mgr = store
                    .get_collection(t)
                    .ok_or_else(|| RedDBError::NotFound(t.clone()))?;
                self.check_autocommit_update_predecessors(
                    &mgr,
                    self.vcs_writer_epoch(t)?,
                    prepared,
                )?;
            }
            let check_uniq = plan.row_touches_unique_columns
                || plan
                    .row_contract_plan
                    .as_ref()
                    .is_some_and(|p| p.has_expressions);
            for chunk in prepared.chunks(UPDATE_APPLY_CHUNK_SIZE) {
                if check_uniq {
                    let db = self.db();
                    let enforcer = WriteEnforcer::new(self, &db, t);
                    for item in chunk {
                        let fields = entity_row_fields_snapshot(&item.entity);
                        let prev_id = item.replaced_entity.as_ref().map_or(item.id, |o| o.id);
                        let prev = (!item.pre_mutation_fields.is_empty())
                            .then_some(item.pre_mutation_fields.as_slice());
                        enforcer.enforce_updated_row_uniqueness(&fields, prev, Some(prev_id))?;
                    }
                }
                self.persist_update_chunk(chunk, records.as_mut())?;
                published += chunk.len();
            }
            Ok(())
        })();
        let pub_muts = &prepared[..published];
        let lsns = self.flush_update_chunk(pub_muts, records, topo)?;
        if !query.suppress_events {
            self.emit_update_events_for_collection(t, pub_muts, &lsns)?;
        }
        persistence?;
        drop(batch.res);
        if affected > 0 {
            if query.target == UpdateTarget::Rows {
                self.record_custom_table_fields(t, &plan.row_modified_columns);
            }
            let native = query.target == UpdateTarget::Rows
                && pub_muts.iter().all(|i| i.autocommit_update.is_some());
            self.note_table_write_with_ranges(t, native);
        }
        Ok((dml_ok(raw, affected, "update"), batch.touched))
    }
    fn try_fast_single_pk_update(
        &self,
        query: &UpdateQuery,
        plan: &CompiledUpdatePlan,
        filter: Option<&Filter>,
        topo_lock: &lock_order::CollectionTopology,
    ) -> Option<(super::OwnedRmwUpdateTableGuard, Vec<EntityId>)> {
        let t = &query.table;
        if query.claim_limit.is_some()
            || !query.order_by.is_empty()
            || query.limit.is_some()
            || plan.row_touches_unique_columns
            || plan.touches_unique_index
            || self.is_rls_enabled(t)
            || self.inner.db.snapshot().collection_has_timed_visibility(t)
            || self.vcs_is_versioned(t).unwrap_or(true)
        {
            return None;
        }
        let Some(Filter::Compare {
            field: FieldRef::TableColumn { table: ft, column },
            op: CompareOp::Eq,
            value,
        }) = filter
        else {
            return None;
        };
        if !(ft.is_empty() || ft.eq_ignore_ascii_case(t)) || column.contains('.') {
            return None;
        }
        let idx = self.index_store_ref();
        if !idx.collection_indexes_queryable(t) {
            return None;
        }
        let pocket = idx
            .unique_indexes(t)
            .into_iter()
            .find(|i| i.columns.len() == 1 && i.columns[0].eq_ignore_ascii_case(column))?
            .hash_lookup_name()
            .into_owned();
        let encoded = impl_fast_path::encode_stack_hash_key(value)?;
        let guard = self.inner.rmw_locks.lock_update_table_shared(t);
        let _topo = topo_lock.read();
        let mut found = Vec::new();
        let resident = idx
            .hash
            .lookup_resident_with(t, &pocket, encoded.as_bytes(), |s| {
                found.extend_from_slice(s)
            })
            .ok()
            .flatten();
        if resident.is_some() && !found.is_empty() {
            if found.len() > 1 {
                found.sort_unstable();
            }
            Some((guard, found))
        } else {
            None
        }
    }
    fn install_update_refresh_snapshot(
        &self,
        table: &str,
        auto_table: bool,
    ) -> RedDBResult<CurrentSnapshotGuard> {
        let mut ctx =
            impl_core::capture_current_snapshot().unwrap_or_else(|| self.fresh_read_snapshot_ctx());
        if auto_table {
            ctx.manager
                .await_real_writers_of(table, std::time::Duration::from_millis(100));
        }
        ctx.snapshot = ctx.manager.fresh_read_snapshot();
        ctx.branch = self.vcs_branch_read_view(&ctx.snapshot, None)?;
        if !ctx.requires_index_fallback && ctx.manager.snapshot_hides_real_writers(&ctx.snapshot) {
            ctx.requires_index_fallback = true;
            ctx.hidden_writers_only = true;
        }
        Ok(CurrentSnapshotGuard::install(ctx))
    }
    fn execute_update_inner_tracked(
        &self,
        raw: &str,
        query: &UpdateQuery,
        post_policy: Option<Filter>,
    ) -> RedDBResult<(RuntimeQueryResult, Vec<EntityId>)> {
        let t = &query.table;
        self.enforce_claim_order_by_index_gate(query)?;
        let store = self.dml_store();
        let topo_lock = self.index_store_ref().collection_topology_lock(t);
        let mut filter = effective_update_filter(query);
        if let Some(f) = &mut filter {
            query_exec::bind_typed_filter(&self.db(), t, t, f);
            query_exec::hide_nested_fields(&self.db(), t, t, f);
        }
        let mut plan = self.compile_update_plan(query)?;
        plan.post_image_policy = post_policy;
        let auto_table = matches!(query.target, UpdateTarget::Rows) && self.current_xid().is_none();
        let writes_over = matches!(query.target, UpdateTarget::Nodes | UpdateTarget::Edges)
            && self.current_xid().is_none()
            && !self.update_keeps_old_version(t)?;
        let computes = update_needs_rmw_lock(query);
        let needs_rmw = auto_table || writes_over || computes;
        let model = update_model_name(update_target_model(query.target));
        if query.claim_limit.is_some() {
            self.inner.claim_telemetry.record_attempt(t, model);
        }
        let claim_lock = query
            .claim_limit
            .map(|_| self.inner.rmw_locks.lock_for(t, "__table_claim_update__"));
        let _claim_guard = match claim_lock.as_ref() {
            Some(lock) => match lock.try_lock() {
                Some(g) => Some(g),
                None => {
                    let skipped_locked = query.claim_limit.unwrap_or(1);
                    self.inner
                        .claim_telemetry
                        .record_skipped_locked(t, model, skipped_locked);
                    tracing::debug!(target: "reddb::claim", collection = %t, model, skipped_locked, "concurrent claim skipped locked candidates");
                    return Ok(empty_update_result(raw));
                }
            },
            None => None,
        };
        let (mut _table_rmw_guard, fast_ids) = auto_table
            .then(|| self.try_fast_single_pk_update(query, &plan, filter.as_ref(), &topo_lock))
            .flatten()
            .unzip();
        if writes_over && !computes {
            _table_rmw_guard = Some(self.inner.rmw_locks.lock_update_table_shared(t));
        }
        if needs_rmw && _table_rmw_guard.is_none() {
            #[cfg(test)]
            self.dml_test_hook(t, index_store::MutationTestPhase::BeforeUpdateTableLock);
            _table_rmw_guard = Some(self.inner.rmw_locks.lock_update_table_exclusive(t));
        }
        let claim_cap = query.claim_limit.map(|l| l as usize);
        let limit_cap = claim_cap.or_else(|| query.limit.map(|l| l as usize));
        let manager = store
            .get_collection(t)
            .ok_or_else(|| RedDBError::NotFound(t.clone()))?;
        let scan_limit = query.order_by.is_empty().then_some(limit_cap).flatten();
        let ids = if let Some(ids) = fast_ids {
            ids
        } else {
            let mut scan = DmlTargetScan::with_update_target(
                self,
                t,
                filter.as_ref(),
                scan_limit,
                query.target,
            );
            let refresh_rows = auto_table
                || (needs_rmw
                    && query.target == UpdateTarget::Rows
                    && impl_core::capture_current_snapshot().is_none_or(|c| c.branch.is_none()));
            let refresh_docs = needs_rmw
                && query.target == UpdateTarget::Documents
                && self.current_xid().is_none()
                && query.claim_limit.is_none()
                && query.order_by.is_empty()
                && query.limit.is_none()
                && !function_budget::stored_function_active()
                && !self.is_rls_enabled(t)
                && !self.inner.db.snapshot().collection_has_timed_visibility(t)
                && impl_core::capture_current_snapshot().is_some_and(|c| {
                    c.branch.is_none()
                        && !c.requires_index_fallback
                        && c.manager.real_writer_of_began_after(&c.snapshot, t)
                });
            let refresh = refresh_rows || refresh_docs;
            if needs_rmw && !refresh {
                scan = scan.with_live_table_rows();
            }
            let _topo = topo_lock.read();
            let _fresh = refresh
                .then(|| self.install_update_refresh_snapshot(t, auto_table))
                .transpose()?;
            scan.find_target_ids()?
        };
        #[cfg(test)]
        self.dml_test_hook(t, index_store::MutationTestPhase::DmlTargetsSelected);
        #[cfg(all(feature = "server", not(target_family = "wasm")))]
        let ids =
            crate::cluster::live_coordinator::filter_cluster_range_write_targets(&store, t, ids)?;
        let order_limit = query.claim_limit.is_none().then_some(limit_cap).flatten();
        let ids = if query.order_by.is_empty() {
            ids
        } else {
            ordered_update_target_ids(
                &manager,
                &StoredRows::of(&self.db(), t),
                &ids,
                &query.order_by,
                order_limit,
            )?
        };
        let mut ids = if query.claim_limit.is_some() || auto_table {
            self.filter_claim_locked_target_ids(t, ids)?
        } else {
            ids
        };
        if let Some(cap) = claim_cap {
            ids.truncate(cap);
        }
        if query.claim_exact && claim_cap.is_some_and(|n| ids.len() < n) {
            self.inner.claim_telemetry.record_miss(t, model);
            return Ok(empty_update_result(raw));
        }
        let _indexed = self.begin_row_mutation(t);
        let (res, touched) = if needs_rmw {
            let topo = topo_lock.read();
            self.execute_update_inner_tracked_locked(
                raw,
                query,
                &plan,
                &ids,
                filter.as_ref(),
                topo,
            )?
        } else {
            let topo = topo_lock.read();
            let _row_res = (query.target == UpdateTarget::Rows)
                .then(|| self.reserve_table_rows(t, self.logical_ids(t, &ids)?, false, false))
                .transpose()?;
            let denied = self.denied_in_results(query);
            let mut batch = UpdateBatch::new(self);
            for &id in &ids {
                #[cfg(test)]
                self.dml_test_hook(t, index_store::MutationTestPhase::DmlPostImageCandidate);
                query_budget::charge(1)?;
                let Some(entity) = manager.try_get(id, usize::MAX)? else {
                    continue;
                };
                self.prepare_entity_update(query, entity, &plan, denied.as_ref(), &mut batch)?;
            }
            self.finish_update_mutations(raw, query, &plan, batch, topo, false)?
        };
        if query.claim_limit.is_some() {
            self.record_pending_claim_locks_for_touched_ids(t, &touched);
        }
        record_claim_outcome(
            &self.inner.claim_telemetry,
            query.claim_limit,
            t,
            model,
            res.affected_rows,
        );
        Ok((res, touched))
    }
    fn filter_claim_locked_target_ids(
        &self,
        table: &str,
        ids: Vec<EntityId>,
    ) -> RedDBResult<Vec<EntityId>> {
        let conn = current_connection_id();
        let locks = self.inner.pending_claim_locks.read();
        if locks.is_empty() {
            return Ok(ids);
        }
        let mut admitted = Vec::with_capacity(ids.len());
        for id in ids {
            query_budget::charge(1)?;
            if let Some(e) = self.dml_store().try_get(table, id, usize::MAX)? {
                if locks
                    .get(&(table.to_string(), e.logical_id()))
                    .is_none_or(|owner| *owner == conn)
                {
                    admitted.push(id);
                }
            }
        }
        Ok(admitted)
    }
    fn record_pending_claim_locks_for_touched_ids(&self, table: &str, ids: &[EntityId]) {
        if self.current_xid().is_none() || ids.is_empty() {
            return;
        }
        let conn = current_connection_id();
        let store = self.dml_store();
        let mut locks = self.inner.pending_claim_locks.write();
        for &id in ids {
            if let Some(e) = store.get(table, id) {
                locks.insert((table.to_string(), e.logical_id()), conn);
            }
        }
    }
    fn execute_update_inner_tracked_locked(
        &self,
        raw: &str,
        query: &UpdateQuery,
        plan: &CompiledUpdatePlan,
        ids: &[EntityId],
        filter: Option<&Filter>,
        topo: TopologyRead<'_>,
    ) -> RedDBResult<(RuntimeQueryResult, Vec<EntityId>)> {
        let t = &query.table;
        let store = self.dml_store();
        let mgr = store.get_collection(t);
        let mut entries = Vec::with_capacity(ids.len());
        for &id in ids {
            query_budget::charge(1)?;
            let lid = if let Some(lid) = mgr
                .as_ref()
                .and_then(|m| m.get_with(id, |e| e.logical_id()))
            {
                lid
            } else {
                let Some(c) = store.try_get(t, id, usize::MAX)? else {
                    continue;
                };
                c.logical_id()
            };
            let lock = self.inner.rmw_locks.lock_row(t, lid);
            let key = if ids.len() > 1 {
                super::RmwLockTable::row_key(lid)
            } else {
                String::new()
            };
            entries.push((key, lid, lock, id));
        }
        let _row_res =
            self.reserve_table_rows(t, entries.iter().map(|e| e.1).collect(), false, false)?;
        if entries.len() > 1 {
            entries.sort_by(|a, b| a.0.cmp(&b.0));
            entries.dedup_by(|a, b| a.0 == b.0);
        }
        let _rmw_guards: Vec<_> = entries.iter().map(|e| e.2.lock()).collect();
        let pre_images = UpdatePreImages::under_row_locks(self, t)?;
        let of_tx = (query.target == UpdateTarget::Rows)
            .then(|| RowsOfTransaction::of(self, t))
            .flatten();
        let stored = StoredRows::of(&self.db(), t);
        let denied = self.denied_in_results(query);
        let mut batch = UpdateBatch::new(self);
        for (_, lid, _, selected) in &entries {
            #[cfg(test)]
            self.dml_test_hook(t, index_store::MutationTestPhase::DmlPostImageCandidate);
            query_budget::charge(1)?;
            let Some(entity) = pre_images.read(*lid, *selected)? else {
                continue;
            };
            if let Some(rows) = &of_tx {
                if rows.came_later(&entity)? {
                    continue;
                }
            }
            if let Some(f) = filter {
                let db = self.inner.db.snapshot();
                if !query_exec::evaluate_entity_filter_result_with_db(
                    Some(db.as_ref()),
                    &stored.read(&entity),
                    f,
                    t,
                    t,
                )? {
                    continue;
                }
            }
            self.prepare_entity_update(query, entity, plan, denied.as_ref(), &mut batch)?;
        }
        self.finish_update_mutations(raw, query, plan, batch, topo, true)
    }
    fn enforce_unique_update_post_images(
        &self,
        collection: &str,
        plan: &CompiledUpdatePlan,
        applied: &[AppliedEntityMutation],
    ) -> RedDBResult<()> {
        if applied.len() > 1
            && (plan.row_touches_unique_columns
                || plan
                    .row_contract_plan
                    .as_ref()
                    .is_some_and(|p| p.has_expressions))
        {
            let db = self.db();
            WriteEnforcer::new(self, &db, collection).enforce_updated_rows_differ(
                applied
                    .iter()
                    .map(|i| (&i.entity, i.pre_mutation_fields.as_slice())),
            )?;
        }
        if !plan.touches_unique_index {
            return Ok(());
        }
        let post: Vec<_> = applied
            .iter()
            .map(|i| {
                (
                    i.replaced_entity.as_ref().map_or(i.id, |o| o.id),
                    entity_row_fields_snapshot(&i.entity),
                )
            })
            .collect();
        self.enforce_unique_updates(collection, &post)
    }
    fn compile_update_plan(&self, query: &UpdateQuery) -> RedDBResult<CompiledUpdatePlan> {
        let t = &query.table;
        let (mut static_fields, mut static_meta, mut dynamic, mut modified) =
            (Vec::new(), Vec::new(), Vec::new(), Vec::new());
        let row_plan = build_row_update_contract_plan(&self.db(), t)?;
        for (idx, (col, expr)) in query.assignment_exprs.iter().enumerate() {
            bail_if!(
                where_subquery::contains_subquery(expr),
                Query,
                "NOT_YET_SUPPORTED: SET {col} uses a subquery; run it first and use its result"
            );
            let compound_op = query.compound_assignment_ops.get(idx).copied().flatten();
            let meta_key =
                resolve_sql_ttl_metadata_key(col).filter(|_| !self.declares_column(t, col));
            bail_if!(
                compound_op.is_some() && meta_key.is_some(),
                Query,
                "compound assignment is only supported for row fields: {col}"
            );
            if let Some(reason) = failed_constant_cast(expr) {
                bail!(Query, "SET {col}: {reason}");
            }
            let declared_rule = row_plan.as_ref().and_then(|p| p.declared_rules.get(col));
            if compound_op.is_none() {
                if let Some(value) = constant_value(expr) {
                    if !(meta_key.is_none()
                        && matches!(value, Value::Text(_))
                        && declared_rule.is_none())
                    {
                        if let Some(mk) = meta_key {
                            push_ttl_meta(&mut static_meta, mk, &value)?;
                        } else {
                            let is_secret =
                                declared_rule.is_some_and(|r| r.data_type == DataType::Secret);
                            let value = self.resolve_secret_column_value(value, is_secret)?;
                            static_fields.push((
                                col.clone(),
                                normalize_row_update_assignment_with_plan(
                                    t,
                                    col,
                                    value,
                                    row_plan.as_ref(),
                                )?,
                            ));
                            modified.push(col.clone());
                        }
                        continue;
                    }
                }
            }
            let row_rule = match (meta_key, row_plan.as_ref()) {
                (None, Some(plan)) => {
                    bail_if!(
                        plan.timestamps_enabled && (col == "created_at" || col == "updated_at"),
                        Query,
                        "collection '{t}' manages '{col}' automatically — do not set it in UPDATE"
                    );
                    if let Some(rule) = declared_rule {
                        Some(rule.clone())
                    } else if plan.strict_schema {
                        bail!(Query, "collection '{t}' is strict and does not allow undeclared fields: {col}");
                    } else {
                        None
                    }
                }
                _ => None,
            };
            dynamic.push(CompiledUpdateAssignment {
                column: col.clone(),
                expr: expr.clone(),
                compound_op,
                metadata_key: meta_key,
                row_rule,
            });
            if meta_key.is_none() {
                modified.push(col.clone());
            }
        }
        if let Some(denied) = self.denied_in_results(query) {
            denied.check_results(&static_fields)?;
        }
        let modified = dedupe_update_columns(modified);
        let row_touches_unique = row_plan.as_ref().is_some_and(|p| {
            modified
                .iter()
                .any(|c| p.unique_columns.keys().any(|u| u.eq_ignore_ascii_case(c)))
        });
        let mut changed = modified.clone();
        if row_plan.as_ref().is_some_and(|p| p.has_expressions) {
            if let Some(c) = self.dml_contract(t) {
                changed.extend(
                    c.declared_columns
                        .iter()
                        .filter(|c| c.generated.is_some())
                        .map(|c| c.name.clone()),
                );
            }
        }
        let touches_unique_index = self.index_store_ref().touches_unique_index(t, &changed);
        if let Some(ms) = query.ttl_ms {
            static_meta.push(("_ttl_ms".into(), metadata_u64_to_value(ms)));
        }
        if let Some(ms) = query.expires_at_ms {
            static_meta.push(("_expires_at".into(), metadata_u64_to_value(ms)));
        }
        for (k, v) in &query.with_metadata {
            static_meta.push((k.clone(), storage_value_to_metadata_value(v)));
        }
        Ok(CompiledUpdatePlan {
            post_image_policy: None,
            static_field_assignments: static_fields,
            static_metadata_assignments: static_meta,
            dynamic_assignments: dynamic,
            row_contract_plan: row_plan,
            row_modified_columns: modified,
            row_touches_unique_columns: row_touches_unique,
            touches_unique_index,
        })
    }
    fn has_null_operand(
        &self,
        t: &str,
        expr: &Expr,
        eval: &dyn Fn(&Expr) -> RedDBResult<Option<Value>>,
    ) -> RedDBResult<bool> {
        let ops: Vec<&Expr> = match expr {
            Expr::Column {
                field:
                    FieldRef::TableColumn {
                        table: f,
                        column: c,
                    },
                ..
            } => {
                let name = if f.is_empty() || f.eq_ignore_ascii_case(t) {
                    c
                } else {
                    f
                };
                let db = self.inner.db.snapshot();
                let Some(contract) = db.collection_contract_arc(t) else {
                    return Ok(true);
                };
                let known = contract.declared_columns.iter().any(|d| d.name == *name)
                    || join_filter::may_have_undeclared_field(&db, &contract, name);
                return if known {
                    Ok(true)
                } else {
                    Err(err!(Query, "unknown column '{name}'"))
                };
            }
            Expr::UnaryOp { operand: a, .. }
            | Expr::Cast { inner: a, .. }
            | Expr::InList { target: a, .. } => vec![a],
            Expr::BinaryOp { lhs: a, rhs: b, .. } => vec![a, b],
            Expr::Between {
                target: a,
                low: b,
                high: c,
                ..
            } => vec![a, b, c],
            Expr::FunctionCall { name, args, .. }
                if !reddb_types::function_catalog::lookup(name).is_empty() =>
            {
                args.iter().collect()
            }
            Expr::Case {
                branches, else_, ..
            } => {
                let mut hit = else_.as_deref();
                for (cond, val) in branches {
                    if eval(cond)? == Some(Value::Boolean(true)) {
                        hit = Some(val);
                        break;
                    }
                }
                hit.into_iter().collect()
            }
            _ => return Ok(false),
        };
        let mut found = false;
        for op in ops {
            found |= match eval(op)? {
                Some(v) => v.is_null(),
                None => self.has_null_operand(t, op, eval)?,
            };
        }
        Ok(found)
    }
    fn materialize_update_assignments_for_entity(
        &self,
        query: &UpdateQuery,
        entity: &UnifiedEntity,
        plan: &CompiledUpdatePlan,
    ) -> RedDBResult<MaterializedUpdateAssignments> {
        let t = &query.table;
        let mut out = MaterializedUpdateAssignments::default();
        let mut record: Option<UnifiedRecord> = None;
        for a in &plan.dynamic_assignments {
            bail_if!(
                a.compound_op.is_some()
                    && !matches!(
                        entity.data,
                        EntityData::Row(_) | EntityData::Node(_) | EntityData::Edge(_)
                    ),
                Query,
                "compound assignment is only supported for row or graph UPDATE column '{}'",
                a.column
            );
            if record.is_none() {
                record =
                    runtime_any_record_from_entity_ref(&StoredRows::of(&self.db(), t).read(entity));
            }
            let Some(rec) = record.as_ref() else {
                bail!(
                    Query,
                    "UPDATE could not materialize runtime record for entity {} in '{t}'",
                    entity.id.raw()
                );
            };
            let eval = |e: &Expr| {
                expr_eval::try_evaluate_runtime_expr_with_db(
                    Some(self.inner.db.snapshot().as_ref()),
                    e,
                    rec,
                    Some(t.as_str()),
                    Some(t.as_str()),
                )
            };
            let rhs = match eval(&a.expr)? {
                Some(v) => v,
                None if self.has_null_operand(t, &a.expr, &eval)? => Value::Null,
                None => bail!(
                    Query,
                    "failed to evaluate UPDATE expression for column '{}'",
                    a.column
                ),
            };
            let val = match a.compound_op {
                Some(op) => evaluate_compound_update_assignment(&a.column, rec, op, rhs)?,
                None => rhs,
            };
            let sensitive = join_filter::expression_uses_secret(&a.expr, rec, Some(t), Some(t));
            let secret_target = a
                .row_rule
                .as_ref()
                .is_some_and(|r| r.data_type == DataType::Secret)
                || rec
                    .get(&a.column)
                    .is_some_and(|v| matches!(v, Value::Secret(_)));
            bail_if!(
                sensitive && !secret_target,
                RedDBError::query("secret-derived UPDATE values require a SECRET target column")
            );
            if let Some(mk) = a.metadata_key {
                push_ttl_meta(&mut out.dynamic_metadata_assignments, mk, &val)?;
            } else {
                let resolved = self.resolve_secret_column_value(val, secret_target)?;
                out.dynamic_field_assignments.push((
                    a.column.clone(),
                    normalize_row_update_value_for_rule(t, resolved, a.row_rule.as_ref())?,
                ));
            }
        }
        Ok(out)
    }
    fn apply_materialized_update_for_entity(
        &self,
        query: &UpdateQuery,
        entity: UnifiedEntity,
        plan: &CompiledUpdatePlan,
        mut assignments: MaterializedUpdateAssignments,
    ) -> RedDBResult<AppliedEntityMutation> {
        let t = &query.table;
        if matches!(query.target, UpdateTarget::Kv)
            && !plan
                .static_field_assignments
                .iter()
                .any(|(c, _)| c.eq_ignore_ascii_case("key"))
            && !assignments
                .dynamic_field_assignments
                .iter()
                .any(|(c, _)| c.eq_ignore_ascii_case("key"))
        {
            if let Some(key) =
                runtime_any_record_from_entity_ref(&entity).and_then(|r| r.get("key").cloned())
            {
                assignments
                    .dynamic_field_assignments
                    .push(("key".into(), key));
            }
        }
        let applied = if matches!(entity.data, EntityData::Row(_)) {
            self.apply_loaded_sql_update_row_core(
                t.clone(),
                entity,
                &plan.static_field_assignments,
                assignments.dynamic_field_assignments,
                &plan.static_metadata_assignments,
                assignments.dynamic_metadata_assignments,
                plan.row_contract_plan.as_ref(),
                &plan.row_modified_columns,
                plan.row_touches_unique_columns,
            )?
        } else {
            bail_if!(
                self.current_xid().is_some()
                    && !(matches!(entity.data, EntityData::Node(_) | EntityData::Edge(_))
                        && self.update_keeps_old_version(t)?),
                RedDBError::invalid_op(
                    "non-MVCC entity UPDATE is not supported inside an explicit transaction"
                )
            );
            ensure_graph_identity_update_allowed(&entity, plan, &assignments)?;
            let ops =
                build_patch_operations_from_materialized_assignments(&entity, plan, assignments);
            self.apply_loaded_patch_entity_core(t.clone(), entity, crate::json::Value::Null, ops)?
        };
        if let Some(policy) = &plan.post_image_policy {
            bail_if!(
                !query_exec::evaluate_entity_filter_result_with_db(
                    Some(&self.inner.db.snapshot()),
                    &applied.entity,
                    policy,
                    t,
                    t,
                )?,
                RedDBError::query("permission denied: updated row violates row-level security")
            );
        }
        Ok(applied)
    }
    pub fn execute_delete(
        &self,
        raw: &str,
        query: &DeleteQuery,
    ) -> RedDBResult<RuntimeQueryResult> {
        let t = &query.table;
        self.check_write(WriteKind::Delete)?;
        let _policies = self.prepare_row_policies(
            t,
            if query.returning.is_some() {
                &[PolicyAction::Delete, PolicyAction::Select]
            } else {
                &[PolicyAction::Delete]
            },
        )?;
        let branch_locks = self.branch_locks_if_needed(t)?;
        let _branch_pub = branch_locks.as_ref().map(|l| l.lock());
        let constraint_lock = row_constraint_lock(self, t);
        let _constraint_guard = constraint_lock.as_ref().map(|l| l.lock());
        self.ensure_not_chain_immutable(t, "DELETE")?;
        CollectionContractGate::check(self, t, MutationKind::Delete)?;
        let contract = self.dml_contract(t);
        bail_if!(
            self.current_xid().is_some()
                && !self.vcs_is_versioned(t)?
                && contract.as_ref().is_some_and(|c| c.declared_model == CollectionModel::Vector),
            RedDBError::invalid_op(
                "DELETE on non-MVCC vector collection is not supported inside an explicit transaction"
            )
        );
        let declared_ret = query
            .returning
            .as_ref()
            .filter(|_| contract.as_ref().is_some_and(|c| c.table_def.is_some()));
        if let Some(items) = declared_ret {
            let c = contract
                .as_ref()
                .ok_or_else(|| RedDBError::NotFound(t.clone()))?;
            let mut cols = Vec::new();
            for item in items {
                match item {
                    ReturningItem::Column(n) => {
                        authz::policy_columns::push_returning_policy_column(&mut cols, n)
                    }
                    ReturningItem::All => {
                        cols.extend(c.declared_columns.iter().map(|c| c.name.clone()))
                    }
                }
            }
            if let Some(filter) = effective_delete_filter(query) {
                let mut pred = std::collections::BTreeSet::new();
                authz::policy_columns::collect_filter_columns(&filter, t, None, &mut pred);
                cols.extend(pred);
            }
            self.check_insert_conflict_select_columns(t, cols)?;
        }
        if let Some(items) = query.returning.clone().filter(|_| declared_ret.is_none()) {
            bail_if!(
                query.where_expr.as_ref().is_some_and(where_subquery::contains_subquery),
                RedDBError::query(
                    "DELETE RETURNING with a predicate subquery requires returning the actual deleted row versions"
                )
            );
            let mut cols = "*".to_string();
            if self.denied_columns(t).is_some() {
                if let Some(names) = items
                    .iter()
                    .map(|i| match i {
                        ReturningItem::Column(n) => Some(format!("\"{}\"", n.replace('"', "\"\""))),
                        ReturningItem::All => None,
                    })
                    .collect::<Option<Vec<_>>>()
                {
                    cols = names.join(", ");
                }
            }
            let sel = delete_to_select_sql(raw, &cols).ok_or_else(|| {
                RedDBError::query("DELETE ... RETURNING: cannot rewrite query for pre-image scan")
            })?;
            let mut captured = self.execute_query(&sel)?;
            let mut inner = query.clone();
            inner.returning = None;
            if self.execute_delete(raw, &inner)?.affected_rows == 0 {
                captured.result.records.clear();
            }
            let snaps: Vec<_> = captured.result.records.iter().map(record_fields).collect();
            let mut res = RuntimeQueryResult::dml_result(
                raw.to_string(),
                snaps.len() as u64,
                "delete",
                "runtime-dml-returning",
            );
            res.result = build_returning_result(&items, &snaps, None);
            return Ok(res);
        }
        let expanded = virtual_columns::expand_virtual_columns_in_delete(self, query)?;
        let query = expanded.as_ref().unwrap_or(query);
        if impl_core::rls_is_enabled(self, t) {
            let Some((_, policy)) =
                self.rls_dml_filter(t, PolicyAction::Delete, declared_ret.is_some())?
            else {
                return Ok(empty_rls_dml_result(
                    raw,
                    "delete",
                    declared_ret.map(Vec::as_slice),
                ));
            };
            let mut aug = query.clone();
            aug.filter = Some(rls_injection::with_row_policy(aug.filter.take(), policy));
            return self.execute_delete_inner(raw, &aug);
        }
        self.execute_delete_inner(raw, query)
    }
    fn execute_delete_inner(
        &self,
        raw: &str,
        query: &DeleteQuery,
    ) -> RedDBResult<RuntimeQueryResult> {
        let t = &query.table;
        let limit = retention_sweeper::take_delete_limit();
        let topo_lock = self.index_store_ref().collection_topology_lock(t);
        let mut filter = effective_delete_filter(query);
        let exists = if let Some(f) = &mut filter {
            let plan = having_exists::RowExists::prepare(
                self,
                t,
                None,
                f,
                query.where_expr.as_ref(),
                &self.ai_scope(),
            )?;
            if let Some(p) = &plan {
                self.check_masked_outer_columns(t, &p.outer_columns)?;
            }
            query_exec::bind_typed_filter(&self.db(), t, t, f);
            query_exec::hide_nested_fields(&self.db(), t, t, f);
            plan
        } else {
            None
        };
        let scan =
            DmlTargetScan::new(self, t, filter.as_ref(), limit).with_delete_exists(exists.as_ref());
        let (ids, batch_size) = {
            let _topo = topo_lock.read();
            let ids = scan.find_target_ids()?;
            #[cfg(all(feature = "server", not(target_family = "wasm")))]
            let ids = crate::cluster::live_coordinator::filter_cluster_range_write_targets(
                &self.db().store(),
                t,
                ids,
            )?;
            let bulk = ids.len() > UPDATE_APPLY_CHUNK_SIZE && self.current_xid().is_none();
            let bulk_table = bulk
                && self
                    .db()
                    .collection_contract_arc(t)
                    .is_some_and(|c| c.declared_model == CollectionModel::TABLE);
            let batch_size = if bulk_table {
                ids.len()
            } else {
                UPDATE_APPLY_CHUNK_SIZE
            };
            let ids = if bulk && !bulk_table && UnifiedStore::deferred_store_wal_capture_active() {
                delete_publication::order_target_ids(self, t, ids)?
            } else {
                ids
            };
            (ids, batch_size)
        };
        self.check_memory_for_delete(t, ids.len())?;
        if let Some(items) = &query.returning {
            virtual_columns::check_rows_to_return(self, t, items, &ids)?;
        }
        let needs_ev = !query.suppress_events && self.collection_has_delete_subscriptions(t);
        let _durable = query_budget::begin_durable_publication()?;
        let _row_res = (ids.len() > batch_size && self.current_xid().is_some())
            .then(|| self.reserve_table_rows(t, self.logical_ids(t, &ids)?, false, false))
            .transpose()?;
        self.delete_cascade_dependents(t, &ids, query.suppress_events)?;
        self.validate_entity_changes(t, &[], &ids)?;
        let mut returned = Vec::new();
        let side = Default::default();
        let pred = filter
            .as_ref()
            .map(|filter| having_exists::DeletePredicate {
                filter,
                exists: exists.as_ref(),
                side_values: &side,
            });
        let affected = self.delete_target_rows(
            t,
            &ids,
            batch_size,
            pred,
            needs_ev,
            query.returning.as_ref().map(|_| &mut returned),
        )?;
        let mut res = dml_ok(raw, affected, "delete");
        if let Some(items) = &query.returning {
            let mut snaps: Vec<_> = returned.iter().map(record_fields).collect();
            self.attach_dml_returning(t, items, &mut snaps, &mut res)?;
        }
        Ok(res)
    }
    pub(super) fn delete_target_rows(
        &self,
        table: &str,
        ids: &[EntityId],
        batch_size: usize,
        filter: Option<having_exists::DeletePredicate<'_>>,
        needs_ev: bool,
        mut returning: Option<&mut Vec<UnifiedRecord>>,
    ) -> RedDBResult<u64> {
        let topo = self.index_store_ref().collection_topology_lock(table);
        let mut affected = 0;
        for chunk in ids.chunks(batch_size.max(1)) {
            let mut del = self.delete_entities_batch(
                table,
                chunk,
                topo.read(),
                filter,
                needs_ev,
                returning.is_some(),
            )?;
            #[cfg(test)]
            self.dml_test_hook(table, index_store::MutationTestPhase::BeforeEvents);
            affected += del.affected;
            if del.affected > 0 {
                row_reservation::statement_has_changed();
            }
            if let Some(rows) = returning.as_deref_mut() {
                rows.append(&mut del.returned);
            }
            if needs_ev {
                self.emit_delete_events(table, &del)?;
            }
        }
        if affected > 0 {
            self.note_table_write(table);
        }
        Ok(affected)
    }
    fn logical_ids(&self, table: &str, ids: &[EntityId]) -> RedDBResult<Vec<EntityId>> {
        let store = self.db().store();
        let Some(rows) = store.get_collection(table) else {
            return Ok(Vec::new());
        };
        let mut found = Vec::with_capacity(ids.len());
        for &id in ids {
            query_budget::charge(1)?;
            found.extend(match rows.get_with(id, |r| r.logical_id()) {
                None => store
                    .try_get(table, id, usize::MAX)?
                    .map(|r| r.logical_id()),
                row => row,
            });
        }
        Ok(found)
    }
    pub(crate) fn emit_delete_events(
        &self,
        table: &str,
        deleted: &impl_dml_batch::DeleteBatchResult,
    ) -> RedDBResult<()> {
        let (ids, lsns): (Vec<_>, Vec<_>) = deleted.changes.iter().copied().unzip();
        self.emit_delete_events_for_collection(table, &ids, &lsns, &deleted.pre_images)
    }
}

fn point_update_expr(expr: &Expr) -> bool {
    match expr {
        Expr::Literal { .. } | Expr::Column { .. } => true,
        Expr::BinaryOp { lhs, rhs, .. } => point_update_expr(lhs) && point_update_expr(rhs),
        Expr::UnaryOp { operand, .. } => point_update_expr(operand),
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use crate::json::Value as JsonValue;
    use crate::runtime::mvcc::{clear_current_connection_id, set_current_connection_id};
    use crate::storage::profile::StorageDeployPreset;
    use crate::storage::query::unified::UnifiedRecord;
    use crate::storage::wal::{WalReader, WalRecord};
    use crate::storage::{DeployProfile, EntityId, StoragePackaging, StorageProfileSelection};
    use crate::{RedDBOptions, RedDBRuntime};
    use reddb_types::Value;
    use std::path::Path;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{mpsc, Arc};
    use std::time::Duration;
    fn open_persistent(p: &Path) -> RedDBRuntime {
        RedDBRuntime::with_options(RedDBOptions::persistent(p)).unwrap()
    }
    fn open_primary(p: &Path) -> RedDBRuntime {
        RedDBRuntime::with_options(
            RedDBOptions::persistent(p)
                .with_replication(crate::replication::ReplicationConfig::primary()),
        )
        .unwrap()
    }
    fn open_primary_replica_dev(p: &Path) -> RedDBRuntime {
        RedDBRuntime::with_options(
            RedDBOptions::persistent(p)
                .with_storage_profile(StorageDeployPreset::PrimaryReplicaDev.selection())
                .unwrap(),
        )
        .unwrap()
    }
    fn mem_128m() -> RedDBRuntime {
        RedDBRuntime::with_options(RedDBOptions::in_memory().with_memory_budget(128 << 20)).unwrap()
    }
    fn mem_with(ddl: &str) -> RedDBRuntime {
        let rt = RedDBRuntime::mem();
        rt.exec(ddl);
        rt
    }
    fn temp_path(name: &str) -> (tempfile::TempDir, std::path::PathBuf) {
        let d = tempfile::tempdir().unwrap();
        let p = d.path().join(name);
        (d, p)
    }
    fn chk_aff(rt: &RedDBRuntime, sql: &str, n: u64) {
        assert_eq!(rt.exec(sql).affected_rows, n);
    }
    fn chk_cnt(rt: &RedDBRuntime, sql: &str, n: usize) {
        assert_eq!(rt.rows(sql).len(), n);
    }
    fn chk_col(rt: &RedDBRuntime, sql: &str, col: &str, exp: Value) {
        assert_eq!(rt.rows(sql)[0].get(col), Some(&exp));
    }
    fn chk_err(rt: &RedDBRuntime, sql: &str, needle: &str) {
        assert!(rt.exec_err(sql).to_string().contains(needle));
    }
    fn seed_bulk(
        rt: &RedDBRuntime,
        table: &str,
        cols: &str,
        n: usize,
        f: impl Fn(usize) -> String,
    ) {
        for batch in (0..n).collect::<Vec<_>>().chunks(512) {
            let vals = batch.iter().map(|&id| f(id)).collect::<Vec<_>>().join(",");
            rt.exec(&format!("INSERT INTO {table} ({cols}) VALUES {vals}"));
        }
    }
    fn find_idx(
        rt: &RedDBRuntime,
        t: &str,
        col: &str,
    ) -> Option<super::index_store::RegisteredIndex> {
        rt.index_store_ref().find_index_for_column(t, col)
    }
    fn setup_capabilities() -> RedDBRuntime {
        let rt = mem_with("CREATE TABLE capabilities (id TEXT, observed_at TEXT)");
        rt.exec("INSERT INTO capabilities (id, observed_at) VALUES ('A', 'initial')");
        rt
    }
    fn copy_dir_files(from: &Path, to: &Path) {
        std::fs::create_dir(to).unwrap();
        for f in std::fs::read_dir(from).unwrap().map(Result::unwrap) {
            if f.file_type().unwrap().is_file() {
                std::fs::copy(f.path(), to.join(f.file_name())).unwrap();
            }
        }
    }
    fn fail_next_wal(rt: &RedDBRuntime) {
        rt.db()
            .store()
            .test_fail_deferred_wal_append
            .store(true, Ordering::Release);
    }
    fn on_conn<T>(id: u64, f: impl FnOnce() -> T) -> T {
        set_current_connection_id(id);
        let out = f();
        clear_current_connection_id();
        out
    }
    fn rec_i64(r: &UnifiedRecord, col: &str) -> i64 {
        match r.get(col).unwrap() {
            Value::Integer(v) => *v,
            other => panic!("{other:?}"),
        }
    }
    fn rec_rid(r: &UnifiedRecord) -> u64 {
        match r.get("rid") {
            Some(Value::UnsignedInteger(id)) => *id,
            Some(Value::Integer(id)) => *id as u64,
            other => panic!("{other:?}"),
        }
    }
    fn int_col(rt: &RedDBRuntime, sql: &str, col: &str) -> Vec<i64> {
        rt.rows(sql).iter().map(|r| rec_i64(r, col)).collect()
    }
    fn int_pairs(rt: &RedDBRuntime, sql: &str, a: &str, b: &str) -> Vec<(i64, i64)> {
        rt.rows(sql)
            .iter()
            .map(|r| (rec_i64(r, a), rec_i64(r, b)))
            .collect()
    }
    fn json_str<'a>(v: &'a JsonValue, k: &str) -> Option<&'a str> {
        v.get(k).and_then(JsonValue::as_str)
    }
    fn json_u64(v: &JsonValue, k: &str) -> Option<u64> {
        v.get(k).and_then(JsonValue::as_u64)
    }
    fn assert_event_header(ev: &JsonValue, op: &str, col: &str) {
        assert!(ev.as_object().is_some());
        assert!(json_str(ev, "event_id").is_some_and(|v| !v.is_empty()));
        assert_eq!(json_str(ev, "op"), Some(op));
        assert_eq!(json_str(ev, "collection"), Some(col));
    }
    fn decode_doc_body(entity: &crate::storage::UnifiedEntity, binary: bool) -> JsonValue {
        let crate::storage::EntityData::Row(row) = &entity.data else {
            panic!()
        };
        let Some(Value::Json(bytes)) = row.get_field("body") else {
            panic!()
        };
        assert_eq!(crate::document_body::is_binary_container(bytes), binary);
        if binary {
            crate::document_body::decode_container_to_json(bytes).unwrap()
        } else {
            crate::json::from_slice(bytes).unwrap()
        }
    }
    #[test]
    fn late_writer_conflict_leaves_no_durable_bulk_update_or_delete_prefix() {
        let rt = mem_128m();
        rt.exec("CREATE TABLE bulk_conflict (id INTEGER, rev INTEGER)");
        let rows = super::UPDATE_APPLY_CHUNK_SIZE + 2;
        seed_bulk(&rt, "bulk_conflict", "id, rev", rows, |id| {
            format!("({id},0)")
        });
        let mgr = rt.db().store().get_collection("bulk_conflict").unwrap();
        let mut keys: Vec<_> = mgr
            .query_all(|_| true)
            .iter()
            .map(|r| r.logical_id())
            .collect();
        keys.sort_by_key(|id| format!("row:{}", id.raw()));
        let tail = keys[rows - 2].raw();
        let ((start, ready), (staged, done)) = (mpsc::channel(), mpsc::channel());
        let peer = rt.clone();
        let writer = std::thread::spawn(move || {
            ready.recv_timeout(Duration::from_secs(60)).unwrap();
            on_conn(875_100, || {
                peer.exec("BEGIN");
                let sql = format!("UPDATE bulk_conflict SET rev = 7 WHERE rid = {tail}");
                chk_aff(&peer, &sql, 1);
            });
            staged.send(()).unwrap();
        });
        let calls = AtomicUsize::new(0);
        let done = std::sync::Mutex::new(done);
        let phase = super::index_store::MutationTestPhase::DmlPostImageCandidate;
        rt.index_store_ref()
            .set_mutation_test_hook(Some(Arc::new(move |t, p| {
                if t == "bulk_conflict"
                    && p == phase
                    && calls.fetch_add(1, Ordering::Relaxed) == rows - 1
                {
                    start.send(()).unwrap();
                    done.lock()
                        .unwrap()
                        .recv_timeout(Duration::from_secs(30))
                        .unwrap();
                }
            })));
        let chk_rev = |v| {
            let scan = rt.rows("SELECT rev FROM bulk_conflict");
            assert_eq!(scan.len(), rows);
            assert!(scan
                .iter()
                .all(|r| r.get("rev") == Some(&Value::Integer(v))));
        };
        let update = "UPDATE bulk_conflict SET rev = rev + 1";
        for sql in [update, "DELETE FROM bulk_conflict"] {
            let before = rt.cdc_current_lsn();
            chk_err(&rt, sql, "serialization conflict");
            let evs = rt.cdc_poll(before, rows + 1);
            let del = crate::replication::cdc::ChangeOperation::Delete;
            assert!(evs
                .iter()
                .all(|e| e.collection != "bulk_conflict" || e.operation != del));
            chk_rev(0);
        }
        writer.join().unwrap();
        rt.index_store_ref().set_mutation_test_hook(None);
        on_conn(875_100, || rt.exec("ROLLBACK"));
        chk_aff(&rt, update, rows as u64);
        chk_rev(1);
    }
    #[test]
    fn captured_bulk_table_delete_locks_all_rows_in_global_order() {
        let rt = Arc::new(mem_128m());
        rt.exec("CREATE TABLE bulk_lock_order (id INTEGER)");
        let n = super::UPDATE_APPLY_CHUNK_SIZE + 16;
        seed_bulk(&rt, "bulk_lock_order", "id", n, |id| format!("({id})"));
        let mgr = rt.db().store().get_collection("bulk_lock_order").unwrap();
        let mut rows = mgr.query_all(|_| true);
        rows.sort_unstable_by_key(|e| e.id);
        for (pos, mut e) in rows.into_iter().enumerate() {
            e.set_logical_id(EntityId::new(u64::try_from(pos + 1).unwrap()));
            mgr.update(e).unwrap();
        }
        let mut expected: Vec<_> = mgr
            .query_all(|_| true)
            .iter()
            .map(|e| format!("row:{}", e.logical_id().raw()))
            .collect();
        expected.sort_unstable();
        let calls = Arc::new(AtomicUsize::new(0));
        let (hook_calls, weak_rt) = (Arc::clone(&calls), Arc::downgrade(&rt));
        *rt.index_store_ref().mutation_hook.lock() = Some(Arc::new(move |col, phase| {
            if col == "bulk_lock_order"
                && phase == super::index_store::MutationTestPhase::BeforeEvents
            {
                let rt = weak_rt.upgrade().unwrap();
                let held = super::super::delete_publication::pending_lock_keys(&rt, col);
                assert_eq!(held.len(), expected.len());
                assert!(held.iter().zip(&expected).all(|(a, b)| a == b));
                hook_calls.fetch_add(1, Ordering::SeqCst);
            }
        }));
        let res = rt
            .with_deferred_store_wal_for_dml(true, || {
                rt.execute_query("DELETE FROM bulk_lock_order")
            })
            .unwrap();
        assert_eq!(res.affected_rows, u64::try_from(n).unwrap());
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert!(rt.rows("SELECT id FROM bulk_lock_order").is_empty());
        assert_eq!(rt.snapshot_manager().oldest_active_xid(), None);
    }
    #[test]
    fn locked_update_recheck_read_failure_preserves_preimages_and_retry() {
        use crate::storage::engine::BTree;
        use reddb_engine::storage::collection_read::PagedCollection;
        let (_dir, path) = temp_path("locked-update.rdb");
        let opts = RedDBOptions::persistent(path)
            .with_memory_budget(128 << 20)
            .with_storage_profile(StorageDeployPreset::PrimaryReplicaDev.selection())
            .unwrap();
        let rt = RedDBRuntime::with_options(opts).unwrap();
        rt.exec("CREATE TABLE recheck_probe (id INTEGER)");
        rt.exec("INSERT INTO recheck_probe (id) VALUES (1), (2)");
        rt.exec("SET CONFIG fixture.flag = 'ready'");
        let sql = "UPDATE recheck_probe SET id = id + 10 WHERE id = 1 OR CONFIG('fixture.flag') = 'ready'";
        let reddb_rql::ast::QueryExpr::Update(query) = reddb_rql::parse(sql).unwrap().query else {
            panic!()
        };
        let plan = rt.compile_update_plan(&query).unwrap();
        let filter = reddb_rql::sql_lowering::effective_update_filter(&query);
        let ids = super::DmlTargetScan::new(&rt, "recheck_probe", filter.as_ref(), None)
            .find_target_ids()
            .unwrap();
        assert_eq!(ids.len(), 2);
        let store = rt.db().store();
        store.persist().unwrap();
        let root = store.collection_root_page("red.config").unwrap();
        let mgr = store.get_collection("red.config").unwrap();
        let install = |limit| {
            let tree = BTree::with_root(Arc::clone(store.pager().unwrap()), root);
            mgr.install_backing(
                Arc::new(PagedCollection::new(Arc::new(tree))),
                root,
                store.format_version(),
                limit,
                mgr.count() as u64,
            );
        };
        let check = |exp: [i64; 2]| {
            rt.invalidate_result_cache();
            assert_eq!(
                int_col(&rt, "SELECT id FROM recheck_probe ORDER BY id", "id"),
                exp
            );
        };
        let topo = rt.index_store_ref().collection_topology_lock(&query.table);
        let run = || {
            rt.execute_update_inner_tracked_locked(
                sql,
                &query,
                &plan,
                &ids,
                filter.as_ref(),
                topo.read(),
            )
        };
        install(1);
        assert!(run()
            .err()
            .unwrap()
            .to_string()
            .contains("read memory limit"));
        install(4096);
        check([1, 2]);
        assert_eq!(run().unwrap().0.affected_rows, 2);
        check([11, 12]);
    }
    #[test]
    fn concurrent_constant_updates_leave_one_visible_row_per_logical_id() {
        const WRITERS: usize = 3;
        let rt = Arc::new(setup_capabilities());
        let barrier = Arc::new(std::sync::Barrier::new(WRITERS));
        let hs: Vec<_> = (0..WRITERS)
            .map(|w| {
                let (rt, b) = (Arc::clone(&rt), Arc::clone(&barrier));
                std::thread::spawn(move || {
                    for r in 0..8 {
                        b.wait();
                        let sql = format!(
                            "UPDATE capabilities SET observed_at = '{w}-{r}' WHERE id = 'A'"
                        );
                        rt.exec(&sql);
                    }
                })
            })
            .collect();
        for h in hs {
            h.join().unwrap();
        }
        chk_cnt(
            &rt,
            "SELECT id, observed_at FROM capabilities WHERE id = 'A'",
            1,
        );
    }
    #[test]
    fn locked_constant_updates_preserve_unique_constraints() {
        let rt = mem_with("CREATE TABLE accounts (id INT PRIMARY KEY, email TEXT UNIQUE)");
        rt.exec("INSERT INTO accounts (id, email) VALUES (1, 'a'), (2, 'b')");
        assert!(rt
            .execute_query("UPDATE accounts SET email = 'b' WHERE id = 1")
            .is_err());
        chk_cnt(&rt, "SELECT id FROM accounts WHERE email = 'a'", 1);
    }
    #[test]
    fn concurrent_transactions_do_not_both_commit_the_same_row_update() {
        let rt = setup_capabilities();
        for c in [41, 42] {
            on_conn(c, || rt.exec("BEGIN"));
        }
        on_conn(41, || {
            rt.exec("UPDATE capabilities SET observed_at = 'first' WHERE id = 'A'")
        });
        let competing = on_conn(42, || {
            rt.execute_query("UPDATE capabilities SET observed_at = 'second' WHERE id = 'A'")
        });
        on_conn(41, || rt.exec("COMMIT"));
        on_conn(42, || {
            if competing.is_ok() {
                assert!(rt.execute_query("COMMIT").is_err());
            } else {
                rt.exec("ROLLBACK");
            }
        });
        chk_cnt(&rt, "SELECT id FROM capabilities WHERE id = 'A'", 1);
    }
    #[test]
    fn transaction_and_autocommit_update_do_not_publish_two_live_versions() {
        let rt = setup_capabilities();
        on_conn(41, || {
            rt.exec("BEGIN");
            rt.exec("UPDATE capabilities SET observed_at = 'transaction' WHERE id = 'A'");
        });
        let auto = rt.execute_query("UPDATE capabilities SET observed_at = 'auto' WHERE id = 'A'");
        let commit = on_conn(41, || rt.execute_query("COMMIT"));
        assert!(auto.is_err() || commit.is_err());
        chk_cnt(&rt, "SELECT id FROM capabilities WHERE id = 'A'", 1);
    }
    #[test]
    fn transaction_update_does_not_target_rows_created_after_snapshot() {
        let rt = mem_with("CREATE TABLE capabilities (id TEXT, observed_at TEXT)");
        on_conn(41, || {
            rt.exec("BEGIN");
            rt.exec("SELECT id FROM capabilities");
        });
        rt.exec("INSERT INTO capabilities (id, observed_at) VALUES ('A', 'after')");
        let upd = "UPDATE capabilities SET observed_at = 'changed' WHERE id = 'A'";
        on_conn(41, || {
            chk_aff(&rt, upd, 0);
            rt.exec("COMMIT");
        });
        let rows = rt.rows("SELECT observed_at FROM capabilities WHERE id = 'A'");
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].get("observed_at"), Some(&Value::text("after")));
    }
    #[test]
    fn autocommit_update_does_not_filter_on_uncommitted_row_image() {
        let rt = mem_with("CREATE TABLE capabilities (id TEXT, status TEXT, payload TEXT)");
        rt.exec("INSERT INTO capabilities (id, status, payload) VALUES ('A', 'ready', 'old')");
        on_conn(41, || {
            rt.exec("BEGIN");
            rt.exec("UPDATE capabilities SET status = 'busy' WHERE id = 'A'");
        });
        let auto =
            rt.execute_query("UPDATE capabilities SET payload = 'new' WHERE status = 'ready'");
        if let Ok(res) = &auto {
            assert_eq!(res.affected_rows, 1);
        }
        on_conn(41, || rt.exec("ROLLBACK"));
        let rows = rt.rows("SELECT status, payload FROM capabilities WHERE id = 'A'");
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].get("status"), Some(&Value::text("ready")));
        if auto.is_ok() {
            assert_eq!(rows[0].get("payload"), Some(&Value::text("new")));
        }
    }
    #[test]
    fn autocommit_update_skips_row_claimed_by_another_transaction() {
        let rt = mem_with("CREATE TABLE capabilities (id INT, rank INT, status TEXT, note TEXT)");
        rt.exec("CREATE INDEX capabilities_rank ON capabilities (rank)");
        rt.exec("INSERT INTO capabilities (id, rank, status, note) VALUES (1, 10, 'ready', 'old')");
        let claim = "UPDATE capabilities SET status = 'claimed' WHERE status = 'ready' CLAIM LIMIT 1 ORDER BY rank ASC";
        on_conn(41, || {
            rt.exec("BEGIN");
            chk_aff(&rt, claim, 1);
        });
        on_conn(42, || {
            chk_aff(&rt, "UPDATE capabilities SET note = 'new' WHERE id = 1", 0)
        });
        on_conn(41, || rt.exec("ROLLBACK"));
        let rows = rt.rows("SELECT status, note FROM capabilities WHERE id = 1");
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].get("status"), Some(&Value::text("ready")));
        assert_eq!(rows[0].get("note"), Some(&Value::text("old")));
    }
    fn persistent_operational_options(path: &Path) -> RedDBOptions {
        RedDBOptions::persistent(path)
            .with_storage_profile(StorageProfileSelection {
                deploy_profile: DeployProfile::Embedded,
                packaging: StoragePackaging::OperationalDirectory,
                replica_count: 0,
                managed_backup: false,
                wal_retention: false,
            })
            .unwrap()
    }
    fn store_commit_batches(wal_path: &Path) -> Vec<Vec<Vec<u8>>> {
        WalReader::open(wal_path)
            .unwrap()
            .iter()
            .filter_map(|r| match r.unwrap().1 {
                WalRecord::TxCommitBatch { actions, .. } => Some(actions),
                _ => None,
            })
            .collect()
    }
    fn has_bytes(action: &[u8], needle: &str) -> bool {
        action.windows(needle.len()).any(|w| w == needle.as_bytes())
    }
    fn chk_wal(rt: &RedDBRuntime, wal: &Path, stmt: &str, src: &str, q: &str) {
        let before = store_commit_batches(wal).len();
        rt.exec(stmt);
        let batches = store_commit_batches(wal);
        let added = &batches[before..];
        let src_pos = added
            .iter()
            .position(|a| a.iter().any(|b| has_bytes(b, src) && !has_bytes(b, q)))
            .unwrap();
        let evt_pos = added
            .iter()
            .position(|a| a.iter().any(|b| has_bytes(b, q)))
            .unwrap();
        assert_eq!(src_pos, evt_pos);
    }
    fn with_ops_db(name: &str, f: impl FnOnce(&RedDBRuntime, &Path)) {
        let (_dir, p) = temp_path(name);
        let wal = reddb_file::layout::unified_wal_path(&p);
        let rt = RedDBRuntime::with_options(persistent_operational_options(&p)).unwrap();
        f(&rt, &wal);
    }
    #[test]
    fn with_events_autocommit_persists_mutation_and_event_in_one_wal_batch() {
        with_ops_db("events_dual_write.rdb", |rt, wal| {
            rt.exec("CREATE TABLE users (id INT, email TEXT) WITH EVENTS");
            let sql = "INSERT INTO users (id, email) VALUES (1, 'a@example.test')";
            chk_wal(rt, wal, sql, "users", "users_events");
        });
    }
    #[test]
    fn with_events_autocommit_update_persists_mutation_and_event_in_one_wal_batch() {
        with_ops_db("events_update_atomic.rdb", |rt, wal| {
            rt.exec("CREATE TABLE users (id INT, email TEXT) WITH EVENTS (UPDATE) TO user_updates");
            rt.exec("INSERT INTO users (id, email) VALUES (1, 'a@example.test')");
            let sql = "UPDATE users SET email = 'b@example.test' WHERE id = 1";
            chk_wal(rt, wal, sql, "users", "user_updates");
        });
    }
    #[test]
    fn with_events_autocommit_delete_persists_mutation_and_event_in_one_wal_batch() {
        with_ops_db("events_delete_atomic.rdb", |rt, wal| {
            rt.exec("CREATE TABLE users (id INT, email TEXT) WITH EVENTS (DELETE) TO user_deletes");
            rt.exec("INSERT INTO users (id, email) VALUES (1, 'a@example.test')");
            chk_wal(
                rt,
                wal,
                "DELETE FROM users WHERE id = 1",
                "users",
                "user_deletes",
            );
        });
    }
    #[test]
    fn update_where_id_in_with_hash_index_updates_expected_rows() {
        let rt = mem_with("CREATE TABLE users (id INT, score INT)");
        for id in 0..5 {
            rt.exec(&format!("INSERT INTO users (id, score) VALUES ({id}, 0)"));
        }
        rt.exec("CREATE INDEX idx_id ON users (id) USING HASH");
        chk_aff(&rt, "UPDATE users SET score = 42 WHERE id IN (1,3,4)", 3);
        let got = int_pairs(
            &rt,
            "SELECT id, score FROM users ORDER BY id",
            "id",
            "score",
        );
        assert_eq!(got, vec![(0, 0), (1, 42), (2, 0), (3, 42), (4, 42)]);
    }
    fn setup_items_indexed() -> RedDBRuntime {
        let rt = mem_with("CREATE TABLE items (id INT, score INT)");
        for id in 0..5 {
            let s = id * 10;
            rt.exec(&format!("INSERT INTO items (id, score) VALUES ({id}, {s})"));
        }
        rt.exec("CREATE INDEX idx_items_id ON items (id) USING HASH");
        rt
    }
    #[test]
    fn update_routes_through_dml_target_scan_for_indexed_and_scan_paths() {
        let rt = setup_items_indexed();
        chk_aff(&rt, "UPDATE items SET score = 5 WHERE id = 2", 1);
        chk_aff(&rt, "UPDATE items SET score = 7 WHERE score > 25", 2);
        let got = int_pairs(
            &rt,
            "SELECT id, score FROM items ORDER BY id",
            "id",
            "score",
        );
        assert_eq!(got, vec![(0, 0), (1, 10), (2, 5), (3, 7), (4, 7)]);
        chk_aff(&rt, "UPDATE items SET score = 1", 5);
        assert_eq!(
            int_col(&rt, "SELECT score FROM items ORDER BY id", "score"),
            vec![1; 5]
        );
    }
    #[test]
    fn delete_routes_through_dml_target_scan_for_indexed_and_scan_paths() {
        let rt = setup_items_indexed();
        chk_aff(&rt, "DELETE FROM items WHERE id = 2", 1);
        chk_aff(&rt, "DELETE FROM items WHERE score > 25", 2);
        assert_eq!(
            int_col(&rt, "SELECT id FROM items ORDER BY id", "id"),
            vec![0, 1]
        );
        chk_aff(&rt, "DELETE FROM items", 2);
        assert!(rt.rows("SELECT id FROM items").is_empty());
    }
    #[test]
    fn collection_contract_gate_blocks_update_and_delete_on_append_only() {
        let rt = mem_with("CREATE TABLE events (id INT, payload TEXT) APPEND ONLY");
        chk_aff(
            &rt,
            "INSERT INTO events (id, payload) VALUES (1, 'hello')",
            1,
        );
        let m = rt
            .exec_err("UPDATE events SET payload = 'mut' WHERE id = 1")
            .to_string();
        assert!(m.contains("APPEND ONLY") && m.contains("UPDATE is rejected"));
        let m = rt.exec_err("DELETE FROM events WHERE id = 1").to_string();
        assert!(m.contains("APPEND ONLY") && m.contains("DELETE is rejected"));
        chk_cnt(&rt, "SELECT id FROM events", 1);
    }
    #[test]
    fn collection_contract_gate_allows_all_verbs_on_unrestricted_table() {
        let rt = mem_with("CREATE TABLE notes (id INT, body TEXT)");
        rt.exec("INSERT INTO notes (id, body) VALUES (1, 'a')");
        chk_aff(&rt, "UPDATE notes SET body = 'b' WHERE id = 1", 1);
        chk_aff(&rt, "DELETE FROM notes WHERE id = 1", 1);
    }
    #[test]
    fn insert_into_event_enabled_table_emits_event_to_configured_queue() {
        let rt =
            mem_with("CREATE TABLE users (id INT, email TEXT) WITH EVENTS (INSERT) TO audit_log");
        chk_aff(
            &rt,
            "INSERT INTO users (id, email) VALUES (7, 'a@example.com')",
            1,
        );
        let events = queue_payloads(&rt, "audit_log");
        assert_eq!(events.len(), 1);
        let ev = &events[0];
        assert_event_header(ev, "insert", "users");
        assert_eq!(json_u64(ev, "id"), Some(7));
        assert!(json_u64(ev, "ts").is_some() && json_u64(ev, "lsn").is_some());
        assert!(matches!(ev.get("tenant"), Some(JsonValue::Null)));
        assert!(matches!(ev.get("before"), Some(JsonValue::Null)));
        let after = ev.get("after").unwrap();
        assert!(after.as_object().is_some());
        assert_eq!(json_u64(after, "id"), Some(7));
        assert_eq!(json_str(after, "email"), Some("a@example.com"));
    }
    #[test]
    fn multi_row_insert_emits_one_insert_event_per_row_in_order() {
        let rt = mem_with("CREATE TABLE users (id INT, email TEXT) WITH EVENTS");
        rt.exec("INSERT INTO users (id, email) VALUES (1, 'a@example.com'), (2, 'b@example.com')");
        let events = queue_payloads(&rt, "users_events");
        assert_eq!(events.len(), 2);
        let mut prev_lsn = 0;
        for (ev, id) in events.iter().zip([1_u64, 2]) {
            assert!(ev.as_object().is_some());
            assert_eq!(json_str(ev, "op"), Some("insert"));
            assert_eq!(json_u64(ev, "id"), Some(id));
            let lsn = json_u64(ev, "lsn").unwrap();
            assert!(lsn > prev_lsn);
            prev_lsn = lsn;
            let after = ev.get("after").unwrap();
            assert!(after.as_object().is_some());
            assert_eq!(json_u64(after, "id"), Some(id));
        }
    }
    #[test]
    fn claim_metrics_increment_skipped_locked_without_counting_miss() {
        let rt = mem_with("CREATE TABLE claim_metric_locked (id INT, rank INT, status TEXT)");
        rt.exec("CREATE INDEX idx_claim_metric_locked_rank ON claim_metric_locked (rank)");
        rt.exec("INSERT INTO claim_metric_locked (id, rank, status) VALUES (1, 10, 'ready'), (2, 20, 'ready')");
        let lock = rt
            .inner
            .rmw_locks
            .lock_for("claim_metric_locked", "__table_claim_update__");
        let _guard = lock.lock();
        let sql = "UPDATE claim_metric_locked SET status = 'claimed' WHERE status = 'ready' CLAIM LIMIT 2 ORDER BY rank ASC";
        chk_aff(&rt, sql, 0);
        let snap = rt.claim_telemetry_snapshot();
        let m = |rows: &[((String, String), u64)]| {
            rows.iter()
                .find(|((c, m), _)| c == "claim_metric_locked" && m == "table")
                .map_or(0, |(_, n)| *n)
        };
        assert_eq!(
            (m(&snap.attempts), m(&snap.skipped_locked), m(&snap.misses)),
            (1, 2, 0)
        );
        assert_eq!(snap.skipped_locked.len(), 1);
    }
    fn queue_payloads(rt: &RedDBRuntime, queue: &str) -> Vec<JsonValue> {
        rt.rows(&format!("QUEUE PEEK {queue} 10"))
            .iter()
            .map(|r| match r.get("payload").unwrap() {
                Value::Json(b) => crate::json::from_slice(b).unwrap(),
                other => panic!("{other:?}"),
            })
            .collect()
    }
    #[test]
    fn auto_index_id_fires_on_first_insert() {
        let rt = mem_with("CREATE TABLE bench_users (id INT, score INT)");
        assert!(find_idx(&rt, "bench_users", "id").is_none());
        rt.exec("INSERT INTO bench_users (id, score) VALUES (1, 10)");
        let reg = find_idx(&rt, "bench_users", "id").unwrap();
        assert_eq!(
            (reg.name.as_str(), reg.collection.as_str()),
            ("idx_id", "bench_users")
        );
        assert_eq!(reg.columns, vec!["id".to_string()]);
        assert!(matches!(
            reg.method,
            super::index_store::IndexMethodKind::Hash
        ));
        for id in 2..=5 {
            let s = id * 10;
            rt.exec(&format!(
                "INSERT INTO bench_users (id, score) VALUES ({id}, {s})"
            ));
        }
        for id in 1..=5 {
            let q = format!("SELECT score FROM bench_users WHERE id = {id}");
            chk_cnt(&rt, &q, 1);
        }
        chk_aff(&rt, "DELETE FROM bench_users WHERE id = 3", 1);
    }
    #[test]
    fn auto_index_id_fires_on_first_bulk_insert() {
        let rt = mem_with("CREATE TABLE bench_bulk (id INT, score INT)");
        rt.exec("INSERT INTO bench_bulk (id, score) VALUES (1, 10), (2, 20), (3, 30)");
        assert_eq!(find_idx(&rt, "bench_bulk", "id").unwrap().name, "idx_id");
        for id in 1..=3 {
            let q = format!("SELECT score FROM bench_bulk WHERE id = {id}");
            chk_cnt(&rt, &q, 1);
        }
    }
    #[test]
    fn auto_index_id_skips_when_no_id_column() {
        let rt = mem_with("CREATE TABLE plain (uid INT, label TEXT)");
        rt.exec("INSERT INTO plain (uid, label) VALUES (1, 'a')");
        assert!(find_idx(&rt, "plain", "id").is_none() && find_idx(&rt, "plain", "uid").is_none());
    }
    #[test]
    fn auto_index_id_skips_when_index_already_exists() {
        let rt = mem_with("CREATE TABLE pre (id INT, score INT)");
        rt.exec("CREATE INDEX user_idx ON pre (id) USING BTREE");
        rt.exec("INSERT INTO pre (id, score) VALUES (1, 10)");
        assert_eq!(find_idx(&rt, "pre", "id").unwrap().name, "user_idx");
    }
    #[test]
    fn auto_index_id_dropped_with_collection() {
        let rt = mem_with("CREATE TABLE ephemeral (id INT, score INT)");
        rt.exec("INSERT INTO ephemeral (id, score) VALUES (1, 10)");
        assert!(find_idx(&rt, "ephemeral", "id").is_some());
        rt.exec("DROP TABLE ephemeral");
        assert!(find_idx(&rt, "ephemeral", "id").is_none());
    }
    #[test]
    fn auto_index_id_disabled_by_config() {
        let opts = RedDBOptions::in_memory().with_auto_index_id(false);
        let rt = RedDBRuntime::with_options(opts).unwrap();
        rt.exec("CREATE TABLE off (id INT, score INT)");
        rt.exec("INSERT INTO off (id, score) VALUES (1, 10)");
        assert!(find_idx(&rt, "off", "id").is_none());
    }
    #[test]
    fn update_single_row_emits_update_event() {
        let rt =
            mem_with("CREATE TABLE users (id INT, name TEXT) WITH EVENTS (UPDATE) TO audit_log");
        rt.exec("INSERT INTO users (id, name) VALUES (1, 'Alice')");
        rt.exec("UPDATE users SET name = 'Bob' WHERE id = 1");
        let events = queue_payloads(&rt, "audit_log");
        assert_eq!(events.len(), 1);
        assert_event_header(&events[0], "update", "users");
        let before = events[0].get("before").unwrap();
        let after = events[0].get("after").unwrap();
        assert!(before.as_object().is_some() && after.as_object().is_some());
        assert_eq!(json_str(before, "name"), Some("Alice"));
        assert_eq!(json_str(after, "name"), Some("Bob"));
    }
    #[test]
    fn update_event_only_includes_changed_fields() {
        let rt = mem_with(
            "CREATE TABLE users (id INT, name TEXT, email TEXT) WITH EVENTS (UPDATE) TO evts",
        );
        rt.exec("INSERT INTO users (id, name, email) VALUES (1, 'Alice', 'a@x.com')");
        rt.exec("UPDATE users SET name = 'Bob' WHERE id = 1");
        let events = queue_payloads(&rt, "evts");
        assert_eq!(events.len(), 1);
        let before = events[0].get("before").unwrap().as_object().unwrap();
        let after = events[0].get("after").unwrap().as_object().unwrap();
        assert!(before.contains_key("name") && after.contains_key("name"));
        assert!(!before.contains_key("email") && !after.contains_key("email"));
    }
    #[test]
    fn multi_row_update_emits_one_event_per_row() {
        let rt = mem_with("CREATE TABLE items (id INT, status TEXT) WITH EVENTS (UPDATE) TO evts");
        rt.exec("INSERT INTO items (id, status) VALUES (1, 'new'), (2, 'new'), (3, 'new')");
        rt.exec("UPDATE items SET status = 'done'");
        let events = queue_payloads(&rt, "evts");
        assert_eq!(events.len(), 3);
        assert!(events.iter().all(|ev| json_str(ev, "op") == Some("update")));
    }
    #[test]
    fn delete_single_row_emits_delete_event() {
        let rt = mem_with("CREATE TABLE users (id INT, name TEXT) WITH EVENTS (DELETE) TO del_log");
        rt.exec("INSERT INTO users (id, name) VALUES (42, 'Alice')");
        rt.exec("DELETE FROM users WHERE id = 42");
        let events = queue_payloads(&rt, "del_log");
        assert_eq!(events.len(), 1);
        assert_event_header(&events[0], "delete", "users");
        let before = events[0].get("before").unwrap();
        assert!(before.as_object().is_some());
        assert_eq!(json_u64(before, "id"), Some(42));
        assert_eq!(json_str(before, "name"), Some("Alice"));
        assert!(matches!(events[0].get("after"), Some(JsonValue::Null)));
    }
    #[test]
    fn multi_row_delete_emits_one_event_per_row() {
        let rt = mem_with("CREATE TABLE items (id INT, val INT) WITH EVENTS (DELETE) TO del_log");
        rt.exec("INSERT INTO items (id, val) VALUES (1, 10), (2, 20), (3, 30)");
        rt.exec("DELETE FROM items");
        let events = queue_payloads(&rt, "del_log");
        assert_eq!(events.len(), 3);
        for ev in &events {
            assert_eq!(json_str(ev, "op"), Some("delete"));
            assert!(matches!(ev.get("after"), Some(JsonValue::Null)));
        }
    }
    #[test]
    fn ops_filter_update_does_not_emit_on_insert_or_delete() {
        let rt = mem_with("CREATE TABLE users (id INT, name TEXT) WITH EVENTS (UPDATE) TO evts");
        rt.exec("INSERT INTO users (id, name) VALUES (1, 'Alice')");
        rt.exec("DELETE FROM users WHERE id = 1");
        assert!(queue_payloads(&rt, "evts").is_empty());
    }
    #[test]
    fn suppress_events_on_insert_emits_no_events() {
        let rt = mem_with("CREATE TABLE users (id INT, name TEXT) WITH EVENTS TO evts");
        rt.exec("INSERT INTO users (id, name) VALUES (1, 'Alice') SUPPRESS EVENTS");
        assert!(queue_payloads(&rt, "evts").is_empty());
    }
    #[test]
    fn suppress_events_on_update_emits_no_events() {
        let rt = mem_with("CREATE TABLE users (id INT, name TEXT) WITH EVENTS TO evts");
        rt.exec("INSERT INTO users (id, name) VALUES (1, 'Alice')");
        let _ = queue_payloads(&rt, "evts");
        rt.exec("QUEUE PURGE evts");
        rt.exec("UPDATE users SET name = 'Bob' WHERE id = 1 SUPPRESS EVENTS");
        assert!(queue_payloads(&rt, "evts").is_empty());
    }
    #[test]
    fn suppress_events_on_delete_emits_no_events() {
        let rt =
            mem_with("CREATE TABLE users (id INT, name TEXT) WITH EVENTS (INSERT, DELETE) TO evts");
        rt.exec("INSERT INTO users (id, name) VALUES (1, 'Alice') SUPPRESS EVENTS");
        rt.exec("DELETE FROM users WHERE id = 1 SUPPRESS EVENTS");
        assert!(queue_payloads(&rt, "evts").is_empty());
    }
    #[test]
    fn normal_insert_after_suppress_still_emits() {
        let rt = mem_with("CREATE TABLE users (id INT, name TEXT) WITH EVENTS TO evts");
        rt.exec("INSERT INTO users (id, name) VALUES (1, 'Alice') SUPPRESS EVENTS");
        rt.exec("INSERT INTO users (id, name) VALUES (2, 'Bob')");
        let events = queue_payloads(&rt, "evts");
        assert_eq!(events.len(), 1);
        assert_eq!(json_u64(&events[0], "id"), Some(2));
    }
    fn b92_sync(primary: &RedDBRuntime, replica: &RedDBRuntime, applied: &mut u64) {
        primary
            .primary_replication()
            .unwrap()
            .sync_durable_projections()
            .unwrap();
        let wal = primary
            .primary_replica_file_plan()
            .unwrap()
            .wal_segment_path(1);
        if !wal.exists() {
            return;
        }
        let applier = crate::replication::logical::LogicalChangeApplier::new(*applied);
        let seg = reddb_file::PrimaryReplicaWalSegment::read_from_path(wal).unwrap();
        for rec in seg.records {
            if rec.lsn <= *applied {
                continue;
            }
            let dec = crate::replication::cdc::ChangeRecord::decode(&rec.payload).unwrap();
            let mode = crate::replication::logical::ApplyMode::Replica;
            applier.apply(replica.db().as_ref(), &dec, mode).unwrap();
            *applied = rec.lsn;
        }
        replica.load_probabilistic_state().unwrap();
    }
    fn b92_tx_fails(rt: &RedDBRuntime, conn: u64, sql: &str, primary: bool) {
        let head = || {
            if primary {
                rt.primary_logical_head_lsn()
            } else {
                0
            }
        };
        let before = head();
        let (out, during) = on_conn(conn, || {
            rt.exec("BEGIN");
            let out = rt.execute_query(sql);
            let during = head();
            rt.exec("ROLLBACK");
            (out, during)
        });
        assert!(matches!(
            out,
            Err(crate::api::RedDBError::InvalidOperation(_))
        ));
        if primary {
            assert_eq!((during, rt.primary_logical_head_lsn()), (before, before));
        }
    }
    fn b629_tx_row(rt: &RedDBRuntime, conn: u64, sql: &str, end: &str) {
        let is_primary = rt.primary_replication().is_some();
        let head = || is_primary.then(|| rt.primary_logical_head_lsn());
        let before = head();
        let (changed, during) = on_conn(conn, || {
            rt.exec("BEGIN");
            let changed = rt.exec(sql).affected_rows;
            let during = head();
            rt.exec(end);
            (changed, during)
        });
        assert_eq!(changed, 1);
        assert_eq!(during, before);
        assert_eq!(head() != before, is_primary && end == "COMMIT");
    }
    fn b92_create_collections(rt: &RedDBRuntime, p: &str) {
        for sql in [
            format!("CREATE HLL {p}_hll"),
            format!("CREATE FILTER {p}_cf"),
            format!("CREATE CONFIG {p}_cfg"),
            format!("CREATE GRAPH {p}_g"),
            format!("CREATE VECTOR {p}_vec DIM 3 METRIC cosine"),
        ] {
            rt.exec(&sql);
        }
    }
    fn b92_seed(rt: &RedDBRuntime, p: &str, k: &str, v: &str) {
        for sql in [
            format!("HLL ADD {p}_hll 'seed'"),
            format!("FILTER ADD {p}_cf 'keep'"),
            format!("PUT CONFIG {p}_cfg {k} = '{v}'"),
            format!("INSERT INTO {p}_g NODE (label, mark) VALUES ('n1', 1)"),
            format!("INSERT INTO {p}_g NODE (label, mark) VALUES ('n2', 2)"),
            format!("INSERT INTO {p}_g EDGE (from, to, label, mark) VALUES ('n1', 'n2', 'e1', 1)"),
            format!(
                "INSERT INTO {p}_vec VECTOR (dense, content) VALUES ([1.0, 0.0, 0.0], 'alpha')"
            ),
        ] {
            rt.exec(&sql);
        }
    }
    fn b92_run_aborted(rt: &RedDBRuntime, p: &str, k: &str, bad: &str, base: u64, primary: bool) {
        for (i, sql) in [
            format!("HLL ADD {p}_hll 'aborted_a' 'aborted_b' 'aborted_c'"),
            format!("FILTER ADD {p}_cf '{bad}'"),
            format!("FILTER DELETE {p}_cf 'keep'"),
            format!("PUT CONFIG {p}_cfg {k} = 'aborted'"),
            format!("ROTATE CONFIG {p}_cfg {k} = 'aborted_rot'"),
            format!("DELETE CONFIG {p}_cfg {k}"),
            format!("UPDATE {p}_g NODES SET mark = 9 WHERE label = 'n1'"),
            format!("UPDATE {p}_g EDGES SET mark = 9 WHERE label = 'e1'"),
            format!("DELETE FROM {p}_vec WHERE content = 'alpha'"),
        ]
        .into_iter()
        .enumerate()
        {
            b92_tx_fails(rt, base + i as u64, &sql, primary);
        }
    }
    fn b92_assert_intact(rt: &RedDBRuntime, p: &str, k: &str, v: &str, bad: &str, n3: bool) {
        let c = |sql: String, col: &str, exp: Value| chk_col(rt, &sql, col, exp);
        c(
            format!("HLL COUNT {p}_hll"),
            "count",
            Value::UnsignedInteger(1),
        );
        c(
            format!("FILTER CHECK {p}_cf 'keep'"),
            "exists",
            Value::Boolean(true),
        );
        c(
            format!("FILTER CHECK {p}_cf '{bad}'"),
            "exists",
            Value::Boolean(false),
        );
        c(format!("GET CONFIG {p}_cfg {k}"), "value", Value::text(v));
        c(
            format!("SELECT mark FROM {p}_g WHERE label = 'n1'"),
            "mark",
            Value::Integer(1),
        );
        c(
            format!("SELECT mark FROM {p}_g WHERE label = 'e1'"),
            "mark",
            Value::Integer(1),
        );
        chk_cnt(rt, &format!("SELECT mark FROM {p}_g WHERE label = 'n2'"), 1);
        if n3 {
            chk_cnt(rt, &format!("SELECT mark FROM {p}_g WHERE label = 'n3'"), 0);
        }
        chk_cnt(rt, &format!("SELECT content FROM {p}_vec"), 1);
    }
    #[test]
    fn b92_non_mvcc_mutators_fail_closed_in_explicit_tx_standalone_and_reopen() {
        let (_dir, path) = temp_path("b92_standalone.rdb");
        {
            let rt = open_persistent(&path);
            b92_create_collections(&rt, "b92");
            b92_seed(&rt, "b92", "mode", "initial");
            b92_run_aborted(&rt, "b92", "mode", "aborted", 92_100, false);
            let del = "DELETE FROM b92_g WHERE label = 'n2'";
            b629_tx_row(&rt, 92_150, del, "ROLLBACK");
            rt.checkpoint().unwrap();
        }
        let rt = open_persistent(&path);
        b92_assert_intact(&rt, "b92", "mode", "initial", "aborted", false);
        rt.exec("HLL ADD b92_hll 'live2'");
        rt.exec("FILTER ADD b92_cf 'live_added'");
        rt.exec("ROTATE CONFIG b92_cfg mode = 'rotated'");
        for sql in [
            "UPDATE b92_g NODES SET mark = 7 WHERE label = 'n1'",
            "UPDATE b92_g EDGES SET mark = 8 WHERE label = 'e1'",
            "DELETE FROM b92_g WHERE label = 'n2'",
            "DELETE FROM b92_vec WHERE content = 'alpha'",
        ] {
            chk_aff(&rt, sql, 1);
        }
        chk_col(
            &rt,
            "GET CONFIG b92_cfg mode",
            "value",
            Value::text("rotated"),
        );
        chk_cnt(&rt, "SELECT content FROM b92_vec", 0);
    }
    #[test]
    fn b92_1p1r_non_mvcc_mutators_fail_closed_no_replica_leak_across_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let p_path = dir.path().join("b92_primary.rdb");
        let r_path = dir.path().join("b92_replica.rdb");
        let mut applied = 0u64;
        {
            let (primary, replica) = (open_primary(&p_path), open_persistent(&r_path));
            for rt in [&primary, &replica] {
                b92_create_collections(rt, "r");
            }
            b92_seed(&primary, "r", "k", "v1");
            b92_sync(&primary, &replica, &mut applied);
            let head = primary.primary_logical_head_lsn();
            b92_run_aborted(&primary, "r", "k", "leak_item", 92_200, true);
            let del2 = "DELETE FROM r_g WHERE label = 'n2'";
            b629_tx_row(&primary, 92_250, del2, "ROLLBACK");
            assert_eq!(primary.primary_logical_head_lsn(), head);
            primary.exec("INSERT INTO r_g NODE (label, mark) VALUES ('n3', 3)");
            b92_sync(&primary, &replica, &mut applied);
            let del3 = "DELETE FROM r_g WHERE label = 'n3'";
            b629_tx_row(&primary, 92_251, del3, "COMMIT");
            b92_sync(&primary, &replica, &mut applied);
            primary.checkpoint().unwrap();
            replica.checkpoint().unwrap();
        }
        for rt in [open_primary(&p_path), open_persistent(&r_path)] {
            b92_assert_intact(&rt, "r", "k", "v1", "leak_item", true);
        }
    }
    #[test]
    fn b147e_document_batches_preserve_nested_fields() {
        let rt = mem_with("CREATE DOCUMENT docs");
        for batch in 0..10 {
            let vals = (0..100)
                .map(|row| {
                    let id = 100 * batch + row;
                    format!(r#"({{"doc_id":{id},"title":"item-{id}","active":true,"details":{{"label":"group-{batch}","tags":["one","two"]}},"score":1.25,"optional":null}})"#)
                })
                .collect::<Vec<_>>()
                .join(",");
            let sql = format!("INSERT INTO docs DOCUMENT VALUES {vals}");
            chk_aff(&rt, &sql, 100);
        }
        let rows =
            rt.rows("SELECT title FROM docs WHERE details.label = 'group-9' ORDER BY doc_id");
        assert_eq!(rows.len(), 100);
        for (i, row) in rows.iter().enumerate() {
            let exp = Value::text(format!("item-{}", 900 + i));
            assert_eq!(row.get("title"), Some(&exp));
        }
    }
    fn b159_check_documents(rt: &RedDBRuntime) {
        let titles = |sql: &str| {
            rt.rows(sql)
                .iter()
                .map(|r| r.get("title").cloned())
                .collect::<Vec<_>>()
        };
        let (a, z) = (Some(Value::text("alpha")), Some(Value::text("zulu")));
        assert_eq!(
            titles("SELECT title FROM docs ORDER BY title"),
            [a.clone(), z.clone()]
        );
        assert_eq!(titles("SELECT title FROM docs WHERE title = 'zulu'"), [z]);
        assert_eq!(
            titles("SELECT title FROM docs WHERE info.tag = 'a'"),
            [a.clone()]
        );
        let rows = rt.rows("SELECT info.tag AS tag, score, active FROM docs ORDER BY title");
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].get("tag"), Some(&Value::text("a")));
        assert_eq!(rows[1].get("tag"), Some(&Value::text("z")));
        assert_eq!(rows[0].get("score"), Some(&Value::Integer(7)));
        assert_eq!(rows[1].get("active"), Some(&Value::Boolean(false)));
        let all = rt.rows("SELECT * FROM docs ORDER BY title");
        assert_eq!(all[0].get("title"), a.as_ref());
        let Some(Value::Json(body)) = all[0].get("body") else {
            panic!()
        };
        let parsed: JsonValue = crate::json::from_slice(body).unwrap();
        assert_eq!(json_str(&parsed, "title"), Some("alpha"));
    }
    #[test]
    fn b159_plain_and_binary_document_reads_and_returning() {
        for binary in [false, true] {
            let (_dir, path) = temp_path("projection.rdb");
            for mem in [true, false] {
                let opts = || {
                    if mem {
                        RedDBOptions::in_memory()
                    } else {
                        RedDBOptions::persistent(&path).with_bounded_disk_residency(true)
                    }
                };
                let rt = RedDBRuntime::with_options(opts()).unwrap();
                rt.exec("SET CONFIG runtime.result_cache.enabled = false");
                rt.exec("CREATE DOCUMENT docs");
                rt.exec(&format!(
                    "SET CONFIG storage.binary_document_body = {binary}"
                ));
                let ins = rt.rows(r#"INSERT INTO docs DOCUMENT VALUES ({"title":"zulu","info":{"tag":"z"},"active":false,"score":9}),({"title":"alpha","info":{"tag":"a"},"active":true,"score":7}) RETURNING title, score"#);
                assert_eq!(ins.len(), 2);
                assert_eq!(ins[0].get("title"), Some(&Value::text("zulu")));
                assert_eq!(ins[1].get("score"), Some(&Value::Integer(7)));
                b159_check_documents(&rt);
                if !mem {
                    rt.checkpoint().unwrap();
                    b159_check_documents(&rt);
                    drop(rt);
                    b159_check_documents(&RedDBRuntime::with_options(opts()).unwrap());
                }
            }
        }
    }
    #[test]
    fn b512_writes_hit_the_same_text_and_binary_documents() {
        const DOCS: &str = r#"({"code":1,"org":"x","n":5,"deep":{"org":"x"}}),({"code":2,"org":"y","n":7,"deep":{"org":"y"}}),({"code":3,"deep":{}}),({"code":4,"org":null,"n":-3}),({"code":5,"org":"x","n":9})"#;
        const CONDS: &[&str] = &[
            "org = 'x'",
            "org <> 'x'",
            "org NOT IN ('x')",
            "NOT (org = 'x')",
            "org IS NULL",
            "org IS NOT NULL",
            "org LIKE 'x%'",
            "UPPER(org) = 'X'",
            "deep.org = 'x'",
            "deep.org NOT IN ('x')",
            "deep.org IS NULL",
            "body.org = 'y'",
            "n > 4",
            "n NOT IN (5)",
            "n + 1 = 6",
            "code NOT IN (SELECT code FROM docs WHERE org = 'x')",
        ];
        let cols = ["code", "org", "n", "hit", "twin"];
        let read = |rt: &RedDBRuntime, sql: &str| -> Vec<Vec<Option<Value>>> {
            rt.rows(sql)
                .iter()
                .map(|r| cols.iter().map(|c| r.get(c).cloned()).collect())
                .collect()
        };
        let all = "SELECT code, org, n, hit, twin FROM docs ORDER BY code";
        let mut stmts = Vec::new();
        for c in CONDS {
            stmts.push(format!("SELECT code FROM docs WHERE {c} ORDER BY code"));
            stmts.push(format!("UPDATE docs SET hit = 1 WHERE {c}"));
            let ret = if c.contains("SELECT") {
                ""
            } else {
                "RETURNING code, org, n"
            };
            stmts.push(format!("DELETE FROM docs WHERE {c} {ret}"));
        }
        for (set, cond) in [
            ("n = n + 1", "WHERE n IS NOT NULL"),
            ("twin = org", "WHERE code <> 3"),
            ("twin = deep.org, n = NULL", "WHERE code < 3"),
        ] {
            stmts.push(format!(
                "UPDATE docs SET {set} {cond} RETURNING code, org, n, twin"
            ));
        }
        stmts.push("UPDATE docs SET hit = 1 ORDER BY n DESC LIMIT 1".into());
        let mut hits = 0;
        for index in ["", "CREATE INDEX docs_org ON docs (org) USING HASH"] {
            for stmt in &stmts {
                let mut ans = Vec::new();
                for bin in [false, true] {
                    let rt = mem_with("CREATE DOCUMENT docs");
                    if !index.is_empty() {
                        rt.exec(index);
                    }
                    rt.exec(&format!("SET CONFIG storage.binary_document_body = {bin}"));
                    rt.exec(&format!("INSERT INTO docs DOCUMENT VALUES {DOCS}"));
                    let mut ret = read(&rt, stmt);
                    ret.sort_by_key(|r| format!("{r:?}"));
                    ans.push((ret, read(&rt, all)));
                }
                assert_eq!(ans[0], ans[1]);
                hits += ans[1].0.len() + 5 - ans[1].1.len();
            }
        }
        assert!(hits > 100);
    }
    #[test]
    fn b159_table_json_body_does_not_promote_document_fields() {
        let rt = mem_with("CREATE TABLE ordinary (body JSON, title TEXT)");
        rt.exec(r#"INSERT INTO ordinary (body, title) VALUES ({"title":"inside","nested":123}, 'outside')"#);
        let rows = rt.rows("SELECT * FROM ordinary");
        assert_eq!(rows.len(), 1);
        assert!(matches!(rows[0].get("body"), Some(Value::Json(_))));
        assert_eq!(rows[0].get("title"), Some(&Value::text("outside")));
        assert!(rows[0].get("nested").is_none());
    }
    #[test]
    fn b147e_document_returning_and_rollback_survive_reopen() {
        for bin in [false, true] {
            let (_dir, path) = temp_path("docs.rdb");
            let ids = {
                let rt = open_persistent(&path);
                rt.exec("CREATE DOCUMENT docs");
                rt.exec(&format!("SET CONFIG storage.binary_document_body = {bin}"));
                assert_eq!(rt.binary_document_body_enabled(), bin);
                let bad = r#"INSERT INTO docs DOCUMENT VALUES ({"title":"prefix"}),({"rid":3})"#;
                chk_err(&rt, bad, "reserved system field");
                let res = rt.exec(r#"INSERT INTO docs DOCUMENT VALUES ({"title":"first","info":{"tag":"a"}}),({"title":"second","info":{"tag":"b"}}) RETURNING *"#);
                assert_eq!((res.affected_rows, res.result.records.len()), (2, 2));
                let ids: Vec<_> = res.result.records.iter().map(rec_rid).collect();
                rt.checkpoint().unwrap();
                ids
            };
            let rt = open_persistent(&path);
            chk_cnt(&rt, "SELECT rid FROM docs", 2);
            let exp = [
                r#"{"title":"first","info":{"tag":"a"}}"#,
                r#"{"title":"second","info":{"tag":"b"}}"#,
            ];
            for (id, s) in ids.into_iter().zip(exp) {
                let e = rt.db().store().get("docs", EntityId::new(id)).unwrap();
                let want: JsonValue = crate::json::from_str(s).unwrap();
                assert_eq!(decode_doc_body(&e, bin), want);
            }
            let hits = rt.rows("SELECT title FROM docs WHERE info.tag = 'b'");
            assert_eq!(hits.len(), 1);
            assert_eq!(hits[0].get("title"), Some(&Value::text("second")));
        }
    }
    #[test]
    fn b147e_document_tenant_injection_precedes_body_encoding() {
        use crate::application::entity::CreateDocumentInput;
        use crate::runtime::execution_context::{clear_current_tenant, set_current_tenant};
        let rt = mem_with("CREATE DOCUMENT docs");
        rt.register_tenant_table("docs", "body.tenant_id");
        let insert = |json: &str| {
            let inp = CreateDocumentInput {
                collection: "docs".into(),
                body: crate::json::from_str(json).unwrap(),
                ..Default::default()
            };
            rt.create_document_inner(inp, true, false)
        };
        for bin in [false, true] {
            rt.exec(&format!("SET CONFIG storage.binary_document_body = {bin}"));
            set_current_tenant("alpha".into());
            let inserted = insert(r#"{"title":"item"}"#);
            let mismatch = insert(r#"{"tenant_id":"beta"}"#);
            clear_current_tenant();
            assert!(
                matches!(mismatch, Err(e) if e.to_string().contains("must match active tenant"))
            );
            let body = decode_doc_body(&inserted.unwrap().entity.unwrap(), bin);
            assert_eq!(json_str(&body, "tenant_id"), Some("alpha"));
        }
    }
    #[test]
    fn document_api_and_sql_insert_run_together_on_versioned_documents() {
        use crate::application::entity::CreateDocumentInput;
        use crate::application::ports::RuntimeEntityPort;
        const ROWS: usize = 200;
        let rt = mem_with("CREATE DOCUMENT docs");
        rt.exec("CREATE UNIQUE INDEX docs_k ON docs (k) USING HASH");
        rt.exec("ALTER TABLE docs SET VERSIONED = true");
        let (done, finished) = mpsc::channel();
        for w in 0..4 {
            let (rt, done) = (rt.clone(), done.clone());
            std::thread::spawn(move || {
                for row in 0..ROWS {
                    let body = format!(r#"{{"k":"{w}-{row}"}}"#);
                    let res = if w % 2 == 0 {
                        let inp = CreateDocumentInput {
                            collection: "docs".into(),
                            body: crate::json::from_str(&body).unwrap(),
                            ..Default::default()
                        };
                        rt.create_document(inp).map(drop)
                    } else {
                        rt.execute_query(&format!("INSERT INTO docs DOCUMENT VALUES ({body})"))
                            .map(drop)
                    };
                    res.unwrap();
                }
                done.send(()).unwrap();
            });
        }
        for _ in 0..4 {
            finished.recv_timeout(Duration::from_secs(120)).unwrap();
        }
        chk_cnt(&rt, "SELECT k FROM docs", 4 * ROWS);
    }
    #[test]
    fn b147e_document_conflicts_keep_excluded_fields_and_returning() {
        let rt = mem_with("CREATE DOCUMENT profiles");
        rt.exec("CREATE UNIQUE INDEX profile_email ON profiles (email) USING HASH");
        rt.exec(r#"INSERT INTO profiles DOCUMENT VALUES ({"email":"a","name":"Ada"}),({"email":"b","name":"Ben"})"#);
        let dup = r#"INSERT INTO profiles DOCUMENT VALUES ({"email":"a","name":"ignored"}),({"email":"b","name":"ignored"}) ON CONFLICT (email) DO NOTHING"#;
        chk_aff(&rt, dup, 0);
        let upd = rt.exec(r#"INSERT INTO profiles DOCUMENT VALUES ({"email":"a","name":"Ann"}) ON CONFLICT (email) DO UPDATE SET name = EXCLUDED.name RETURNING email, name"#);
        assert_eq!(upd.affected_rows, 1);
        assert_eq!(upd.result.records[0].get("name"), Some(&Value::text("Ann")));
        let q = "SELECT name FROM profiles WHERE email = 'b'";
        chk_col(&rt, q, "name", Value::text("Ben"));
    }
    thread_local! {
        static INSERT_PAUSE: std::cell::RefCell<Option<(u64, Box<dyn FnOnce()>)>> =
            const { std::cell::RefCell::new(None) };
    }
    pub(super) fn after_batch_insert(rows: u64) {
        INSERT_PAUSE.with(|slot| {
            if slot.borrow().as_ref().is_some_and(|(at, _)| *at == rows) {
                slot.take().unwrap().1();
            }
        });
    }
    fn pause_insert_batch(at: u64, action: impl FnOnce() + 'static) {
        INSERT_PAUSE.with(|slot| *slot.borrow_mut() = Some((at, Box::new(action))));
    }
    mod point_batch;
    fn vector_batch_sql(bad_last: bool) -> String {
        let rows = (0..16)
            .map(|i| {
                let d = if bad_last && i == 15 { "[1]" } else { "[1,0]" };
                format!(r#"({d}, 'item-{i:02}', '{{"category":"batch"}}')"#)
            })
            .collect::<Vec<_>>()
            .join(", ");
        format!("INSERT INTO emb VECTOR (embedding, content, metadata) VALUES {rows} RETURNING *")
    }
    const B143_CREATE: &str = "CREATE VECTOR emb DIM 2 METRIC cosine";
    const B143_READ: &str = "SELECT rid, content FROM emb ORDER BY content";
    const B143_SEARCH: &str =
        "VECTOR SEARCH emb SIMILAR TO [1.0, 0.0] WHERE category = 'batch' MODE EXACT LIMIT 16";
    fn chk_vec(rt: &RedDBRuntime, n: usize) {
        let rows = rt.rows(B143_READ);
        assert_eq!(rows.len(), n);
        for (i, row) in rows.iter().enumerate() {
            let exp = Value::text(format!("item-{i:02}"));
            assert_eq!(row.get("content"), Some(&exp));
        }
        chk_cnt(rt, B143_SEARCH, n);
        if rt.db().turbo_state("emb").is_some() {
            let approx = B143_SEARCH.replace("MODE EXACT", "MODE APPROXIMATE");
            chk_cnt(rt, &approx, n);
        }
    }
    fn chk_turbo(rt: &RedDBRuntime, n: usize) {
        let db = rt.db();
        let state = db.turbo_state("emb").unwrap();
        state.ensure_populated(&db.store(), "emb").unwrap();
        assert_eq!(state.index.read().len(), n);
    }
    #[test]
    fn b143_standard_vector_batch_rolls_back_and_reopens() {
        let (_dir, path) = temp_path("standard.rdb");
        {
            let rt = open_persistent(&path);
            rt.exec(B143_CREATE);
            let db = rt.db();
            let mut c = db.collection_contract("emb").unwrap();
            c.vector_index_strategy = crate::catalog::VectorIndexStrategy::Standard;
            db.save_collection_contract(c).unwrap();
            db.persist_metadata().unwrap();
            assert!(db.turbo_state("emb").is_none());
            assert!(rt.execute_query(&vector_batch_sql(true)).is_err());
            chk_vec(&rt, 0);
            fail_next_wal(&rt);
            let good = vector_batch_sql(false);
            assert!(rt.execute_query(&good).is_err());
            chk_vec(&rt, 0);
            rt.exec(&good);
            chk_vec(&rt, 16);
            rt.checkpoint().unwrap();
        }
        let rt = open_persistent(&path);
        assert!(rt.db().turbo_state("emb").is_none());
        chk_vec(&rt, 16);
    }
    #[test]
    fn b143_bad_last_dimension_and_failed_append_leave_no_prefix() {
        let (_dir, path) = temp_path("rollback.rdb");
        {
            let rt = open_persistent(&path);
            rt.exec(B143_CREATE);
            pause_insert_batch(1, || panic!());
            chk_err(&rt, &vector_batch_sql(true), "vector dimension mismatch");
            INSERT_PAUSE.with(|s| assert!(s.take().is_some()));
            chk_vec(&rt, 0);
            fail_next_wal(&rt);
            let good = vector_batch_sql(false);
            chk_err(&rt, &good, "injected deferred WAL append failure");
            assert_eq!(rt.snapshot_manager().oldest_active_xid(), None);
            chk_vec(&rt, 0);
            chk_turbo(&rt, 0);
            rt.checkpoint().unwrap();
        }
        let rt = open_persistent(&path);
        chk_vec(&rt, 0);
        chk_turbo(&rt, 0);
    }
    #[test]
    fn b143_vector_batch_shares_xid_and_isolates_repeatable_read() {
        let (_dir, path) = temp_path("visibility.rdb");
        {
            let rt = open_persistent(&path);
            rt.exec(B143_CREATE);
            let ((paused, ready), (resume, wait)) = (mpsc::channel(), mpsc::channel());
            let writer = rt.clone();
            let handle = std::thread::spawn(move || {
                set_current_connection_id(143_001);
                pause_insert_batch(8, move || {
                    paused.send(()).unwrap();
                    wait.recv_timeout(Duration::from_secs(30)).unwrap();
                });
                writer.exec(&vector_batch_sql(false))
            });
            ready.recv_timeout(Duration::from_secs(30)).unwrap();
            rt.exec("BEGIN ISOLATION LEVEL REPEATABLE READ");
            chk_vec(&rt, 0);
            chk_turbo(&rt, 0);
            resume.send(()).unwrap();
            let res = handle.join().unwrap();
            assert_eq!((res.affected_rows, res.result.records.len()), (16, 16));
            let (mut xids, store) = (std::collections::HashSet::new(), rt.db().store());
            for (i, rec) in res.result.records.iter().enumerate() {
                let exp = Value::text(format!("item-{i:02}"));
                assert_eq!(rec.get("content"), Some(&exp));
                let row = store.get("emb", EntityId::new(rec_rid(rec))).unwrap();
                assert_ne!(row.xmin, 0);
                xids.insert(row.xmin);
            }
            assert_eq!(xids.len(), 1);
            chk_vec(&rt, 0);
            rt.exec("COMMIT");
            chk_vec(&rt, 16);
            rt.checkpoint().unwrap();
        }
        chk_vec(&open_persistent(&path), 16);
    }
    #[test]
    fn b143_vector_process_exit_recovers_only_committed_batches() {
        const CHILD: &str = "REDDB_TEST_B143_VECTOR_EXIT";
        if let Some(root) = std::env::var_os(CHILD) {
            let root = std::path::PathBuf::from(root);
            let at: u64 = std::fs::read_to_string(root.join("exit-after"))
                .unwrap()
                .parse()
                .unwrap();
            let rt = open_persistent(&root.join("crash.rdb"));
            rt.exec(B143_CREATE);
            rt.checkpoint().unwrap();
            if at != 0 {
                pause_insert_batch(at, || std::process::exit(73));
            }
            rt.exec(&vector_batch_sql(false));
            std::process::exit(74);
        }
        let test =
            "runtime::impl_dml::tests::b143_vector_process_exit_recovers_only_committed_batches";
        for at in [1, 8, 15, 16, 0] {
            let dir = tempfile::tempdir().unwrap();
            std::fs::write(dir.path().join("exit-after"), at.to_string()).unwrap();
            let exe = std::env::current_exe().unwrap();
            let child = std::process::Command::new(exe)
                .args(["--exact", test, "--test-threads=1"])
                .env(CHILD, dir.path())
                .output()
                .unwrap();
            assert_eq!(child.status.code(), Some(if at == 0 { 74 } else { 73 }));
            let rt = open_persistent(&dir.path().join("crash.rdb"));
            let exp = if at == 0 { 16 } else { 0 };
            chk_vec(&rt, exp);
            chk_turbo(&rt, exp);
        }
    }
    #[test]
    fn b143_primary_vector_batch_publishes_one_logical_transaction() {
        use crate::replication::cdc::{ChangeOperation, ChangeRecord};
        let (_dir, path) = temp_path("primary.rdb");
        let rt = open_primary(&path);
        rt.exec(B143_CREATE);
        let primary = rt.primary_replication().unwrap();
        let start = primary.current_logical_lsn();
        let (bad, good) = (vector_batch_sql(true), vector_batch_sql(false));
        let chk_clean = || {
            assert_eq!(primary.current_logical_lsn(), start);
            assert!(rt.current_xid().is_none());
            chk_vec(&rt, 0);
        };
        chk_err(&rt, &bad, "vector dimension mismatch");
        chk_clean();
        fail_next_wal(&rt);
        chk_err(&rt, &good, "injected deferred WAL append failure");
        chk_clean();
        chk_turbo(&rt, 0);
        let obs = primary.clone();
        pause_insert_batch(8, move || assert_eq!(obs.current_logical_lsn(), start));
        let res = rt.exec(&good);
        assert_eq!((res.affected_rows, res.result.records.len()), (16, 16));
        assert!(rt.current_xid().is_none() && primary.current_logical_lsn() == start + 1);
        primary.sync_durable_projections().unwrap();
        let recs = primary
            .logical_wal_spool
            .as_ref()
            .unwrap()
            .read_since(start, 20)
            .unwrap();
        assert_eq!(recs.len(), 1);
        let tx = ChangeRecord::decode(&recs[0].1).unwrap();
        assert_eq!(tx.operation, ChangeOperation::Transaction);
        let members = tx.refresh_records.as_ref().unwrap();
        assert_eq!(members.len(), 16);
        let mut ids = std::collections::HashSet::new();
        for raw in members {
            let rec = ChangeRecord::decode(raw).unwrap();
            assert_eq!(
                (rec.operation, rec.collection.as_str()),
                (ChangeOperation::Insert, "emb")
            );
            assert!(ids.insert(rec.entity_id));
        }
        chk_turbo(&rt, 16);
        chk_vec(&rt, 16);
    }
    #[test]
    fn b143_explicit_transaction_retains_vector_batch_ownership() {
        let rt = mem_with(B143_CREATE);
        rt.exec("BEGIN");
        let xid = rt.current_xid().unwrap();
        rt.exec(&vector_batch_sql(false));
        assert_eq!(rt.current_xid(), Some(xid));
        chk_vec(&rt, 16);
        rt.exec("ROLLBACK");
        chk_vec(&rt, 0);
    }
    fn vectors_from_east_to_north(rt: &RedDBRuntime) {
        rt.exec(B143_CREATE);
        let rows: Vec<_> = (0..200)
            .map(|i| {
                let (y, x) = (i as f32 * 0.0078).sin_cos();
                format!("([{x}, {y}], 'v-{i}')")
            })
            .collect();
        let joined = rows.join(", ");
        rt.exec(&format!(
            "INSERT INTO emb VECTOR (embedding, content) VALUES {joined}"
        ));
        assert!(nearest_to_west(rt).starts_with("v-1"));
    }
    fn nearest_to_west(rt: &RedDBRuntime) -> String {
        let sql = "VECTOR SEARCH emb SIMILAR TO [-1, 0] MODE APPROXIMATE LIMIT 1";
        match rt.rows(sql)[0].get("content") {
            Some(Value::Text(c)) => c.to_string(),
            other => panic!("{other:?}"),
        }
    }
    #[test]
    fn approximate_search_finds_a_changed_vector() {
        use crate::application::ports::RuntimeEntityPort;
        let rt = RedDBRuntime::mem();
        vectors_from_east_to_north(&rt);
        let id = rec_rid(&rt.rows("SELECT rid FROM emb WHERE content = 'v-0'")[0]);
        let payload = crate::json::from_str(r#"{ "fields": { "dense": [-1.0, 0.0] } }"#).unwrap();
        rt.patch_entity(crate::application::entity::PatchEntityInput {
            collection: "emb".into(),
            id: EntityId::new(id),
            payload,
            operations: Vec::new(),
        })
        .unwrap();
        assert_eq!(nearest_to_west(&rt), "v-0");
    }
    #[test]
    fn a_vector_write_waits_for_the_disk_once() {
        let (dir, path) = temp_path("one_wait.rdb");
        let insert = |rows: std::ops::Range<usize>| {
            let vals = rows
                .map(|i| format!(r#"([1,0], 'item-{i:02}', '{{"category":"batch"}}')"#))
                .collect::<Vec<_>>()
                .join(", ");
            format!("INSERT INTO emb VECTOR (embedding, content, metadata) VALUES {vals}")
        };
        {
            let rt = open_persistent(&path);
            rt.exec(B143_CREATE);
            assert!(rt.db().turbo_state("emb").is_some());
            for w in rt.db().turbo_rebuild_workers.lock().drain(..) {
                w.join().unwrap();
            }
            let store = rt.db().store();
            let waits = |stmts: &[String]| {
                let before = store.wal_fsync_count();
                for sql in stmts {
                    rt.exec(sql);
                }
                store.wal_fsync_count() - before
            };
            assert_eq!(waits(&[insert(0..1)]), 1);
            assert_eq!(waits(&[insert(1..4)]), 1);
            let tx = [
                "BEGIN".into(),
                insert(4..8),
                insert(8..9),
                insert(9..16),
                "COMMIT".into(),
            ];
            assert_eq!(waits(&tx), 1);
            chk_vec(&rt, 16);
            chk_turbo(&rt, 16);
            rt.exec("BEGIN");
            rt.exec(&insert(16..20));
            rt.exec("ROLLBACK");
            chk_vec(&rt, 16);
            std::mem::forget(rt);
        }
        let copy = dir.path().join("after_a_crash");
        copy_dir_files(dir.path(), &copy);
        let rt = open_persistent(&copy.join("one_wait.rdb"));
        chk_vec(&rt, 16);
        chk_turbo(&rt, 16);
    }
    #[test]
    fn a_log_record_of_an_older_version_does_not_replace_a_vector() {
        use crate::storage::wal::WalWriter;
        let (dir, path) = temp_path("older.rdb");
        let id = {
            let rt = open_persistent(&path);
            rt.exec(B143_CREATE);
            rt.exec("INSERT INTO emb VECTOR (embedding, content) VALUES ([1, 0], 'east')");
            let id = rec_rid(&rt.rows("SELECT rid FROM emb")[0]);
            std::mem::forget(rt);
            id
        };
        let copy = dir.path().join("after_a_crash");
        copy_dir_files(dir.path(), &copy);
        let path = copy.join("older.rdb");
        let mut log = WalWriter::open(&reddb_file::unified_wal_path(&path)).unwrap();
        let rec = WalRecord::VectorInsert {
            collection: "emb".into(),
            entity_id: id,
            vector: vec![-1.0, 0.0],
        };
        log.append(&rec).unwrap();
        log.sync().unwrap();
        drop(log);
        let rt = open_persistent(&path);
        chk_turbo(&rt, 1);
        let state = rt.db().turbo_state("emb").unwrap();
        let metric = crate::storage::engine::distance::DistanceMetric::Cosine;
        let nearest = state.index.read().search(&[1.0, 0.0], 1, metric);
        assert_eq!(nearest[0].entity_id.raw(), id);
        assert!(nearest[0].score > 0.5);
    }
    #[test]
    fn b89_vector_insert_rejects_unpersisted_columns_before_first_write() {
        let (_dir, path) = temp_path("b89_reject.rdb");
        {
            let rt = open_primary_replica_dev(&path);
            rt.exec("CREATE VECTOR v DIM 2 METRIC cosine");
            for bad in [
                "INSERT INTO v VECTOR (embedding, content, id) VALUES ([1, 0], 'alpha', 900001) RETURNING *",
                "INSERT INTO v VECTOR (embedding, content, region) VALUES ([1, 0], 'alpha', 'west')",
                "INSERT INTO v VECTOR (embedding, content, id) VALUES ([1, 0], 'alpha', 900001), ([0, 1], 'beta', 1030)",
                "INSERT INTO v VECTOR (dense, embedding, content) VALUES ([1, 0], [0, 1], 'dup')",
                "INSERT INTO v VECTOR (embedding, content, content) VALUES ([1, 0], 'a', 'b')",
            ] {
                assert!(matches!(rt.exec_err(bad), crate::RedDBError::InvalidOperation(_)));
            }
            chk_cnt(&rt, "SELECT rid FROM v", 0);
            rt.checkpoint().unwrap();
        }
        chk_cnt(&open_primary_replica_dev(&path), "SELECT rid FROM v", 0);
    }
    #[test]
    fn b89_vector_insert_returning_persisted_fields_and_rid_consistency_across_reopen() {
        let (_dir, path) = temp_path("b89_valid.rdb");
        let (rid1, rid2) = {
            let rt = open_primary_replica_dev(&path);
            rt.exec("CREATE VECTOR v DIM 2 METRIC cosine");
            let r1 = rt.rows(r#"INSERT INTO v VECTOR (embedding, content, metadata) VALUES ([1, 0], 'alpha', '{"region":"west"}') RETURNING *"#);
            assert_eq!(r1.len(), 1);
            assert_eq!(r1[0].get("content"), Some(&Value::text("alpha")));
            assert!(r1[0].get("id").is_none() && r1[0].get("region").is_none());
            let rid1 = rec_rid(&r1[0]);
            let r2 = rt.rows(r#"INSERT INTO v VECTOR (embedding, content, metadata) VALUES ([0, 1], 'beta', '{"region":"east"}') RETURNING *"#);
            assert_eq!(r2.len(), 1);
            assert_eq!(r2[0].get("content"), Some(&Value::text("beta")));
            let rid2 = rec_rid(&r2[0]);
            assert_ne!(rid1, rid2);
            rt.checkpoint().unwrap();
            (rid1, rid2)
        };
        {
            let rt = open_primary_replica_dev(&path);
            for (rid, label) in [(rid1, "alpha"), (rid2, "beta")] {
                let q = rt.rows(&format!("SELECT rid, content FROM v WHERE rid = {rid}"));
                assert_eq!(q.len(), 1);
                assert_eq!(q[0].get("content"), Some(&Value::text(label)));
            }
            chk_aff(&rt, &format!("DELETE FROM v WHERE rid = {rid1}"), 1);
            rt.checkpoint().unwrap();
        }
        let rt = open_primary_replica_dev(&path);
        let rem = rt.rows("SELECT rid, content FROM v ORDER BY content");
        assert_eq!(rem.len(), 1);
        assert_eq!(rem[0].get("content"), Some(&Value::text("beta")));
        assert_eq!(rem[0].get("rid"), Some(&Value::UnsignedInteger(rid2)));
    }
}
