//! Logical replication helpers shared by replica apply and point-in-time restore.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Condvar, Mutex};

use crate::api::{RedDBError, RedDBResult};
use crate::application::entity::metadata_from_json;
use crate::replication::cdc::{
    change_record_from_entity, wire_json_to_server_json, ChangeOperation, ChangeRecord,
    RangeAdmitError, RangeAuthority,
};
use crate::replication::fence::{FenceVerdict, SharedTermStore, TermFence};
use crate::runtime::continuous_materialized_view as materialized_view;
use crate::runtime::keyword_columns;
use crate::storage::timeseries::hypertable::RowTime;
use crate::storage::unified::store::RangeCursor;
use crate::storage::unified::{DeferredStoreWalActions, Metadata};
use crate::storage::{EntityId, EntityKind, RedDB, UnifiedEntity, UnifiedStore};
use reddb_engine::storage::store_wal::StoreWalAction;

// Checkpoints upgrade each peer independently. The range payload must carry
// its own codec version even when the receiver still stores v11 pages.
pub(crate) use reddb_wire::replication::change_record::{
    OP_DEDUP_SYSTEM_COLLECTION, RANGE_METRICS_KIND,
};
pub(crate) const RANGE_METRICS_FORMAT: u32 = reddb_file::native_store::STORE_VERSION_V14;

/// Strictly verify an op-dedup replication record before mutating storage or WAL.
///
/// Enforces canonical key syntax, matching `range_id`, BLAKE3 record checksum,
/// and exact `client_op_id` parity between the wire key and decoded record body.
fn decode_and_verify_op_dedup_record<'a>(
    record: &'a ChangeRecord,
    range_fence: Option<&RangeAuthority>,
) -> RedDBResult<(&'a str, u64, crate::cluster::op_dedup::OpDedupRecord)> {
    let (target_collection, range_id, bytes) = record.op_dedup_payload().ok_or_else(|| {
        RedDBError::InvalidOperation("invalid op-dedup replication record payload or key".into())
    })?;
    if let Some(fence) = range_fence {
        if fence.range_id != range_id {
            return Err(RedDBError::InvalidOperation(format!(
                "op-dedup record range {range_id} does not match range fence {}",
                fence.range_id
            )));
        }
    }
    let decoded = crate::cluster::op_dedup::decode_record(bytes).map_err(|err| {
        RedDBError::InvalidOperation(format!("invalid op-dedup record checksum or codec: {err}"))
    })?;
    let expected_key = format!(
        "{range_id}/{target_collection}/op/{}",
        decoded.operation_id.client_op_id
    );
    if record.metadata.as_ref().and_then(|value| value.as_str()) != Some(expected_key.as_str()) {
        return Err(RedDBError::InvalidOperation(
            "op-dedup replication key does not match decoded client_op_id".into(),
        ));
    }
    Ok((target_collection, range_id, decoded))
}

/// Resolve the user collection name whose `RangeCursor` tracks `record`.
///
/// For op-dedup records, resolves to the target user collection rather than
/// `red.cluster.op_dedup`. For `Transaction` envelopes whose outer `collection`
/// is empty, resolves from the first member record.
fn range_cursor_collection_for_record<'a>(
    record: &'a ChangeRecord,
    tx_members: Option<&'a [ChangeRecord]>,
) -> &'a str {
    if record.collection == OP_DEDUP_SYSTEM_COLLECTION {
        if let Some((target_collection, _, _)) = record.op_dedup_payload() {
            return target_collection;
        }
    }
    if record.operation == ChangeOperation::Transaction && record.collection.is_empty() {
        if let Some(members) = tx_members {
            for member in members {
                if member.collection == OP_DEDUP_SYSTEM_COLLECTION {
                    if let Some((target_collection, _, _)) = member.op_dedup_payload() {
                        return target_collection;
                    }
                } else if !member.collection.is_empty() {
                    return member.collection.as_str();
                }
            }
        }
    }
    record.collection.as_str()
}

pub(crate) type ReplicaProgressPublisher<'a> =
    dyn FnMut(DeferredStoreWalActions) -> RedDBResult<()> + 'a;

#[derive(Default)]
struct ReplayUndo {
    replacements: Vec<(String, UnifiedEntity, Option<Metadata>)>,
    indexes: Vec<(String, Vec<UnifiedEntity>, Vec<UnifiedEntity>)>,
    track_insertions: bool,
}

impl ReplayUndo {
    fn publish<T>(&self, publish: impl FnOnce() -> T) -> T {
        if self.replacements.is_empty() {
            publish()
        } else {
            UnifiedStore::without_deferred_fsyncs(publish)
        }
    }

    fn remember(
        &mut self,
        store: &UnifiedStore,
        collection: &str,
        row: &UnifiedEntity,
    ) -> RedDBResult<()> {
        let metadata = store.try_get_metadata(collection, row.id, usize::MAX)?;
        self.replacements
            .push((collection.to_owned(), row.clone(), metadata));
        Ok(())
    }

    fn restore(self, db: &RedDB, runtime: Option<&crate::RedDBRuntime>) -> RedDBResult<()> {
        let store = db.store();
        let mut failure = None;
        for (collection, row, metadata) in self.replacements.into_iter().rev() {
            let before = StoreWalAction::upsert_entity(
                &collection,
                &row,
                metadata.as_ref(),
                store.format_version(),
            );
            match store.rollback_staged_keyed_row(&collection, row.id, Some(&before)) {
                Ok(()) => db.refresh_turbo_vector(&collection, &row),
                Err(error) => {
                    if let Some(runtime) = runtime {
                        let indexes = runtime.index_store_ref();
                        for index in indexes.list_indices(&collection) {
                            indexes.drop_index(&index.name, &collection);
                        }
                    }
                    failure.get_or_insert(RedDBError::from(error));
                }
            }
        }
        if let Some(runtime) = runtime {
            let indexes = runtime.index_store_ref();
            for (collection, previous, current) in self.indexes.into_iter().rev() {
                let restored = current
                    .iter()
                    .try_for_each(|row| {
                        indexes.index_entity_delete(
                            &collection,
                            row.id,
                            &crate::runtime::index_fields_snapshot(row),
                        )
                    })
                    .and_then(|()| {
                        previous.iter().try_for_each(|row| {
                            indexes.index_entity_insert(
                                &collection,
                                row.id,
                                &crate::runtime::index_fields_snapshot(row),
                            )
                        })
                    });
                if let Err(error) = restored {
                    for index in indexes.list_indices(&collection) {
                        indexes.drop_index(&index.name, &collection);
                    }
                    failure.get_or_insert(RedDBError::Internal(error));
                }
            }
        }
        failure.map_or(Ok(()), Err)
    }

    fn remove_insertions(
        store: &UnifiedStore,
        collections: &[&str],
        inserted: Vec<(String, Vec<EntityId>)>,
    ) -> RedDBResult<()> {
        let mut failure = None;
        for (collection, ids) in inserted {
            if collections.binary_search(&collection.as_str()).is_err() {
                continue;
            }
            for id in ids {
                if let Err(error) = store.rollback_staged_keyed_row(&collection, id, None) {
                    failure.get_or_insert(RedDBError::from(error));
                }
            }
            if let Some(manager) = store.get_collection(&collection) {
                if let Err(error) = manager.force_seal() {
                    failure.get_or_insert_with(|| RedDBError::Internal(error.to_string()));
                }
            }
        }
        failure.map_or(Ok(()), Err)
    }
}

#[derive(Default, serde::Deserialize, serde::Serialize)]
pub(crate) struct CatalogCreateOptions {
    pub owner: Option<String>,
    pub tenant_column: Option<String>,
    pub partition: Option<(String, String)>,
    #[serde(default)]
    pub default_ttl_ms: Option<u64>,
}

#[derive(Debug, Clone, Default, serde::Deserialize, serde::Serialize)]
pub(crate) struct ReplicatedIndexSpec {
    pub name: String,
    pub table: String,
    pub columns: Vec<String>,
    pub method: String,
    pub unique: bool,
    #[serde(default)]
    pub drop: bool,
}

fn decode_replicated_index(db: &RedDB, record: &ChangeRecord) -> RedDBResult<ReplicatedIndexSpec> {
    let invalid = || {
        RedDBError::InvalidOperation(format!(
            "invalid replicated {} payload",
            record.operation.as_wire_str()
        ))
    };
    if db.options().read_only
        || record.collection.is_empty()
        || crate::runtime::is_system_schema_name(&record.collection)
    {
        return Err(invalid());
    }
    let metadata = record.metadata.clone().ok_or_else(invalid)?;
    let spec: ReplicatedIndexSpec = ::serde_json::from_value(metadata).map_err(|_| invalid())?;
    if spec.name.is_empty()
        || spec.table.is_empty()
        || spec.table != record.collection
        || (!spec.drop && spec.columns.is_empty())
    {
        return Err(invalid());
    }
    Ok(spec)
}

fn decode_catalog_create(
    db: &RedDB,
    record: &ChangeRecord,
) -> RedDBResult<(crate::physical::CollectionContract, CatalogCreateOptions)> {
    use crate::catalog::CollectionModel;

    let invalid = || {
        RedDBError::InvalidOperation(format!(
            "invalid replicated {} contract",
            record.operation.as_wire_str()
        ))
    };
    if db.options().read_only
        || record.collection.is_empty()
        || crate::runtime::is_system_schema_name(&record.collection)
    {
        return Err(invalid());
    }
    let (expect_table, model, options) = match record.operation {
        ChangeOperation::CreateKv => {
            let owner = record
                .metadata
                .as_ref()
                .map(|value| {
                    value
                        .as_str()
                        .filter(|text| !text.is_empty())
                        .map(str::to_owned)
                        .ok_or_else(invalid)
                })
                .transpose()?;
            (
                false,
                CollectionModel::KV,
                CatalogCreateOptions {
                    owner,
                    ..Default::default()
                },
            )
        }
        ChangeOperation::CreateTenantTable => {
            let metadata = record.metadata.clone().ok_or_else(invalid)?;
            let options: CatalogCreateOptions =
                ::serde_json::from_value(metadata).map_err(|_| invalid())?;
            if options.tenant_column.as_deref().is_none_or(str::is_empty)
                || options.owner.as_deref().is_some_and(str::is_empty)
                || options.partition.as_ref().is_some_and(|(kind, column)| {
                    !matches!(kind.as_str(), "range" | "list" | "hash") || column.is_empty()
                })
            {
                return Err(invalid());
            }
            (true, CollectionModel::TABLE, options)
        }
        ChangeOperation::CreateTable => {
            let options: CatalogCreateOptions = match record.metadata.clone() {
                Some(metadata) => ::serde_json::from_value(metadata).map_err(|_| invalid())?,
                None => CatalogCreateOptions::default(),
            };
            if options.owner.as_deref().is_some_and(str::is_empty)
                || options.tenant_column.as_deref().is_some_and(str::is_empty)
                || options.partition.as_ref().is_some_and(|(kind, column)| {
                    !matches!(kind.as_str(), "range" | "list" | "hash") || column.is_empty()
                })
            {
                return Err(invalid());
            }
            (true, CollectionModel::TABLE, options)
        }
        _ => return Err(invalid()),
    };
    let bytes = record.entity_bytes.as_deref().ok_or_else(invalid)?;
    let mut contracts =
        crate::physical::deserialize_collection_contracts(bytes).map_err(|_| invalid())?;
    let contract = contracts.pop().ok_or_else(invalid)?;
    let model_ok = if expect_table {
        contract.declared_model.is_table()
    } else {
        contract.declared_model == model
    };
    if !contracts.is_empty() || contract.name != record.collection || !model_ok {
        return Err(invalid());
    }
    Ok((contract, options))
}

pub(crate) fn validate_catalog_create(db: &RedDB, record: &ChangeRecord) -> RedDBResult<()> {
    if record.operation == ChangeOperation::CreateIndex {
        let _ = decode_replicated_index(db, record)?;
        return Ok(());
    }
    let (contract, options) = decode_catalog_create(db, record)?;
    catalog_already_installed(db, &contract, &options)?;
    Ok(())
}

pub(crate) fn apply_catalog_create(db: &RedDB, record: &ChangeRecord) -> RedDBResult<()> {
    if record.operation == ChangeOperation::AccessRules {
        return crate::runtime::access_rules::apply(db, record);
    }
    if record.operation == ChangeOperation::CreateIndex {
        let spec = decode_replicated_index(db, record)?;
        if let Some(runtime) = db
            .runtime
            .get()
            .and_then(crate::runtime::WeakRuntime::upgrade)
        {
            // The primary already built and registered the index locally before
            // enqueuing the CreateIndex record (and still holds the collection
            // topology write lock); only replicas/restore paths need to build it.
            if runtime.primary_replication().is_none() {
                if spec.drop {
                    runtime.apply_replicated_drop_index(&spec)?;
                } else {
                    runtime.apply_replicated_create_index(&spec)?;
                }
            }
        }
        return Ok(());
    }
    let (contract, options) = decode_catalog_create(db, record)?;
    let pk_columns = contract
        .table_def
        .as_ref()
        .map(|table| table.primary_key.clone())
        .unwrap_or_default();
    let tenant_column = options.tenant_column.clone();
    let runtime = db
        .runtime
        .get()
        .and_then(crate::runtime::WeakRuntime::upgrade);
    {
        let store = db.store();
        let _publication = store.vault_publication_lock.lock();
        let name = &record.collection;
        let exists = catalog_already_installed(db, &contract, &options)?;
        if let Some(column) = &options.tenant_column {
            // Replay can resume from a crash after the marker became durable.
            // Publish the live policy before the collection can receive rows.
            if !exists {
                store.try_set_config_tree(
                    &format!("tenant_tables.{name}.column"),
                    &crate::json!(column),
                )?;
            }
            if let Some(runtime) = &runtime {
                // The definition of the table comes after this.
                let declared = keyword_columns::column_names(&contract);
                let column = keyword_columns::declared_tenant_column(declared, column);
                runtime.install_tenant_policy(name, &column);
            }
        }
        if !exists {
            // Install ownership and the model before exposing the collection.
            // After a crash, either metadata write may already be durable.
            if let Some(runtime) = &runtime {
                runtime.sync_table_masking_from_contract(&contract);
            }
            let created_at = contract.created_at_unix_ms;
            crate::runtime::set_collection_tenant(&store, name, options.owner, created_at)?;
            if let Some((kind, column)) = options.partition {
                store.try_set_config_tree(
                    &format!("partition.{name}"),
                    &crate::json!({"by": kind, "column": column}),
                )?;
            }
            if let Some(default_ttl_ms) = options.default_ttl_ms {
                db.set_collection_default_ttl_ms(name, default_ttl_ms);
            }
            let columns: Vec<_> = contract
                .declared_columns
                .iter()
                .map(|column| column.name.clone())
                .collect();
            db.save_received_contract(contract)
                .map_err(|error| RedDBError::Internal(error.to_string()))?;
            store
                .create_collection(name)
                .map_err(|error| RedDBError::Internal(error.to_string()))?;
            if !columns.is_empty() {
                store
                    .get_collection(name)
                    .expect("created collection")
                    .set_column_schema_if_empty(columns);
            }
        }
        db.persist_metadata()
            .map_err(|error| RedDBError::Internal(error.to_string()))?;
    }
    if let Some(runtime) = runtime {
        // On a primary, execute_create_table installs PK and tenant indexes
        // right after releasing vault_publication_lock. On replicas/restore,
        // install them here so point lookups use O(1) indexes instead of scans.
        if runtime.primary_replication().is_none() {
            if !pk_columns.is_empty() {
                runtime.ensure_primary_key_index(&record.collection, &pk_columns);
            }
            if let Some(column) = &tenant_column {
                runtime.ensure_tenant_index(&record.collection, column);
            }
        }
        runtime.invalidate_result_cache_process_only();
    }
    Ok(())
}

/// Under the storage publication fence, distinguish an idempotent delivery
/// from a conflicting name or owner. Check on the primary before outbox admission.
fn catalog_already_installed(
    db: &RedDB,
    contract: &crate::physical::CollectionContract,
    options: &CatalogCreateOptions,
) -> RedDBResult<bool> {
    use reddb_engine::catalog::codec::collection_contract_to_json;
    let name = &contract.name;
    let exists = db.store().get_collection(name).is_some();
    let saved = db.collection_contract(name);
    // After a restart a replica can receive CREATE again when it already has a
    // later ALTER of the same table, or a later table with the same name. That
    // ALTER, or the DROP in between, is on its way too.
    if exists
        && saved.as_ref().is_some_and(|saved| {
            (saved.created_at_unix_ms, saved.version)
                > (contract.created_at_unix_ms, contract.version)
        })
    {
        return Ok(true);
    }
    let owner = db
        .store()
        .try_get_config(&format!("collection_tenants.{name}"))?
        .filter(|value| !matches!(value, reddb_types::Value::Null));
    let mut tenant_conflict = false;
    if let Some(column) = &options.tenant_column {
        let marker = db
            .store()
            .try_get_config(&format!("tenant_tables.{name}.column"))?
            .filter(|value| !matches!(value, reddb_types::Value::Null));
        tenant_conflict = (exists || marker.is_some())
            && marker != Some(reddb_types::Value::text(column.as_str()));
    }
    if saved.as_ref().is_some_and(|saved| {
        collection_contract_to_json(saved) != collection_contract_to_json(contract)
    }) || (exists && saved.is_none())
        // Without the collection, this is the owner of one that was dropped.
        || (exists && owner != options.owner.as_deref().map(reddb_types::Value::text))
        || tenant_conflict
    {
        return Err(RedDBError::InvalidOperation(format!(
            "replicated collection creation conflicts with {name}"
        )));
    }
    Ok(exists)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ApplyMode {
    Replica,
    Restore,
}

/// PLAN.md Phase 11.5 — counters the replica apply loop bumps when an
/// invariant breaks. Surfaced via `reddb_replica_apply_errors_total`.
/// Decode errors aren't strictly apply errors but they share the same
/// observability lane so dashboards alert on "replica is ingesting
/// trash from primary regardless of cause".
#[derive(Debug, Default)]
pub struct ReplicaApplyMetrics {
    #[cfg(test)]
    transaction_member_barrier: Mutex<Option<std::sync::Arc<std::sync::Barrier>>>,
    pub gap_total: std::sync::atomic::AtomicU64,
    pub divergence_total: std::sync::atomic::AtomicU64,
    pub apply_error_total: std::sync::atomic::AtomicU64,
    pub decode_error_total: std::sync::atomic::AtomicU64,
    /// Issue #814 — a delete (or other apply) that found no target on the
    /// replica: a missing collection or a missing entity. Non-fatal (the
    /// LSN chain still advances so idempotent re-pull converges, see
    /// #813), but recorded so a missed delete that drives collection-count
    /// drift leaves a trail instead of being swallowed by `let _ =`.
    pub apply_miss_total: std::sync::atomic::AtomicU64,
    /// Issue #835 — a record carrying a term *behind* the replica's current
    /// term was fenced at the apply boundary (a returning ex-primary on a
    /// stale term). Fail-closed: the record is rejected and the LSN/term
    /// chain does not advance, so the deposed primary cannot move any
    /// watermark until it re-syncs under the new term.
    pub fenced_total: std::sync::atomic::AtomicU64,
    /// Issue #1242 — entity-payload bytes from successfully applied WAL
    /// records (entity_bytes for insert/update, refresh payload for
    /// refresh; deletes carry no payload and contribute 0). Monotonic
    /// within one process lifetime; reset-aware for readers after restart.
    /// Surfaced via `reddb_replication_apply_bytes_total`.
    pub bytes_applied_total: std::sync::atomic::AtomicU64,
    /// Issue #1242 — count of WAL records successfully applied (Applied
    /// outcome only; Idempotent and Skipped are excluded). Monotonic
    /// within one process lifetime. Surfaced via
    /// `reddb_replication_apply_records_total`.
    pub records_applied_total: std::sync::atomic::AtomicU64,
}

impl ReplicaApplyMetrics {
    pub fn record(&self, kind: ApplyErrorKind) {
        use std::sync::atomic::Ordering::Relaxed;
        match kind {
            ApplyErrorKind::Gap => {
                self.gap_total.fetch_add(1, Relaxed);
            }
            ApplyErrorKind::Divergence => {
                self.divergence_total.fetch_add(1, Relaxed);
            }
            ApplyErrorKind::Apply => {
                self.apply_error_total.fetch_add(1, Relaxed);
            }
            ApplyErrorKind::Decode => {
                self.decode_error_total.fetch_add(1, Relaxed);
            }
            ApplyErrorKind::Miss => {
                self.apply_miss_total.fetch_add(1, Relaxed);
            }
            ApplyErrorKind::Fenced => {
                self.fenced_total.fetch_add(1, Relaxed);
            }
        }
    }

    pub fn snapshot(&self) -> [(ApplyErrorKind, u64); 6] {
        use std::sync::atomic::Ordering::Relaxed;
        [
            (ApplyErrorKind::Gap, self.gap_total.load(Relaxed)),
            (
                ApplyErrorKind::Divergence,
                self.divergence_total.load(Relaxed),
            ),
            (ApplyErrorKind::Apply, self.apply_error_total.load(Relaxed)),
            (
                ApplyErrorKind::Decode,
                self.decode_error_total.load(Relaxed),
            ),
            (ApplyErrorKind::Miss, self.apply_miss_total.load(Relaxed)),
            (ApplyErrorKind::Fenced, self.fenced_total.load(Relaxed)),
        ]
    }

    /// Issue #1242 — throughput snapshot: `(bytes_applied_total,
    /// records_applied_total)`. Both are monotonic within a process
    /// lifetime and zero after restart, so callers that track rate must
    /// detect a reset (new value < prior value) and treat it as a restart.
    pub fn snapshot_throughput(&self) -> (u64, u64) {
        use std::sync::atomic::Ordering::Relaxed;
        (
            self.bytes_applied_total.load(Relaxed),
            self.records_applied_total.load(Relaxed),
        )
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ApplyErrorKind {
    Gap,
    Divergence,
    Apply,
    Decode,
    /// Issue #814 — apply ran against a missing target (delete on an
    /// absent collection/entity). Non-fatal divergence signal.
    Miss,
    /// Issue #835 — a record from a term behind the replica's current term
    /// was fenced at the apply boundary (a stale ex-primary). Fail-closed.
    Fenced,
}

impl ApplyErrorKind {
    pub fn label(self) -> &'static str {
        match self {
            Self::Gap => "gap",
            Self::Divergence => "divergence",
            Self::Apply => "apply",
            Self::Decode => "decode",
            Self::Miss => "apply_miss",
            Self::Fenced => "fenced",
        }
    }
}

impl LogicalApplyError {
    pub fn kind(&self) -> ApplyErrorKind {
        match self {
            Self::Gap { .. } => ApplyErrorKind::Gap,
            Self::Divergence { .. } => ApplyErrorKind::Divergence,
            Self::Apply { .. } => ApplyErrorKind::Apply,
            Self::StaleTermFenced { .. } => ApplyErrorKind::Fenced,
            Self::RangeFenced { .. } => ApplyErrorKind::Fenced,
        }
    }
}

/// Outcome of a single `apply` call. `Applied` advances the chain;
/// `Idempotent` and `Skipped` are no-ops (we already saw an
/// equal-or-newer LSN). `Gap` and `Divergence` (returned via
/// `LogicalApplyError`) are fail-closed — callers (replica fetcher,
/// restore loop) should mark the instance unhealthy and stop applying.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ApplyOutcome {
    /// Normal monotonic advance.
    Applied,
    /// Same LSN as last applied with same payload hash — log + skip.
    Idempotent,
    /// Older LSN than what we already have — log + skip.
    Skipped,
}

#[derive(Debug)]
pub enum LogicalApplyError {
    Gap {
        last: u64,
        next: u64,
    },
    Divergence {
        expected_term: u64,
        got_term: u64,
        lsn: u64,
        expected: String,
        got: String,
    },
    Apply {
        lsn: u64,
        source: RedDBError,
    },
    /// Issue #835 — the record's term is behind the replica's current
    /// term: a returning ex-primary streaming on a stale, superseded term.
    /// Rejected at the apply boundary so the deposed primary cannot apply
    /// or advance any watermark until it re-syncs under the new term.
    StaleTermFenced {
        record_term: u64,
        current_term: u64,
        lsn: u64,
    },
    /// Issue #991 — the record is stamped for a range whose authority
    /// watermark has moved past it: a write from a deposed range owner
    /// (stale ownership epoch) or a superseded timeline (stale term) for the
    /// target range. Rejected at the apply boundary before the LSN state
    /// machine runs — fail-closed, so a stale owner cannot apply or advance
    /// the chain/watermark for that range. Shares the `Fenced` metrics lane
    /// with the global stale-term fence.
    RangeFenced {
        range_id: u64,
        lsn: u64,
        reason: RangeAdmitError,
    },
}

impl std::fmt::Display for LogicalApplyError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Gap { last, next } => write!(f, "LSN gap on apply: last={last} next={next}"),
            Self::StaleTermFenced {
                record_term,
                current_term,
                lsn,
            } => write!(
                f,
                "stale-term record fenced at lsn={lsn}: record term {record_term} is behind current term {current_term}"
            ),
            Self::RangeFenced {
                range_id,
                lsn,
                reason,
            } => match reason {
                RangeAdmitError::StaleTerm {
                    record_term,
                    accepted_term,
                } => write!(
                    f,
                    "range-stale record fenced at lsn={lsn} for range {range_id}: record term {record_term} is behind accepted term {accepted_term}"
                ),
                RangeAdmitError::StaleOwnershipEpoch {
                    record_epoch,
                    accepted_epoch,
                } => write!(
                    f,
                    "range-stale record fenced at lsn={lsn} for range {range_id}: ownership epoch {record_epoch} is behind accepted epoch {accepted_epoch}"
                ),
            },
            Self::Divergence {
                expected_term,
                got_term,
                lsn,
                expected,
                got,
            } => write!(
                f,
                "LSN divergence on apply at term/lsn=({got_term},{lsn}): expected term {expected_term} payload hash {expected}, got {got}"
            ),
            Self::Apply { lsn, source } => write!(f, "apply error at lsn={lsn}: {source}"),
        }
    }
}

impl std::error::Error for LogicalApplyError {}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BookmarkWaitError {
    Timeout {
        target_lsn: u64,
        applied_lsn: u64,
    },
    TermMismatch {
        target_term: u64,
        applied_term: u64,
    },
    BeforeVerifiedReplay {
        target_lsn: u64,
        first_lsn: u64,
        term: u64,
    },
}

impl BookmarkWaitError {
    pub fn is_timeout(&self) -> bool {
        matches!(self, Self::Timeout { .. })
    }
}

impl std::fmt::Display for BookmarkWaitError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Timeout {
                target_lsn,
                applied_lsn,
            } => write!(
                f,
                "timed out waiting for causal bookmark lsn {target_lsn}; applied={applied_lsn}"
            ),
            Self::TermMismatch {
                target_term,
                applied_term,
            } => write!(
                f,
                "causal bookmark term mismatch: target={target_term} applied={applied_term}"
            ),
            Self::BeforeVerifiedReplay { target_lsn, first_lsn, term } => write!(
                f,
                "causal bookmark LSN {target_lsn} precedes verified WAL replay starting at {first_lsn} in term {term}"
            ),
        }
    }
}

impl std::error::Error for BookmarkWaitError {}

/// Shared logical change applier so replica replay and PITR converge on the
/// same semantics. Stateful (PLAN.md Phase 11.5): tracks the last applied
/// LSN + payload hash so duplicates / older LSNs / gaps / divergences are
/// detected explicitly.
pub struct LogicalChangeApplier {
    last_applied_term: AtomicU64,
    term_fence: TermFence<crate::replication::fence::SharedTermStore>,
    last_applied_lsn: AtomicU64,
    received_frontier_lsn: AtomicU64,
    last_payload_hash: Mutex<Option<[u8; 32]>>,
    apply_wait: (Mutex<()>, Condvar),
    apply_lock: Mutex<()>,
    /// Issue #814 — metrics the apply path bumps when a record runs
    /// against a missing target. The production replica loop shares the
    /// runtime's `ReplicaApplyMetrics` here so `/metrics` surfaces misses;
    /// other callers (PITR, tests) get a private default that no one reads.
    metrics: std::sync::Arc<ReplicaApplyMetrics>,
}

impl LogicalChangeApplier {
    /// Build a fresh applier. `starting_lsn` is the LSN already
    /// covered by the snapshot (or `0` for an empty replica). The
    /// next acceptable record is any positive LSN; from there the
    /// chain advances by 1.
    pub fn new(starting_lsn: u64) -> Self {
        Self::with_metrics(
            starting_lsn,
            std::sync::Arc::new(ReplicaApplyMetrics::default()),
        )
    }

    /// Build an applier that records apply misses / errors into a shared
    /// `ReplicaApplyMetrics` (issue #814). The production replica loop
    /// passes the runtime's metrics so a swallowed delete leaves a trail
    /// on `reddb_replica_apply_errors_total{kind="apply_miss"}`.
    pub fn with_metrics(starting_lsn: u64, metrics: std::sync::Arc<ReplicaApplyMetrics>) -> Self {
        Self::with_watermark(
            starting_lsn,
            crate::replication::DEFAULT_REPLICATION_TERM,
            metrics,
        )
    }

    pub(crate) fn with_watermark(
        starting_lsn: u64,
        starting_term: u64,
        metrics: std::sync::Arc<ReplicaApplyMetrics>,
    ) -> Self {
        Self::with_watermark_and_term_store(
            starting_lsn,
            starting_term,
            crate::replication::fence::SharedTermStore::memory(starting_term),
            metrics,
        )
    }

    pub(crate) fn with_watermark_and_term_store(
        starting_lsn: u64,
        starting_term: u64,
        term_store: crate::replication::fence::SharedTermStore,
        metrics: std::sync::Arc<ReplicaApplyMetrics>,
    ) -> Self {
        let effective_term = starting_term.max(term_store.cached_term());
        Self {
            last_applied_term: AtomicU64::new(effective_term),
            term_fence: TermFence::new(term_store),
            last_applied_lsn: AtomicU64::new(starting_lsn),
            received_frontier_lsn: AtomicU64::new(starting_lsn),
            last_payload_hash: Mutex::new(None),
            apply_wait: (Mutex::new(()), Condvar::new()),
            apply_lock: Mutex::new(()),
            metrics,
        }
    }

    /// The metrics handle this applier records misses/errors into.
    pub fn metrics(&self) -> &std::sync::Arc<ReplicaApplyMetrics> {
        &self.metrics
    }

    pub fn last_applied_lsn(&self) -> u64 {
        self.last_applied_lsn.load(Ordering::Acquire)
    }

    pub fn received_frontier_lsn(&self) -> u64 {
        self.received_frontier_lsn.load(Ordering::Acquire)
    }

    pub fn last_applied_term(&self) -> u64 {
        self.last_applied_term.load(Ordering::Acquire)
    }

    /// Advance this applier's watermark after a fenced full-range snapshot
    /// install so subsequent incremental LSNs continue monotonically with zero gap.
    pub fn set_snapshot_watermark(&self, term: u64, lsn: u64) {
        self.last_applied_term.store(term, Ordering::Release);
        self.last_applied_lsn.store(lsn, Ordering::Release);
        self.received_frontier_lsn.store(lsn, Ordering::Release);
        let _guard = self.apply_wait.0.lock().expect("apply wait mutex");
        self.apply_wait.1.notify_all();
    }

    pub fn wait_for_bookmark(
        &self,
        bookmark: &crate::replication::CausalBookmark,
        timeout: std::time::Duration,
    ) -> Result<(), BookmarkWaitError> {
        let deadline = std::time::Instant::now() + timeout;
        let target_lsn = bookmark.commit_lsn();
        let target_term = bookmark.term();

        let mut guard = self.apply_wait.0.lock().expect("apply wait mutex");
        loop {
            let applied_lsn = self.last_applied_lsn();
            let applied_term = self.last_applied_term();
            if applied_lsn >= target_lsn {
                if applied_term == target_term {
                    return Ok(());
                }
                return Err(BookmarkWaitError::TermMismatch {
                    target_term,
                    applied_term,
                });
            }

            let now = std::time::Instant::now();
            if now >= deadline {
                return Err(BookmarkWaitError::Timeout {
                    target_lsn,
                    applied_lsn,
                });
            }
            let remaining = deadline.saturating_duration_since(now);
            let (next_guard, wait_result) = self
                .apply_wait
                .1
                .wait_timeout(guard, remaining)
                .expect("apply wait condvar");
            guard = next_guard;
            if wait_result.timed_out() {
                return Err(BookmarkWaitError::Timeout {
                    target_lsn,
                    applied_lsn: self.last_applied_lsn(),
                });
            }
        }
    }

    /// Apply one logical change record. The state machine:
    /// - first record after `starting_lsn == 0` → apply, anchor.
    /// - `lsn == last + 1` → apply, advance.
    /// - `lsn == last` && payload hash equal → idempotent skip.
    /// - `lsn == last` && payload hash differs → `Divergence` (fail closed).
    /// - `lsn < last` → older replay, skip with debug log.
    /// - `lsn > last + 1` → `Gap` (fail closed; caller marks unhealthy).
    pub fn apply(
        &self,
        db: &RedDB,
        record: &ChangeRecord,
        mode: ApplyMode,
    ) -> Result<ApplyOutcome, LogicalApplyError> {
        self.apply_fenced(db, record, mode, None)
    }

    /// Apply one record, first gating it against the target range's authority
    /// watermark (issue #991). When `range_fence` is `Some`, a record stamped
    /// for that range whose term or ownership epoch is behind the watermark is
    /// rejected before the global term fence and the LSN state machine run —
    /// fail-closed, so a deposed range owner cannot advance anything. Records
    /// for a different range, or with no range identity (legacy /
    /// non-range-replicated), pass the range fence untouched. `apply` is the
    /// unfenced shorthand for callers that do not yet hold range authority.
    pub fn apply_fenced(
        &self,
        db: &RedDB,
        record: &ChangeRecord,
        mode: ApplyMode,
        range_fence: Option<&RangeAuthority>,
    ) -> Result<ApplyOutcome, LogicalApplyError> {
        self.apply_fenced_with_progress(db, record, mode, range_fence, None)
    }

    pub(crate) fn apply_fenced_with_progress(
        &self,
        db: &RedDB,
        record: &ChangeRecord,
        mode: ApplyMode,
        range_fence: Option<&RangeAuthority>,
        publish_progress: Option<&mut ReplicaProgressPublisher<'_>>,
    ) -> Result<ApplyOutcome, LogicalApplyError> {
        // Serialize validation, publication and frontier advancement. Keep this
        // separate from bookmark waits so their deadlines still work during I/O.
        let _apply = self.apply_lock.lock().expect("apply mutex");
        let last = self.last_applied_lsn.load(Ordering::Acquire);
        let last_term = self.last_applied_term.load(Ordering::Acquire);

        // Per-range authority fence (issue #991). Runs before the global
        // term fence so a stale ownership epoch is rejected even when the
        // record's term is otherwise current. Only records stamped for the
        // fence's range are gated; the rest fall through.
        if let Some(fence) = range_fence {
            if let Err(reason) = fence.admit(record) {
                self.metrics.record(ApplyErrorKind::Fenced);
                return Err(LogicalApplyError::RangeFenced {
                    range_id: fence.range_id,
                    lsn: record.lsn,
                    reason,
                });
            }
        }

        // Stale-term fence (issue #835, ADR 0030). Run the shared primitive
        // before the LSN state machine so a stale ex-primary can neither
        // apply nor advance the chain/watermark. TermFence also adopts a
        // higher term before admitting its record.
        if let FenceVerdict::Fenced(rejection) = self
            .term_fence
            .admit_record(record.term)
            .expect("in-memory term store")
        {
            self.metrics.record(ApplyErrorKind::Fenced);
            return Err(LogicalApplyError::StaleTermFenced {
                record_term: rejection.incoming_term,
                current_term: rejection.current_term,
                lsn: record.lsn,
            });
        }

        let payload_hash = record_payload_hash(record);
        self.received_frontier_lsn
            .fetch_max(record.lsn, Ordering::AcqRel);

        if last == 0 && record.lsn > 0 {
            self.do_apply(db, record, mode, publish_progress)?;
            self.publish_applied(record, payload_hash);
            return Ok(ApplyOutcome::Applied);
        }

        if record.lsn == last {
            let prior = *self.last_payload_hash.lock().expect("payload hash mutex");
            return match prior {
                Some(p) if p == payload_hash => Ok(ApplyOutcome::Idempotent),
                Some(p) => Err(LogicalApplyError::Divergence {
                    expected_term: last_term,
                    got_term: record.term,
                    lsn: record.lsn,
                    expected: hex_digest(&p),
                    got: hex_digest(&payload_hash),
                }),
                None => Ok(ApplyOutcome::Idempotent),
            };
        }
        if record.lsn < last {
            return Ok(ApplyOutcome::Skipped);
        }
        if record.lsn > last + 1 {
            return Err(LogicalApplyError::Gap {
                last,
                next: record.lsn,
            });
        }

        self.do_apply(db, record, mode, publish_progress)?;
        self.publish_applied(record, payload_hash);
        Ok(ApplyOutcome::Applied)
    }

    /// Apply a contiguous batch of records inside a single durable deferred WAL
    /// flush (`StoreWalCaptureGuard`) so multi-row batches and coalesced
    /// hot-mirror writes pay ONE group-commit `fsync` instead of one per row.
    ///
    /// Enforces `RangeAuthority`, `TermFence`, and LSN monotonicity fail-closed
    /// before mutating storage, and only advances `last_applied_lsn` AFTER the
    /// durable WAL batch commit succeeds.
    pub fn apply_fenced_batch(
        &self,
        db: &RedDB,
        records: &[ChangeRecord],
        mode: ApplyMode,
        range_fence: Option<&RangeAuthority>,
    ) -> Result<usize, LogicalApplyError> {
        self.apply_batch(db, records, mode, range_fence, false)
    }
}

/// Deferred applied-LSN publication handle returned by
/// [`LogicalChangeApplier::apply_range_batch_staged`] so a multi-range
/// hot-mirror stream drain can coalesce ONE `.rdb` WAL `fdatasync` across all
/// ranges before advancing any range's `last_applied_lsn` watermark.
#[derive(Debug, Clone, Copy)]
pub(crate) struct PendingRangeAppliedPublish {
    term: u64,
    lsn: u64,
    payload_hash: [u8; 32],
}

impl LogicalChangeApplier {
    /// Apply a hot-mirror batch of one cluster range and commit the position
    /// it reaches in the same WAL group, so a restart finds both or neither.
    pub(crate) fn apply_range_batch(
        &self,
        db: &RedDB,
        records: &[ChangeRecord],
        range: &RangeAuthority,
    ) -> Result<usize, LogicalApplyError> {
        let (applied, pending) = self.apply_batch_inner(
            db,
            records,
            ApplyMode::Replica,
            Some(range),
            true,
            None,
            false,
        )?;
        debug_assert!(pending.is_none());
        Ok(applied)
    }

    /// Staged variant of [`Self::apply_range_batch`] for callers running inside
    /// a `DeferredFsyncScope`: installs rows + cursor and enqueues the WAL
    /// actions, returning a [`PendingRangeAppliedPublish`] handle that the
    /// caller MUST pass to [`Self::commit_pending_applied`] ONLY AFTER
    /// `complete_deferred_fsyncs` confirms durability on disk.
    pub(crate) fn apply_range_batch_staged(
        &self,
        db: &RedDB,
        records: &[ChangeRecord],
        range: &RangeAuthority,
    ) -> Result<(usize, Option<PendingRangeAppliedPublish>), LogicalApplyError> {
        self.apply_batch_inner(
            db,
            records,
            ApplyMode::Replica,
            Some(range),
            true,
            None,
            true,
        )
    }

    /// Advance this applier's published watermark after the caller's deferred
    /// WAL `fdatasync` succeeds.
    pub(crate) fn commit_pending_applied(&self, pending: PendingRangeAppliedPublish) {
        let _wait = self.apply_wait.0.lock().expect("apply wait mutex");
        self.last_applied_term
            .store(pending.term, Ordering::Release);
        self.last_applied_lsn.store(pending.lsn, Ordering::Release);
        *self.last_payload_hash.lock().expect("payload hash mutex") = Some(pending.payload_hash);
        self.apply_wait.1.notify_all();
    }

    pub(crate) fn apply_replica_batch(
        &self,
        db: &RedDB,
        records: &[ChangeRecord],
        range_fence: Option<&RangeAuthority>,
    ) -> Result<usize, LogicalApplyError> {
        self.apply_batch(db, records, ApplyMode::Replica, range_fence, false)
    }

    pub(crate) fn apply_replica_batch_with_progress(
        &self,
        db: &RedDB,
        records: &[ChangeRecord],
        range_fence: Option<&RangeAuthority>,
        publish_progress: Option<&mut ReplicaProgressPublisher<'_>>,
    ) -> Result<usize, LogicalApplyError> {
        let (applied, pending) = self.apply_batch_inner(
            db,
            records,
            ApplyMode::Replica,
            range_fence,
            false,
            publish_progress,
            false,
        )?;
        debug_assert!(pending.is_none());
        Ok(applied)
    }

    fn apply_batch(
        &self,
        db: &RedDB,
        records: &[ChangeRecord],
        mode: ApplyMode,
        range_fence: Option<&RangeAuthority>,
        position: bool,
    ) -> Result<usize, LogicalApplyError> {
        let (applied, pending) =
            self.apply_batch_inner(db, records, mode, range_fence, position, None, false)?;
        debug_assert!(pending.is_none());
        Ok(applied)
    }

    #[allow(clippy::too_many_arguments)]
    fn apply_batch_inner(
        &self,
        db: &RedDB,
        records: &[ChangeRecord],
        mode: ApplyMode,
        range_fence: Option<&RangeAuthority>,
        position: bool,
        publish_progress: Option<&mut ReplicaProgressPublisher<'_>>,
        defer_publish: bool,
    ) -> Result<(usize, Option<PendingRangeAppliedPublish>), LogicalApplyError> {
        let Some(tail) = records.last() else {
            return Ok((0, None));
        };
        let position = range_fence.filter(|_| position).map(|range| range.range_id);
        let has_barrier_hook = {
            #[cfg(test)]
            {
                self.metrics
                    .transaction_member_barrier
                    .lock()
                    .expect("test barrier mutex")
                    .is_some()
            }
            #[cfg(not(test))]
            {
                false
            }
        };
        let has_catalog_envelope = records.iter().any(|rec| {
            if rec.operation.is_catalog_create() {
                return true;
            }
            if rec.operation == ChangeOperation::Transaction {
                if rec.metadata.is_some() {
                    return true;
                }
                return match rec.refresh_records.as_ref() {
                    Some(encoded) if encoded.len() == 1 => ChangeRecord::decode(&encoded[0])
                        .is_ok_and(|member| member.operation.is_catalog_create()),
                    _ => false,
                };
            }
            false
        });
        if has_barrier_hook
            || has_catalog_envelope
            || (records.len() == 1 && position.is_none() && publish_progress.is_none())
        {
            if let Some(range_id) = position {
                // Each record below commits alone. Forget the position first,
                // so a crash between two of them cannot leave it stale.
                let tail_collection = range_cursor_collection_for_record(tail, None);
                db.store()
                    .stage_range_cursor(tail_collection, range_id, None)
                    .map_err(|error| LogicalApplyError::Apply {
                        lsn: tail.lsn,
                        source: RedDBError::Internal(error.to_string()),
                    })?;
            }
            let mut applied = 0usize;
            for rec in records {
                if matches!(
                    self.apply_fenced(db, rec, mode, range_fence)?,
                    ApplyOutcome::Applied
                ) {
                    applied += 1;
                }
            }
            return Ok((applied, None));
        }

        let _apply = self.apply_lock.lock().expect("apply mutex");
        let initial_last = self.last_applied_lsn.load(Ordering::Acquire);
        let last_term = self.last_applied_term.load(Ordering::Acquire);
        let initial_hash = *self.last_payload_hash.lock().expect("payload hash mutex");

        // Fail-closed pre-validation of every record in the batch before
        // touching storage or WAL. Hashing is lazy: monotonic LSNs avoid
        // N-1 throwaway SHA-256 passes, computing payload hashes only on
        // same-LSN duplicate/divergence checks and once for the batch tail.
        let mut expected_last = initial_last;
        let mut expected_hash = initial_hash;
        let mut expected_record: Option<&ChangeRecord> = None;
        let mut to_apply: Vec<&ChangeRecord> = Vec::with_capacity(records.len());

        for record in records {
            if let Some(fence) = range_fence {
                if let Err(reason) = fence.admit(record) {
                    self.metrics.record(ApplyErrorKind::Fenced);
                    return Err(LogicalApplyError::RangeFenced {
                        range_id: fence.range_id,
                        lsn: record.lsn,
                        reason,
                    });
                }
            }
            if let FenceVerdict::Fenced(rejection) = self
                .term_fence
                .admit_record(record.term)
                .expect("in-memory term store")
            {
                self.metrics.record(ApplyErrorKind::Fenced);
                return Err(LogicalApplyError::StaleTermFenced {
                    record_term: rejection.incoming_term,
                    current_term: rejection.current_term,
                    lsn: record.lsn,
                });
            }

            self.received_frontier_lsn
                .fetch_max(record.lsn, Ordering::AcqRel);

            if expected_last == 0 && record.lsn > 0 {
                expected_last = record.lsn;
                expected_hash = None;
                expected_record = Some(record);
                to_apply.push(record);
                continue;
            }
            if record.lsn == expected_last {
                let payload_hash = record_payload_hash(record);
                let prior = expected_hash.or_else(|| expected_record.map(record_payload_hash));
                if let Some(prior) = prior {
                    expected_hash = Some(prior);
                    if prior != payload_hash {
                        return Err(LogicalApplyError::Divergence {
                            expected_term: last_term,
                            got_term: record.term,
                            lsn: record.lsn,
                            expected: hex_digest(&prior),
                            got: hex_digest(&payload_hash),
                        });
                    }
                }
                continue;
            }
            if record.lsn < expected_last {
                continue;
            }
            if record.lsn > expected_last + 1 {
                return Err(LogicalApplyError::Gap {
                    last: expected_last,
                    next: record.lsn,
                });
            }
            expected_last = record.lsn;
            expected_hash = None;
            expected_record = Some(record);
            to_apply.push(record);
        }

        if to_apply.is_empty() {
            return Ok((0, None));
        }

        let store = db.store();
        let last_rec = *to_apply.last().expect("non-empty batch");
        let last_hash = expected_hash.unwrap_or_else(|| record_payload_hash(last_rec));
        // Pre-validate and decode any plain DML `ChangeOperation::Transaction`
        // envelopes (e.g., atomic KV replacements `[Delete(old), Insert(new)]`
        // and multi-row `BEGIN..COMMIT` DML batches) before touching storage or
        // WAL so an entire coalesced Stage-2 wave shares ONE `StoreWalCaptureGuard`
        // and ONE `RRP1` stage-backed progress bookmark (`B-48`).
        let mut decoded_txs: Vec<Option<Vec<ChangeRecord>>> = Vec::with_capacity(to_apply.len());
        let mut all_members_plain = true;
        let mut has_op_dedup = false;
        for rec in &to_apply {
            if rec.operation.is_catalog_create() {
                all_members_plain = false;
                decoded_txs.push(None);
            } else if rec.collection == OP_DEDUP_SYSTEM_COLLECTION {
                // Pre-verify top-level op-dedup records fail-closed BEFORE
                // acquiring locks or mutating any user rows.
                decode_and_verify_op_dedup_record(rec, range_fence).map_err(|source| {
                    LogicalApplyError::Apply {
                        lsn: rec.lsn,
                        source,
                    }
                })?;
                has_op_dedup = true;
                decoded_txs.push(None);
            } else if rec.operation == ChangeOperation::Transaction {
                match Self::decode_plain_dml_transaction_members(&store, rec, range_fence) {
                    Ok(Some(members)) => {
                        has_op_dedup |= members
                            .iter()
                            .any(|member| member.collection == OP_DEDUP_SYSTEM_COLLECTION);
                        decoded_txs.push(Some(members));
                    }
                    Ok(None) => {
                        all_members_plain = false;
                        decoded_txs.push(None);
                    }
                    Err(source) => {
                        return Err(LogicalApplyError::Apply {
                            lsn: rec.lsn,
                            source,
                        });
                    }
                }
            } else {
                decoded_txs.push(None);
            }
        }
        if all_members_plain {
            let runtime = db
                .runtime
                .get()
                .and_then(crate::runtime::WeakRuntime::upgrade);
            let indexes = runtime.as_ref().map(|rt| rt.index_store_ref());
            let _publication = indexes.map(|idx| idx.begin_unscoped_indexed_mutation());
            let mut collections: Vec<&str> = Vec::with_capacity(to_apply.len());
            let mut has_transaction = false;
            let mut has_plain_insert = false;
            for (rec, tx_members) in to_apply.iter().zip(decoded_txs.iter()) {
                if let Some(members) = tx_members {
                    has_transaction = true;
                    for member in members {
                        collections.push(member.collection.as_str());
                    }
                } else {
                    has_plain_insert |= rec.operation == ChangeOperation::Insert;
                    collections.push(rec.collection.as_str());
                }
            }
            collections.sort_unstable();
            collections.dedup();
            let topology: Vec<_> = indexes
                .map(|idx| {
                    collections
                        .iter()
                        .map(|c| idx.collection_topology_lock(c))
                        .collect()
                })
                .unwrap_or_default();
            let _topology: Vec<_> = topology.iter().map(|lock| lock.read()).collect();
            let _storage_publication = store.vault_publication_lock.lock();
            let indexed_collections: Vec<(&str, bool)> = collections
                .iter()
                .map(|&c| {
                    (
                        c,
                        indexes.is_some_and(|idx| idx.has_any_index_for_collection(c)),
                    )
                })
                .collect();
            let snapshot_manager = store.snapshot_manager.get();
            let mut tx_xids: Vec<u64> = Vec::new();
            let mut undo = ReplayUndo {
                track_insertions: has_plain_insert
                    && (has_transaction || has_op_dedup || publish_progress.is_some()),
                ..Default::default()
            };
            let cursor_collection = range_cursor_collection_for_record(
                last_rec,
                decoded_txs.last().and_then(|members| members.as_deref()),
            );
            let mut prior_cursor = None;
            let capture = crate::storage::unified::store::StoreWalCaptureGuard::begin(None);
            if let Some(rt) = &runtime {
                for &coll in &collections {
                    rt.invalidate_result_cache_for_table(coll);
                }
            }
            let apply_res = (|| -> Result<(), LogicalApplyError> {
                let mut ts_interner = crate::runtime::TimeseriesBatchInterner::default();
                for (rec, tx_members) in to_apply.iter().zip(decoded_txs.iter()) {
                    if let Some(members) = tx_members {
                        let tx_xid = snapshot_manager.map(|manager| manager.begin());
                        if let Some(xid) = tx_xid {
                            tx_xids.push(xid);
                        }
                        for member in members {
                            let has_idx = indexed_collections
                                .binary_search_by_key(&member.collection.as_str(), |(c, _)| *c)
                                .map(|i| indexed_collections[i].1)
                                .unwrap_or(false);
                            Self::apply_member_inner(
                                db,
                                member,
                                &self.metrics,
                                tx_xid,
                                None,
                                Some((runtime.as_ref(), has_idx, &mut ts_interner)),
                                Some(&mut undo),
                            )
                            .map_err(|source| {
                                LogicalApplyError::Apply {
                                    lsn: rec.lsn,
                                    source,
                                }
                            })?;
                        }
                    } else {
                        let has_idx = indexed_collections
                            .binary_search_by_key(&rec.collection.as_str(), |(c, _)| *c)
                            .map(|i| indexed_collections[i].1)
                            .unwrap_or(false);
                        Self::apply_member_inner(
                            db,
                            rec,
                            &self.metrics,
                            None,
                            None,
                            Some((runtime.as_ref(), has_idx, &mut ts_interner)),
                            Some(&mut undo),
                        )
                        .map_err(|source| LogicalApplyError::Apply {
                            lsn: rec.lsn,
                            source,
                        })?;
                    }
                }
                if let Some(range_id) = position {
                    if !undo.replacements.is_empty() || undo.track_insertions {
                        let previous = store
                            .range_cursor_with_committed_lsn(cursor_collection, range_id)
                            .map_err(|error| LogicalApplyError::Apply {
                                lsn: last_rec.lsn,
                                source: error.into(),
                            })?;
                        prior_cursor = Some((cursor_collection, range_id, previous));
                    }
                    let cursor = last_rec.ownership_epoch.map(|epoch| RangeCursor {
                        epoch,
                        term: last_rec.term,
                        lsn: last_rec.lsn,
                        tail: Some(range_position_hash(last_rec)),
                    });
                    store
                        .stage_range_cursor(cursor_collection, range_id, cursor)
                        .map_err(|error| LogicalApplyError::Apply {
                            lsn: last_rec.lsn,
                            source: RedDBError::Internal(error.to_string()),
                        })?;
                }
                Ok(())
            })();
            let mut wal_actions = capture.finish();
            let inserted = if undo.track_insertions {
                wal_actions.take_inserted()
            } else {
                Vec::new()
            };
            let commit_under_lock = publish_progress.is_some() || !undo.replacements.is_empty();
            let published = apply_res.and_then(|()| {
                let result = undo.publish(|| {
                    if let Some(publish) = publish_progress {
                        return publish(wal_actions).map(|()| None);
                    }
                    if commit_under_lock {
                        store
                            .append_deferred_store_wal_actions(wal_actions)
                            .map(|()| None)
                    } else {
                        store.enqueue_deferred_store_wal_actions(wal_actions)
                    }
                    .map_err(|error| RedDBError::Internal(error.to_string()))
                });
                result.map_err(|source| LogicalApplyError::Apply {
                    lsn: last_rec.lsn,
                    source,
                })
            });
            let pending_wal = match published {
                Ok(pending) => pending,
                Err(error) => {
                    if let Some(manager) = snapshot_manager {
                        for xid in tx_xids {
                            manager.rollback(xid);
                        }
                    }
                    let restored = undo.restore(db, runtime.as_ref());
                    let removed = ReplayUndo::remove_insertions(&store, &collections, inserted);
                    if let Some(rt) = &runtime {
                        for &coll in &collections {
                            rt.invalidate_result_cache_for_table(coll);
                        }
                    }
                    if let Some((cursor_collection, range_id, cursor)) = prior_cursor {
                        let _discard =
                            crate::storage::unified::store::StoreWalCaptureGuard::begin(None);
                        store
                            .stage_range_cursor_with_committed_lsn(
                                cursor_collection,
                                range_id,
                                cursor,
                            )
                            .map_err(|error| LogicalApplyError::Apply {
                                lsn: last_rec.lsn,
                                source: error.into(),
                            })?;
                    }
                    restored
                        .and(removed)
                        .map_err(|source| LogicalApplyError::Apply {
                            lsn: last_rec.lsn,
                            source,
                        })?;
                    return Err(error);
                }
            };
            if let Some(manager) = snapshot_manager {
                for &xid in &tx_xids {
                    if commit_under_lock {
                        manager.commit(xid);
                    } else {
                        manager.note_logged(xid);
                    }
                }
            }
            // Release `vault_publication_lock` and index topology guards before
            // awaiting the coalesced `WalDurableGrouped` fsync so concurrent
            // hot-mirror range streams and local owner writes share ONE fsync!
            drop(_storage_publication);
            drop(_topology);
            drop(_publication);
            if let Some((mut pending, fallback_actions)) = pending_wal {
                if let Err(error) = store.complete_grouped_actions(&mut pending, &fallback_actions)
                {
                    if let Some(manager) = snapshot_manager {
                        for xid in tx_xids {
                            manager.rollback(xid);
                        }
                    }
                    return Err(LogicalApplyError::Apply {
                        lsn: last_rec.lsn,
                        source: RedDBError::Internal(error.to_string()),
                    });
                }
            }
            #[cfg(test)]
            if let Some(rt) = runtime.as_ref().filter(|_| !commit_under_lock) {
                rt.index_store_ref()
                    .mutation_test_hook("", crate::runtime::MutationTestPhase::LoggedBeforeCommit);
            }
            if let Some(manager) = snapshot_manager.filter(|_| !commit_under_lock) {
                for xid in tx_xids {
                    manager.commit(xid);
                }
            }
            if let Some(rt) = &runtime {
                for &coll in &collections {
                    rt.invalidate_result_cache_for_table(coll);
                }
            }
            if defer_publish {
                return Ok((
                    to_apply.len(),
                    Some(PendingRangeAppliedPublish {
                        term: last_rec.term,
                        lsn: last_rec.lsn,
                        payload_hash: last_hash,
                    }),
                ));
            }
            self.publish_applied(last_rec, last_hash);
            return Ok((to_apply.len(), None));
        }

        // `has_catalog_envelope` sent every other batch the other way.
        Err(LogicalApplyError::Apply {
            lsn: last_rec.lsn,
            source: RedDBError::Internal("a batch of rows contains a catalog change".into()),
        })
    }

    fn publish_applied(&self, record: &ChangeRecord, payload_hash: [u8; 32]) {
        // Coordinate the predicate and notification with Condvar::wait_timeout.
        let _wait = self.apply_wait.0.lock().expect("apply wait mutex");
        self.last_applied_term.store(record.term, Ordering::Release);
        self.last_applied_lsn.store(record.lsn, Ordering::Release);
        *self.last_payload_hash.lock().expect("payload hash mutex") = Some(payload_hash);
        self.apply_wait.1.notify_all();
    }

    fn do_apply(
        &self,
        db: &RedDB,
        record: &ChangeRecord,
        mode: ApplyMode,
        publish_progress: Option<&mut ReplicaProgressPublisher<'_>>,
    ) -> Result<(), LogicalApplyError> {
        let result = if let Some(publish_progress) = publish_progress {
            assert_eq!(record.operation, ChangeOperation::Insert);
            Self::apply_member_inner(
                db,
                record,
                &self.metrics,
                None,
                Some(publish_progress),
                None,
                None,
            )
        } else {
            Self::apply_record_with_metrics(db, record, mode, &self.metrics)
        };
        result.map_err(|source| LogicalApplyError::Apply {
            lsn: record.lsn,
            source,
        })
    }

    /// Stateless apply — applies the record without monotonicity
    /// checks. Kept for callers that don't yet thread the stateful
    /// applier through. New code should prefer
    /// `LogicalChangeApplier::new()` + `apply()`. Apply misses (delete
    /// against a missing target) are recorded into a throwaway metrics
    /// handle; use [`apply_record_with_metrics`] to surface them.
    pub fn apply_record(db: &RedDB, record: &ChangeRecord, mode: ApplyMode) -> RedDBResult<()> {
        Self::apply_record_with_metrics(db, record, mode, &ReplicaApplyMetrics::default())
    }

    /// Stateless apply that records apply misses (issue #814) into
    /// `metrics`. A delete against a missing collection or a missing
    /// entity is a non-fatal divergence signal: it bumps
    /// `ApplyErrorKind::Miss` and emits a structured warn line, but still
    /// returns `Ok(())` so the LSN chain advances and idempotent re-pull
    /// (#813) converges. A genuine (non-missing-target) store error on a
    /// delete propagates as a real apply error — counted, fail-closed —
    /// rather than being swallowed by the old `let _ =`.
    pub fn apply_record_with_metrics(
        db: &RedDB,
        record: &ChangeRecord,
        mode: ApplyMode,
        metrics: &ReplicaApplyMetrics,
    ) -> RedDBResult<()> {
        if record.operation == ChangeOperation::Transaction {
            return Self::apply_transaction(db, record, mode, metrics);
        }
        if record.operation.is_catalog_create() {
            return Err(RedDBError::InvalidOperation(
                "replicated catalog creation requires a transaction envelope".into(),
            ));
        }
        Self::apply_member_inner(db, record, metrics, None, None, None, None)
    }

    fn apply_member_inner(
        db: &RedDB,
        record: &ChangeRecord,
        metrics: &ReplicaApplyMetrics,
        transaction_xid: Option<u64>,
        publish_progress: Option<&mut ReplicaProgressPublisher<'_>>,
        mut batch_ctx: Option<(
            Option<&crate::RedDBRuntime>,
            bool,
            &mut crate::runtime::TimeseriesBatchInterner,
        )>,
        mut undo: Option<&mut ReplayUndo>,
    ) -> RedDBResult<()> {
        if db.options().read_only {
            return Err(RedDBError::InvalidOperation(
                "cannot apply logical changes to a read-only database".into(),
            ));
        }
        // ADR 0089 Step 4: intercept op-dedup replication records BEFORE normal
        // entity deserialization, verify BLAKE3 integrity fail-closed, and stage
        // into `red.cluster.op_dedup` inside the caller's active WAL capture.
        if record.collection == OP_DEDUP_SYSTEM_COLLECTION {
            let (target_collection, range_id, decoded) =
                decode_and_verify_op_dedup_record(record, None)?;
            let payload_bytes = record.entity_bytes.as_ref().map_or(0, |bytes| {
                u64::try_from(bytes.len()).expect("invariant: usize fits u64")
            });
            let store = db.store();
            let _storage_publication = if batch_ctx.is_none() {
                Some(store.vault_publication_lock.lock())
            } else {
                None
            };
            if let Some(publish_progress) = publish_progress {
                let capture = crate::storage::unified::store::StoreWalCaptureGuard::begin(None);
                store.stage_op_dedup_record(target_collection, range_id, &decoded)?;
                let actions = capture.finish();
                publish_progress(actions)?;
            } else {
                store.stage_op_dedup_record(target_collection, range_id, &decoded)?;
            }
            metrics
                .bytes_applied_total
                .fetch_add(payload_bytes, Ordering::Relaxed);
            metrics
                .records_applied_total
                .fetch_add(1, Ordering::Relaxed);
            return Ok(());
        }
        // Issue #1242 — compute payload bytes before the apply so we can
        // increment the throughput counter unconditionally at the end (early
        // `return Err` paths skip the counter, correctly counting only
        // successful applies).
        let payload_bytes: u64 = match record.operation {
            ChangeOperation::Insert | ChangeOperation::Update => record
                .entity_bytes
                .as_ref()
                .map(|b| b.len() as u64)
                .unwrap_or(0),
            ChangeOperation::Refresh => record
                .refresh_records
                .as_ref()
                .map(|recs| recs.iter().map(|r| r.len() as u64).sum())
                .unwrap_or(0),
            ChangeOperation::Delete => 0,
            ChangeOperation::CreateKv
            | ChangeOperation::CreateTenantTable
            | ChangeOperation::CreateTable
            | ChangeOperation::CreateIndex
            | ChangeOperation::AccessRules
            | ChangeOperation::Transaction => {
                unreachable!("transaction members are validated")
            }
        };
        let store = db.store();
        let owned_runtime = if batch_ctx.is_none() {
            db.runtime
                .get()
                .and_then(crate::runtime::WeakRuntime::upgrade)
        } else {
            None
        };
        let runtime: Option<&crate::RedDBRuntime> = match &batch_ctx {
            Some((rt, _, _)) => *rt,
            None => owned_runtime.as_ref(),
        };
        let indexes = runtime.map(|runtime| runtime.index_store_ref());
        let _publication = if batch_ctx.is_none() {
            indexes.map(|indexes| indexes.begin_unscoped_indexed_mutation())
        } else {
            None
        };
        let topology = if batch_ctx.is_none() {
            indexes.map(|indexes| indexes.collection_topology_lock(&record.collection))
        } else {
            None
        };
        let _topology = topology.as_ref().map(|lock| lock.read());
        let _storage_publication = if batch_ctx.is_none() {
            Some(store.vault_publication_lock.lock())
        } else {
            None
        };
        let has_indexes = match &batch_ctx {
            Some((_, has_idx, _)) => *has_idx,
            None => indexes.is_some_and(|idx| idx.has_any_index_for_collection(&record.collection)),
        };
        // Decode before changing either data or indexes. Collect only affected
        // physical versions, except Refresh which replaces the whole collection.
        let mut incoming = record
            .entity_bytes
            .as_ref()
            .map(|bytes| {
                let version =
                    if record.range_id.is_some() && record.entity_kind == RANGE_METRICS_KIND {
                        RANGE_METRICS_FORMAT
                    } else {
                        store.format_version()
                    };
                UnifiedStore::deserialize_entity(bytes, version)
                    .map_err(|err| RedDBError::Internal(err.to_string()))
            })
            .transpose()?;
        if incoming
            .as_ref()
            .is_some_and(|entity| entity.id.raw() != record.entity_id)
        {
            return Err(RedDBError::Internal(
                "replication entity identity does not match its payload".into(),
            ));
        }
        // Range copies transport native series tags inline. Rebuild the local
        // dictionary and its tag index in the same WAL capture as the point.
        if record.range_id.is_some() && record.entity_kind != RANGE_METRICS_KIND {
            if let Some(crate::storage::EntityData::TimeSeries(point)) =
                incoming.as_mut().map(|entity| &mut entity.data)
            {
                // Older senders encoded only a dictionary ID. Even a matching
                // local ID can describe a different host on this replica.
                if point.series_id.is_some() {
                    return Err(RedDBError::InvalidOperation(
                        "range replication requires inline time series tags".into(),
                    ));
                }
                point.series_id = Some(if let Some((_, _, interner)) = batch_ctx.as_mut() {
                    interner.intern(&store, &record.collection, &point.metric, &point.tags)?
                } else {
                    crate::runtime::intern_timeseries_series(
                        &store,
                        &record.collection,
                        &point.metric,
                        &point.tags,
                    )?
                });
                point.tags.clear();
            }
        }
        let publish_progress = publish_progress.filter(|_| {
            incoming
                .as_ref()
                .is_some_and(|entity| matches!(entity.kind, EntityKind::TableRow { .. }))
        });
        let metadata = record
            .metadata
            .as_ref()
            .map(|json| metadata_from_json(&wire_json_to_server_json(json)))
            .transpose()?;
        let mut previous = match record.operation {
            ChangeOperation::Refresh => store
                .get_collection(&record.collection)
                .map(|manager| manager.query_all(|_| true))
                .unwrap_or_default(),
            _ if publish_progress.is_some() || undo.is_some() => store
                .try_get(
                    &record.collection,
                    EntityId::new(record.entity_id),
                    usize::MAX,
                )
                .map_err(|error| RedDBError::Internal(error.to_string()))?
                .into_iter()
                .collect(),
            _ => store
                .get(&record.collection, EntityId::new(record.entity_id))
                .into_iter()
                .collect(),
        };
        if transaction_xid.is_none() {
            let track_insert = undo.as_ref().is_some_and(|undo| undo.track_insertions);
            if (previous.is_empty() && !track_insert)
                || !matches!(
                    record.operation,
                    ChangeOperation::Insert | ChangeOperation::Update
                )
            {
                undo = None;
            }
        }
        // A local transaction that is still open may have marked a version. The
        // mark of this change replaces it: `COMMIT` of that transaction then
        // finds that somebody came before it, and is refused.
        let is_open = |xid: u64| {
            xid != 0
                && transaction_xid != Some(xid)
                && runtime.is_some_and(|runtime| runtime.snapshot_manager().is_active(xid))
        };
        let is_aborted =
            |xid: u64| runtime.is_some_and(|runtime| runtime.snapshot_manager().is_aborted(xid));
        let can_close = |xmax: u64| xmax == 0 || is_aborted(xmax) || is_open(xmax);
        let note_contested = |version: &UnifiedEntity| {
            if let Some(runtime) = runtime.filter(|_| is_open(version.xmax)) {
                runtime.snapshot_manager().record_contested_predecessor(
                    version.id,
                    None,
                    version.xmax,
                );
            }
        };
        // Perf: fresh `INSERT`s carry a unique `EntityId` with
        // `logical_id == entity.id` (idempotent replay of the same `entity_id`
        // is already captured by the `store.get` lookup above). Skip the O(N)
        // `table_row_versions_by_logical_id` full-collection scan unless this
        // record is an `Update` or a versioned MVCC successor
        // (`logical_id != entity.id`).
        if let Some(entity) = &incoming {
            if matches!(entity.kind, EntityKind::TableRow { .. })
                && (record.operation == ChangeOperation::Update || entity.logical_id() != entity.id)
            {
                // The store knows one live version of a row. Close the others
                // that an older fault left, or that row stays visible twice.
                // What an open transaction of this server wrote doesn't count.
                let mut superseded = store
                    .try_superseded_open_versions(&record.collection, |xid| {
                        is_aborted(xid) || is_open(xid)
                    })
                    .map_err(|err| RedDBError::Internal(err.to_string()))?;
                if !superseded.is_empty() {
                    tracing::warn!(
                        target: "reddb::replication::apply",
                        collection = %record.collection,
                        versions = superseded.len(),
                        "closed older versions of rows that were visible more than once"
                    );
                }
                let found = superseded.len();
                superseded.retain(|version| version.logical_id() != entity.logical_id());
                let one_version = superseded.len() == found;
                previous.append(&mut superseded);
                // The live version can't be used when it comes from an earlier
                // attempt at this change, because the version before that one is
                // then live again, nor when an open transaction made it.
                let head = store
                    .try_live_table_row_head(&record.collection, entity.logical_id())
                    .map_err(|err| RedDBError::Internal(err.to_string()))?
                    .filter(|head| {
                        one_version
                            && (head.id != entity.id || head.id == entity.logical_id())
                            && !is_aborted(head.xmin)
                            && !is_open(head.xmin)
                    });
                if let Some(head) = head {
                    if head.id != entity.id {
                        previous.push(head);
                    }
                } else {
                    // Scan both resident segments AND the paged disk base so MVCC
                    // updates after a checkpoint/restart still supersede the prior
                    // cold physical version instead of leaving duplicate live rows.
                    // The scan also finds the live versions of the other rows, so
                    // their next change needs none.
                    store
                        .try_for_each_table_row_version(
                            &record.collection,
                            entity.logical_id(),
                            |version| {
                                if version.id != entity.id && can_close(version.xmax) {
                                    previous.push(version.clone());
                                }
                                true
                            },
                        )
                        .map_err(|err| RedDBError::Internal(err.to_string()))?;
                }
            }
        }
        // Only stage fresh rows in an existing collection. A failed combined
        // publication can then remove the insert without restoring preimages.
        let publish_progress = publish_progress.filter(|_| {
            record.entity_id != 0
                && previous.is_empty()
                && store.get_collection(&record.collection).is_some()
        });
        let discard_prepared_insert = || -> RedDBResult<()> {
            store
                .apply_replayed_action(
                    &StoreWalAction::DeleteEntityRecord {
                        collection: record.collection.clone(),
                        entity_id: record.entity_id,
                    },
                    true,
                )
                .map_err(|error| RedDBError::Internal(error.to_string()))?;
            // A tombstone survives in its segment. Retrying this WAL record
            // must restore the same physical ID in a successor segment.
            store
                .get_collection(&record.collection)
                .expect("prepared insert has an existing collection")
                .force_seal()
                .map_err(|error| RedDBError::Internal(error.to_string()))?;
            Ok(())
        };
        let mut capture = (!UnifiedStore::deferred_store_wal_capture_active())
            .then(|| crate::storage::unified::store::StoreWalCaptureGuard::begin(None));
        let mut replayed_xid = 0;
        match record.operation {
            ChangeOperation::Delete => {
                // Runtime readers may still hold snapshots of this table row.
                // Retain a durable tombstone until normal MVCC reclamation.
                let deletion =
                    if let (Some(runtime), Some(entity)) = (
                        runtime.as_ref(),
                        previous
                            .first()
                            .filter(|entity| matches!(entity.kind, EntityKind::TableRow { .. })),
                    ) {
                        let mut tombstone = entity.clone();
                        if can_close(tombstone.xmax) {
                            note_contested(&tombstone);
                            tombstone.set_xmax(transaction_xid.unwrap_or_else(|| {
                                runtime.snapshot_manager().allocate_replayed_xid()
                            }));
                            let manager = store
                                .get_collection(&record.collection)
                                .expect("existing row collection");
                            manager
                                .update(tombstone.clone())
                                .map_err(|error| RedDBError::Internal(error.to_string()))?;
                            store
                                .persist_entities_to_pager(&record.collection, &[tombstone])
                                .map_err(|error| RedDBError::Internal(error.to_string()))?;
                        }
                        Ok(true)
                    } else {
                        store.delete(&record.collection, EntityId::new(record.entity_id))
                    };
                match deletion {
                    Ok(true) => {}
                    Ok(false) => {
                        // Target collection existed but no such entity —
                        // the delete found nothing to remove.
                        metrics.record(ApplyErrorKind::Miss);
                        // Normal for a message that was consumed before the
                        // primary logged its insert.
                        if record.entity_kind != "queue_message" {
                            tracing::warn!(
                                target: "reddb::replication::apply",
                                lsn = record.lsn,
                                collection = %record.collection,
                                entity_id = record.entity_id,
                                "replica delete found no matching entity; recorded apply miss (non-fatal divergence signal)"
                            );
                        }
                    }
                    Err(crate::storage::StoreError::CollectionNotFound(name)) => {
                        // The whole collection is absent on the replica —
                        // a missed delete that can drive count drift.
                        metrics.record(ApplyErrorKind::Miss);
                        tracing::warn!(
                            target: "reddb::replication::apply",
                            lsn = record.lsn,
                            collection = %name,
                            entity_id = record.entity_id,
                            "replica delete against missing collection; recorded apply miss (non-fatal divergence signal)"
                        );
                    }
                    Err(err) => {
                        // A real store error is a genuine apply failure:
                        // surface it instead of discarding it so the
                        // caller counts it and the replica fails closed.
                        return Err(RedDBError::Internal(err.to_string()));
                    }
                }
            }
            ChangeOperation::Refresh => {
                // Issue #596 slice 9d — replica replay of
                // `REFRESH MATERIALIZED VIEW v`. The primary
                // emitted the serialized backing-collection
                // contents in `refresh_records`; apply the
                // atomic swap on the replica's local store
                // (which also persists a `RefreshCollection`
                // WAL action so the post-swap contents survive
                // a replica restart).
                let records = record.refresh_records.clone().ok_or_else(|| {
                    RedDBError::Internal(
                        "replication refresh record missing refresh_records payload".to_string(),
                    )
                })?;
                for bytes in &records {
                    let (entity, _) =
                        UnifiedStore::deserialize_entity_record(bytes, store.format_version())
                            .map_err(|err| RedDBError::Internal(err.to_string()))?;
                    replayed_xid = replayed_xid.max(entity.max_transaction_id());
                }
                let view = materialized_view::of_refresh(record)?;
                // Older versions sent only the tenant of the owner.
                let owner = match &view {
                    Some(view) => view.owner.as_ref().map(|owner| owner.tenant()),
                    None => record
                        .metadata
                        .as_ref()
                        .and_then(|metadata| metadata.get("owner_tenant"))
                        .map(|tenant| tenant.as_str()),
                };
                if let Some(Some(tenant)) = owner {
                    materialized_view::record_owner_tenant(&store, &record.collection, tenant)?;
                }
                store
                    .refresh_collection_from_records(&record.collection, records)
                    .map_err(|err| RedDBError::Internal(err.to_string()))?;
                if let Some(view) = &view {
                    materialized_view::follow_descriptor(&store, view)?;
                } else if let Some(tenant) = owner {
                    materialized_view::forget_other_owners(&store, &record.collection, tenant)?;
                }
            }
            ChangeOperation::Insert | ChangeOperation::Update => {
                let mut entity = if has_indexes {
                    incoming.clone()
                } else {
                    incoming.take()
                }
                .ok_or_else(|| {
                    RedDBError::Internal("replication record missing entity payload".to_string())
                })?;
                if let Some(xid) = transaction_xid {
                    let existing = previous.iter().find(|old| {
                        old.id == entity.id
                            && runtime.is_some_and(|runtime| {
                                !runtime.snapshot_manager().is_aborted(old.xmin)
                            })
                    });
                    // Replaying a durable physical version after a lost ACK
                    // cannot transfer its visibility to a new, abortable xid.
                    entity.set_xmin(existing.map(|old| old.xmin).unwrap_or(xid));
                    if entity.xmax != 0 {
                        entity.set_xmax(
                            existing
                                .filter(|old| {
                                    old.xmax != 0
                                        && runtime.is_some_and(|runtime| {
                                            !runtime.snapshot_manager().is_aborted(old.xmax)
                                        })
                                })
                                .map(|old| old.xmax)
                                .unwrap_or(xid),
                        );
                    } else if let Some(existing) = existing {
                        entity.set_xmax(existing.xmax);
                    }
                } else if matches!(entity.kind, EntityKind::TableRow { .. }) && entity.xmax == 0 {
                    if let Some(runtime) = runtime {
                        // Source and replica allocators are independent. A source
                        // xid already in a local snapshot's past must not make a
                        // newly arriving physical version visible retroactively.
                        if let Some(existing) = previous.iter().find(|old| old.id == entity.id) {
                            entity.set_xmin(existing.xmin);
                        } else {
                            entity.set_xmin(
                                entity
                                    .xmin
                                    .max(runtime.snapshot_manager().allocate_replayed_xid()),
                            );
                        }
                    }
                }

                let replaced = previous.iter().find(|old| old.id == entity.id);
                // Issue #813 — MVCC table-row supersession on the replica.
                //
                // Reuse `previous` (populated under `vault_publication_lock`
                // above whenever `operation == Update || logical_id != id`)
                // instead of scanning the collection a second time.
                if matches!(entity.kind, EntityKind::TableRow { .. })
                    && (record.operation == ChangeOperation::Update
                        || entity.logical_id() != entity.id)
                {
                    let new_id = entity.id;
                    let superseding_xid = if entity.xmin != 0 { entity.xmin } else { 1 };
                    let stale: Vec<_> = previous
                        .iter()
                        .filter(|version| version.id != new_id && can_close(version.xmax))
                        .cloned()
                        .collect();
                    if !stale.is_empty() {
                        let manager = store
                            .get_collection(&record.collection)
                            .ok_or_else(|| RedDBError::NotFound(record.collection.clone()))?;
                        let mut changed = Vec::with_capacity(stale.len());
                        for mut version in stale {
                            if let Some(undo) = undo.as_deref_mut().filter(|undo| {
                                replaced.is_some()
                                    || (undo.track_insertions && transaction_xid.is_none())
                            }) {
                                undo.remember(&store, &record.collection, &version)?;
                            }
                            note_contested(&version);
                            version.set_xmax(superseding_xid);
                            manager
                                .update(version.clone())
                                .map_err(|err| RedDBError::Internal(err.to_string()))?;
                            changed.push(version);
                        }
                        store
                            .persist_entities_to_pager(&record.collection, &changed)
                            .map_err(|err| RedDBError::Internal(err.to_string()))?;
                    }
                }

                crate::runtime::chunk_list::list_chunks_of_new_rows(
                    db,
                    &record.collection,
                    [&entity],
                );
                if let Some(replaced) = replaced {
                    if let Some(undo) = undo.as_deref_mut() {
                        undo.remember(&store, &record.collection, replaced)?;
                    }
                    let manager = store
                        .get_collection(&record.collection)
                        .ok_or_else(|| RedDBError::NotFound(record.collection.clone()))?;
                    manager
                        .update(entity.clone())
                        .map_err(|err| RedDBError::Internal(err.to_string()))?;
                    store
                        .persist_entities_to_pager(
                            &record.collection,
                            std::slice::from_ref(&entity),
                        )
                        .map_err(|err| RedDBError::Internal(err.to_string()))?;
                } else {
                    store
                        .insert_auto(&record.collection, entity.clone())
                        .map_err(|err| RedDBError::Internal(err.to_string()))?;
                }
                if let Some(metadata) = metadata {
                    if let Err(error) = store.set_metadata(&record.collection, entity.id, metadata)
                    {
                        if publish_progress.is_some() {
                            drop(capture.take());
                            discard_prepared_insert()?;
                        }
                        return Err(RedDBError::Internal(error.to_string()));
                    }
                }
                store
                    .context_index()
                    .index_entity(&record.collection, &entity);
                db.refresh_turbo_vector(&record.collection, &entity);
                // Keep HypertableRegistry chunk bounds synchronized on hot-mirrors
                // and rebalanced nodes so promoted owners retain accurate chunk
                // pruning and columnar sealing metadata without full scans.
                if let Some(spec) = db.hypertables().get(&record.collection) {
                    if let RowTime::At(time) = spec.time_of(&entity, None) {
                        let _ = db.hypertables().route(&record.collection, time);
                    }
                }
                // Publish the visibility floor only after this record's WAL
                // batch and metadata have become durable.
                replayed_xid = entity.max_transaction_id();
            }
            ChangeOperation::CreateKv
            | ChangeOperation::CreateTenantTable
            | ChangeOperation::CreateTable
            | ChangeOperation::CreateIndex
            | ChangeOperation::AccessRules
            | ChangeOperation::Transaction => {
                unreachable!("transaction members are validated")
            }
        }
        let observe_committed_xid = || {
            if transaction_xid.is_none() {
                if let Some(manager) = store.snapshot_manager.get() {
                    manager.observe_committed_xid(replayed_xid);
                }
            }
        };
        if publish_progress.is_none() {
            if let Some(capture) = capture.take() {
                store
                    .append_deferred_store_wal_actions(capture.finish())
                    .map_err(|error| RedDBError::Internal(error.to_string()))?;
            }
            observe_committed_xid();
        }
        if let Some(indexes) = indexes {
            let publish = if has_indexes {
                (|| -> Result<(), String> {
                    for entity in &previous {
                        indexes.index_entity_delete(
                            &record.collection,
                            entity.id,
                            &crate::runtime::index_fields_snapshot(entity),
                        )?;
                    }
                    let current = match record.operation {
                        ChangeOperation::Refresh => store
                            .get_collection(&record.collection)
                            .map(|manager| manager.query_all(|entity| entity.xmax == 0))
                            .unwrap_or_default(),
                        ChangeOperation::Insert | ChangeOperation::Update => incoming
                            .into_iter()
                            .filter(|entity| entity.xmax == 0)
                            .collect(),
                        ChangeOperation::Delete => Vec::new(),
                        ChangeOperation::CreateKv
                        | ChangeOperation::CreateTenantTable
                        | ChangeOperation::CreateTable
                        | ChangeOperation::CreateIndex
                        | ChangeOperation::AccessRules
                        | ChangeOperation::Transaction => {
                            unreachable!("transaction members are validated")
                        }
                    };
                    for entity in &current {
                        indexes.index_entity_insert(
                            &record.collection,
                            entity.id,
                            &crate::runtime::index_fields_snapshot(entity),
                        )?;
                    }
                    if let Some(undo) = undo {
                        previous.retain(|old| {
                            !is_aborted(old.xmin) && (old.xmax == 0 || is_aborted(old.xmax))
                        });
                        undo.indexes
                            .push((record.collection.clone(), previous, current));
                    }
                    Ok(())
                })()
            } else {
                Ok(())
            };
            if batch_ctx.is_none() {
                if let Some(runtime) = runtime {
                    runtime.invalidate_result_cache_for_table(&record.collection);
                }
            }
            if let Err(error) = publish {
                // A partially repaired index must never answer subsequent
                // queries. Keep durable declarations for rebuild on restart.
                for index in indexes.list_indices(&record.collection) {
                    indexes.drop_index(&index.name, &record.collection);
                }
                if publish_progress.is_some() {
                    drop(capture.take());
                    discard_prepared_insert()?;
                }
                return Err(RedDBError::Internal(error));
            }
        }
        if let Some(publish_progress) = publish_progress {
            // Keep the store and index guards until both the row and the
            // progress that proves it are durable. Index errors precede ACK.
            let actions = capture
                .expect("replica insert takes its own WAL capture")
                .finish();
            if let Err(error) = publish_progress(actions) {
                if let Some(indexes) = indexes {
                    for index in indexes.list_indices(&record.collection) {
                        indexes.drop_index(&index.name, &record.collection);
                    }
                }
                discard_prepared_insert()?;
                return Err(error);
            }
            observe_committed_xid();
        }
        // Issue #1242 — only reached on successful apply (all early `return
        // Err` paths skip this). Fenced and error records never reach here.
        metrics
            .bytes_applied_total
            .fetch_add(payload_bytes, Ordering::Relaxed);
        metrics
            .records_applied_total
            .fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    /// Decode and fail-closed pre-validate a plain DML `Transaction` envelope
    /// (`1..=65_536` members, `<= 16 MiB`, every member `Insert | Update |
    /// Delete`). Returns `Ok(None)` for single-member catalog-create envelopes
    /// so they stay on the barrier path.
    fn decode_plain_dml_transaction_members(
        store: &UnifiedStore,
        record: &ChangeRecord,
        range_fence: Option<&RangeAuthority>,
    ) -> RedDBResult<Option<Vec<ChangeRecord>>> {
        let encoded = record
            .refresh_records
            .as_ref()
            .ok_or_else(|| RedDBError::Internal("replication transaction has no members".into()))?;
        if encoded.is_empty()
            || encoded.len() > 65_536
            || encoded.iter().map(Vec::len).sum::<usize>() > max_transaction_bytes()
        {
            return Err(RedDBError::InvalidOperation(
                "invalid replication transaction size".into(),
            ));
        }
        let members = encoded
            .iter()
            .map(|bytes| ChangeRecord::decode(bytes))
            .collect::<Result<Vec<_>, _>>()
            .map_err(RedDBError::Internal)?;
        if let [member] = members.as_slice() {
            if member.operation.is_catalog_create() {
                return Ok(None);
            }
        }
        for member in &members {
            if member.collection == OP_DEDUP_SYSTEM_COLLECTION {
                let _ = decode_and_verify_op_dedup_record(member, range_fence)?;
                continue;
            }
            if !matches!(
                member.operation,
                ChangeOperation::Insert | ChangeOperation::Update | ChangeOperation::Delete
            ) {
                return Err(RedDBError::InvalidOperation(
                    "unsupported replication transaction member".into(),
                ));
            }
            if let Some(bytes) = &member.entity_bytes {
                let entity = UnifiedStore::deserialize_entity(bytes, store.format_version())
                    .map_err(|error| RedDBError::Internal(error.to_string()))?;
                if entity.id.raw() != member.entity_id {
                    return Err(RedDBError::Internal(
                        "replication member identity mismatch".into(),
                    ));
                }
            } else if member.operation != ChangeOperation::Delete {
                return Err(RedDBError::Internal(
                    "replication member missing entity".into(),
                ));
            }
            if let Some(metadata) = &member.metadata {
                metadata_from_json(&wire_json_to_server_json(metadata))?;
            }
        }
        Ok(Some(members))
    }

    fn apply_transaction(
        db: &RedDB,
        record: &ChangeRecord,
        _mode: ApplyMode,
        metrics: &ReplicaApplyMetrics,
    ) -> RedDBResult<()> {
        let encoded = record
            .refresh_records
            .as_ref()
            .ok_or_else(|| RedDBError::Internal("replication transaction has no members".into()))?;
        if encoded.is_empty()
            || encoded.len() > 65_536
            || encoded.iter().map(Vec::len).sum::<usize>() > max_transaction_bytes()
        {
            return Err(RedDBError::InvalidOperation(
                "invalid replication transaction size".into(),
            ));
        }
        let members = encoded
            .iter()
            .map(|bytes| ChangeRecord::decode(bytes))
            .collect::<Result<Vec<_>, _>>()
            .map_err(RedDBError::Internal)?;
        if let [member] = members.as_slice() {
            if member.operation.is_catalog_create() {
                apply_catalog_create(db, member)?;
                metrics.bytes_applied_total.fetch_add(
                    member
                        .entity_bytes
                        .as_ref()
                        .map_or(0, |bytes| bytes.len() as u64),
                    Ordering::Relaxed,
                );
                metrics
                    .records_applied_total
                    .fetch_add(1, Ordering::Relaxed);
                return Ok(());
            }
        }
        let store = db.store();
        // Reject malformed or recursive envelopes before mutating any member.
        for member in &members {
            if member.collection == OP_DEDUP_SYSTEM_COLLECTION {
                let _ = decode_and_verify_op_dedup_record(member, None)?;
                continue;
            }
            if !matches!(
                member.operation,
                ChangeOperation::Insert | ChangeOperation::Update | ChangeOperation::Delete
            ) {
                return Err(RedDBError::InvalidOperation(
                    "unsupported replication transaction member".into(),
                ));
            }
            if let Some(bytes) = &member.entity_bytes {
                let entity = UnifiedStore::deserialize_entity(bytes, store.format_version())
                    .map_err(|error| RedDBError::Internal(error.to_string()))?;
                if entity.id.raw() != member.entity_id {
                    return Err(RedDBError::Internal(
                        "replication member identity mismatch".into(),
                    ));
                }
            } else if member.operation != ChangeOperation::Delete {
                return Err(RedDBError::Internal(
                    "replication member missing entity".into(),
                ));
            }
            if let Some(metadata) = &member.metadata {
                metadata_from_json(&wire_json_to_server_json(metadata))?;
            }
        }
        let runtime = db
            .runtime
            .get()
            .and_then(crate::runtime::WeakRuntime::upgrade);
        let indexes = runtime.as_ref().map(|runtime| runtime.index_store_ref());
        let _indexes = indexes.map(|indexes| indexes.begin_unscoped_indexed_mutation());
        let mut collections: Vec<_> = members.iter().map(|member| &member.collection).collect();
        collections.sort_unstable();
        collections.dedup();
        let topology: Vec<_> = indexes
            .map(|indexes| {
                collections
                    .iter()
                    .map(|collection| indexes.collection_topology_lock(collection))
                    .collect()
            })
            .unwrap_or_default();
        let _topology: Vec<_> = topology.iter().map(|lock| lock.read()).collect();
        let _storage = store.vault_publication_lock.lock();
        let manager = store.snapshot_manager.get();
        let xid = manager.map(|manager| manager.begin());
        let mut undo = ReplayUndo::default();
        let capture = crate::storage::unified::store::StoreWalCaptureGuard::begin(None);
        let applied = (|| -> RedDBResult<()> {
            for member in &members {
                Self::apply_member_inner(db, member, metrics, xid, None, None, Some(&mut undo))?;
                #[cfg(test)]
                if std::ptr::eq(member, &members[0]) {
                    let barrier = metrics
                        .transaction_member_barrier
                        .lock()
                        .expect("test barrier mutex")
                        .clone();
                    if let Some(barrier) = barrier {
                        barrier.wait();
                        barrier.wait();
                    }
                }
            }
            let actions = capture.finish();
            undo.publish(|| store.append_deferred_store_wal_actions(actions))
                .map_err(|error| RedDBError::Internal(error.to_string()))
        })();
        match applied {
            Ok(()) => {
                if let (Some(manager), Some(xid)) = (manager, xid) {
                    manager.commit(xid);
                }
                Ok(())
            }
            Err(error) => {
                if let (Some(manager), Some(xid)) = (manager, xid) {
                    manager.rollback(xid);
                }
                let restored = undo.restore(db, runtime.as_ref());
                if let Some(runtime) = &runtime {
                    for collection in collections {
                        runtime.invalidate_result_cache_for_table(collection);
                    }
                }
                restored?;
                Err(error)
            }
        }
    }
}

// A range position must also distinguish metadata, entity kind and the other
// wire fields omitted by the original idempotency hash.
pub(crate) fn range_position_hash(record: &ChangeRecord) -> [u8; 32] {
    let bytes =
        reddb_wire::replication::encode_change_record_fragments(std::slice::from_ref(record));
    *blake3::hash(&bytes).as_bytes()
}

/// A replacement of one large row travels as a transaction, so a transaction
/// may be as large as the message that brought it.
fn max_transaction_bytes() -> usize {
    crate::transport::grpc_max_message_bytes().max(16 * 1024 * 1024)
}

fn record_payload_hash(record: &ChangeRecord) -> [u8; 32] {
    let mut hasher = crate::crypto::sha256::Sha256::new();
    hasher.update(&record.term.to_le_bytes());
    hasher.update(&record.lsn.to_le_bytes());
    hasher.update(&[record.operation as u8]);
    hasher.update(record.collection.as_bytes());
    hasher.update(&record.entity_id.to_le_bytes());
    // Issue #991 — range authority participates in the payload hash so two
    // records at the same LSN that differ only in range identity or ownership
    // epoch are flagged divergent rather than silently treated as idempotent.
    // `u64::MAX` stands in for an absent field (a value real epochs/ids never
    // reach) so `None` and `Some(MAX)` stay distinguishable.
    hasher.update(&record.range_id.unwrap_or(u64::MAX).to_le_bytes());
    hasher.update(&record.ownership_epoch.unwrap_or(u64::MAX).to_le_bytes());
    if let Some(bytes) = &record.entity_bytes {
        hasher.update(bytes);
    }
    if record.collection == OP_DEDUP_SYSTEM_COLLECTION {
        if let Some(key) = record.metadata.as_ref().and_then(|value| value.as_str()) {
            hasher.update(key.as_bytes());
        }
    }
    // Issue #596 slice 9d — refresh payload participates in the
    // payload-hash so the same-LSN-idempotent / different-payload-
    // divergence state machine works for Refresh records too.
    if let Some(records) = &record.refresh_records {
        hasher.update(&(records.len() as u64).to_le_bytes());
        for r in records {
            hasher.update(&(r.len() as u64).to_le_bytes());
            hasher.update(r);
        }
    }
    hasher.finalize()
}

fn hex_digest(bytes: &[u8; 32]) -> String {
    crate::utils::to_hex(bytes)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::replication::cdc::ChangeOperation;
    use crate::storage::{EntityData, EntityId, EntityKind, RedDB, RowData, UnifiedEntity};
    use reddb_types::Value;
    use std::sync::Arc;

    /// An older version sent no definition with the rows of a view, only
    /// the tenant that they belong to.
    #[test]
    fn b196_a_refresh_tells_the_replica_whose_rows_it_holds() {
        use crate::runtime::continuous_materialized_view::view_ownership;

        let db = RedDB::new();
        let applier = LogicalChangeApplier::new(0);
        let apply = |lsn: u64, metadata: Option<serde_json::Value>| {
            let mut refresh = ChangeRecord::for_refresh(lsn, 1, "b196_mv", Vec::new());
            refresh.metadata = metadata;
            let refresh = ChangeRecord::decode(&refresh.encode()).expect("round trip");
            applier
                .apply(&db, &refresh, ApplyMode::Replica)
                .expect("apply");
        };
        let store = db.store();
        let owners = || {
            view_ownership(&store, Some(&["b196_mv"]))
                .expect("owners")
                .into_iter()
                .map(|view| view.tenant)
                .collect::<Vec<_>>()
        };
        let acme = vec![Some("acme".to_string())];
        let owned_by = |tenant: Option<&str>| Some(serde_json::json!({ "owner_tenant": tenant }));
        // An older primary says nothing, and changes nothing.
        apply(1, None);
        assert!(owners().is_empty());
        apply(2, owned_by(Some("acme")));
        assert_eq!(owners(), acme);
        apply(3, None);
        assert_eq!(owners(), acme);
        apply(4, owned_by(Some("acme")));
        assert_eq!(owners(), acme);
        apply(5, owned_by(Some("victim")));
        assert_eq!(owners(), [Some("victim".to_string())]);
        apply(6, owned_by(None));
        assert!(owners().is_empty());
    }

    /// A primary publishes a table that it has made already when an earlier
    /// write was still open, and a replica can receive one again after a restart.
    #[test]
    fn a_table_with_a_primary_key_can_arrive_twice() {
        let primary =
            crate::RedDBRuntime::with_options(crate::RedDBOptions::in_memory()).expect("primary");
        let replica = RedDB::new();
        for turn in 0..20 {
            let name = format!("made{turn}");
            primary
                .execute_query(&format!(
                    "CREATE TABLE {name} (id INTEGER PRIMARY KEY, note TEXT)"
                ))
                .expect("create");
            let contract = primary.db().collection_contract(&name).expect("contract");
            let record = |contract: crate::physical::CollectionContract| {
                let mut record = record(1, b"");
                record.operation = ChangeOperation::CreateTable;
                record.collection = name.clone();
                record.entity_id = 0;
                record.entity_bytes =
                    Some(crate::physical::serialize_collection_contracts(&[contract]));
                record.metadata = None;
                record
            };
            for _ in 0..2 {
                apply_catalog_create(&replica, &record(contract.clone())).expect("same table");
            }
            let mut other = contract;
            other.append_only = !other.append_only;
            let refused = apply_catalog_create(&replica, &record(other)).expect_err("another one");
            assert!(refused.to_string().contains("conflicts with"), "{refused}");
        }
    }

    #[test]
    fn transaction_members_become_visible_together() {
        let replica =
            crate::RedDBRuntime::with_options(crate::RedDBOptions::in_memory()).expect("replica");
        replica
            .execute_query("CREATE TABLE users (id INT, payload BLOB)")
            .expect("schema");
        // Initialize the durable result-cache format before the test pauses a
        // transaction while holding the publication lock. A real transaction
        // completes without this test-only barrier; letting the first read
        // create cache metadata inside the pause would deadlock the harness
        // rather than exercise transaction visibility.
        assert!(replica
            .execute_query("SELECT id FROM users")
            .expect("initialize read metadata")
            .result
            .records
            .is_empty());
        let applier = Arc::new(LogicalChangeApplier::new(0));
        let barrier = Arc::new(std::sync::Barrier::new(2));
        *applier
            .metrics()
            .transaction_member_barrier
            .lock()
            .expect("barrier mutex") = Some(barrier.clone());
        let transaction =
            ChangeRecord::for_transaction(1, 1, vec![record(1, b"a"), record(2, b"b")]);
        let writer = replica.clone();
        let worker = std::thread::spawn(move || {
            applier.apply(writer.db().as_ref(), &transaction, ApplyMode::Replica)
        });
        barrier.wait();
        let during = replica.execute_query("SELECT id FROM users");
        barrier.wait();
        worker
            .join()
            .expect("apply worker")
            .expect("apply transaction");
        assert!(during.expect("concurrent query").result.records.is_empty());
        assert_eq!(
            replica
                .execute_query("SELECT id FROM users")
                .expect("query")
                .result
                .records
                .len(),
            2
        );
    }

    #[test]
    fn a_large_row_can_be_replaced_in_one_transaction() {
        let replica =
            crate::RedDBRuntime::with_options(crate::RedDBOptions::in_memory()).expect("replica");
        let applier = LogicalChangeApplier::new(0);
        let large = vec![7; 17 * 1024 * 1024];
        let replace = |lsn: u64| {
            let mut deletion = record(lsn, b"");
            deletion.operation = ChangeOperation::Delete;
            deletion.entity_id = lsn - 1;
            deletion.entity_bytes = None;
            ChangeRecord::for_transaction(lsn, 1, vec![deletion, record(lsn, &large)])
        };
        let db = replica.db();
        applier
            .apply(db.as_ref(), &record(1, b"small"), ApplyMode::Replica)
            .expect("row");
        applier
            .apply(db.as_ref(), &replace(2), ApplyMode::Replica)
            .expect("replacement alone");
        applier
            .apply_replica_batch(db.as_ref(), &[replace(3), record(4, b"small")], None)
            .expect("replacement in a batch");
        let rows = db.store().get_collection("users").expect("rows");
        let live = rows.query_all(|row| row.xmax == 0);
        let mut ids: Vec<_> = live.iter().map(|row| row.id.raw()).collect();
        ids.sort_unstable();
        assert_eq!(ids, [3, 4]);
    }

    #[test]
    fn transaction_retry_supersedes_versions_from_aborted_apply() {
        let replica = crate::RedDBRuntime::with_options(crate::RedDBOptions::in_memory())
            .expect("in-memory replica should open");
        replica
            .execute_query("CREATE TABLE users (id INT, payload BLOB)")
            .expect("users table should be created");
        let applier = LogicalChangeApplier::new(0);
        applier
            .apply(
                replica.db().as_ref(),
                &record(1, b"old"),
                ApplyMode::Replica,
            )
            .expect("initial record should apply");
        let mut update = record(2, b"new");
        let mut entity = UnifiedStore::deserialize_entity(
            update
                .entity_bytes
                .as_ref()
                .expect("update record should contain an entity"),
            crate::api::REDDB_FORMAT_VERSION,
        )
        .expect("update entity should deserialize");
        entity.set_logical_id(EntityId::new(1));
        update.entity_bytes = Some(UnifiedStore::serialize_entity(
            &entity,
            replica.db().store().format_version(),
        ));
        update.operation = ChangeOperation::Update;
        let transaction = ChangeRecord::for_transaction(2, 1, vec![update]);
        replica
            .db()
            .store()
            .test_fail_deferred_wal_append
            .store(true, Ordering::Release);
        assert!(applier
            .apply(replica.db().as_ref(), &transaction, ApplyMode::Replica)
            .is_err());
        assert_eq!(
            replica
                .execute_query("SELECT * FROM users")
                .expect("users query should succeed after failed apply")
                .result
                .records
                .len(),
            1
        );
        applier
            .apply(replica.db().as_ref(), &transaction, ApplyMode::Replica)
            .expect("transaction retry should apply");
        let versions = replica
            .db()
            .store()
            .get_collection("users")
            .expect("users collection should exist")
            .query_all(|_| true);
        assert_eq!(
            replica
                .execute_query("SELECT * FROM users")
                .expect("users query should succeed after retry")
                .result
                .records
                .len(),
            1,
            "versions: {:?}",
            versions
                .iter()
                .map(|row| (row.id, row.logical_id(), row.xmin, row.xmax))
                .collect::<Vec<_>>()
        );
        assert_eq!(applier.last_applied_lsn(), 2);
    }

    /// B-749: every update read the whole table for the version before it.
    #[test]
    fn updates_do_not_read_the_whole_table_for_each_row() {
        use crate::storage::unified::store::ROW_VERSION_WALKS;

        const ROWS: u64 = 40;
        let (db, path) = open_db();
        let version = |db: &RedDB, lsn: u64, id: u64, row: u64| {
            // The API version predates logical row ids. Encode the change in
            // the store's format, just as the primary does.
            let mut entity = table_row_entity(row);
            entity.id = EntityId::new(id);
            entity.set_logical_id(EntityId::new(row));
            entity.set_xmin(lsn);
            entity.sequence_id = lsn;
            let operation = if id == row {
                ChangeOperation::Insert
            } else {
                ChangeOperation::Update
            };
            change_record_from_entity(
                lsn,
                100 + lsn,
                operation,
                "users",
                "row",
                &entity,
                db.store().format_version(),
                None,
            )
        };
        let live = |db: &RedDB| {
            let mut rows = Vec::new();
            db.store()
                .get_collection("users")
                .expect("users")
                .try_for_each_entity(usize::MAX, |row| {
                    if row.xmax == 0 {
                        rows.push((row.logical_id().raw(), row.id.raw()));
                    }
                    true
                })
                .expect("read");
            rows.sort_unstable();
            rows
        };
        let apply = |db: &RedDB, applier: &LogicalChangeApplier, lsn: u64, id: u64, row: u64| {
            applier
                .apply(db, &version(db, lsn, id, row), ApplyMode::Replica)
                .expect("apply");
        };

        let applier = LogicalChangeApplier::new(0);
        for row in 1..=ROWS {
            apply(&db, &applier, row, row, row);
        }
        ROW_VERSION_WALKS.with(|walks| walks.set(0));
        let mut lsn = ROWS;
        for round in 1..=3 {
            for row in 1..=ROWS {
                lsn += 1;
                apply(&db, &applier, lsn, round * 1000 + row, row);
            }
        }
        assert_eq!(ROW_VERSION_WALKS.with(|walks| walks.get()), 1);
        let expected: Vec<_> = (1..=ROWS).map(|row| (row, 3000 + row)).collect();
        assert_eq!(live(&db), expected);

        // After a restart nothing is known, but one look is enough for all rows.
        ROW_VERSION_WALKS.with(|walks| walks.set(0));
        db.flush().expect("flush");
        drop(db);
        let db = RedDB::open(&path).expect("reopen");
        let applier = LogicalChangeApplier::new(lsn);
        for row in 1..=ROWS {
            lsn += 1;
            apply(&db, &applier, lsn, 4000 + row, row);
        }
        assert_eq!(ROW_VERSION_WALKS.with(|walks| walks.get()), 1);
        let expected: Vec<_> = (1..=ROWS).map(|row| (row, 4000 + row)).collect();
        assert_eq!(live(&db), expected);

        // Old physical versions may have been reclaimed at the first restart.
        // The runtime test a_row_that_was_visible_twice_stays_repaired seeds
        // duplicates before reopening. Here check a second cold replay.
        db.flush().expect("flush");
        drop(db);
        let db = RedDB::open(&path).expect("reopen");
        assert_eq!(live(&db), expected);
        ROW_VERSION_WALKS.with(|walks| walks.set(0));
        let applier = LogicalChangeApplier::new(lsn);
        for row in 1..=ROWS {
            lsn += 1;
            apply(&db, &applier, lsn, 5000 + row, row);
            assert_eq!(live(&db).len(), expected.len());
        }
        assert_eq!(ROW_VERSION_WALKS.with(|walks| walks.get()), 1);
        let expected: Vec<_> = (1..=ROWS).map(|row| (row, 5000 + row)).collect();
        assert_eq!(live(&db), expected);

        // The same changes once more, as after a lost position.
        let applier = LogicalChangeApplier::new(lsn - ROWS);
        for row in 1..=ROWS {
            apply(&db, &applier, lsn - ROWS + row, 5000 + row, row);
        }
        assert_eq!(live(&db), expected);
        drop(db);
        let _ = std::fs::remove_dir_all(path.parent().expect("folder"));
    }

    #[test]
    fn failed_same_id_replay_restores_the_secondary_index() {
        let receiver = crate::RedDBRuntime::in_memory().expect("receiver");
        receiver
            .execute_query("CREATE TABLE users (balance INT)")
            .expect("table");
        receiver
            .execute_query("CREATE INDEX by_balance ON users (balance) USING BTREE")
            .expect("index");
        let db = receiver.db();
        let change = |lsn, operation, value| {
            let mut row = table_row_entity(1);
            row.data = EntityData::Row(RowData::with_names(
                vec![Value::Integer(value)],
                vec!["balance".to_owned()],
            ));
            change_record_from_entity(
                lsn,
                100 + lsn,
                operation,
                "users",
                "row",
                &row,
                db.store().format_version(),
                None,
            )
        };
        let check = |expected: [usize; 2]| {
            assert!(receiver
                .index_store_ref()
                .list_indices("users")
                .iter()
                .any(|index| index.name == "by_balance"));
            let counts = [10, 17].map(|value| {
                receiver
                    .execute_query(&format!(
                        "SELECT balance FROM users WHERE balance = {value}"
                    ))
                    .expect("indexed read")
                    .result
                    .records
                    .len()
            });
            assert_eq!(counts, expected);
        };
        LogicalChangeApplier::new(0)
            .apply(
                &db,
                &change(1, ChangeOperation::Insert, 10),
                ApplyMode::Replica,
            )
            .expect("original row");
        check([1, 0]);
        let tx =
            ChangeRecord::for_transaction(2, 102, vec![change(2, ChangeOperation::Update, 17)]);
        db.store()
            .test_fail_deferred_wal_append
            .store(true, Ordering::Release);
        LogicalChangeApplier::new(1)
            .apply(&db, &tx, ApplyMode::Replica)
            .expect_err("refuse publication");
        check([1, 0]);
        LogicalChangeApplier::new(1)
            .apply(&db, &tx, ApplyMode::Replica)
            .expect("retry");
        check([0, 1]);
    }

    #[test]
    fn failed_same_id_counter_replay_restores_rows_and_progress_after_restart() {
        use crate::ec::{config::EcFieldConfig, consolidation};
        use crate::replication::ReplicationConfig;
        use crate::{RedDBOptions, RedDBRuntime};

        for (batch, progress) in [(false, false), (true, false), (true, true)] {
            let dir = tempfile::tempdir().expect("directory");
            let options = RedDBOptions::persistent(dir.path().join("receiver.rdb"))
                .with_storage_profile(
                    crate::storage::StorageDeployPreset::PrimaryReplicaDev.selection(),
                )
                .expect("replication profile")
                .with_background_work(false)
                .with_replica_loop_enabled(false)
                .with_auto_checkpoint(0);
            let config = EcFieldConfig::new("wallets", "balance");
            let log = config.tx_collection_name();
            let seed = RedDBRuntime::with_options(options.clone()).expect("seed");
            let id = seed
                .db()
                .row("wallets", vec![("balance", Value::Float(10.0))])
                .save()
                .expect("wallet");
            let tx = seed
                .ec_add("wallets", "balance", id.raw(), 7.0, None)
                .expect("add");
            let store = seed.db().store();
            store
                .set_metadata(
                    "wallets",
                    id,
                    metadata_from_json(&crate::json!({"source":"before"})).expect("metadata"),
                )
                .expect("old metadata");
            let mut members = Vec::new();
            let prepared =
                consolidation::consolidate_with(&store, &config, Some(id.raw()), |rows| {
                    for (collection, row, _) in rows.replacements {
                        members.push(change_record_from_entity(
                            2,
                            102,
                            ChangeOperation::Update,
                            collection,
                            "row",
                            &row,
                            store.format_version(),
                            Some(crate::json!({"source":"after"})),
                        ));
                    }
                    Ok(())
                })
                .expect("prepare changes");
            assert_eq!(prepared.errors, 0);
            assert_eq!(members.len(), 2);
            let first = ChangeRecord::for_transaction(2, 102, members.clone());
            let second = ChangeRecord::for_transaction(3, 103, members);
            let wave = [first, second];
            seed.checkpoint().expect("save pending amount");
            drop(store);
            drop(seed);

            let options = options.with_replication(ReplicationConfig::replica("127.0.0.1:1"));
            let open = || RedDBRuntime::with_options(options.clone()).expect("receiver");
            let check = |receiver: &RedDBRuntime, applied: bool| {
                let status = receiver.ec_status("wallets", "balance", id.raw());
                assert_eq!(
                    (status.consolidated, status.pending_transactions),
                    if applied { (17.0, 0) } else { (10.0, 1) }
                );
                let store = receiver.db().store();
                let (marker, metadata) = store
                    .try_get_with_metadata(&log, EntityId::new(tx), usize::MAX)
                    .expect("read amount")
                    .expect("amount");
                assert_eq!(
                    marker.data.as_row().expect("row").get_field("applied"),
                    Some(&Value::Boolean(applied))
                );
                let expected = if applied {
                    crate::json!({"source":"after"})
                } else {
                    crate::json!({})
                };
                assert_eq!(
                    crate::application::entity::metadata_to_json(&metadata.unwrap_or_default()),
                    expected,
                    "marker metadata: batch={batch}, progress={progress}, applied={applied}"
                );
                let metadata = store
                    .try_get_metadata("wallets", id, usize::MAX)
                    .expect("read metadata")
                    .expect("wallet metadata");
                let source = if applied { "after" } else { "before" };
                assert_eq!(
                    crate::application::entity::metadata_to_json(&metadata),
                    crate::json!({"source": source})
                );
            };
            let replay = |receiver: &RedDBRuntime, applier: &LogicalChangeApplier| {
                let db = receiver.db();
                if !batch {
                    return applier.apply(&db, &wave[0], ApplyMode::Replica).map(|_| ());
                }
                let mut publish = |actions| {
                    db.store()
                        .publish_replica_control_with_wal(
                            &[],
                            &crate::json!({"last_applied_lsn": 3}),
                            actions,
                        )
                        .map_err(RedDBError::from)
                };
                let publish = progress.then_some(&mut publish as &mut ReplicaProgressPublisher<'_>);
                applier
                    .apply_replica_batch_with_progress(&db, &wave, None, publish)
                    .map(|_| ())
            };

            let receiver = open();
            check(&receiver, false);
            let prior = receiver.current_durable_logical_lsn();
            let applier = LogicalChangeApplier::new(1);
            receiver
                .db()
                .store()
                .test_fail_deferred_wal_append
                .store(true, Ordering::Release);
            replay(&receiver, &applier).expect_err("refuse publication");
            assert!(!receiver
                .db()
                .store()
                .test_fail_deferred_wal_append
                .load(Ordering::Acquire));
            assert_eq!(applier.last_applied_lsn(), 1);
            assert_eq!(receiver.current_durable_logical_lsn(), prior);
            check(&receiver, false);
            receiver.checkpoint().expect("save after failed replay");
            drop(receiver);
            let receiver = open();
            check(&receiver, false);
            assert_eq!(receiver.current_durable_logical_lsn(), prior);
            for _ in 0..2 {
                let applier = LogicalChangeApplier::new(1);
                replay(&receiver, &applier).expect("retry with a fresh applier");
                assert_eq!(applier.last_applied_lsn(), if batch { 3 } else { 2 });
                check(&receiver, true);
            }
            drop(receiver);
            let receiver = open();
            check(&receiver, true);
            if progress {
                assert_eq!(receiver.current_durable_logical_lsn(), 3);
            }
        }
    }

    #[test]
    fn failed_mixed_replay_restores_the_predecessor_of_a_new_version() {
        let receiver = crate::RedDBRuntime::in_memory().expect("receiver");
        let db = receiver.db();
        let store = db.store();
        let change = |id, logical_id| {
            let mut row = table_row_entity(id);
            row.set_logical_id(EntityId::new(logical_id));
            let op = if id == logical_id {
                ChangeOperation::Insert
            } else {
                ChangeOperation::Update
            };
            change_record_from_entity(
                id,
                100 + id,
                op,
                "users",
                "row",
                &row,
                store.format_version(),
                None,
            )
        };
        let applier = LogicalChangeApplier::new(0);
        applier
            .apply(&db, &change(1, 1), ApplyMode::Replica)
            .expect("original");
        let wave = [
            change(2, 2),
            change(3, 1),
            ChangeRecord::for_transaction(4, 104, vec![change(4, 4)]),
        ];
        let mut refused = false;
        let mut publish = |_: DeferredStoreWalActions| {
            refused = true;
            Err(RedDBError::Internal("refused progress".into()))
        };
        applier
            .apply_replica_batch_with_progress(&db, &wave, None, Some(&mut publish))
            .expect_err("refuse publication");
        assert!(refused);
        assert_eq!(applier.last_applied_lsn(), 1);
        let original = store
            .try_get("users", EntityId::new(1), usize::MAX)
            .expect("read")
            .expect("original");
        assert_eq!(original.xmax, 0);
        for id in 2..=4 {
            assert!(store
                .try_get("users", EntityId::new(id), usize::MAX)
                .expect("read")
                .is_none());
        }
    }

    #[test]
    fn failed_mixed_counter_replay_removes_new_marker_before_restart_and_retry() {
        check_counter_replay_after_refused_progress(2);
    }

    #[test]
    fn failed_plain_counter_replay_removes_new_marker_before_restart_and_retry() {
        check_counter_replay_after_refused_progress(1);
    }

    fn check_counter_replay_after_refused_progress(batch_len: usize) {
        use crate::ec::transactions::{set_applied, transaction_row, EcOperation};
        use crate::ec::{config::EcFieldConfig, consolidation};
        use crate::replication::ReplicationConfig;
        use crate::storage::unified::store::RowPublication;
        use crate::{RedDBOptions, RedDBRuntime};

        let dir = tempfile::tempdir().expect("directory");
        let options = RedDBOptions::persistent(dir.path().join("receiver.rdb"))
            .with_storage_profile(
                crate::storage::StorageDeployPreset::PrimaryReplicaDev.selection(),
            )
            .expect("replication profile")
            .with_background_work(false)
            .with_replica_loop_enabled(false)
            .with_auto_checkpoint(0);
        let seed = RedDBRuntime::with_options(options.clone()).expect("seed");
        let id = seed
            .db()
            .row("wallets", vec![("balance", Value::Float(10.0))])
            .save()
            .expect("wallet");
        let store = seed.db().store();
        let config = EcFieldConfig::new("wallets", "balance");
        let log = config.tx_collection_name();
        let marker = transaction_row(
            &store,
            &log,
            id.raw(),
            "balance",
            7.0,
            EcOperation::Add,
            None,
        );
        let wallet = store
            .try_get("wallets", id, usize::MAX)
            .expect("read wallet")
            .expect("wallet");
        let mut applied = marker.clone();
        set_applied(&mut applied, true, true).expect("mark applied");
        let mut rows = RowPublication {
            replacements: vec![(log.clone(), applied, None)],
            ..Default::default()
        };
        consolidation::set_counter_value(&mut rows, &store, &config, wallet, 17.0)
            .expect("prepare consolidation");
        let change = |lsn, op, collection: &str, row: &UnifiedEntity| {
            change_record_from_entity(
                lsn,
                100 + lsn,
                op,
                collection,
                "row",
                row,
                store.format_version(),
                None,
            )
        };
        let members = rows
            .replacements
            .iter()
            .map(|(collection, row, _)| change(3, ChangeOperation::Update, collection, row))
            .collect();
        let wave = [
            change(2, ChangeOperation::Insert, &log, &marker),
            ChangeRecord::for_transaction(3, 103, members),
        ];
        let batch = &wave[..batch_len];
        seed.checkpoint().expect("save wallet");
        drop(store);
        drop(seed);

        let options = options.with_replication(ReplicationConfig::replica("127.0.0.1:1"));
        let open = || RedDBRuntime::with_options(options.clone()).expect("receiver");
        let check = |receiver: &RedDBRuntime, balance: f64, pending: u64, applied: Option<bool>| {
            let status = receiver.ec_status("wallets", "balance", id.raw());
            assert_eq!(status.consolidated, balance);
            assert_eq!(status.pending_transactions, pending);
            let row = receiver
                .db()
                .store()
                .try_get(&log, marker.id, usize::MAX)
                .expect("read marker");
            if let Some(applied) = applied {
                assert_eq!(
                    row.expect("marker")
                        .data
                        .as_row()
                        .expect("row")
                        .get_field("applied"),
                    Some(&Value::Boolean(applied))
                );
            } else {
                assert!(row.is_none());
            }
        };
        let replay =
            |receiver: &RedDBRuntime, applier: &LogicalChangeApplier, records: &[ChangeRecord]| {
                let db = receiver.db();
                let last_lsn = records.last().expect("nonempty batch").lsn;
                let mut publish = |actions| {
                    db.store()
                        .publish_replica_control_with_wal(
                            &[],
                            &crate::json!({"last_applied_lsn": last_lsn}),
                            actions,
                        )
                        .map_err(RedDBError::from)
                };
                applier.apply_replica_batch_with_progress(&db, records, None, Some(&mut publish))
            };

        let receiver = open();
        check(&receiver, 10.0, 0, None);
        let prior = receiver.current_durable_logical_lsn();
        for _ in 0..2 {
            let applier = LogicalChangeApplier::new(1);
            let store = receiver.db().store();
            store
                .test_fail_deferred_wal_append
                .store(true, Ordering::Release);
            replay(&receiver, &applier, batch).expect_err("refuse progress publication");
            assert!(!store.test_fail_deferred_wal_append.load(Ordering::Acquire));
            assert_eq!(applier.last_applied_lsn(), 1);
            assert_eq!(receiver.current_durable_logical_lsn(), prior);
            check(&receiver, 10.0, 0, None);
        }
        receiver
            .checkpoint()
            .expect("save after refused publication");
        drop(receiver);
        let receiver = open();
        assert_eq!(receiver.current_durable_logical_lsn(), prior);
        check(&receiver, 10.0, 0, None);
        let applier = LogicalChangeApplier::new(1);
        assert_eq!(
            replay(&receiver, &applier, batch).expect("retry"),
            batch_len
        );
        if batch_len == 1 {
            assert_eq!(applier.last_applied_lsn(), 2);
            check(&receiver, 10.0, 1, Some(false));
            assert_eq!(
                replay(&receiver, &applier, &wave[1..]).expect("consolidate"),
                1
            );
        }
        assert_eq!(applier.last_applied_lsn(), 3);
        check(&receiver, 17.0, 0, Some(true));
        drop(receiver);
        let receiver = open();
        assert_eq!(receiver.current_durable_logical_lsn(), 3);
        check(&receiver, 17.0, 0, Some(true));
    }

    #[test]
    fn replay_of_existing_counter_markers_walks_versions_once_per_collection() {
        use crate::ec::{config::EcFieldConfig, consolidation};
        use crate::storage::unified::store::ROW_VERSION_WALKS;
        use crate::{RedDBOptions, RedDBRuntime};

        let dir = tempfile::tempdir().expect("directory");
        let options = RedDBOptions::persistent(dir.path().join("receiver.rdb"))
            .with_background_work(false)
            .with_auto_checkpoint(0);
        let seed = RedDBRuntime::with_options(options.clone()).expect("seed");
        let id = seed
            .db()
            .row("wallets", vec![("balance", Value::Float(10.0))])
            .save()
            .expect("wallet");
        let add = || {
            for _ in 0..100 {
                seed.ec_add("wallets", "balance", id.raw(), 1.0, None)
                    .expect("add");
            }
        };
        add();
        let history = seed
            .ec_consolidate("wallets", "balance", Some(id.raw()))
            .expect("history");
        assert_eq!(history.transactions_applied, 100);
        add();
        let config = EcFieldConfig::new("wallets", "balance");
        let store = seed.db().store();
        let mut members = Vec::new();
        consolidation::consolidate_with(&store, &config, Some(id.raw()), |rows| {
            for (collection, row, _) in rows.replacements {
                members.push(change_record_from_entity(
                    1,
                    101,
                    ChangeOperation::Update,
                    collection,
                    "row",
                    &row,
                    store.format_version(),
                    None,
                ));
            }
            Ok(())
        })
        .expect("prepare consolidation");
        assert_eq!(members.len(), 101);
        let tx = ChangeRecord::for_transaction(1, 101, members);
        seed.checkpoint().expect("save history and pending markers");
        drop(store);
        drop(seed);

        let receiver = RedDBRuntime::with_options(options).expect("receiver");
        ROW_VERSION_WALKS.with(|walks| walks.set(0));
        LogicalChangeApplier::new(0)
            .apply(&receiver.db(), &tx, ApplyMode::Replica)
            .expect("apply consolidation");
        let walks = ROW_VERSION_WALKS.with(|walks| walks.get());
        assert!(walks <= 2, "{walks} walks for two collections");
        let status = receiver.ec_status("wallets", "balance", id.raw());
        assert_eq!(
            (status.consolidated, status.pending_transactions),
            (210.0, 0)
        );
    }

    #[test]
    fn failed_replay_cannot_hide_an_already_committed_transaction() {
        let replica = crate::RedDBRuntime::with_options(crate::RedDBOptions::in_memory())
            .expect("in-memory replica should open");
        replica
            .execute_query("CREATE TABLE users (id INT, payload BLOB)")
            .expect("users table should be created");
        let transaction =
            ChangeRecord::for_transaction(1, 1, vec![record(1, b"a"), record(2, b"b")]);
        LogicalChangeApplier::new(0)
            .apply(replica.db().as_ref(), &transaction, ApplyMode::Replica)
            .expect("transaction should apply initially");
        replica
            .db()
            .store()
            .test_fail_deferred_wal_append
            .store(true, Ordering::Release);
        assert!(LogicalChangeApplier::new(0)
            .apply(replica.db().as_ref(), &transaction, ApplyMode::Replica)
            .is_err());
        assert_eq!(
            replica
                .execute_query("SELECT * FROM users")
                .expect("users query should succeed after failed replay")
                .result
                .records
                .len(),
            2
        );
    }

    /// Only the primary can know whether the row is really gone.
    #[test]
    fn a_replica_refuses_an_insert_without_its_row() {
        let (db, path) = open_db();
        let applier = LogicalChangeApplier::new(0);
        for operation in [ChangeOperation::Insert, ChangeOperation::Update] {
            let mut change = delete_record(1, "users", 50);
            change.operation = operation;
            applier
                .apply(&db, &change, ApplyMode::Replica)
                .expect_err("the replica must stop");
        }
        assert_eq!(applier.last_applied_lsn(), 0);
        applier
            .apply(&db, &delete_record(1, "users", 50), ApplyMode::Replica)
            .expect("the repaired record");
        assert_eq!(applier.last_applied_lsn(), 1);
        let _ = std::fs::remove_dir_all(path.parent().expect("folder"));
    }

    fn open_db() -> (RedDB, std::path::PathBuf) {
        static SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let seq = SEQ.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!(
            "reddb_logical_apply_{}_{}_{}",
            std::process::id(),
            seq,
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("logical.rdb");
        let db = RedDB::open(&path).unwrap();
        (db, path)
    }

    fn record(lsn: u64, payload: &[u8]) -> ChangeRecord {
        let timestamp = 100 + lsn;
        let mut entity = UnifiedEntity::new(
            EntityId::new(lsn),
            EntityKind::TableRow {
                table: Arc::from("users"),
                row_id: lsn,
            },
            EntityData::Row(RowData::with_names(
                vec![Value::UnsignedInteger(lsn), Value::Blob(payload.to_vec())],
                vec!["id".to_string(), "payload".to_string()],
            )),
        );
        entity.created_at = timestamp;
        entity.updated_at = timestamp;
        entity.sequence_id = lsn;
        change_record_from_entity(
            lsn,
            timestamp,
            ChangeOperation::Insert,
            "users",
            "row",
            &entity,
            crate::api::REDDB_FORMAT_VERSION,
            None,
        )
    }

    fn delete_record(lsn: u64, collection: &str, entity_id: u64) -> ChangeRecord {
        ChangeRecord {
            term: crate::replication::DEFAULT_REPLICATION_TERM,
            lsn,
            timestamp: 100 + lsn,
            operation: ChangeOperation::Delete,
            collection: collection.to_string(),
            entity_id,
            entity_kind: "row".to_string(),
            entity_bytes: None,
            metadata: None,
            publication: None,
            old_key: None,
            refresh_records: None,
            range_id: None,
            ownership_epoch: None,
        }
    }

    fn table_row_entity(id: u64) -> UnifiedEntity {
        let mut entity = UnifiedEntity::new(
            EntityId::new(id),
            EntityKind::TableRow {
                table: Arc::from("users"),
                row_id: id,
            },
            EntityData::Row(RowData::with_names(
                vec![Value::UnsignedInteger(id)],
                vec!["id".to_string()],
            )),
        );
        entity.created_at = 100 + id;
        entity.updated_at = 100 + id;
        entity.sequence_id = id;
        entity
    }

    // Issue #814 — a delete against a missing collection must record an
    // apply miss (not a silent no-op) and still return Ok so the LSN
    // chain advances (idempotent re-pull, #813).
    #[test]
    fn delete_against_missing_collection_records_apply_miss() {
        let (db, path) = open_db();
        let metrics = ReplicaApplyMetrics::default();
        let before = metrics.apply_miss_total.load(Ordering::Relaxed);

        LogicalChangeApplier::apply_record_with_metrics(
            &db,
            &delete_record(1, "no_such_collection", 42),
            ApplyMode::Replica,
            &metrics,
        )
        .expect("missing-target delete is non-fatal");

        assert_eq!(
            metrics.apply_miss_total.load(Ordering::Relaxed),
            before + 1,
            "delete against a missing collection must bump the apply-miss signal"
        );
        let _ = std::fs::remove_file(path);
    }

    // Issue #814 — a delete against an existing collection but absent
    // entity is likewise a recorded miss, not a swallowed no-op.
    #[test]
    fn delete_against_missing_entity_records_apply_miss() {
        let (db, path) = open_db();
        let _ = db.store().get_or_create_collection("users");
        let metrics = ReplicaApplyMetrics::default();

        LogicalChangeApplier::apply_record_with_metrics(
            &db,
            &delete_record(1, "users", 9999),
            ApplyMode::Replica,
            &metrics,
        )
        .expect("missing-entity delete is non-fatal");

        assert_eq!(
            metrics.apply_miss_total.load(Ordering::Relaxed),
            1,
            "delete of an absent entity must bump the apply-miss signal"
        );
        let _ = std::fs::remove_file(path);
    }

    // Issue #814 — the normal path (target present) deletes without
    // firing the miss signal. No behavioral regression.
    #[test]
    fn delete_of_present_target_records_no_apply_miss() {
        let (db, path) = open_db();
        let store = db.store();
        let _ = store.get_or_create_collection("users");
        let id = store
            .insert_auto("users", table_row_entity(1))
            .expect("insert entity");
        let metrics = ReplicaApplyMetrics::default();

        LogicalChangeApplier::apply_record_with_metrics(
            &db,
            &delete_record(1, "users", id.raw()),
            ApplyMode::Replica,
            &metrics,
        )
        .expect("present-target delete applies");

        assert_eq!(
            metrics.apply_miss_total.load(Ordering::Relaxed),
            0,
            "deleting a present target must not fire the apply-miss signal"
        );
        assert!(
            store.get("users", id).is_none(),
            "the entity must actually be removed on the normal path"
        );
        let _ = std::fs::remove_file(path);
    }

    // Issue #814 — the shared-metrics handle on the stateful applier
    // surfaces the miss so `/metrics` (which reads the same Arc) sees it.
    #[test]
    fn stateful_apply_surfaces_delete_miss_via_metrics_handle() {
        let (db, path) = open_db();
        let applier =
            LogicalChangeApplier::with_metrics(0, Arc::new(ReplicaApplyMetrics::default()));

        applier
            .apply(&db, &delete_record(1, "ghost", 7), ApplyMode::Replica)
            .expect("missing-target delete advances the chain");

        assert_eq!(
            applier.metrics().apply_miss_total.load(Ordering::Relaxed),
            1,
            "the applier's shared metrics handle must record the miss"
        );
        assert_eq!(
            applier.last_applied_lsn(),
            1,
            "a non-fatal miss still advances the LSN chain"
        );
        let _ = std::fs::remove_file(path);
    }

    // Issue #1242 — bytes_applied_total and records_applied_total must
    // reflect observed apply throughput: Applied increments both, Idempotent
    // and Skipped increment neither, and deletes contribute 0 bytes but 1
    // record.
    #[test]
    fn throughput_counters_reflect_applied_bytes_and_records() {
        let (db, path) = open_db();
        let metrics = Arc::new(ReplicaApplyMetrics::default());
        let applier = LogicalChangeApplier::with_metrics(0, Arc::clone(&metrics));

        // Three insert records with payloads of different sizes.
        let r1 = record(1, b"hello");
        let r2 = record(2, b"world-longer-payload");
        let r3 = record(3, b"x");

        // Compute expected bytes from the serialized entity_bytes (not the raw
        // payload, which goes through entity serialization before it lands in
        // entity_bytes).
        let expected_bytes: u64 = [&r1, &r2, &r3]
            .iter()
            .map(|r| r.entity_bytes.as_ref().map(|b| b.len() as u64).unwrap_or(0))
            .sum();
        assert!(expected_bytes > 0, "test records must carry entity payload");

        for r in [&r1, &r2, &r3] {
            assert_eq!(
                applier.apply(&db, r, ApplyMode::Replica).unwrap(),
                ApplyOutcome::Applied
            );
        }

        assert_eq!(
            metrics.records_applied_total.load(Ordering::Relaxed),
            3,
            "three applied records must increment records counter by 3"
        );
        assert_eq!(
            metrics.bytes_applied_total.load(Ordering::Relaxed),
            expected_bytes,
            "bytes counter must match the sum of entity_bytes across applied records"
        );

        // Idempotent replay must not increment either counter.
        assert_eq!(
            applier.apply(&db, &r3, ApplyMode::Replica).unwrap(),
            ApplyOutcome::Idempotent
        );
        assert_eq!(
            metrics.records_applied_total.load(Ordering::Relaxed),
            3,
            "idempotent replay must not increment the records counter"
        );
        assert_eq!(
            metrics.bytes_applied_total.load(Ordering::Relaxed),
            expected_bytes,
            "idempotent replay must not increment the bytes counter"
        );

        // A delete-miss (non-fatal) increments records by 1 but contributes
        // 0 bytes — deletes carry no entity payload.
        let del = delete_record(4, "ghost_collection", 999);
        applier
            .apply(&db, &del, ApplyMode::Replica)
            .expect("delete miss is non-fatal and still advances the chain");
        assert_eq!(
            metrics.records_applied_total.load(Ordering::Relaxed),
            4,
            "a delete (including a miss) must increment the records counter"
        );
        assert_eq!(
            metrics.bytes_applied_total.load(Ordering::Relaxed),
            expected_bytes,
            "a delete contributes 0 bytes to the bytes counter"
        );

        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn apply_advances_on_monotonic_lsn() {
        let (db, path) = open_db();
        let applier = LogicalChangeApplier::new(0);
        assert_eq!(
            applier
                .apply(&db, &record(1, b"a"), ApplyMode::Replica)
                .unwrap(),
            ApplyOutcome::Applied
        );
        assert_eq!(applier.last_applied_lsn(), 1);
        assert_eq!(
            applier
                .apply(&db, &record(2, b"b"), ApplyMode::Replica)
                .unwrap(),
            ApplyOutcome::Applied
        );
        assert_eq!(applier.last_applied_lsn(), 2);
        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn replay_publication_error_discards_the_prepared_insert_for_retry() {
        let directory = tempfile::tempdir().expect("temporary replica directory");
        let db = RedDB::open_with_options(&crate::RedDBOptions::persistent(
            directory.path().join("replica.rdb"),
        ))
        .expect("open native replica");
        let store = db.store();
        store
            .create_collection("users")
            .expect("create target table");
        let applier = LogicalChangeApplier::new(0);
        let mut change = record(1, b"row for retry");
        change.metadata = Some(crate::replication::cdc::server_json_to_wire_json(
            crate::json!({"source": "primary"}),
        ));
        let id = EntityId::new(change.entity_id);
        let mut fail = |actions: DeferredStoreWalActions| {
            assert!(!actions.is_empty());
            Err(RedDBError::Internal("injected relay write failure".into()))
        };
        assert!(applier
            .apply_fenced_with_progress(&db, &change, ApplyMode::Replica, None, Some(&mut fail))
            .is_err());
        assert_eq!(applier.last_applied_lsn(), 0);
        assert!(store.try_get("users", id, usize::MAX).unwrap().is_none());

        let mut publish = |actions| {
            store
                .publish_replica_control_with_wal(
                    &[],
                    &crate::json!({"last_applied_lsn": 1}),
                    actions,
                )
                .map_err(RedDBError::from)
        };
        assert_eq!(
            applier
                .apply_fenced_with_progress(
                    &db,
                    &change,
                    ApplyMode::Replica,
                    None,
                    Some(&mut publish)
                )
                .expect("retry the same WAL record"),
            ApplyOutcome::Applied
        );
        assert_eq!(applier.last_applied_lsn(), 1);
        assert!(store.try_get("users", id, usize::MAX).unwrap().is_some());
        let metadata = store.get_metadata("users", id).expect("replayed metadata");
        assert_eq!(
            crate::application::entity::metadata_to_json(&metadata),
            crate::json!({"source": "primary"})
        );
    }

    #[test]
    fn bookmark_timeout_does_not_wait_for_inflight_apply_lock() {
        let applier = std::sync::Arc::new(LogicalChangeApplier::new(0));
        let apply = applier.apply_lock.lock().expect("inflight apply");
        let reader = std::sync::Arc::clone(&applier);
        let (send, receive) = std::sync::mpsc::channel();
        let thread = std::thread::spawn(move || {
            send.send(reader.wait_for_bookmark(
                &crate::replication::CausalBookmark::new(1, 1),
                std::time::Duration::from_millis(20),
            ))
            .expect("send result");
        });
        let result = receive.recv_timeout(std::time::Duration::from_secs(2));
        drop(apply);
        thread.join().expect("waiter");
        assert!(matches!(
            result.expect("bookmark respects its deadline during apply"),
            Err(BookmarkWaitError::Timeout { .. })
        ));
    }

    #[test]
    fn apply_idempotent_on_duplicate_lsn_same_payload() {
        let (db, path) = open_db();
        let applier = LogicalChangeApplier::new(0);
        let r = record(5, b"same");
        applier.apply(&db, &r, ApplyMode::Replica).unwrap();
        assert_eq!(
            applier.apply(&db, &r, ApplyMode::Replica).unwrap(),
            ApplyOutcome::Idempotent
        );
        assert_eq!(applier.last_applied_lsn(), 5);
        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn apply_fails_closed_on_lsn_collision_diff_payload() {
        let (db, path) = open_db();
        let applier = LogicalChangeApplier::new(0);
        applier
            .apply(&db, &record(7, b"first"), ApplyMode::Replica)
            .unwrap();
        let err = applier
            .apply(&db, &record(7, b"different"), ApplyMode::Replica)
            .unwrap_err();
        assert!(
            matches!(err, LogicalApplyError::Divergence { lsn: 7, .. }),
            "got {err:?}"
        );
        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn apply_fails_closed_on_same_lsn_different_term() {
        let (db, path) = open_db();
        let applier = LogicalChangeApplier::new(0);
        applier
            .apply(&db, &record(7, b"same").with_term(1), ApplyMode::Replica)
            .unwrap();
        let err = applier
            .apply(&db, &record(7, b"same").with_term(2), ApplyMode::Replica)
            .unwrap_err();
        assert!(
            matches!(
                err,
                LogicalApplyError::Divergence {
                    lsn: 7,
                    expected_term: 1,
                    got_term: 2,
                    ..
                }
            ),
            "got {err:?}"
        );
        assert_eq!(applier.last_applied_term(), 1);
        assert_eq!(applier.last_applied_lsn(), 7);
        let _ = std::fs::remove_file(path);
    }

    // Issue #835 — a record from a term behind the replica's adopted term
    // is fenced at the apply boundary: rejected, counted, and crucially the
    // LSN/term chain does NOT advance, so a returning ex-primary on a stale
    // term cannot move any watermark.
    #[test]
    fn apply_fences_stale_term_record() {
        let (db, path) = open_db();
        let applier = LogicalChangeApplier::new(0);

        // Replica adopts term 5 from the legitimate primary at lsn 1.
        applier
            .apply(&db, &record(1, b"a").with_term(5), ApplyMode::Replica)
            .unwrap();
        assert_eq!(applier.last_applied_term(), 5);
        assert_eq!(applier.last_applied_lsn(), 1);

        // A returning ex-primary streams the next record on the old term 4.
        let before = applier.metrics().fenced_total.load(Ordering::Relaxed);
        let err = applier
            .apply(&db, &record(2, b"b").with_term(4), ApplyMode::Replica)
            .unwrap_err();
        assert!(
            matches!(
                err,
                LogicalApplyError::StaleTermFenced {
                    record_term: 4,
                    current_term: 5,
                    lsn: 2,
                }
            ),
            "got {err:?}"
        );
        assert_eq!(err.kind(), ApplyErrorKind::Fenced);
        assert_eq!(
            applier.metrics().fenced_total.load(Ordering::Relaxed),
            before + 1,
            "the fence must leave a metrics trail"
        );
        // The fenced record advanced nothing — no apply, no watermark move.
        assert_eq!(applier.last_applied_lsn(), 1, "watermark must not advance");
        assert_eq!(applier.last_applied_term(), 5);
        assert_eq!(
            applier.received_frontier_lsn(),
            1,
            "a fenced record must not even advance the received frontier"
        );
        let _ = std::fs::remove_file(path);
    }

    // The fence only bites a *behind* term. A record on the same term
    // applies normally, and a record on a higher term is the new primary's
    // timeline — adopted on apply.
    #[test]
    fn apply_admits_same_term_and_adopts_higher_term() {
        let (db, path) = open_db();
        let applier = LogicalChangeApplier::new(0);

        applier
            .apply(&db, &record(1, b"a").with_term(3), ApplyMode::Replica)
            .unwrap();
        // Same term → admitted.
        applier
            .apply(&db, &record(2, b"b").with_term(3), ApplyMode::Replica)
            .unwrap();
        assert_eq!(applier.last_applied_term(), 3);
        // Higher term → adopted.
        applier
            .apply(&db, &record(3, b"c").with_term(7), ApplyMode::Replica)
            .unwrap();
        assert_eq!(applier.last_applied_term(), 7);
        assert_eq!(applier.last_applied_lsn(), 3);

        // Now a record back on term 3 is fenced.
        let err = applier
            .apply(&db, &record(4, b"d").with_term(3), ApplyMode::Replica)
            .unwrap_err();
        assert!(
            matches!(err, LogicalApplyError::StaleTermFenced { .. }),
            "got {err:?}"
        );
        let _ = std::fs::remove_file(path);
    }

    // Issue #991 — a record stamped for the target range but carrying an
    // ownership epoch behind the range's accepted epoch is a write from a
    // deposed owner. It is fenced at the apply boundary: rejected, counted on
    // the Fenced lane, and the LSN/term chain does not advance.
    #[test]
    fn apply_fenced_rejects_stale_ownership_epoch() {
        let (db, path) = open_db();
        let applier = LogicalChangeApplier::new(0);
        let fence = RangeAuthority {
            range_id: 7,
            min_term: 1,
            min_ownership_epoch: 5,
        };

        let stale = record(1, b"a").with_range_authority(7, 4);
        let before = applier.metrics().fenced_total.load(Ordering::Relaxed);
        let err = applier
            .apply_fenced(&db, &stale, ApplyMode::Replica, Some(&fence))
            .unwrap_err();
        assert!(
            matches!(
                err,
                LogicalApplyError::RangeFenced {
                    range_id: 7,
                    lsn: 1,
                    reason: RangeAdmitError::StaleOwnershipEpoch {
                        record_epoch: 4,
                        accepted_epoch: 5,
                    },
                }
            ),
            "got {err:?}"
        );
        assert_eq!(err.kind(), ApplyErrorKind::Fenced);
        assert_eq!(
            applier.metrics().fenced_total.load(Ordering::Relaxed),
            before + 1
        );
        assert_eq!(applier.last_applied_lsn(), 0, "watermark must not advance");
        assert_eq!(
            applier.received_frontier_lsn(),
            0,
            "a range-fenced record must not advance the received frontier"
        );
        let _ = std::fs::remove_file(path);
    }

    // Issue #991 — the same fence applies on the recovery/restore path: a
    // record on a stale term for the target range is rejected there too.
    #[test]
    fn apply_fenced_rejects_stale_range_term_on_restore() {
        let (db, path) = open_db();
        let applier = LogicalChangeApplier::new(0);
        let fence = RangeAuthority {
            range_id: 3,
            min_term: 6,
            min_ownership_epoch: 1,
        };

        let stale = record(1, b"a").with_term(4).with_range_authority(3, 9);
        let err = applier
            .apply_fenced(&db, &stale, ApplyMode::Restore, Some(&fence))
            .unwrap_err();
        assert!(
            matches!(
                err,
                LogicalApplyError::RangeFenced {
                    range_id: 3,
                    reason: RangeAdmitError::StaleTerm {
                        record_term: 4,
                        accepted_term: 6,
                    },
                    ..
                }
            ),
            "got {err:?}"
        );
        let _ = std::fs::remove_file(path);
    }

    // Issue #991 — a record current for the range applies through the fence,
    // and a record for a *different* range is not gated by this fence.
    #[test]
    fn apply_fenced_admits_current_and_ignores_other_ranges() {
        let (db, path) = open_db();
        let applier = LogicalChangeApplier::new(0);
        let fence = RangeAuthority {
            range_id: 7,
            min_term: 1,
            min_ownership_epoch: 5,
        };

        // Current epoch for the fenced range → applies and advances.
        applier
            .apply_fenced(
                &db,
                &record(1, b"a").with_range_authority(7, 5),
                ApplyMode::Replica,
                Some(&fence),
            )
            .expect("current record applies");
        assert_eq!(applier.last_applied_lsn(), 1);

        // A record stamped for a different (stale-looking) range is not this
        // fence's concern and still applies.
        applier
            .apply_fenced(
                &db,
                &record(2, b"b").with_range_authority(99, 1),
                ApplyMode::Replica,
                Some(&fence),
            )
            .expect("other-range record bypasses this fence");
        assert_eq!(applier.last_applied_lsn(), 2);
        let _ = std::fs::remove_file(path);
    }

    // Issue #992 — end-to-end range-indexed catch-up over the single physical
    // WAL: a follower plans its range's work out of the shared stream, then
    // applies exactly that work through the same `apply_fenced` gate. The other
    // range's records and a deposed-owner write never reach apply.
    #[test]
    fn range_catchup_plan_applies_only_its_range_through_the_fence() {
        use crate::replication::cdc::{plan_range_catchup, RangeStreamPosition, RangeStreamReject};

        let (db, path) = open_db();
        let applier = LogicalChangeApplier::new(0);

        // One sequential WAL slice: range 7 at LSN 1..3 (epoch 5), range 9 at
        // 4..5, and a returning ex-owner of range 7 at LSN 6 on a stale epoch.
        let stream = vec![
            record(1, b"a").with_range_authority(7, 5),
            record(2, b"b").with_range_authority(7, 5),
            record(3, b"c").with_range_authority(7, 5),
            record(4, b"d").with_range_authority(9, 2),
            record(5, b"e").with_range_authority(9, 2),
            record(6, b"f").with_range_authority(7, 4),
        ];

        // Range-7 follower resumes from origin, already knowing owner epoch 5.
        let position = RangeStreamPosition::new(7, 0, 1, 5);
        let plan = plan_range_catchup(&position, &stream);

        // Only range 7's current records were selected; the stale-epoch write
        // is rejected, not selected.
        assert_eq!(plan.apply, vec![0, 1, 2]);
        assert_eq!(
            plan.rejected,
            vec![RangeStreamReject {
                lsn: 6,
                error: RangeAdmitError::StaleOwnershipEpoch {
                    record_epoch: 4,
                    accepted_epoch: 5,
                },
            }]
        );
        assert_eq!(plan.resume.applied_lsn, 3);

        // Apply exactly the planned records through the per-range fence.
        let fence = position.authority();
        for index in &plan.apply {
            applier
                .apply_fenced(&db, &stream[*index], ApplyMode::Replica, Some(&fence))
                .expect("planned record applies through the fence");
        }
        assert_eq!(applier.last_applied_lsn(), 3);

        // The deposed-owner record the plan refused is exactly what the apply
        // fence would also reject, never advancing the chain.
        let stale = &stream[5];
        let err = applier
            .apply_fenced(&db, stale, ApplyMode::Replica, Some(&fence))
            .unwrap_err();
        assert!(
            matches!(err, LogicalApplyError::RangeFenced { range_id: 7, .. }),
            "got {err:?}"
        );
        assert_eq!(
            applier.last_applied_lsn(),
            3,
            "stale write must not advance"
        );
        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn apply_skips_older_lsn() {
        let (db, path) = open_db();
        let applier = LogicalChangeApplier::new(0);
        applier
            .apply(&db, &record(1, b"a"), ApplyMode::Replica)
            .unwrap();
        applier
            .apply(&db, &record(2, b"b"), ApplyMode::Replica)
            .unwrap();
        assert_eq!(
            applier
                .apply(&db, &record(1, b"a"), ApplyMode::Replica)
                .unwrap(),
            ApplyOutcome::Skipped
        );
        assert_eq!(applier.last_applied_lsn(), 2);
        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn apply_returns_gap_on_future_lsn() {
        let (db, path) = open_db();
        let applier = LogicalChangeApplier::new(0);
        applier
            .apply(&db, &record(1, b"a"), ApplyMode::Replica)
            .unwrap();
        let err = applier
            .apply(&db, &record(5, b"e"), ApplyMode::Replica)
            .unwrap_err();
        assert!(
            matches!(err, LogicalApplyError::Gap { last: 1, next: 5 }),
            "got {err:?}"
        );
        assert_eq!(applier.last_applied_lsn(), 1);
        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn apply_fenced_batch_commits_atomically_and_enforces_fencing_and_gaps() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("batch.rdb");
        let db = RedDB::open(&path).expect("open db");
        let applier = LogicalChangeApplier::new(0);
        let fence = RangeAuthority {
            range_id: 4,
            min_term: 2,
            min_ownership_epoch: 3,
        };
        let stamped = |lsn: u64, term: u64, epoch: u64, payload: &[u8]| {
            let mut rec = record(lsn, payload);
            rec.term = term;
            rec.range_id = Some(4);
            rec.ownership_epoch = Some(epoch);
            rec
        };

        // Valid 5-record batch commits in one durable WAL flush.
        let batch = vec![
            stamped(1, 2, 3, b"r1"),
            stamped(2, 2, 3, b"r2"),
            stamped(3, 2, 3, b"r3"),
            stamped(4, 2, 3, b"r4"),
            stamped(5, 2, 3, b"r5"),
        ];
        let applied = applier
            .apply_fenced_batch(&db, &batch, ApplyMode::Replica, Some(&fence))
            .expect("valid batch applies");
        assert_eq!(applied, 5);
        assert_eq!(applier.last_applied_lsn(), 5);

        // Idempotent replay of already-applied batch applies 0 and stays at LSN 5.
        let replayed = applier
            .apply_fenced_batch(&db, &batch, ApplyMode::Replica, Some(&fence))
            .expect("idempotent batch replay");
        assert_eq!(replayed, 0);
        assert_eq!(applier.last_applied_lsn(), 5);

        // Batch containing a stale-epoch record is rejected fail-closed BEFORE applying any row.
        let poisoned = vec![stamped(6, 2, 3, b"r6"), stamped(7, 2, 2, b"stale")];
        let err = applier
            .apply_fenced_batch(&db, &poisoned, ApplyMode::Replica, Some(&fence))
            .unwrap_err();
        assert!(matches!(
            err,
            LogicalApplyError::RangeFenced { range_id: 4, .. }
        ));
        assert_eq!(applier.last_applied_lsn(), 5);

        // Batch with an LSN gap is rejected fail-closed without partial progress.
        let gapped = vec![stamped(6, 2, 3, b"r6"), stamped(8, 2, 3, b"gap")];
        let err = applier
            .apply_fenced_batch(&db, &gapped, ApplyMode::Replica, Some(&fence))
            .unwrap_err();
        assert!(matches!(err, LogicalApplyError::Gap { last: 6, next: 8 }));
        assert_eq!(applier.last_applied_lsn(), 5);
    }

    #[test]
    fn range_batches_reject_foreign_series_ids_before_publishing_progress() {
        let replica = crate::RedDBRuntime::in_memory().unwrap();
        replica.execute_query("CREATE TIMESERIES samples").unwrap();
        let db = replica.db();
        let store = db.store();
        let id = crate::runtime::intern_timeseries_series(
            &store,
            "samples",
            "cpu",
            &std::collections::HashMap::from([("host".into(), "west".into())]),
        )
        .unwrap();
        // A legacy owner used this ID for host east and omitted the tags.
        let point = UnifiedEntity::new(
            EntityId::new(42),
            EntityKind::TimeSeriesPoint(Box::new(crate::storage::TimeSeriesPointKind {
                series: "samples".into(),
                metric: "cpu".into(),
            })),
            EntityData::TimeSeries(Box::new(crate::storage::TimeSeriesData {
                metric: "cpu".into(),
                series_id: Some(id),
                timestamp_ns: 1,
                value: 42.0,
                tags: Default::default(),
                fields: Default::default(),
            })),
        );
        let change = change_record_from_entity(
            1,
            1,
            ChangeOperation::Insert,
            "samples",
            "row",
            &point,
            store.format_version(),
            None,
        )
        .with_range_authority(4, 3);
        let fence = RangeAuthority {
            range_id: 4,
            min_term: change.term,
            min_ownership_epoch: 3,
        };
        let applier = LogicalChangeApplier::new(0);
        let records = std::slice::from_ref(&change);
        for snapshot in [true, false] {
            let result = if snapshot {
                applier.apply_fenced_batch(&db, records, ApplyMode::Replica, Some(&fence))
            } else {
                applier.apply_range_batch(&db, records, &fence)
            };
            assert!(matches!(
                result,
                Err(LogicalApplyError::Apply {
                    source: RedDBError::InvalidOperation(_),
                    ..
                })
            ));
            assert_eq!(applier.last_applied_lsn(), 0);
            assert!(store.range_cursor("samples", 4).unwrap().is_none());
            assert!(store.get("samples", point.id).is_none());
        }
    }

    #[test]
    fn a_replica_finds_the_points_through_an_index() {
        let point = |id: u64, metric: &str| {
            UnifiedEntity::new(
                EntityId::new(id),
                EntityKind::TimeSeriesPoint(Box::new(crate::storage::TimeSeriesPointKind {
                    series: "samples".into(),
                    metric: metric.into(),
                })),
                EntityData::TimeSeries(Box::new(crate::storage::TimeSeriesData {
                    metric: metric.into(),
                    series_id: None,
                    timestamp_ns: id * 100,
                    value: id as f64,
                    tags: Default::default(),
                    fields: std::collections::HashMap::from([(
                        "region".to_string(),
                        reddb_types::Value::text(format!("r{id}")),
                    )]),
                })),
            )
        };
        let points = [point(41, "cpu"), point(42, "ram"), point(43, "cpu")];
        let conditions = ["metric = 'cpu'", "timestamp_ns > 4150", "region = 'r42'"];
        let indexes = [
            "",
            "metric) USING BTREE",
            "metric) USING HASH",
            "timestamp_ns) USING BTREE",
            "region) USING HASH",
        ];
        for index in indexes {
            let replica = crate::RedDBRuntime::in_memory().unwrap();
            replica.execute_query("CREATE TIMESERIES samples").unwrap();
            if !index.is_empty() {
                let sql = format!("CREATE INDEX i ON samples ({index}");
                replica.execute_query(&sql).unwrap();
            }
            let db = replica.db();
            let applier = LogicalChangeApplier::new(0);
            for (lsn, point) in (1..).zip(&points) {
                let change = change_record_from_entity(
                    lsn,
                    1,
                    ChangeOperation::Insert,
                    "samples",
                    "row",
                    point,
                    db.store().format_version(),
                    None,
                );
                applier.apply(&db, &change, ApplyMode::Replica).unwrap();
            }
            let found = conditions.map(|condition| {
                let sql = format!("SELECT metric FROM samples WHERE {condition}");
                replica.execute_query(&sql).unwrap().result.records.len()
            });
            assert_eq!(found, [2, 2, 1], "index ({index}");
        }
    }

    #[test]
    fn range_batch_position_survives_a_reopen_and_never_passes_its_rows() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("range.rdb");
        let fence = RangeAuthority {
            range_id: 4,
            min_term: 2,
            min_ownership_epoch: 3,
        };
        let stamped = |lsn: u64| {
            let mut rec = record(lsn, b"row");
            rec.term = 2;
            rec.range_id = Some(4);
            rec.ownership_epoch = Some(3);
            rec
        };
        let position = |db: &RedDB| db.store().range_cursor("users", 4).expect("position");
        let rows = |db: &RedDB| {
            (1..=5)
                .take_while(|lsn| db.store().get("users", EntityId::new(*lsn)).is_some())
                .count() as u64
        };
        {
            let db = RedDB::open(&path).expect("open db");
            let applier = LogicalChangeApplier::new(0);
            assert_eq!(position(&db), None);
            applier
                .apply_range_batch(&db, &[stamped(1), stamped(2)], &fence)
                .expect("batch applies");
            // A lone record joins a group too. It must not commit on its own.
            applier
                .apply_range_batch(&db, &[stamped(3)], &fence)
                .expect("single record applies");
            let reached = RangeCursor {
                epoch: 3,
                term: 2,
                lsn: 3,
                tail: Some(range_position_hash(&stamped(3))),
            };
            assert_eq!(position(&db), Some(reached));
            db.store()
                .test_fail_deferred_wal_append
                .store(true, Ordering::Release);
            applier
                .apply_range_batch(&db, &[stamped(4), stamped(5)], &fence)
                .expect_err("injected WAL failure");
        }
        let db = RedDB::open(&path).expect("reopen db");
        let reached = position(&db).expect("durable position");
        assert_eq!((reached.epoch, reached.term), (3, 2));
        assert_eq!(reached.lsn, rows(&db));
        assert!(reached.lsn >= 3, "acknowledged batches must survive");
    }

    #[test]
    fn apply_fenced_batch_fresh_inserts_skip_mvcc_scan_updates_supersede_and_lazy_hash_catches_divergence(
    ) {
        let replica = crate::RedDBRuntime::with_options(crate::RedDBOptions::in_memory())
            .expect("in-memory replica");
        replica
            .execute_query("CREATE TABLE metrics (id INT, val INT)")
            .expect("create table");
        let db = replica.db();
        let format_version = db.store().format_version();
        let applier = LogicalChangeApplier::new(0);
        let fence = RangeAuthority {
            range_id: 9,
            min_term: 1,
            min_ownership_epoch: 1,
        };

        let make_row_record =
            |lsn: u64, op: ChangeOperation, entity_id: u64, logical_id: u64, val: i64| {
                let mut row = UnifiedEntity::new(
                    EntityId::new(entity_id),
                    EntityKind::TableRow {
                        table: Arc::from("metrics"),
                        row_id: logical_id,
                    },
                    EntityData::Row(RowData::with_names(
                        vec![Value::Integer(logical_id as i64), Value::Integer(val)],
                        vec!["id".to_string(), "val".to_string()],
                    )),
                );
                row.set_logical_id(EntityId::new(logical_id));
                let mut rec = change_record_from_entity(
                    lsn,
                    100 + lsn,
                    op,
                    "metrics",
                    "row",
                    &row,
                    format_version,
                    None,
                );
                rec.term = 1;
                rec.range_id = Some(9);
                rec.ownership_epoch = Some(1);
                rec
            };

        // 1. Fresh monotonic INSERT batch (logical_id == entity_id) takes the O(1) fast path.
        let inserts: Vec<ChangeRecord> = (1..=64)
            .map(|i| make_row_record(i, ChangeOperation::Insert, i, i, i as i64 * 10))
            .collect();
        let applied = applier
            .apply_fenced_batch(db.as_ref(), &inserts, ApplyMode::Replica, Some(&fence))
            .expect("fresh insert batch applies");
        assert_eq!(applied, 64);
        assert_eq!(applier.last_applied_lsn(), 64);
        assert_eq!(
            replica
                .execute_query("SELECT id FROM metrics")
                .expect("query metrics")
                .result
                .records
                .len(),
            64
        );

        // 2. Lazy hashing still catches cross-batch divergence at the batch tail LSN (64).
        let divergent_cross = vec![make_row_record(
            64,
            ChangeOperation::Insert,
            64,
            64,
            999_999,
        )];
        let err = applier
            .apply_fenced_batch(
                db.as_ref(),
                &divergent_cross,
                ApplyMode::Replica,
                Some(&fence),
            )
            .unwrap_err();
        assert!(
            matches!(err, LogicalApplyError::Divergence { lsn: 64, .. }),
            "expected cross-batch divergence at LSN 64, got {err:?}"
        );

        // 3. Lazy hashing still catches in-batch duplicate LSN divergence before mutating storage.
        let divergent_in_batch = vec![
            make_row_record(65, ChangeOperation::Insert, 65, 65, 650),
            make_row_record(65, ChangeOperation::Insert, 65, 65, 651),
        ];
        let err = applier
            .apply_fenced_batch(
                db.as_ref(),
                &divergent_in_batch,
                ApplyMode::Replica,
                Some(&fence),
            )
            .unwrap_err();
        assert!(
            matches!(err, LogicalApplyError::Divergence { lsn: 65, .. }),
            "expected in-batch divergence at LSN 65, got {err:?}"
        );
        assert_eq!(applier.last_applied_lsn(), 64);

        // 4. Versioned MVCC UPDATE (new physical entity_id=1001, logical_id=1) MUST still
        // supersede the prior physical row (entity_id=1) so only 64 live rows remain.
        let update_batch = vec![make_row_record(
            65,
            ChangeOperation::Update,
            1001,
            1,
            42_000,
        )];
        let applied_upd = applier
            .apply_fenced_batch(db.as_ref(), &update_batch, ApplyMode::Replica, Some(&fence))
            .expect("mvcc update applies");
        assert_eq!(applied_upd, 1);
        assert_eq!(applier.last_applied_lsn(), 65);
        let live_after = replica
            .execute_query("SELECT id, val FROM metrics WHERE id = 1")
            .expect("select updated row")
            .result
            .records;
        assert_eq!(
            live_after.len(),
            1,
            "MVCC update must supersede old physical version, leaving exactly 1 live row for id=1"
        );
        assert_eq!(
            replica
                .execute_query("SELECT id FROM metrics")
                .expect("count all live rows")
                .result
                .records
                .len(),
            64
        );
    }

    /// A replica logs a transaction, and commits its xid a moment later. A
    /// checkpoint in between cuts the log, and must save the rows (B-739).
    #[test]
    fn a_checkpoint_saves_a_logged_transaction_of_a_replica() {
        use crate::runtime::MutationTestPhase;
        let dir = tempfile::tempdir().expect("tempdir");
        let open = |path: &std::path::Path| {
            crate::RedDBRuntime::with_options(
                crate::RedDBOptions::persistent(path)
                    .with_durability_mode(crate::api::DurabilityMode::WalDurableGrouped)
                    .with_auto_checkpoint(0)
                    .with_replication(crate::replication::ReplicationConfig::replica(
                        "http://127.0.0.1:1",
                    ))
                    .with_replica_loop_enabled(false),
            )
            .expect("replica")
        };
        let replica = open(&dir.path().join("replica.rdb"));
        let insert = |lsn: u64, id: u64, key: &str, value: &str| {
            let mut entity = UnifiedEntity::new(
                EntityId::new(id),
                EntityKind::TableRow {
                    table: Arc::from("cache"),
                    row_id: id,
                },
                EntityData::Row(RowData::with_names(
                    vec![Value::text(key), Value::text(value)],
                    vec!["key".into(), "value".into()],
                )),
            );
            entity.created_at = 100 + lsn;
            entity.updated_at = 100 + lsn;
            entity.sequence_id = lsn;
            change_record_from_entity(
                lsn,
                100 + lsn,
                ChangeOperation::Insert,
                "cache",
                "kv",
                &entity,
                replica.db().store().format_version(),
                None,
            )
        };
        let applier = Arc::new(LogicalChangeApplier::new(0));
        applier
            .apply(
                replica.db().as_ref(),
                &insert(1, 400, "alpha", "old"),
                ApplyMode::Replica,
            )
            .expect("first value");
        replica.checkpoint().expect("save the first value");
        let mut replace = ChangeRecord::for_refresh(
            2,
            102,
            "",
            vec![
                delete_record(2, "cache", 400).encode_compact(),
                insert(2, 401, "alpha", "new").encode_compact(),
            ],
        );
        replace.operation = ChangeOperation::Transaction;
        replace.entity_kind = "transaction".into();
        // A batch of one record commits before it gives back the lock.
        let batch = [replace, insert(3, 402, "beta", "second")];

        let (logged, is_logged) = std::sync::mpsc::channel();
        let (go_on, may_go_on) = std::sync::mpsc::channel::<()>();
        let may_go_on = std::sync::Mutex::new(may_go_on);
        replica
            .index_store_ref()
            .set_mutation_test_hook(Some(Arc::new(move |_, phase| {
                if phase == MutationTestPhase::LoggedBeforeCommit {
                    logged.send(()).expect("test waits");
                    let wait = std::time::Duration::from_secs(60);
                    let _ = may_go_on.lock().expect("receiver").recv_timeout(wait);
                }
            })));
        let copy = tempfile::tempdir().expect("copy directory");
        std::thread::scope(|scope| {
            let writer =
                scope.spawn(|| applier.apply_replica_batch(replica.db().as_ref(), &batch, None));
            is_logged
                .recv_timeout(std::time::Duration::from_secs(60))
                .expect("the transaction is logged");
            replica.checkpoint().expect("checkpoint in between");
            copy_files(dir.path(), copy.path());
            go_on.send(()).expect("writer waits");
            writer.join().expect("writer").expect("transaction");
        });
        replica.index_store_ref().set_mutation_test_hook(None);
        for runtime in [&replica, &open(&copy.path().join("replica.rdb"))] {
            let rows = runtime
                .execute_query("SELECT value FROM cache ORDER BY key")
                .expect("read")
                .result
                .records;
            let values: Vec<_> = rows.iter().map(|row| row.get("value").cloned()).collect();
            assert_eq!(
                values,
                [Some(Value::text("new")), Some(Value::text("second"))]
            );
        }
    }

    /// The files as a kill at this moment would leave them.
    fn copy_files(from: &std::path::Path, to: &std::path::Path) {
        for file in std::fs::read_dir(from).expect("list files") {
            let file = file.expect("file");
            if file.file_type().expect("file type").is_file() {
                std::fs::copy(file.path(), to.join(file.file_name())).expect("copy");
            }
        }
    }

    #[test]
    fn b48_batched_dml_transactions_coalesce_in_single_wave_and_rollback_cleanly() {
        let replica = crate::RedDBRuntime::with_options(
            crate::RedDBOptions::in_memory()
                .with_replication(crate::replication::ReplicationConfig::replica(
                    "http://127.0.0.1:1",
                ))
                .with_replica_loop_enabled(false),
        )
        .expect("replica");

        let make_kv_insert = |lsn: u64, entity_id: u64, key: &str, val: &str| {
            let mut entity = UnifiedEntity::new(
                EntityId::new(entity_id),
                EntityKind::TableRow {
                    table: Arc::from("cache"),
                    row_id: entity_id,
                },
                EntityData::Row(RowData::with_names(
                    vec![Value::text(key), Value::text(val)],
                    vec!["key".into(), "value".into()],
                )),
            );
            entity.created_at = 100 + lsn;
            entity.updated_at = 100 + lsn;
            entity.sequence_id = lsn;
            change_record_from_entity(
                lsn,
                100 + lsn,
                ChangeOperation::Insert,
                "cache",
                "kv",
                &entity,
                replica.db().store().format_version(),
                None,
            )
        };
        let make_compact_kv_replace = |lsn: u64, old_id: u64, new_id: u64, key: &str, val: &str| {
            let del = delete_record(lsn, "cache", old_id);
            let ins = make_kv_insert(lsn, new_id, key, val);
            let mut env = ChangeRecord::for_refresh(
                lsn,
                100 + lsn,
                "",
                vec![del.encode_compact(), ins.encode_compact()],
            );
            env.operation = ChangeOperation::Transaction;
            env.entity_kind = "transaction".into();
            env
        };

        // Seed `cache.alpha = 'v0'` at LSN 1 on the replica (creating collection `cache`).
        let applier = LogicalChangeApplier::new(0);
        let seed_id = 400u64;
        applier
            .apply(
                replica.db().as_ref(),
                &make_kv_insert(1, seed_id, "alpha", "v0"),
                ApplyMode::Replica,
            )
            .expect("seed insert applies");
        assert_eq!(
            replica
                .execute_query("KV GET cache.alpha")
                .expect("read seed")
                .result
                .records[0]
                .get("value"),
            Some(&Value::text("v0"))
        );

        // Wave combines a plain Insert (LSN 2) and two compact KV replacement
        // Transaction envelopes (LSN 3 & 4) overwriting the same key twice in
        // ONE coalesced wave.
        let wave = vec![
            make_kv_insert(2, 500, "beta", "b0"),
            make_compact_kv_replace(3, seed_id, 501, "alpha", "v1"),
            make_compact_kv_replace(4, 501, 502, "alpha", "v2"),
        ];

        // 1. Failing `publish_progress` must roll back all transaction XIDs so
        //    replica MVCC readers still observe `'v0'` and LSN stays at 1.
        let mut fail_progress = |_actions: crate::storage::unified::DeferredStoreWalActions| {
            Err(RedDBError::Internal("injected progress failure".into()))
        };
        let err = applier.apply_replica_batch_with_progress(
            replica.db().as_ref(),
            &wave,
            None,
            Some(&mut fail_progress as &mut ReplicaProgressPublisher<'_>),
        );
        assert!(err.is_err());
        assert_eq!(applier.last_applied_lsn(), 1);
        assert_eq!(
            replica
                .execute_query("KV GET cache.alpha")
                .expect("read after rollback")
                .result
                .records[0]
                .get("value"),
            Some(&Value::text("v0")),
            "failed wave must roll back transaction XIDs and preserve prior live value"
        );

        // 2. Retrying the exact same wave must invoke `publish_progress` ONCE
        //    for all 3 records and converge to `alpha='v2'`, `beta='b0'`.
        let mut publish_calls = 0usize;
        let mut ok_progress = |actions: crate::storage::unified::DeferredStoreWalActions| {
            publish_calls += 1;
            replica
                .db()
                .store()
                .append_deferred_store_wal_actions(actions)
                .map_err(|e| RedDBError::Internal(e.to_string()))
        };
        let applied = applier
            .apply_replica_batch_with_progress(
                replica.db().as_ref(),
                &wave,
                None,
                Some(&mut ok_progress as &mut ReplicaProgressPublisher<'_>),
            )
            .expect("retry wave succeeds");
        assert_eq!(applied, 3);
        assert_eq!(
            publish_calls, 1,
            "plain DML transactions must share ONE progress publication per wave"
        );
        assert_eq!(applier.last_applied_lsn(), 4);
        assert_eq!(
            replica
                .execute_query("KV GET cache.alpha")
                .expect("read alpha")
                .result
                .records[0]
                .get("value"),
            Some(&Value::text("v2"))
        );
        assert_eq!(
            replica
                .execute_query("KV GET cache.beta")
                .expect("read beta")
                .result
                .records[0]
                .get("value"),
            Some(&Value::text("b0"))
        );
        assert_eq!(
            replica
                .execute_query("SELECT key, value FROM cache")
                .expect("select live cache rows")
                .result
                .records
                .len(),
            2
        );
    }

    #[test]
    fn range_batch_atomically_applies_op_dedup_records_and_rejects_tampered_payloads() {
        use crate::cluster::op_dedup::{
            compute_request_fingerprint, encode_record, OpDedupRecord, OpOutcomeSummary,
            OperationId,
        };

        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("mirror_op_dedup.rdb");
        let fence = RangeAuthority {
            range_id: 4,
            min_term: 2,
            min_ownership_epoch: 3,
        };
        let make_user_row = |lsn: u64, entity_id: u64, format_version: u32| {
            let mut entity = UnifiedEntity::new(
                EntityId::new(entity_id),
                EntityKind::TableRow {
                    table: Arc::from("users"),
                    row_id: entity_id,
                },
                EntityData::Row(RowData::with_names(
                    vec![Value::Integer(
                        i64::try_from(entity_id).expect("test id fits i64"),
                    )],
                    vec!["id".to_string()],
                )),
            );
            entity.sequence_id = lsn;
            change_record_from_entity(
                lsn,
                10_000 + lsn,
                ChangeOperation::Insert,
                "users",
                "row",
                &entity,
                format_version,
                None,
            )
            .with_range_authority(4, 3)
            .with_term(2)
        };
        let make_op_dedup = |op_id: &str, lsn: u64, payload: &[u8]| OpDedupRecord {
            operation_id: OperationId::new(op_id, 10_000 + lsn).expect("valid test op"),
            request_fingerprint_blake3: compute_request_fingerprint("users", 4, payload),
            outcome: OpOutcomeSummary {
                applied_lsn: lsn,
                ownership_epoch: 3,
                affected_rows: 1,
                result_digest_blake3: *blake3::hash(&lsn.to_le_bytes()).as_bytes(),
            },
        };

        let op1 = make_op_dedup("op-top-level", 2, b"row1");
        let op2 = make_op_dedup("op-tx-envelope", 3, b"row2");
        let op3_bad = make_op_dedup("op-tampered", 5, b"row3");

        {
            let db = RedDB::open(&path).expect("open db");
            let fv = db.store().format_version();
            let applier = LogicalChangeApplier::new(0);

            // 1. Top-level batch `[user_row, op_dedup]` applies atomically inside
            //    ONE StoreWalCaptureGuard and advances RangeCursor for `users`.
            let row1 = make_user_row(1, 101, fv);
            let dedup1 = ChangeRecord::for_op_dedup(
                2,
                10_002,
                "users",
                4,
                "op-top-level",
                encode_record(&op1).expect("encode op1"),
            )
            .with_range_authority(4, 3)
            .with_term(2);
            let applied = applier
                .apply_range_batch(&db, &[row1, dedup1], &fence)
                .expect("top-level user_row + op_dedup batch applies");
            assert_eq!(applied, 2);
            assert_eq!(applier.last_applied_lsn(), 2);
            assert!(db.store().get("users", EntityId::new(101)).is_some());
            assert_eq!(
                db.store()
                    .load_range_op_dedup_table("users", 4)
                    .expect("load op dedup")
                    .get("op-top-level"),
                Some(&op1)
            );
            // Advance committed_lsn on RangeCursor v2 before next batch.
            assert_eq!(
                db.store()
                    .stage_range_committed_lsn("users", 4, 2)
                    .expect("advance committed_lsn"),
                2
            );

            // 2. `ChangeOperation::Transaction` envelope carrying `[user_row, op_dedup]`
            //    applies atomically and preserves prior `committed_lsn` in RangeCursor v2.
            let row2 = make_user_row(3, 102, fv);
            let dedup2 = ChangeRecord::for_op_dedup(
                3,
                10_003,
                "users",
                4,
                "op-tx-envelope",
                encode_record(&op2).expect("encode op2"),
            )
            .with_range_authority(4, 3)
            .with_term(2);
            let tx_env = ChangeRecord::for_transaction(3, 10_003, vec![row2, dedup2])
                .with_range_authority(4, 3)
                .with_term(2);
            let applied_tx = applier
                .apply_range_batch(&db, &[tx_env], &fence)
                .expect("transaction envelope with op_dedup applies");
            assert_eq!(applied_tx, 1);
            assert_eq!(applier.last_applied_lsn(), 3);
            assert!(db.store().get("users", EntityId::new(102)).is_some());
            assert_eq!(
                db.store()
                    .range_cursor_with_committed_lsn("users", 4)
                    .expect("read v2 cursor")
                    .map(|(cursor, committed)| (cursor.lsn, committed)),
                Some((3, 2))
            );

            // 3. Tampered BLAKE3 payload in either a top-level batch or Transaction
            //    envelope fails closed WITHOUT applying the accompanying user row!
            let row3 = make_user_row(4, 103, fv);
            let mut tampered_bytes = encode_record(&op3_bad).expect("encode op3");
            let last_idx = tampered_bytes.len() - 1;
            tampered_bytes[last_idx] ^= 0x01;
            let tampered_top = ChangeRecord::for_op_dedup(
                5,
                10_005,
                "users",
                4,
                "op-tampered",
                tampered_bytes.clone(),
            )
            .with_range_authority(4, 3)
            .with_term(2);
            assert!(
                applier
                    .apply_range_batch(&db, &[row3.clone(), tampered_top], &fence)
                    .is_err(),
                "tampered top-level op_dedup must fail closed"
            );
            assert_eq!(applier.last_applied_lsn(), 3);
            assert!(
                db.store().get("users", EntityId::new(103)).is_none(),
                "failed batch must not apply accompanying user row"
            );

            let tampered_member =
                ChangeRecord::for_op_dedup(4, 10_004, "users", 4, "op-tampered", tampered_bytes)
                    .with_range_authority(4, 3)
                    .with_term(2);
            let tampered_tx = ChangeRecord::for_transaction(4, 10_004, vec![row3, tampered_member])
                .with_range_authority(4, 3)
                .with_term(2);
            assert!(
                applier
                    .apply_range_batch(&db, &[tampered_tx], &fence)
                    .is_err(),
                "tampered op_dedup inside Transaction envelope must fail closed"
            );
            assert_eq!(applier.last_applied_lsn(), 3);
            assert!(db.store().get("users", EntityId::new(103)).is_none());
        }

        // 4. Reopen from disk: both committed rows, both op-dedup records, and
        //    RangeCursor v2 `(lsn=3, committed_lsn=2)` survive durably.
        let reopened = RedDB::open(&path).expect("reopen db");
        assert!(reopened.store().get("users", EntityId::new(101)).is_some());
        assert!(reopened.store().get("users", EntityId::new(102)).is_some());
        assert!(reopened.store().get("users", EntityId::new(103)).is_none());
        let table = reopened
            .store()
            .load_range_op_dedup_table("users", 4)
            .expect("reload op dedup table");
        assert_eq!(table.len(), 2);
        assert_eq!(table.get("op-top-level"), Some(&op1));
        assert_eq!(table.get("op-tx-envelope"), Some(&op2));
        assert_eq!(
            reopened
                .store()
                .range_cursor_with_committed_lsn("users", 4)
                .expect("read reopened cursor")
                .map(|(cursor, committed)| (cursor.lsn, committed)),
            Some((3, 2))
        );
    }
}
