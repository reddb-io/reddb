use crate::api::{RedDBError, RedDBResult};
use crate::application::entity::metadata_from_json;
#[cfg(all(feature = "server", not(target_family = "wasm")))]
use crate::cluster::op_dedup::OpDedupRecord;
use crate::physical::CollectionContract;
use crate::replication::cdc::{
    wire_json_to_server_json, ChangeOperation, ChangeRecord, RangeAdmitError, RangeAuthority,
};
use crate::replication::fence::{FenceVerdict, SharedTermStore, TermFence};
use crate::runtime::{
    continuous_materialized_view as materialized_view, keyword_columns, TimeseriesBatchInterner,
    WeakRuntime,
};
use crate::storage::timeseries::hypertable::RowTime;
use crate::storage::transaction::SnapshotManager;
use crate::storage::unified::store::{RangeCursor, StoreWalCaptureGuard};
use crate::storage::unified::{DeferredStoreWalActions, Metadata};
use crate::storage::{EntityId, EntityKind, RedDB, UnifiedEntity, UnifiedStore};
use crate::RedDBRuntime;
use reddb_engine::storage::store_wal::StoreWalAction;
use reddb_types::Value;
use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

pub(crate) use reddb_wire::replication::change_record::{
    OP_DEDUP_SYSTEM_COLLECTION, RANGE_METRICS_KIND,
};
pub(crate) const RANGE_METRICS_FORMAT: u32 = reddb_file::native_store::STORE_VERSION_V14;

fn err_int(e: impl fmt::Display) -> RedDBError {
    RedDBError::internal(e)
}

fn err_op(e: impl fmt::Display) -> RedDBError {
    RedDBError::invalid_op(e)
}

fn apply_err(lsn: u64, source: RedDBError) -> LogicalApplyError {
    LogicalApplyError::Apply { lsn, source }
}

fn apply_xids(st: &UnifiedStore, xids: &[u64], f: impl Fn(&SnapshotManager, u64)) {
    if let Some(m) = st.snapshot_manager.get() {
        for &x in xids {
            f(m, x);
        }
    }
}

fn check_writable_user_coll(db: &RedDB, c: &str, err: RedDBError) -> RedDBResult<()> {
    if db.options().read_only || c.is_empty() || crate::runtime::is_system_schema_name(c) {
        return Err(err);
    }
    Ok(())
}

fn log_delete_miss(lsn: u64, c: &str, entity_id: u64, msg: &str) {
    tracing::warn!(target: "reddb::replication::apply", lsn, collection = %c, entity_id, "{msg}");
}

#[cfg(all(feature = "server", not(target_family = "wasm")))]
fn decode_and_verify_op_dedup_record<'a>(
    rec: &'a ChangeRecord,
    fence: Option<&RangeAuthority>,
) -> RedDBResult<(&'a str, u64, OpDedupRecord)> {
    let (target, rid, bytes) = rec
        .op_dedup_payload()
        .ok_or_else(|| err_op("invalid op-dedup replication record payload or key"))?;
    if let Some(f) = fence.filter(|f| f.range_id != rid) {
        return Err(err_op(format!(
            "op-dedup record range {rid} does not match range fence {}",
            f.range_id
        )));
    }
    let dec = crate::cluster::op_dedup::decode_record(bytes)
        .map_err(|e| err_op(format!("invalid op-dedup record checksum or codec: {e}")))?;
    let expected = format!("{rid}/{target}/op/{}", dec.operation_id.client_op_id);
    if rec.metadata.as_ref().and_then(|v| v.as_str()) != Some(expected.as_str()) {
        return Err(err_op(
            "op-dedup replication key does not match decoded client_op_id",
        ));
    }
    Ok((target, rid, dec))
}

fn op_dedup_collection(rec: &ChangeRecord) -> Option<&str> {
    (rec.collection == OP_DEDUP_SYSTEM_COLLECTION)
        .then(|| rec.op_dedup_payload().map(|(c, _, _)| c))
        .flatten()
}

fn range_cursor_collection_for_record<'a>(
    rec: &'a ChangeRecord,
    tx_members: Option<&'a [ChangeRecord]>,
) -> &'a str {
    if let Some(t) = op_dedup_collection(rec) {
        return t;
    }
    if rec.operation == ChangeOperation::Transaction && rec.collection.is_empty() {
        if let Some(t) = tx_members.into_iter().flatten().find_map(|m| {
            op_dedup_collection(m)
                .or_else(|| (!m.collection.is_empty()).then_some(m.collection.as_str()))
        }) {
            return t;
        }
    }
    rec.collection.as_str()
}

fn unique_colls<'a>(it: impl Iterator<Item = &'a str>) -> Vec<&'a str> {
    let mut c: Vec<_> = it.collect();
    c.sort_unstable();
    c.dedup();
    c
}

fn drop_collection_indexes(rt: &RedDBRuntime, c: &str) {
    let idx = rt.index_store_ref();
    for i in idx.list_indices(c) {
        idx.drop_index(&i.name, c);
    }
}

fn invalidate_tables(rt: Option<&RedDBRuntime>, colls: &[&str]) {
    if let Some(rt) = rt {
        for &c in colls {
            rt.invalidate_result_cache_for_table(c);
        }
    }
}

fn replace_indexed_entities(
    rt: &RedDBRuntime,
    c: &str,
    removed: &[UnifiedEntity],
    added: &[UnifiedEntity],
) -> Result<(), String> {
    let idx = rt.index_store_ref();
    for r in removed {
        idx.index_entity_delete(c, r.id, &crate::runtime::index_fields_snapshot(r))?;
    }
    for r in added {
        idx.index_entity_insert(c, r.id, &crate::runtime::index_fields_snapshot(r))?;
    }
    Ok(())
}

fn mirror_event_hlc(
    store: &UnifiedStore,
    record_timestamp_ms: u64,
    predecessor_commit: Option<reddb_engine::hlc::HlcTimestamp>,
) -> reddb_engine::hlc::HlcTimestamp {
    let mut ts = if record_timestamp_ms > 0 {
        let rec_ts = reddb_engine::hlc::HlcTimestamp::new(record_timestamp_ms, 0);
        store.observe_write_hlc(rec_ts);
        rec_ts
    } else {
        store.next_write_hlc()
    };
    if let Some(prev) = predecessor_commit {
        if ts <= prev {
            ts = prev.next_logical().unwrap_or_else(|| {
                reddb_engine::hlc::HlcTimestamp::new(prev.physical_ms.saturating_add(1), 0)
            });
            store.observe_write_hlc(ts);
        }
    }
    ts
}

fn persist_updated(st: &UnifiedStore, c: &str, entities: &[UnifiedEntity]) -> RedDBResult<()> {
    let mgr = st
        .get_collection(c)
        .ok_or_else(|| RedDBError::NotFound(c.to_owned()))?;
    for e in entities {
        mgr.update(e.clone()).map_err(err_int)?;
    }
    st.persist_entities_to_pager(c, entities).map_err(err_int)
}

fn classify_lsn(
    last: u64,
    last_term: u64,
    rec: &ChangeRecord,
    prior_hash: impl FnOnce() -> Option<[u8; 32]>,
) -> Result<ApplyOutcome, LogicalApplyError> {
    if last == 0 && rec.lsn > 0 {
        return Ok(ApplyOutcome::Applied);
    }
    if rec.lsn == last {
        if let Some(prior) = prior_hash() {
            let got = record_payload_hash(rec);
            if prior != got {
                return Err(LogicalApplyError::Divergence {
                    expected_term: last_term,
                    got_term: rec.term,
                    lsn: rec.lsn,
                    expected: hex_digest(&prior),
                    got: hex_digest(&got),
                });
            }
        }
        return Ok(ApplyOutcome::Idempotent);
    }
    if rec.lsn < last {
        return Ok(ApplyOutcome::Skipped);
    }
    if rec.lsn > last + 1 {
        return Err(LogicalApplyError::Gap {
            last,
            next: rec.lsn,
        });
    }
    Ok(ApplyOutcome::Applied)
}

pub(crate) type ReplicaProgressPublisher<'a> =
    dyn FnMut(DeferredStoreWalActions) -> RedDBResult<()> + 'a;

struct IndexedInsertBatch {
    collection: String,
    schema: Arc<Vec<String>>,
    ids: Vec<EntityId>,
    values: Vec<Vec<Value>>,
}

impl IndexedInsertBatch {
    fn undo(self, rt: &RedDBRuntime) -> Result<(), String> {
        let indexes = rt.index_store_ref();
        for (id, values) in self.ids.into_iter().zip(self.values) {
            let fields: Vec<_> = self.schema.iter().cloned().zip(values).collect();
            if let Err(error) = indexes.index_entity_delete(&self.collection, id, &fields) {
                drop_collection_indexes(rt, &self.collection);
                return Err(error);
            }
        }
        Ok(())
    }
}

#[derive(Default)]
struct ReplayUndo {
    replacements: Vec<(String, UnifiedEntity, Option<Metadata>)>,
    indexes: Vec<(String, Vec<UnifiedEntity>, Vec<UnifiedEntity>)>,
    indexed_inserts: Option<IndexedInsertBatch>,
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
    fn remember(&mut self, st: &UnifiedStore, c: &str, row: &UnifiedEntity) -> RedDBResult<()> {
        let meta = st.try_get_metadata(c, row.id, usize::MAX)?;
        self.replacements.push((c.to_owned(), row.clone(), meta));
        Ok(())
    }
    fn restore(self, db: &RedDB, rt: Option<&RedDBRuntime>) -> RedDBResult<()> {
        let st = db.store();
        let fv = st.format_version();
        let mut fail = None;
        for (c, row, meta) in self.replacements.into_iter().rev() {
            let before = StoreWalAction::upsert_entity(&c, &row, meta.as_ref(), fv);
            match st.rollback_staged_keyed_row(&c, row.id, Some(&before)) {
                Ok(()) => db.refresh_turbo_vector(&c, &row),
                Err(e) => {
                    if let Some(rt) = rt {
                        drop_collection_indexes(rt, &c);
                    }
                    fail.get_or_insert(RedDBError::from(e));
                }
            }
        }
        if let Some(rt) = rt {
            if let Some(batch) = self.indexed_inserts {
                if let Err(e) = batch.undo(rt) {
                    fail.get_or_insert(RedDBError::Internal(e));
                }
            }
            for (c, prev, cur) in self.indexes.into_iter().rev() {
                if let Err(e) = replace_indexed_entities(rt, &c, &cur, &prev) {
                    drop_collection_indexes(rt, &c);
                    fail.get_or_insert(RedDBError::Internal(e));
                }
            }
        }
        fail.map_or(Ok(()), Err)
    }
    fn remove_insertions(
        st: &UnifiedStore,
        colls: &[&str],
        inserted: Vec<(String, Vec<EntityId>)>,
    ) -> RedDBResult<()> {
        let mut fail = None;
        for (c, ids) in inserted {
            if colls.binary_search(&c.as_str()).is_err() {
                continue;
            }
            for id in ids {
                if let Err(e) = st.rollback_staged_keyed_row(&c, id, None) {
                    fail.get_or_insert(RedDBError::from(e));
                }
            }
            if let Some(mgr) = st.get_collection(&c) {
                if let Err(e) = mgr.force_seal() {
                    fail.get_or_insert_with(|| err_int(e));
                }
            }
        }
        fail.map_or(Ok(()), Err)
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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub predicate_sql: Option<String>,
}

fn bad_catalog(rec: &ChangeRecord, what: &str) -> RedDBError {
    err_op(format!(
        "invalid replicated {} {what}",
        rec.operation.as_wire_str()
    ))
}

fn decode_replicated_index(db: &RedDB, rec: &ChangeRecord) -> RedDBResult<ReplicatedIndexSpec> {
    let invalid = || bad_catalog(rec, "payload");
    check_writable_user_coll(db, &rec.collection, invalid())?;
    let m = rec.metadata.clone().ok_or_else(invalid)?;
    let spec: ReplicatedIndexSpec = ::serde_json::from_value(m).map_err(|_| invalid())?;
    if spec.name.is_empty()
        || spec.table.is_empty()
        || spec.table != rec.collection
        || (!spec.drop && spec.columns.is_empty())
    {
        return Err(invalid());
    }
    if let Some(ref pred_sql) = spec.predicate_sql {
        if crate::runtime::partial_index::CompiledIndexPredicate::compile_from_sql(
            pred_sql,
            &spec.table,
            None,
        )
        .is_err()
        {
            return Err(invalid());
        }
    }
    Ok(spec)
}

fn decode_catalog_create(
    db: &RedDB,
    rec: &ChangeRecord,
) -> RedDBResult<(CollectionContract, CatalogCreateOptions)> {
    use ChangeOperation as Op;
    let invalid = || bad_catalog(rec, "contract");
    check_writable_user_coll(db, &rec.collection, invalid())?;
    let (expect_table, opts) = match rec.operation {
        Op::CreateKv => {
            let owner = rec
                .metadata
                .as_ref()
                .map(|v| {
                    v.as_str()
                        .filter(|s| !s.is_empty())
                        .map(str::to_owned)
                        .ok_or_else(invalid)
                })
                .transpose()?;
            (
                false,
                CatalogCreateOptions {
                    owner,
                    ..Default::default()
                },
            )
        }
        Op::CreateTenantTable | Op::CreateTable => {
            let req_t = rec.operation == Op::CreateTenantTable;
            let opts: CatalogCreateOptions = match rec.metadata.clone() {
                Some(m) => ::serde_json::from_value(m).map_err(|_| invalid())?,
                None if !req_t => CatalogCreateOptions::default(),
                None => return Err(invalid()),
            };
            let bad_t = if req_t {
                opts.tenant_column.as_deref().is_none_or(str::is_empty)
            } else {
                opts.tenant_column.as_deref().is_some_and(str::is_empty)
            };
            let bad_p = opts.partition.as_ref().is_some_and(|(k, c)| {
                !matches!(k.as_str(), "range" | "list" | "hash") || c.is_empty()
            });
            if bad_t || opts.owner.as_deref().is_some_and(str::is_empty) || bad_p {
                return Err(invalid());
            }
            (true, opts)
        }
        _ => return Err(invalid()),
    };
    let bytes = rec.entity_bytes.as_deref().ok_or_else(invalid)?;
    let mut list =
        crate::physical::deserialize_collection_contracts(bytes).map_err(|_| invalid())?;
    let c = list.pop().ok_or_else(invalid)?;
    let ok = if expect_table {
        c.declared_model.is_table()
    } else {
        c.declared_model == crate::catalog::CollectionModel::KV
    };
    if !list.is_empty() || c.name != rec.collection || !ok {
        return Err(invalid());
    }
    Ok((c, opts))
}

pub(crate) fn validate_catalog_create(db: &RedDB, record: &ChangeRecord) -> RedDBResult<()> {
    if record.operation == ChangeOperation::CreateIndex {
        let _ = decode_replicated_index(db, record)?;
        return Ok(());
    }
    let (c, opts) = decode_catalog_create(db, record)?;
    catalog_already_installed(db, &c, &opts)?;
    Ok(())
}

pub(crate) fn apply_catalog_create(db: &RedDB, record: &ChangeRecord) -> RedDBResult<()> {
    if record.operation == ChangeOperation::AccessRules {
        return crate::runtime::access_rules::apply(db, record);
    }
    let rt = db.runtime.get().and_then(WeakRuntime::upgrade);
    if record.operation == ChangeOperation::CreateIndex {
        let spec = decode_replicated_index(db, record)?;
        if let Some(rt) = rt.filter(|rt| rt.primary_replication().is_none()) {
            if spec.drop {
                rt.apply_replicated_drop_index(&spec)?;
            } else {
                rt.apply_replicated_create_index(&spec)?;
            }
        }
        return Ok(());
    }
    let (c, opts) = decode_catalog_create(db, record)?;
    let pk = c
        .table_def
        .as_ref()
        .map_or_else(Vec::new, |t| t.primary_key.clone());
    let tcol = opts.tenant_column.clone();
    let name = &record.collection;
    {
        let st = db.store();
        let _pub = st.vault_publication_lock.lock();
        let exists = catalog_already_installed(db, &c, &opts)?;
        if let Some(col) = &opts.tenant_column {
            if !exists {
                st.try_set_config_tree(
                    &format!("tenant_tables.{name}.column"),
                    &crate::json!(col),
                )?;
            }
            if let Some(rt) = &rt {
                let decl = keyword_columns::column_names(&c);
                rt.install_tenant_policy(name, &keyword_columns::declared_tenant_column(decl, col));
            }
        }
        if !exists {
            if let Some(rt) = &rt {
                rt.sync_table_masking_from_contract(&c);
            }
            crate::runtime::set_collection_tenant(&st, name, opts.owner, c.created_at_unix_ms)?;
            if let Some((k, col)) = opts.partition {
                st.try_set_config_tree(
                    &format!("partition.{name}"),
                    &crate::json!({"by": k, "column": col}),
                )?;
            }
            if let Some(ttl) = opts.default_ttl_ms {
                db.set_collection_default_ttl_ms(name, ttl);
            }
            let cols: Vec<_> = c
                .declared_columns
                .iter()
                .map(|col| col.name.clone())
                .collect();
            db.save_received_contract(c).map_err(err_int)?;
            st.create_collection(name).map_err(err_int)?;
            if !cols.is_empty() {
                st.get_collection(name)
                    .expect("created collection")
                    .set_column_schema_if_empty(cols);
            }
        }
        db.persist_metadata().map_err(err_int)?;
    }
    if let Some(rt) = rt {
        if rt.primary_replication().is_none() {
            if !pk.is_empty() {
                rt.ensure_primary_key_index(name, &pk);
            }
            if let Some(col) = &tcol {
                rt.ensure_tenant_index(name, col);
            }
        }
        rt.invalidate_result_cache_process_only();
    }
    Ok(())
}

fn catalog_already_installed(
    db: &RedDB,
    c: &CollectionContract,
    opts: &CatalogCreateOptions,
) -> RedDBResult<bool> {
    use reddb_engine::catalog::codec::collection_contract_to_json as to_json;
    let name = &c.name;
    let st = db.store();
    let exists = st.get_collection(name).is_some();
    let saved = db.collection_contract(name);
    if exists
        && saved
            .as_ref()
            .is_some_and(|s| (s.created_at_unix_ms, s.version) > (c.created_at_unix_ms, c.version))
    {
        return Ok(true);
    }
    let cfg = |k: String| -> RedDBResult<Option<Value>> {
        Ok(st.try_get_config(&k)?.filter(|v| !matches!(v, Value::Null)))
    };
    let owner = cfg(format!("collection_tenants.{name}"))?;
    let t_conflict = match &opts.tenant_column {
        Some(col) => {
            let m = cfg(format!("tenant_tables.{name}.column"))?;
            (exists || m.is_some()) && m != Some(Value::text(col.as_str()))
        }
        None => false,
    };
    let diff = saved.as_ref().is_some_and(|s| to_json(s) != to_json(c));
    if diff
        || (exists && saved.is_none())
        || (exists && owner != opts.owner.as_deref().map(Value::text))
        || t_conflict
    {
        return Err(err_op(format!(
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

#[derive(Debug, Default)]
pub struct ReplicaApplyMetrics {
    #[cfg(test)]
    bulk_insert_waves: AtomicU64,
    #[cfg(test)]
    transaction_member_barrier: Mutex<Option<Arc<std::sync::Barrier>>>,
    pub gap_total: AtomicU64,
    pub divergence_total: AtomicU64,
    pub apply_error_total: AtomicU64,
    pub decode_error_total: AtomicU64,
    pub apply_miss_total: AtomicU64,
    pub fenced_total: AtomicU64,
    pub bytes_applied_total: AtomicU64,
    pub records_applied_total: AtomicU64,
}

impl ReplicaApplyMetrics {
    fn counter(&self, kind: ApplyErrorKind) -> &AtomicU64 {
        match kind {
            ApplyErrorKind::Gap => &self.gap_total,
            ApplyErrorKind::Divergence => &self.divergence_total,
            ApplyErrorKind::Apply => &self.apply_error_total,
            ApplyErrorKind::Decode => &self.decode_error_total,
            ApplyErrorKind::Miss => &self.apply_miss_total,
            ApplyErrorKind::Fenced => &self.fenced_total,
        }
    }
    fn record_applied(&self, payload_bytes: u64) {
        self.bytes_applied_total
            .fetch_add(payload_bytes, Ordering::Relaxed);
        self.records_applied_total.fetch_add(1, Ordering::Relaxed);
    }
    pub fn record(&self, kind: ApplyErrorKind) {
        self.counter(kind).fetch_add(1, Ordering::Relaxed);
    }
    pub fn snapshot(&self) -> [(ApplyErrorKind, u64); 6] {
        use ApplyErrorKind::*;
        [Gap, Divergence, Apply, Decode, Miss, Fenced]
            .map(|k| (k, self.counter(k).load(Ordering::Relaxed)))
    }
    pub fn snapshot_throughput(&self) -> (u64, u64) {
        (
            self.bytes_applied_total.load(Ordering::Relaxed),
            self.records_applied_total.load(Ordering::Relaxed),
        )
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ApplyErrorKind {
    Gap,
    Divergence,
    Apply,
    Decode,
    Miss,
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
            Self::StaleTermFenced { .. } | Self::RangeFenced { .. } => ApplyErrorKind::Fenced,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ApplyOutcome {
    Applied,
    Idempotent,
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
    StaleTermFenced {
        record_term: u64,
        current_term: u64,
        lsn: u64,
    },
    RangeFenced {
        range_id: u64,
        lsn: u64,
        reason: RangeAdmitError,
    },
}

impl fmt::Display for LogicalApplyError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Gap { last, next } => write!(f, "LSN gap on apply: last={last} next={next}"),
            Self::StaleTermFenced { record_term, current_term, lsn } => write!(
                f,
                "stale-term record fenced at lsn={lsn}: record term {record_term} is behind current term {current_term}"
            ),
            Self::RangeFenced { range_id, lsn, reason } => match reason {
                RangeAdmitError::StaleTerm { record_term, accepted_term } => write!(
                    f,
                    "range-stale record fenced at lsn={lsn} for range {range_id}: record term {record_term} is behind accepted term {accepted_term}"
                ),
                RangeAdmitError::StaleOwnershipEpoch { record_epoch, accepted_epoch } => write!(
                    f,
                    "range-stale record fenced at lsn={lsn} for range {range_id}: ownership epoch {record_epoch} is behind accepted epoch {accepted_epoch}"
                ),
            },
            Self::Divergence { expected_term, got_term, lsn, expected, got } => write!(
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

impl fmt::Display for BookmarkWaitError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Timeout { target_lsn, applied_lsn } => write!(
                f,
                "timed out waiting for causal bookmark lsn {target_lsn}; applied={applied_lsn}"
            ),
            Self::TermMismatch { target_term, applied_term } => write!(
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

#[derive(Debug, Clone, Copy)]
pub(crate) struct PendingRangeAppliedPublish {
    term: u64,
    lsn: u64,
    payload_hash: [u8; 32],
}

pub struct LogicalChangeApplier {
    last_applied_term: AtomicU64,
    term_fence: TermFence<SharedTermStore>,
    last_applied_lsn: AtomicU64,
    received_frontier_lsn: AtomicU64,
    last_payload_hash: Mutex<Option<[u8; 32]>>,
    apply_wait: (Mutex<()>, Condvar),
    apply_lock: Mutex<()>,
    metrics: Arc<ReplicaApplyMetrics>,
}

impl LogicalChangeApplier {
    pub fn new(lsn: u64) -> Self {
        Self::with_metrics(lsn, Arc::new(ReplicaApplyMetrics::default()))
    }
    pub fn with_metrics(lsn: u64, metrics: Arc<ReplicaApplyMetrics>) -> Self {
        Self::with_watermark(lsn, crate::replication::DEFAULT_REPLICATION_TERM, metrics)
    }
    pub(crate) fn with_watermark(lsn: u64, term: u64, metrics: Arc<ReplicaApplyMetrics>) -> Self {
        Self::with_watermark_and_term_store(lsn, term, SharedTermStore::memory(term), metrics)
    }
    pub(crate) fn with_watermark_and_term_store(
        lsn: u64,
        term: u64,
        term_store: SharedTermStore,
        metrics: Arc<ReplicaApplyMetrics>,
    ) -> Self {
        Self {
            last_applied_term: AtomicU64::new(term.max(term_store.cached_term())),
            term_fence: TermFence::new(term_store),
            last_applied_lsn: AtomicU64::new(lsn),
            received_frontier_lsn: AtomicU64::new(lsn),
            last_payload_hash: Mutex::new(None),
            apply_wait: (Mutex::new(()), Condvar::new()),
            apply_lock: Mutex::new(()),
            metrics,
        }
    }
    pub fn metrics(&self) -> &Arc<ReplicaApplyMetrics> {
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
        timeout: Duration,
    ) -> Result<(), BookmarkWaitError> {
        let deadline = Instant::now() + timeout;
        let (target_lsn, target_term) = (bookmark.commit_lsn(), bookmark.term());
        let (mu, cv) = &self.apply_wait;
        let mut g = mu.lock().expect("apply wait mutex");
        loop {
            let (applied_lsn, applied_term) = (self.last_applied_lsn(), self.last_applied_term());
            if applied_lsn >= target_lsn {
                if applied_term != target_term {
                    return Err(BookmarkWaitError::TermMismatch {
                        target_term,
                        applied_term,
                    });
                }
                return Ok(());
            }
            let now = Instant::now();
            if now >= deadline {
                return Err(BookmarkWaitError::Timeout {
                    target_lsn,
                    applied_lsn,
                });
            }
            let (next, res) = cv
                .wait_timeout(g, deadline.saturating_duration_since(now))
                .expect("apply wait condvar");
            g = next;
            if res.timed_out() {
                return Err(BookmarkWaitError::Timeout {
                    target_lsn,
                    applied_lsn: self.last_applied_lsn(),
                });
            }
        }
    }
    fn admit_fences(
        &self,
        rec: &ChangeRecord,
        fence: Option<&RangeAuthority>,
    ) -> Result<(), LogicalApplyError> {
        if let Some(f) = fence {
            if let Err(reason) = f.admit(rec) {
                self.metrics.record(ApplyErrorKind::Fenced);
                return Err(LogicalApplyError::RangeFenced {
                    range_id: f.range_id,
                    lsn: rec.lsn,
                    reason,
                });
            }
        }
        if let FenceVerdict::Fenced(r) = self
            .term_fence
            .admit_record(rec.term)
            .expect("in-memory term store")
        {
            self.metrics.record(ApplyErrorKind::Fenced);
            return Err(LogicalApplyError::StaleTermFenced {
                record_term: r.incoming_term,
                current_term: r.current_term,
                lsn: rec.lsn,
            });
        }
        Ok(())
    }
    pub fn apply(
        &self,
        db: &RedDB,
        r: &ChangeRecord,
        m: ApplyMode,
    ) -> Result<ApplyOutcome, LogicalApplyError> {
        self.apply_fenced_with_progress(db, r, m, None, None)
    }
    pub fn apply_fenced(
        &self,
        db: &RedDB,
        r: &ChangeRecord,
        m: ApplyMode,
        f: Option<&RangeAuthority>,
    ) -> Result<ApplyOutcome, LogicalApplyError> {
        self.apply_fenced_with_progress(db, r, m, f, None)
    }
    pub(crate) fn apply_fenced_with_progress(
        &self,
        db: &RedDB,
        rec: &ChangeRecord,
        mode: ApplyMode,
        fence: Option<&RangeAuthority>,
        progress: Option<&mut ReplicaProgressPublisher<'_>>,
    ) -> Result<ApplyOutcome, LogicalApplyError> {
        let _apply = self.apply_lock.lock().expect("apply mutex");
        let (last, last_term) = (self.last_applied_lsn(), self.last_applied_term());
        self.admit_fences(rec, fence)?;
        self.received_frontier_lsn
            .fetch_max(rec.lsn, Ordering::AcqRel);
        let outcome = classify_lsn(last, last_term, rec, || {
            *self.last_payload_hash.lock().expect("payload hash mutex")
        })?;
        if outcome == ApplyOutcome::Applied {
            let hash = record_payload_hash(rec);
            self.do_apply(db, rec, mode, progress)?;
            self.publish_applied(rec, hash);
        }
        Ok(outcome)
    }
    pub fn apply_fenced_batch(
        &self,
        db: &RedDB,
        rs: &[ChangeRecord],
        m: ApplyMode,
        f: Option<&RangeAuthority>,
    ) -> Result<usize, LogicalApplyError> {
        self.apply_batch_sync(db, rs, m, f, false, None)
    }
    pub(crate) fn apply_range_batch(
        &self,
        db: &RedDB,
        rs: &[ChangeRecord],
        range: &RangeAuthority,
    ) -> Result<usize, LogicalApplyError> {
        self.apply_batch_sync(db, rs, ApplyMode::Replica, Some(range), true, None)
    }
    pub(crate) fn apply_range_batch_staged(
        &self,
        db: &RedDB,
        rs: &[ChangeRecord],
        range: &RangeAuthority,
    ) -> Result<(usize, Option<PendingRangeAppliedPublish>), LogicalApplyError> {
        self.apply_batch_inner(db, rs, ApplyMode::Replica, Some(range), true, None, true)
    }
    pub(crate) fn commit_pending_applied(&self, p: PendingRangeAppliedPublish) {
        let _wait = self.apply_wait.0.lock().expect("apply wait mutex");
        self.last_applied_term.store(p.term, Ordering::Release);
        self.last_applied_lsn.store(p.lsn, Ordering::Release);
        *self.last_payload_hash.lock().expect("payload hash mutex") = Some(p.payload_hash);
        self.apply_wait.1.notify_all();
    }
    pub(crate) fn apply_replica_batch(
        &self,
        db: &RedDB,
        rs: &[ChangeRecord],
        f: Option<&RangeAuthority>,
    ) -> Result<usize, LogicalApplyError> {
        self.apply_batch_sync(db, rs, ApplyMode::Replica, f, false, None)
    }
    pub(crate) fn apply_replica_batch_with_progress(
        &self,
        db: &RedDB,
        rs: &[ChangeRecord],
        f: Option<&RangeAuthority>,
        p: Option<&mut ReplicaProgressPublisher<'_>>,
    ) -> Result<usize, LogicalApplyError> {
        self.apply_batch_sync(db, rs, ApplyMode::Replica, f, false, p)
    }
    fn apply_batch_sync(
        &self,
        db: &RedDB,
        rs: &[ChangeRecord],
        m: ApplyMode,
        f: Option<&RangeAuthority>,
        pos: bool,
        p: Option<&mut ReplicaProgressPublisher<'_>>,
    ) -> Result<usize, LogicalApplyError> {
        let (n, pending) = self.apply_batch_inner(db, rs, m, f, pos, p, false)?;
        debug_assert!(pending.is_none());
        Ok(n)
    }
    #[allow(clippy::too_many_arguments)]
    fn apply_batch_inner(
        &self,
        db: &RedDB,
        recs: &[ChangeRecord],
        mode: ApplyMode,
        fence: Option<&RangeAuthority>,
        pos_on: bool,
        prog: Option<&mut ReplicaProgressPublisher<'_>>,
        defer: bool,
    ) -> Result<(usize, Option<PendingRangeAppliedPublish>), LogicalApplyError> {
        use ChangeOperation as Op;
        let Some(tail) = recs.last() else {
            return Ok((0, None));
        };
        let pos = fence.filter(|_| pos_on).map(|r| r.range_id);
        #[cfg(test)]
        let has_barrier = {
            let b = self
                .metrics
                .transaction_member_barrier
                .lock()
                .expect("test barrier mutex");
            b.is_some()
        };
        #[cfg(not(test))]
        let has_barrier = false;
        let has_cat = recs.iter().any(|r| {
            r.operation.is_catalog_create()
                || (r.operation == Op::Transaction
                    && (r.metadata.is_some()
                        || matches!(r.refresh_records.as_deref(), Some([s]) if ChangeRecord::decode(s).is_ok_and(|m| m.operation.is_catalog_create()))))
        });
        if has_barrier || has_cat || (recs.len() == 1 && pos.is_none() && prog.is_none()) {
            if let Some(rid) = pos {
                let cc = range_cursor_collection_for_record(tail, None);
                let st = db.store();
                st.stage_range_cursor(cc, rid, None)
                    .map_err(|e| apply_err(tail.lsn, err_int(e)))?;
            }
            let mut applied = 0usize;
            for r in recs {
                let out = self.apply_fenced(db, r, mode, fence)?;
                applied += usize::from(out == ApplyOutcome::Applied);
            }
            return Ok((applied, None));
        }
        let _apply = self.apply_lock.lock().expect("apply mutex");
        let last_term = self.last_applied_term();
        let mut exp_last = self.last_applied_lsn();
        let mut exp_hash = *self.last_payload_hash.lock().expect("payload hash mutex");
        let mut exp_rec: Option<&ChangeRecord> = None;
        let mut to_apply = Vec::with_capacity(recs.len());
        for r in recs {
            self.admit_fences(r, fence)?;
            self.received_frontier_lsn
                .fetch_max(r.lsn, Ordering::AcqRel);
            let out = classify_lsn(exp_last, last_term, r, || {
                let p = exp_hash.or_else(|| exp_rec.map(record_payload_hash));
                if p.is_some() {
                    exp_hash = p;
                }
                p
            })?;
            if out == ApplyOutcome::Applied {
                (exp_last, exp_hash, exp_rec) = (r.lsn, None, Some(r));
                to_apply.push(r);
            }
        }
        if to_apply.is_empty() {
            return Ok((0, None));
        }
        let st = db.store();
        let last_rec = *to_apply.last().expect("non-empty batch");
        let last_lsn = last_rec.lsn;
        let ae = |s| apply_err(last_lsn, s);
        let aei = |e: crate::storage::StoreError| apply_err(last_lsn, err_int(e));
        let last_hash = exp_hash.unwrap_or_else(|| record_payload_hash(last_rec));
        let mut decoded_txs = Vec::with_capacity(to_apply.len());
        let (mut all_plain, mut has_dedup) = (true, false);
        for r in &to_apply {
            let tx = if r.operation.is_catalog_create() {
                all_plain = false;
                None
            } else if r.collection == OP_DEDUP_SYSTEM_COLLECTION {
                #[cfg(all(feature = "server", not(target_family = "wasm")))]
                {
                    decode_and_verify_op_dedup_record(r, fence).map_err(|s| apply_err(r.lsn, s))?;
                    has_dedup = true;
                    None
                }
                #[cfg(any(not(feature = "server"), target_family = "wasm"))]
                {
                    return Err(apply_err(
                        r.lsn,
                        err_op(
                            "op-dedup replication records require RedDB built with the `server` feature",
                        ),
                    ));
                }
            } else if r.operation == Op::Transaction {
                let dec = Self::decode_transaction_members(&st, r, fence);
                match dec.map_err(|s| apply_err(r.lsn, s))? {
                    DecodedTransaction::Dml(ms) => {
                        has_dedup |= ms
                            .iter()
                            .any(|m| m.collection == OP_DEDUP_SYSTEM_COLLECTION);
                        Some(ms)
                    }
                    DecodedTransaction::Catalog(_) => {
                        all_plain = false;
                        None
                    }
                }
            } else {
                None
            };
            decoded_txs.push(tx);
        }
        if !all_plain {
            return Err(ae(err_int("a batch of rows contains a catalog change")));
        }
        let rt = db.runtime.get().and_then(WeakRuntime::upgrade);
        let idx = rt.as_ref().map(RedDBRuntime::index_store_ref);
        let _pub = idx.map(|i| i.begin_unscoped_indexed_mutation());
        let mut raw_colls = Vec::with_capacity(to_apply.len());
        let (mut has_tx, mut has_ins) = (false, false);
        for (r, txs) in to_apply.iter().zip(&decoded_txs) {
            if let Some(ms) = txs {
                has_tx = true;
                raw_colls.extend(ms.iter().map(|m| m.collection.as_str()));
            } else {
                has_ins |= matches!(r.operation, Op::Insert | Op::Update);
                raw_colls.push(r.collection.as_str());
            }
        }
        let colls = unique_colls(raw_colls.into_iter());
        let mut topo = Vec::new();
        if let Some(i) = idx {
            topo.extend(colls.iter().map(|c| i.collection_topology_lock(c)));
        }
        let _topo: Vec<_> = topo.iter().map(|l| l.read()).collect();
        let _sp = st.vault_publication_lock.lock();
        let indexed: Vec<_> = colls
            .iter()
            .map(|&c| (c, idx.is_some_and(|i| i.has_any_index_for_collection(c))))
            .collect();
        let snap = st.snapshot_manager.get();
        let mut tx_xids = Vec::new();
        let mut undo = ReplayUndo {
            track_insertions: has_ins && (has_tx || has_dedup || prog.is_some()),
            ..Default::default()
        };
        let last_tx = decoded_txs.last().and_then(|m| m.as_deref());
        let ccoll = range_cursor_collection_for_record(last_rec, last_tx);
        let mut prior_cursor = None;
        let cap = StoreWalCaptureGuard::begin(None);
        invalidate_tables(rt.as_ref(), &colls);
        let apply_res = (|| -> Result<(), LogicalApplyError> {
            if let (Some(_), Some(rt), [(_, has_indexes)]) =
                (prog.as_ref(), rt.as_ref(), indexed.as_slice())
            {
                if self
                    .try_apply_replica_inserts(
                        db,
                        rt,
                        &to_apply,
                        *has_indexes,
                        &mut undo,
                        &mut tx_xids,
                    )
                    .map_err(|s| apply_err(last_rec.lsn, s))?
                {
                    return Ok(());
                }
            }
            {
                let mut ts = TimeseriesBatchInterner::default();
                let mut apply_one = |m: &ChangeRecord, xid: Option<u64>, lsn: u64| {
                    let k = m.collection.as_str();
                    let hi = indexed
                        .binary_search_by_key(&k, |(c, _)| *c)
                        .is_ok_and(|i| indexed[i].1);
                    let ctx = Some((rt.as_ref(), hi, &mut ts));
                    Self::apply_member_inner(db, m, &self.metrics, xid, None, ctx, Some(&mut undo))
                        .map_err(|s| apply_err(lsn, s))
                };
                for (r, txs) in to_apply.iter().zip(&decoded_txs) {
                    if let Some(ms) = txs {
                        let xid = snap.map(|m| m.begin());
                        tx_xids.extend(xid);
                        for m in ms {
                            apply_one(m, xid, r.lsn)?;
                        }
                    } else {
                        apply_one(r, None, r.lsn)?;
                    }
                }
            }
            if let Some(rid) = pos {
                if !undo.replacements.is_empty() || undo.track_insertions {
                    let prev = st
                        .range_cursor_with_committed_lsn(ccoll, rid)
                        .map_err(|e| ae(e.into()))?;
                    prior_cursor = Some((ccoll, rid, prev));
                }
                let cur = last_rec.ownership_epoch.map(|epoch| RangeCursor {
                    epoch,
                    term: last_rec.term,
                    lsn: last_lsn,
                    tail: Some(range_position_hash(last_rec)),
                });
                st.stage_range_cursor(ccoll, rid, cur).map_err(aei)?;
            }
            Ok(())
        })();
        let mut wal = cap.finish();
        let inserted = if undo.track_insertions {
            wal.take_inserted()
        } else {
            Vec::new()
        };
        let under_lock = prog.is_some() || !undo.replacements.is_empty();
        let published = apply_res.and_then(|()| {
            undo.publish(|| {
                if let Some(pub_fn) = prog {
                    return pub_fn(wal).map(|()| None);
                }
                if under_lock {
                    st.append_deferred_store_wal_actions(wal).map(|()| None)
                } else {
                    st.enqueue_deferred_store_wal_actions(wal)
                }
                .map_err(err_int)
            })
            .map_err(ae)
        });
        let pending_wal = match published {
            Ok(p) => p,
            Err(error) => {
                apply_xids(&st, &tx_xids, SnapshotManager::rollback);
                let restored = undo.restore(db, rt.as_ref());
                let removed = ReplayUndo::remove_insertions(&st, &colls, inserted);
                invalidate_tables(rt.as_ref(), &colls);
                if let Some((cc, rid, cur)) = prior_cursor {
                    let _discard = StoreWalCaptureGuard::begin(None);
                    st.stage_range_cursor_with_committed_lsn(cc, rid, cur)
                        .map_err(|e| ae(e.into()))?;
                }
                restored.and(removed).map_err(ae)?;
                return Err(error);
            }
        };
        let on_xid: fn(&SnapshotManager, u64) = if under_lock {
            SnapshotManager::commit
        } else {
            SnapshotManager::note_logged
        };
        apply_xids(&st, &tx_xids, on_xid);
        drop((_sp, _topo, _pub));
        if let Some((mut p, fb)) = pending_wal {
            if let Err(e) = st.complete_grouped_actions(&mut p, &fb) {
                apply_xids(&st, &tx_xids, SnapshotManager::rollback);
                return Err(aei(e));
            }
        }
        #[cfg(test)]
        if let Some(rt) = rt.as_ref().filter(|_| !under_lock) {
            let phase = crate::runtime::MutationTestPhase::LoggedBeforeCommit;
            rt.index_store_ref().mutation_test_hook("", phase);
        }
        if !under_lock {
            apply_xids(&st, &tx_xids, SnapshotManager::commit);
        }
        invalidate_tables(rt.as_ref(), &colls);
        if defer {
            let p = PendingRangeAppliedPublish {
                term: last_rec.term,
                lsn: last_lsn,
                payload_hash: last_hash,
            };
            return Ok((to_apply.len(), Some(p)));
        }
        self.publish_applied(last_rec, last_hash);
        Ok((to_apply.len(), None))
    }
    fn publish_applied(&self, rec: &ChangeRecord, payload_hash: [u8; 32]) {
        self.commit_pending_applied(PendingRangeAppliedPublish {
            term: rec.term,
            lsn: rec.lsn,
            payload_hash,
        });
    }
    fn do_apply(
        &self,
        db: &RedDB,
        rec: &ChangeRecord,
        mode: ApplyMode,
        prog: Option<&mut ReplicaProgressPublisher<'_>>,
    ) -> Result<(), LogicalApplyError> {
        let res = if let Some(p) = prog {
            assert_eq!(rec.operation, ChangeOperation::Insert);
            Self::apply_member_inner(db, rec, &self.metrics, None, Some(p), None, None)
        } else {
            Self::apply_record_with_metrics(db, rec, mode, &self.metrics)
        };
        res.map_err(|s| apply_err(rec.lsn, s))
    }
    pub fn apply_record(db: &RedDB, record: &ChangeRecord, mode: ApplyMode) -> RedDBResult<()> {
        Self::apply_record_with_metrics(db, record, mode, &ReplicaApplyMetrics::default())
    }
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
            return Err(err_op(
                "replicated catalog creation requires a transaction envelope",
            ));
        }
        Self::apply_member_inner(db, record, metrics, None, None, None, None)
    }
    fn decode_replica_inserts(
        records: &[&ChangeRecord],
        schema: &Arc<Vec<String>>,
        format_version: u32,
        budget: usize,
    ) -> Option<(Vec<UnifiedEntity>, Vec<Option<usize>>, usize)> {
        let mut decode =
            reddb_engine::storage::entity_codec::table_row_batch_decoder_with_xmin_offset(
                &records.first()?.collection,
                Arc::clone(schema),
                format_version,
            );
        let name_bytes = schema.iter().map(String::len).sum::<usize>();
        let mut rows = Vec::with_capacity(records.len());
        let mut xmin_offsets = Vec::with_capacity(records.len());
        let mut payload_bytes = 0usize;
        let mut resident_bytes = 0usize;
        let mut types = Vec::with_capacity(schema.len());
        for record in records {
            let bytes = record.entity_bytes.as_ref()?;
            payload_bytes = payload_bytes.saturating_add(bytes.len());
            if payload_bytes > budget {
                return None;
            }
            let (row, xmin_offset) = decode(bytes).ok()?;
            let EntityKind::TableRow { table, row_id } = &row.kind else {
                return None;
            };
            let fields = row.data.as_row()?;
            if table.as_ref() != record.collection
                || *row_id == 0
                || row.id.raw() != record.entity_id
                || row.logical_id() != row.id
                || row.xmax != 0
                || row.branch_version().is_some()
                || !row.cross_refs().is_empty()
                || !Arc::ptr_eq(fields.schema.as_ref()?, schema)
                || fields.columns.len() != schema.len()
                || !row.embeddings().is_empty()
            {
                return None;
            }
            for (index, value) in fields.columns.iter().enumerate() {
                if rows.is_empty() {
                    if !matches!(
                        value,
                        Value::Integer(_)
                            | Value::UnsignedInteger(_)
                            | Value::Text(_)
                            | Value::Boolean(_)
                    ) {
                        return None;
                    }
                    types.push(std::mem::discriminant(value));
                } else if std::mem::discriminant(value) != types[index] {
                    return None;
                }
            }
            resident_bytes = resident_bytes
                .saturating_add(name_bytes)
                .saturating_add(reddb_engine::storage::memory_size::entity_bytes(&row));
            if resident_bytes > budget {
                return None;
            }
            let patchable = xmin_offset.filter(|_| row.has_explicit_logical_id());
            rows.push(row);
            xmin_offsets.push(patchable);
        }
        Some((rows, xmin_offsets, payload_bytes))
    }
    fn fresh_replica_inserts(
        db: &RedDB,
        records: &[&ChangeRecord],
    ) -> RedDBResult<Option<(Vec<UnifiedEntity>, Vec<Option<usize>>, usize)>> {
        use reddb_engine::storage::segment::UnifiedSegment;
        const MAX_BATCH_BYTES: usize = 2 * 1024 * 1024;
        let [first, _, ..] = records else {
            return Ok(None);
        };
        let collection = first.collection.as_str();
        if records.len() > 1_024
            || db.options().read_only
            || collection.starts_with("red.")
            || collection.starts_with("red_")
            || UnifiedStore::canonical_collection(collection) != collection
            || records.iter().any(|record| {
                record.operation != ChangeOperation::Insert
                    || record.entity_kind != "row"
                    || record.collection != collection
                    || record.range_id.is_some()
                    || record.metadata.is_some()
                    || record.entity_id == 0
            })
            || db.hypertables().get(collection).is_some()
        {
            return Ok(None);
        }
        let store = db.store();
        let Some(manager) = store.get_collection(collection) else {
            return Ok(None);
        };
        let Some(schema) = manager.column_schema() else {
            return Ok(None);
        };
        if store.context_index().is_collection_enabled(collection) {
            return Ok(None);
        }
        let mut ids: Vec<_> = records.iter().map(|r| EntityId::new(r.entity_id)).collect();
        ids.sort_unstable_by_key(|id| id.raw());
        if ids.windows(2).any(|pair| pair[0] == pair[1]) {
            return Ok(None);
        }
        let mut existing = false;
        manager.try_for_each_sorted_id(&ids, usize::MAX, |_, _| {
            existing = true;
            false
        })?;
        if existing {
            return Ok(None);
        }
        let config = manager.config();
        let limits = &config.segment_config;
        let (count, bytes, seal) = manager
            .with_growing_read(|segment| {
                (
                    segment.live_entity_count(),
                    segment.memory_bytes() as usize,
                    segment.tombstone_count() != 0
                        || segment.should_seal(limits)
                        || segment.idle_secs() >= config.idle_seal_secs,
                )
            })
            .unwrap_or_default();
        if seal || records.len() > limits.max_entities.saturating_sub(count) {
            return Ok(None);
        }
        let budget = MAX_BATCH_BYTES.min(limits.max_bytes.saturating_sub(bytes));
        Ok(Self::decode_replica_inserts(
            records,
            &schema,
            store.format_version(),
            budget,
        ))
    }
    fn try_apply_replica_inserts(
        &self,
        db: &RedDB,
        runtime: &crate::RedDBRuntime,
        records: &[&ChangeRecord],
        has_indexes: bool,
        undo: &mut ReplayUndo,
        tx_xids: &mut Vec<u64>,
    ) -> RedDBResult<bool> {
        if !undo.track_insertions {
            return Ok(false);
        }
        let store = db.store();
        let Some(snapshots) = store.snapshot_manager.get() else {
            return Ok(false);
        };
        let Some((mut rows, xmin_offsets, payload_bytes)) =
            Self::fresh_replica_inserts(db, records)?
        else {
            return Ok(false);
        };
        let collection = records[0].collection.as_str();
        let xid = snapshots.begin();
        tx_xids.push(xid);
        for row in &mut rows {
            row.set_xmin(xid);
        }
        let indexed = has_indexes.then(|| {
            fn data(row: &UnifiedEntity) -> &crate::storage::RowData {
                row.data.as_row().expect("validated table row")
            }
            let full_schema = data(&rows[0]).schema.clone().expect("validated schema");
            let idx_store = runtime.index_store_ref();
            let has_partial = idx_store
                .list_indices(collection)
                .iter()
                .any(|idx| idx.is_partial());
            let projected: Option<(Vec<String>, Vec<usize>)> = (!has_partial)
                .then(|| idx_store.indexed_columns_set(collection))
                .filter(|cols| !cols.is_empty())
                .and_then(|cols| {
                    let (names, slots): (Vec<_>, Vec<_>) = full_schema
                        .iter()
                        .enumerate()
                        .filter(|(_, name)| cols.contains(*name))
                        .map(|(slot, name)| (name.clone(), slot))
                        .unzip();
                    (names.len() == cols.len() && slots.len() < full_schema.len())
                        .then_some((names, slots))
                });
            match projected {
                Some((proj_schema, slots)) => {
                    let values = rows
                        .iter()
                        .map(|row| {
                            let cols = &data(row).columns;
                            slots.iter().map(|&slot| cols[slot].clone()).collect()
                        })
                        .collect();
                    (Arc::new(proj_schema), values)
                }
                None => {
                    let values = rows.iter().map(|row| data(row).columns.clone()).collect();
                    (full_schema, values)
                }
            }
        });
        let fv = store.format_version();
        let ids = if store.is_paged() || store.config().embedded_wal_path.is_some() {
            let mut scratch = Vec::with_capacity(256);
            let mut pre_serialized = Vec::with_capacity(rows.len());
            for ((row, record), xmin_off) in rows.iter_mut().zip(records).zip(xmin_offsets) {
                if let (Some(off), Some(raw)) = (xmin_off, record.entity_bytes.as_deref()) {
                    scratch.clear();
                    scratch.reserve(off + 12);
                    scratch.extend_from_slice(&raw[..off]);
                    reddb_file::native_store::write_native_varu64(&mut scratch, xid);
                    scratch.push(0); // xmax == 0
                    if fv >= reddb_file::native_store::STORE_VERSION_V14 {
                        scratch.push(0); // aux_flags == 0
                    }
                    pre_serialized.push(reddb_file::encode_native_entity_record_frame(
                        &scratch, None,
                    ));
                } else {
                    row.ensure_table_logical_id();
                    pre_serialized.push(UnifiedStore::serialize_entity_record(row, None, fv));
                }
            }
            store.bulk_insert_preserialized_for_replica(collection, rows, pre_serialized)?
        } else {
            store.bulk_insert(collection, rows)?
        };
        if let Some((schema, values)) = indexed {
            let batch = IndexedInsertBatch {
                collection: collection.to_owned(),
                schema,
                ids,
                values,
            };
            if let Err(error) = runtime
                .index_store_ref()
                .index_entity_insert_columnar_batch(
                    collection,
                    &batch.ids,
                    &batch.schema,
                    &batch.values,
                )
            {
                drop_collection_indexes(runtime, collection);
                return Err(RedDBError::Internal(error));
            }
            undo.indexed_inserts = Some(batch);
        }
        #[cfg(test)]
        self.metrics
            .bulk_insert_waves
            .fetch_add(1, Ordering::Relaxed);
        self.metrics
            .bytes_applied_total
            .fetch_add(payload_bytes as u64, Ordering::Relaxed);
        self.metrics
            .records_applied_total
            .fetch_add(records.len() as u64, Ordering::Relaxed);
        Ok(true)
    }
    fn apply_member_inner(
        db: &RedDB,
        rec: &ChangeRecord,
        metrics: &ReplicaApplyMetrics,
        tx_xid: Option<u64>,
        progress: Option<&mut ReplicaProgressPublisher<'_>>,
        batch_ctx: Option<(Option<&RedDBRuntime>, bool, &mut TimeseriesBatchInterner)>,
        mut undo: Option<&mut ReplayUndo>,
    ) -> RedDBResult<()> {
        use ChangeOperation as Op;
        const ENTITY_MISS: &str =
            "replica delete found no matching entity; recorded apply miss (non-fatal divergence signal)";
        const COLL_MISS: &str =
            "replica delete against missing collection; recorded apply miss (non-fatal divergence signal)";
        if db.options().read_only {
            return Err(err_op(
                "cannot apply logical changes to a read-only database",
            ));
        }
        let (st, c, solo) = (db.store(), &rec.collection, batch_ctx.is_none());
        let fv = st.format_version();
        if c == OP_DEDUP_SYSTEM_COLLECTION {
            #[cfg(all(feature = "server", not(target_family = "wasm")))]
            {
                let (target, rid, dec) = decode_and_verify_op_dedup_record(rec, None)?;
                let n = rec
                    .entity_bytes
                    .as_ref()
                    .map_or(0, |b| u64::try_from(b.len()).expect("usize fits u64"));
                let _sp = solo.then(|| st.vault_publication_lock.lock());
                if let Some(pub_fn) = progress {
                    let cap = StoreWalCaptureGuard::begin(None);
                    st.stage_op_dedup_record(target, rid, &dec)?;
                    pub_fn(cap.finish())?;
                } else {
                    st.stage_op_dedup_record(target, rid, &dec)?;
                }
                metrics.record_applied(n);
                return Ok(());
            }
            #[cfg(any(not(feature = "server"), target_family = "wasm"))]
            {
                return Err(err_op(
                    "op-dedup replication records require RedDB built with the `server` feature",
                ));
            }
        }
        let payload_bytes: u64 = match rec.operation {
            Op::Insert | Op::Update => rec.entity_bytes.as_ref().map_or(0, |b| b.len() as u64),
            Op::Refresh => rec
                .refresh_records
                .as_ref()
                .map_or(0, |rs| rs.iter().map(|r| r.len() as u64).sum()),
            Op::Delete => 0,
            _ => unreachable!("transaction members are validated"),
        };
        let owned_rt = solo
            .then(|| db.runtime.get().and_then(WeakRuntime::upgrade))
            .flatten();
        let (rt, batch_idx, ts_int) = match batch_ctx {
            Some((r, h, t)) => (r, Some(h), Some(t)),
            None => (owned_rt.as_ref(), None, None),
        };
        let idx = rt.map(RedDBRuntime::index_store_ref);
        let _pub = solo.then(|| idx.map(|i| i.begin_unscoped_indexed_mutation()));
        let topo = solo
            .then(|| idx.map(|i| i.collection_topology_lock(c)))
            .flatten();
        let _topo = topo.as_ref().map(|l| l.read());
        let _sp = solo.then(|| st.vault_publication_lock.lock());
        let has_idx =
            batch_idx.unwrap_or_else(|| idx.is_some_and(|i| i.has_any_index_for_collection(c)));
        let ver = if rec.range_id.is_some() && rec.entity_kind == RANGE_METRICS_KIND {
            RANGE_METRICS_FORMAT
        } else {
            fv
        };
        let mut inc = rec
            .entity_bytes
            .as_ref()
            .map(|b| UnifiedStore::deserialize_entity(b, ver).map_err(err_int))
            .transpose()?;
        if inc.as_ref().is_some_and(|e| e.id.raw() != rec.entity_id) {
            return Err(err_int(
                "replication entity identity does not match its payload",
            ));
        }
        if rec.range_id.is_some() && rec.entity_kind != RANGE_METRICS_KIND {
            if let Some(crate::storage::EntityData::TimeSeries(pt)) =
                inc.as_mut().map(|e| &mut e.data)
            {
                if pt.series_id.is_some() {
                    return Err(err_op("range replication requires inline time series tags"));
                }
                let sid = if let Some(it) = ts_int {
                    it.intern(&st, c, &pt.metric, &pt.tags)?
                } else {
                    crate::runtime::intern_timeseries_series(&st, c, &pt.metric, &pt.tags)?
                };
                pt.series_id = Some(sid);
                pt.tags.clear();
            }
        }
        let is_row = |e: &UnifiedEntity| matches!(e.kind, EntityKind::TableRow { .. });
        let prog = progress.filter(|_| inc.as_ref().is_some_and(is_row));
        let meta = rec
            .metadata
            .as_ref()
            .map(|j| metadata_from_json(&wire_json_to_server_json(j)))
            .transpose()?;
        let eid = EntityId::new(rec.entity_id);
        let mut prev = match rec.operation {
            Op::Refresh => st
                .get_collection(c)
                .map(|m| m.query_all(|_| true))
                .unwrap_or_default(),
            _ if prog.is_some() || undo.is_some() => st
                .try_get(c, eid, usize::MAX)
                .map_err(err_int)?
                .into_iter()
                .collect(),
            _ => st.get(c, eid).into_iter().collect(),
        };
        if tx_xid.is_none()
            && ((prev.is_empty() && !undo.as_ref().is_some_and(|u| u.track_insertions))
                || !matches!(rec.operation, Op::Insert | Op::Update))
        {
            undo = None;
        }
        let snap = rt.map(RedDBRuntime::snapshot_manager);
        let is_open =
            |x| x != 0 && tx_xid != Some(x) && snap.as_ref().is_some_and(|s| s.is_active(x));
        let is_aborted = |x| snap.as_ref().is_some_and(|s| s.is_aborted(x));
        let can_close = |x| x == 0 || is_aborted(x) || is_open(x);
        let live_xid = |x| snap.is_some() && !is_aborted(x);
        let note_contested = |v: &UnifiedEntity| {
            if let Some(s) = snap.as_ref().filter(|_| is_open(v.xmax)) {
                s.record_contested_predecessor(v.id, None, v.xmax);
            }
        };
        if let Some(e) = inc
            .as_ref()
            .filter(|e| is_row(e) && (rec.operation == Op::Update || e.logical_id() != e.id))
        {
            let mut sup = st
                .try_superseded_open_versions(c, |x| is_aborted(x) || is_open(x))
                .map_err(err_int)?;
            if !sup.is_empty() {
                tracing::warn!(
                    target: "reddb::replication::apply", collection = %c, versions = sup.len(),
                    "closed older versions of rows that were visible more than once"
                );
            }
            let found = sup.len();
            sup.retain(|v| v.logical_id() != e.logical_id());
            let one_ver = sup.len() == found;
            prev.append(&mut sup);
            let head = st
                .try_live_table_row_head(c, e.logical_id())
                .map_err(err_int)?
                .filter(|h| {
                    one_ver
                        && (h.id != e.id || h.id == e.logical_id())
                        && !is_aborted(h.xmin)
                        && !is_open(h.xmin)
                });
            if let Some(h) = head {
                if h.id != e.id {
                    prev.push(h);
                }
            } else {
                st.try_for_each_table_row_version(c, e.logical_id(), |v| {
                    if v.id != e.id && can_close(v.xmax) {
                        prev.push(v.clone());
                    }
                    true
                })
                .map_err(err_int)?;
            }
        }
        let prog = prog
            .filter(|_| rec.entity_id != 0 && prev.is_empty() && st.get_collection(c).is_some());
        let discard_ins = || -> RedDBResult<()> {
            let del = StoreWalAction::DeleteEntityRecord {
                collection: c.clone(),
                entity_id: rec.entity_id,
            };
            st.apply_replayed_action(&del, true).map_err(err_int)?;
            let mgr = st
                .get_collection(c)
                .expect("prepared insert has an existing collection");
            mgr.force_seal().map(|_| ()).map_err(err_int)
        };
        let mut cap = (!UnifiedStore::deferred_store_wal_capture_active())
            .then(|| StoreWalCaptureGuard::begin(None));
        let _preserve_owner_hlc = UnifiedStore::suppress_write_hlc_stamping();
        let mut rxid = 0;
        match rec.operation {
            Op::Delete => {
                let del = if let (Some(s), Some(e)) =
                    (snap.as_ref(), prev.first().filter(|e| is_row(e)))
                {
                    let mut tomb = e.clone();
                    if can_close(tomb.xmax) {
                        note_contested(&tomb);
                        tomb.set_xmax(tx_xid.unwrap_or_else(|| s.allocate_replayed_xid()));
                        if tomb.commit_hlc().is_some() {
                            let del_hlc = mirror_event_hlc(&st, rec.timestamp, tomb.commit_hlc());
                            tomb.set_delete_hlc(del_hlc);
                        }
                        persist_updated(&st, c, &[tomb])?;
                    }
                    Ok(true)
                } else {
                    st.delete(c, eid)
                };
                match del {
                    Ok(true) => {}
                    Ok(false) => {
                        metrics.record(ApplyErrorKind::Miss);
                        if rec.entity_kind != "queue_message" {
                            log_delete_miss(rec.lsn, c, rec.entity_id, ENTITY_MISS);
                        }
                    }
                    Err(crate::storage::StoreError::CollectionNotFound(name)) => {
                        metrics.record(ApplyErrorKind::Miss);
                        log_delete_miss(rec.lsn, &name, rec.entity_id, COLL_MISS);
                    }
                    Err(err) => return Err(err_int(err)),
                }
            }
            Op::Refresh => {
                let recs = rec.refresh_records.clone().ok_or_else(|| {
                    err_int("replication refresh record missing refresh_records payload")
                })?;
                for b in &recs {
                    let (e, _) = UnifiedStore::deserialize_entity_record(b, fv).map_err(err_int)?;
                    rxid = rxid.max(e.max_transaction_id());
                }
                let view = materialized_view::of_refresh(rec)?;
                let owner = match &view {
                    Some(v) => v.owner.as_ref().map(|o| o.tenant()),
                    None => rec
                        .metadata
                        .as_ref()
                        .and_then(|m| m.get("owner_tenant"))
                        .map(|t| t.as_str()),
                };
                if let Some(Some(t)) = owner {
                    materialized_view::record_owner_tenant(&st, c, t)?;
                }
                st.refresh_collection_from_records(c, recs)
                    .map_err(err_int)?;
                if let Some(v) = &view {
                    materialized_view::follow_descriptor(&st, v)?;
                } else if let Some(t) = owner {
                    materialized_view::forget_other_owners(&st, c, t)?;
                }
            }
            Op::Insert | Op::Update => {
                let mut e = if has_idx { inc.clone() } else { inc.take() }
                    .ok_or_else(|| err_int("replication record missing entity payload"))?;
                let commit_hlc = match e.commit_hlc() {
                    Some(ts) => {
                        st.observe_write_hlc(ts);
                        Some(ts)
                    }
                    None => None,
                };
                if let Some(xid) = tx_xid {
                    let ex = prev.iter().find(|o| o.id == e.id && live_xid(o.xmin));
                    e.set_xmin(ex.map_or(xid, |o| o.xmin));
                    if e.xmax != 0 {
                        let keep = ex.filter(|o| o.xmax != 0 && live_xid(o.xmax));
                        e.set_xmax(keep.map_or(xid, |o| o.xmax));
                    } else if let Some(o) = ex {
                        e.set_xmax(o.xmax);
                    }
                } else if is_row(&e) && e.xmax == 0 {
                    if let Some(s) = &snap {
                        let old = prev.iter().find(|o| o.id == e.id);
                        e.set_xmin(
                            old.map_or_else(|| e.xmin.max(s.allocate_replayed_xid()), |o| o.xmin),
                        );
                    }
                }
                let replaced = prev.iter().find(|o| o.id == e.id);
                if is_row(&e) && (rec.operation == Op::Update || e.logical_id() != e.id) {
                    let sup_xid = if e.xmin != 0 { e.xmin } else { 1 };
                    let mut stale: Vec<_> = prev
                        .iter()
                        .filter(|v| v.id != e.id && can_close(v.xmax))
                        .cloned()
                        .collect();
                    if !stale.is_empty() {
                        if st.get_collection(c).is_none() {
                            return Err(RedDBError::NotFound(c.clone()));
                        }
                        for v in &mut stale {
                            if let Some(u) = undo.as_deref_mut().filter(|u| {
                                replaced.is_some() || (u.track_insertions && tx_xid.is_none())
                            }) {
                                u.remember(&st, c, v)?;
                            }
                            note_contested(v);
                            v.set_xmax(sup_xid);
                            if let Some(commit_hlc) = commit_hlc {
                                let sup_hlc = match v.commit_hlc() {
                                    Some(vc) if commit_hlc <= vc => {
                                        vc.next_logical().unwrap_or_else(|| {
                                            reddb_engine::hlc::HlcTimestamp::new(
                                                vc.physical_ms.saturating_add(1),
                                                0,
                                            )
                                        })
                                    }
                                    _ => commit_hlc,
                                };
                                v.set_delete_hlc(sup_hlc);
                            } else if v.commit_hlc().is_some() {
                                let sup_hlc = mirror_event_hlc(&st, rec.timestamp, v.commit_hlc());
                                v.set_delete_hlc(sup_hlc);
                            }
                        }
                        persist_updated(&st, c, &stale)?;
                    }
                }
                crate::runtime::chunk_list::list_chunks_of_new_rows(db, c, [&e]);
                if let Some(r) = replaced {
                    if let Some(u) = undo.as_deref_mut() {
                        u.remember(&st, c, r)?;
                    }
                    persist_updated(&st, c, std::slice::from_ref(&e))?;
                } else {
                    st.insert_auto(c, e.clone()).map_err(err_int)?;
                }
                if let Some(meta) = meta {
                    if let Err(err) = st.set_metadata(c, e.id, meta) {
                        if prog.is_some() {
                            drop(cap.take());
                            discard_ins()?;
                        }
                        return Err(err_int(err));
                    }
                }
                st.context_index().index_entity(c, &e);
                db.refresh_turbo_vector(c, &e);
                if let Some(spec) = db.hypertables().get(c) {
                    if let RowTime::At(t) = spec.time_of(&e, None) {
                        let _ = db.hypertables().route(c, t);
                    }
                }
                rxid = e.max_transaction_id();
            }
            _ => unreachable!("transaction members are validated"),
        }
        let observe_xid = || {
            if tx_xid.is_none() {
                if let Some(m) = st.snapshot_manager.get() {
                    m.observe_committed_xid(rxid);
                }
            }
        };
        if prog.is_none() {
            if let Some(c) = cap.take() {
                st.append_deferred_store_wal_actions(c.finish())
                    .map_err(err_int)?;
            }
            observe_xid();
        }
        if let Some(rt) = rt {
            let publish = if has_idx {
                let cur = match rec.operation {
                    Op::Refresh => st
                        .get_collection(c)
                        .map(|m| m.query_all(|e| e.xmax == 0))
                        .unwrap_or_default(),
                    Op::Insert | Op::Update => inc.into_iter().filter(|e| e.xmax == 0).collect(),
                    Op::Delete => Vec::new(),
                    _ => unreachable!("transaction members are validated"),
                };
                replace_indexed_entities(rt, c, &prev, &cur).map(|()| {
                    if let Some(u) = undo {
                        prev.retain(|o| !is_aborted(o.xmin) && (o.xmax == 0 || is_aborted(o.xmax)));
                        u.indexes.push((c.clone(), prev, cur));
                    }
                })
            } else {
                Ok(())
            };
            if solo {
                rt.invalidate_result_cache_for_table(c);
            }
            if let Err(err) = publish {
                drop_collection_indexes(rt, c);
                if prog.is_some() {
                    drop(cap.take());
                    discard_ins()?;
                }
                return Err(RedDBError::Internal(err));
            }
        }
        if let Some(pub_fn) = prog {
            let actions = cap
                .expect("replica insert takes its own WAL capture")
                .finish();
            if let Err(err) = pub_fn(actions) {
                if let Some(rt) = rt {
                    drop_collection_indexes(rt, c);
                }
                discard_ins()?;
                return Err(err);
            }
            observe_xid();
        }
        metrics.record_applied(payload_bytes);
        Ok(())
    }
    fn decode_transaction_members(
        st: &UnifiedStore,
        rec: &ChangeRecord,
        fence: Option<&RangeAuthority>,
    ) -> RedDBResult<DecodedTransaction> {
        use ChangeOperation as Op;
        let enc = rec
            .refresh_records
            .as_ref()
            .ok_or_else(|| err_int("replication transaction has no members"))?;
        let total: usize = enc.iter().map(Vec::len).sum();
        if enc.is_empty() || enc.len() > 65_536 || total > max_transaction_bytes() {
            return Err(err_op("invalid replication transaction size"));
        }
        let mut ms = enc
            .iter()
            .map(|b| ChangeRecord::decode(b))
            .collect::<Result<Vec<_>, _>>()
            .map_err(RedDBError::Internal)?;
        if ms.len() == 1 && ms[0].operation.is_catalog_create() {
            return Ok(DecodedTransaction::Catalog(Box::new(
                ms.pop().expect("single member"),
            )));
        }
        let fv = st.format_version();
        for m in &ms {
            if m.collection == OP_DEDUP_SYSTEM_COLLECTION {
                #[cfg(all(feature = "server", not(target_family = "wasm")))]
                {
                    let _ = decode_and_verify_op_dedup_record(m, fence)?;
                    continue;
                }
                #[cfg(any(not(feature = "server"), target_family = "wasm"))]
                {
                    let _ = fence;
                    return Err(err_op(
                        "op-dedup replication records require RedDB built with the `server` feature",
                    ));
                }
            }
            if !matches!(m.operation, Op::Insert | Op::Update | Op::Delete) {
                return Err(err_op("unsupported replication transaction member"));
            }
            if let Some(b) = &m.entity_bytes {
                let e = UnifiedStore::deserialize_entity(b, fv).map_err(err_int)?;
                if e.id.raw() != m.entity_id {
                    return Err(err_int("replication member identity mismatch"));
                }
            } else if m.operation != Op::Delete {
                return Err(err_int("replication member missing entity"));
            }
            if let Some(meta) = &m.metadata {
                metadata_from_json(&wire_json_to_server_json(meta))?;
            }
        }
        Ok(DecodedTransaction::Dml(ms))
    }
    fn apply_transaction(
        db: &RedDB,
        rec: &ChangeRecord,
        _mode: ApplyMode,
        metrics: &ReplicaApplyMetrics,
    ) -> RedDBResult<()> {
        let st = db.store();
        let ms = match Self::decode_transaction_members(&st, rec, None)? {
            DecodedTransaction::Catalog(m) => {
                apply_catalog_create(db, &m)?;
                metrics.record_applied(m.entity_bytes.as_ref().map_or(0, |b| b.len() as u64));
                return Ok(());
            }
            DecodedTransaction::Dml(ms) => ms,
        };
        let rt = db.runtime.get().and_then(WeakRuntime::upgrade);
        let idx = rt.as_ref().map(RedDBRuntime::index_store_ref);
        let _pub = idx.map(|i| i.begin_unscoped_indexed_mutation());
        let colls = unique_colls(ms.iter().map(|m| m.collection.as_str()));
        let mut topo = Vec::new();
        if let Some(i) = idx {
            topo.extend(colls.iter().map(|c| i.collection_topology_lock(c)));
        }
        let _topo: Vec<_> = topo.iter().map(|l| l.read()).collect();
        let _sp = st.vault_publication_lock.lock();
        let xid = st.snapshot_manager.get().map(|m| m.begin());
        let mut undo = ReplayUndo::default();
        let cap = StoreWalCaptureGuard::begin(None);
        let res = (|| -> RedDBResult<()> {
            for m in &ms {
                Self::apply_member_inner(db, m, metrics, xid, None, None, Some(&mut undo))?;
                #[cfg(test)]
                if std::ptr::eq(m, &ms[0]) {
                    if let Some(b) = metrics
                        .transaction_member_barrier
                        .lock()
                        .expect("test barrier mutex")
                        .clone()
                    {
                        b.wait();
                        b.wait();
                    }
                }
            }
            let actions = cap.finish();
            undo.publish(|| st.append_deferred_store_wal_actions(actions))
                .map_err(err_int)
        })();
        let xids: Vec<_> = xid.into_iter().collect();
        match res {
            Ok(()) => {
                apply_xids(&st, &xids, SnapshotManager::commit);
                Ok(())
            }
            Err(error) => {
                apply_xids(&st, &xids, SnapshotManager::rollback);
                let restored = undo.restore(db, rt.as_ref());
                invalidate_tables(rt.as_ref(), &colls);
                restored?;
                Err(error)
            }
        }
    }
}

enum DecodedTransaction {
    Catalog(Box<ChangeRecord>),
    Dml(Vec<ChangeRecord>),
}

pub(crate) fn range_position_hash(record: &ChangeRecord) -> [u8; 32] {
    let bytes =
        reddb_wire::replication::encode_change_record_fragments(std::slice::from_ref(record));
    *blake3::hash(&bytes).as_bytes()
}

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
    use crate::application::entity::metadata_to_json;
    #[cfg(all(feature = "server", not(target_family = "wasm")))]
    use crate::ec::{config::EcFieldConfig, consolidation};
    use crate::replication::cdc::{change_record_from_entity, ChangeOperation as Op};
    use crate::replication::ReplicationConfig;
    use crate::storage::unified::store::ROW_VERSION_WALKS;
    use crate::storage::{EntityData, RowData};
    use crate::RedDBOptions;
    use std::path::{Path, PathBuf};
    use ApplyMode as Mode;
    use ApplyOutcome as Out;
    use LogicalApplyError as Lae;
    fn eid(id: u64) -> EntityId {
        EntityId::new(id)
    }
    fn ap(lsn: u64) -> LogicalChangeApplier {
        LogicalChangeApplier::new(lsn)
    }
    fn mem_rt() -> RedDBRuntime {
        RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap()
    }
    fn open_db() -> (RedDB, tempfile::TempDir, PathBuf) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("logical.rdb");
        (RedDB::open(&path).unwrap(), dir, path)
    }
    fn get_row(st: &UnifiedStore, c: &str, id: u64) -> Option<UnifiedEntity> {
        st.try_get(c, eid(id), usize::MAX).unwrap()
    }
    fn get_meta(st: &UnifiedStore, c: &str, id: u64) -> Option<Metadata> {
        st.try_get_metadata(c, eid(id), usize::MAX).unwrap()
    }
    fn row_applied(row: &UnifiedEntity) -> Option<&Value> {
        row.data.as_row().unwrap().get_field("applied")
    }
    fn walks() -> usize {
        ROW_VERSION_WALKS.with(|w| w.get())
    }
    fn reset_walks() {
        ROW_VERSION_WALKS.with(|w| w.set(0));
    }
    fn rows_n(rt: &RedDBRuntime, sql: &str) -> usize {
        rt.rows(sql).len()
    }
    struct TestApplier {
        db: RedDB,
        _dir: tempfile::TempDir,
        ap: LogicalChangeApplier,
    }
    impl TestApplier {
        fn new() -> Self {
            let (db, _dir, _) = open_db();
            Self {
                db,
                _dir,
                ap: ap(0),
            }
        }
        fn with_metrics() -> (Self, Arc<ReplicaApplyMetrics>) {
            let (db, _dir, _) = open_db();
            let m = Arc::new(ReplicaApplyMetrics::default());
            (
                Self {
                    db,
                    _dir,
                    ap: LogicalChangeApplier::with_metrics(0, Arc::clone(&m)),
                },
                m,
            )
        }
        fn ok(&self, r: &ChangeRecord) -> Out {
            self.ap.apply(&self.db, r, Mode::Replica).unwrap()
        }
        fn err(&self, r: &ChangeRecord) -> Lae {
            self.ap.apply(&self.db, r, Mode::Replica).unwrap_err()
        }
        fn fok(&self, r: &ChangeRecord, a: &RangeAuthority) -> Out {
            self.ap
                .apply_fenced(&self.db, r, Mode::Replica, Some(a))
                .unwrap()
        }
        fn ferr(&self, r: &ChangeRecord, m: Mode, a: &RangeAuthority) -> Lae {
            self.ap.apply_fenced(&self.db, r, m, Some(a)).unwrap_err()
        }
        fn batch(&self, rs: &[ChangeRecord], a: &RangeAuthority) -> Result<usize, Lae> {
            self.ap
                .apply_fenced_batch(&self.db, rs, Mode::Replica, Some(a))
        }
        fn lsn(&self) -> u64 {
            self.ap.last_applied_lsn()
        }
        fn term(&self) -> u64 {
            self.ap.last_applied_term()
        }
        fn frontier(&self) -> u64 {
            self.ap.received_frontier_lsn()
        }
        fn fenced_n(&self) -> u64 {
            self.ap.metrics().fenced_total.load(Ordering::Relaxed)
        }
    }
    fn dev_opts(path: PathBuf) -> RedDBOptions {
        RedDBOptions::persistent(path)
            .with_storage_profile(
                crate::storage::StorageDeployPreset::PrimaryReplicaDev.selection(),
            )
            .unwrap()
            .with_background_work(false)
            .with_replica_loop_enabled(false)
            .with_auto_checkpoint(0)
    }
    fn row_entity(
        table: &str,
        id: u64,
        lid: u64,
        ts: u64,
        seq: u64,
        cols: &[(&str, Value)],
    ) -> UnifiedEntity {
        let (ns, vs): (Vec<_>, Vec<_>) = cols
            .iter()
            .map(|(k, v)| ((*k).to_owned(), v.clone()))
            .unzip();
        let mut e = UnifiedEntity::new(
            eid(id),
            EntityKind::TableRow {
                table: Arc::from(table),
                row_id: lid,
            },
            EntityData::Row(RowData::with_names(vs, ns)),
        );
        if lid != id {
            e.set_logical_id(eid(lid));
        }
        (e.created_at, e.updated_at, e.sequence_id) = (ts, ts, seq);
        e
    }
    fn row_rec(
        lsn: u64,
        op: Op,
        coll: &str,
        kind: &str,
        e: &UnifiedEntity,
        fv: u32,
    ) -> ChangeRecord {
        change_record_from_entity(lsn, 100 + lsn, op, coll, kind, e, fv, None)
    }
    fn record(lsn: u64, payload: &[u8]) -> ChangeRecord {
        let cols = [
            ("id", Value::UnsignedInteger(lsn)),
            ("payload", Value::Blob(payload.to_vec())),
        ];
        let e = row_entity("users", lsn, lsn, 100 + lsn, lsn, &cols);
        row_rec(
            lsn,
            Op::Insert,
            "users",
            "row",
            &e,
            crate::api::REDDB_FORMAT_VERSION,
        )
    }
    fn del_rec(lsn: u64, coll: &str, entity_id: u64) -> ChangeRecord {
        ChangeRecord {
            term: crate::replication::DEFAULT_REPLICATION_TERM,
            lsn,
            timestamp: 100 + lsn,
            operation: Op::Delete,
            collection: coll.to_string(),
            entity_id,
            entity_kind: "row".into(),
            ..Default::default()
        }
    }
    fn kv_ins(lsn: u64, id: u64, k: &str, v: &str, fv: u32) -> ChangeRecord {
        let cols = [("key", Value::text(k)), ("value", Value::text(v))];
        let e = row_entity("cache", id, id, 100 + lsn, lsn, &cols);
        row_rec(lsn, Op::Insert, "cache", "kv", &e, fv)
    }
    fn kv_rep(lsn: u64, old: u64, new: u64, k: &str, v: &str, fv: u32) -> ChangeRecord {
        let members = vec![
            del_rec(lsn, "cache", old).encode_compact(),
            kv_ins(lsn, new, k, v, fv).encode_compact(),
        ];
        let mut env = ChangeRecord::for_refresh(lsn, 100 + lsn, "", members);
        (env.operation, env.entity_kind) = (Op::Transaction, "transaction".into());
        env
    }
    fn fence(range_id: u64, min_term: u64, min_ownership_epoch: u64) -> RangeAuthority {
        RangeAuthority {
            range_id,
            min_term,
            min_ownership_epoch,
        }
    }
    fn stamped(lsn: u64, term: u64, rid: u64, epoch: u64, payload: &[u8]) -> ChangeRecord {
        record(lsn, payload)
            .with_range_authority(rid, epoch)
            .with_term(term)
    }
    fn apply_ok(a: &LogicalChangeApplier, db: &RedDB, r: &ChangeRecord) -> Out {
        a.apply(db, r, Mode::Replica).unwrap()
    }
    fn fail_wal(db: &RedDB) {
        db.store()
            .test_fail_deferred_wal_append
            .store(true, Ordering::Release);
    }
    fn wal_fail_flag(rt: &RedDBRuntime) -> bool {
        rt.db()
            .store()
            .test_fail_deferred_wal_append
            .load(Ordering::Acquire)
    }
    fn publish_lsn<'a>(
        st: &'a UnifiedStore,
        lsn: u64,
    ) -> impl FnMut(DeferredStoreWalActions) -> RedDBResult<()> + 'a {
        move |actions| {
            let ctrl = crate::json!({"last_applied_lsn": lsn});
            st.publish_replica_control_with_wal(&[], &ctrl, actions)
                .map_err(RedDBError::from)
        }
    }
    fn batch_with_lsn(
        a: &LogicalChangeApplier,
        rt: &RedDBRuntime,
        rs: &[ChangeRecord],
    ) -> Result<usize, Lae> {
        let db = rt.db();
        let st = db.store();
        let mut p = publish_lsn(&st, rs.last().unwrap().lsn);
        a.apply_replica_batch_with_progress(&db, rs, None, Some(&mut p))
    }
    #[cfg(all(feature = "server", not(target_family = "wasm")))]
    fn seed_wallet(rt: &RedDBRuntime) -> EntityId {
        rt.db()
            .row("wallets", vec![("balance", Value::Float(10.0))])
            .save()
            .unwrap()
    }
    #[cfg(all(feature = "server", not(target_family = "wasm")))]
    fn ec_pair(rt: &RedDBRuntime, id: EntityId) -> (f64, u64) {
        let s = rt.ec_status("wallets", "balance", id.raw());
        (s.consolidated, s.pending_transactions)
    }
    #[cfg(all(feature = "server", not(target_family = "wasm")))]
    fn consolidate_updates(
        st: &UnifiedStore,
        cfg: &EcFieldConfig,
        id: u64,
        lsn: u64,
        meta: Option<crate::json::Value>,
    ) -> (u64, Vec<ChangeRecord>) {
        let mut ms = Vec::new();
        let fv = st.format_version();
        let res = consolidation::consolidate_with(st, cfg, Some(id), |rows| {
            for (c, row, _) in rows.replacements {
                ms.push(change_record_from_entity(
                    lsn,
                    100 + lsn,
                    Op::Update,
                    c,
                    "row",
                    &row,
                    fv,
                    meta.clone(),
                ));
            }
            Ok(())
        })
        .unwrap();
        (res.errors, ms)
    }
    fn ts_point(
        id: u64,
        metric: &str,
        series_id: Option<u64>,
        timestamp_ns: u64,
        value: f64,
        fields: std::collections::HashMap<String, Value>,
    ) -> UnifiedEntity {
        let kind = crate::storage::TimeSeriesPointKind {
            series: "samples".into(),
            metric: metric.into(),
        };
        let data = crate::storage::TimeSeriesData {
            metric: metric.into(),
            series_id,
            timestamp_ns,
            value,
            fields,
            ..Default::default()
        };
        UnifiedEntity::new(
            eid(id),
            EntityKind::TimeSeriesPoint(Box::new(kind)),
            EntityData::TimeSeries(Box::new(data)),
        )
    }
    fn apply_del_miss(db: &RedDB, coll: &str, id: u64) -> u64 {
        let m = ReplicaApplyMetrics::default();
        LogicalChangeApplier::apply_record_with_metrics(
            db,
            &del_rec(1, coll, id),
            Mode::Replica,
            &m,
        )
        .unwrap();
        m.apply_miss_total.load(Ordering::Relaxed)
    }
    #[test]
    fn b196_a_refresh_tells_the_replica_whose_rows_it_holds() {
        use crate::runtime::continuous_materialized_view::view_ownership;
        let (db, a) = (RedDB::new(), ap(0));
        let apply = |lsn, meta| {
            let mut r = ChangeRecord::for_refresh(lsn, 1, "b196_mv", Vec::new());
            r.metadata = meta;
            apply_ok(&a, &db, &ChangeRecord::decode(&r.encode()).unwrap());
        };
        let st = db.store();
        let owners = || {
            view_ownership(&st, Some(&["b196_mv"]))
                .unwrap()
                .into_iter()
                .map(|v| v.tenant)
                .collect::<Vec<_>>()
        };
        let acme = vec![Some("acme".to_string())];
        let owned = |t: Option<&str>| Some(serde_json::json!({ "owner_tenant": t }));
        apply(1, None);
        assert!(owners().is_empty());
        apply(2, owned(Some("acme")));
        assert_eq!(owners(), acme);
        apply(3, None);
        assert_eq!(owners(), acme);
        apply(4, owned(Some("acme")));
        assert_eq!(owners(), acme);
        apply(5, owned(Some("victim")));
        assert_eq!(owners(), [Some("victim".to_string())]);
        apply(6, owned(None));
        assert!(owners().is_empty());
    }
    #[test]
    fn a_table_with_a_primary_key_can_arrive_twice() {
        let (pri, rep) = (mem_rt(), RedDB::new());
        for turn in 0..20 {
            let name = format!("made{turn}");
            pri.exec(&format!(
                "CREATE TABLE {name} (id INTEGER PRIMARY KEY, note TEXT)"
            ));
            let contract = pri.db().collection_contract(&name).unwrap();
            let rec = |c: CollectionContract| ChangeRecord {
                operation: Op::CreateTable,
                collection: name.clone(),
                entity_id: 0,
                entity_bytes: Some(crate::physical::serialize_collection_contracts(&[c])),
                metadata: None,
                ..record(1, b"")
            };
            for _ in 0..2 {
                apply_catalog_create(&rep, &rec(contract.clone())).unwrap();
            }
            let mut other = contract;
            other.append_only = !other.append_only;
            let err = apply_catalog_create(&rep, &rec(other))
                .unwrap_err()
                .to_string();
            assert!(err.contains("conflicts with"));
        }
    }
    #[test]
    fn transaction_members_become_visible_together() {
        let rep = mem_rt();
        rep.exec("CREATE TABLE users (id INT, payload BLOB)");
        assert_eq!(rows_n(&rep, "SELECT id FROM users"), 0);
        let a = Arc::new(ap(0));
        let bar = Arc::new(std::sync::Barrier::new(2));
        *a.metrics().transaction_member_barrier.lock().unwrap() = Some(bar.clone());
        let tx = ChangeRecord::for_transaction(1, 1, vec![record(1, b"a"), record(2, b"b")]);
        let w = rep.clone();
        let h = std::thread::spawn(move || a.apply(w.db().as_ref(), &tx, Mode::Replica));
        bar.wait();
        let during = rep.execute_query("SELECT id FROM users");
        bar.wait();
        h.join().unwrap().unwrap();
        assert!(during.unwrap().result.records.is_empty());
        assert_eq!(rows_n(&rep, "SELECT id FROM users"), 2);
    }
    #[test]
    fn a_large_row_can_be_replaced_in_one_transaction() {
        let (rep, a) = (mem_rt(), ap(0));
        let large = vec![7; 17 * 1024 * 1024];
        let replace = |lsn: u64| {
            let del = ChangeRecord {
                operation: Op::Delete,
                entity_id: lsn - 1,
                entity_bytes: None,
                ..record(lsn, b"")
            };
            ChangeRecord::for_transaction(lsn, 1, vec![del, record(lsn, &large)])
        };
        let db = rep.db();
        apply_ok(&a, db.as_ref(), &record(1, b"small"));
        apply_ok(&a, db.as_ref(), &replace(2));
        a.apply_replica_batch(db.as_ref(), &[replace(3), record(4, b"small")], None)
            .unwrap();
        let mgr = db.store().get_collection("users").unwrap();
        let mut ids: Vec<_> = mgr
            .query_all(|r| r.xmax == 0)
            .iter()
            .map(|r| r.id.raw())
            .collect();
        ids.sort_unstable();
        assert_eq!(ids, [3, 4]);
    }
    #[test]
    fn transaction_retry_supersedes_versions_from_aborted_apply() {
        let (rep, a) = (mem_rt(), ap(0));
        rep.exec("CREATE TABLE users (id INT, payload BLOB)");
        let db = rep.db();
        apply_ok(&a, db.as_ref(), &record(1, b"old"));
        let mut upd = record(2, b"new");
        let b = upd.entity_bytes.as_ref().unwrap();
        let mut e = UnifiedStore::deserialize_entity(b, crate::api::REDDB_FORMAT_VERSION).unwrap();
        e.set_logical_id(eid(1));
        upd.entity_bytes = Some(UnifiedStore::serialize_entity(
            &e,
            db.store().format_version(),
        ));
        upd.operation = Op::Update;
        let tx = ChangeRecord::for_transaction(2, 1, vec![upd]);
        fail_wal(db.as_ref());
        assert!(a.apply(db.as_ref(), &tx, Mode::Replica).is_err());
        assert_eq!(rows_n(&rep, "SELECT * FROM users"), 1);
        apply_ok(&a, db.as_ref(), &tx);
        let vs = db
            .store()
            .get_collection("users")
            .unwrap()
            .query_all(|_| true);
        let dbg: Vec<_> = vs
            .iter()
            .map(|r| (r.id, r.logical_id(), r.xmin, r.xmax))
            .collect();
        assert_eq!(rows_n(&rep, "SELECT * FROM users"), 1, "versions: {dbg:?}");
        assert_eq!(a.last_applied_lsn(), 2);
    }
    #[test]
    fn updates_do_not_read_the_whole_table_for_each_row() {
        const ROWS: u64 = 40;
        let (db, _dir, path) = open_db();
        let live = |db: &RedDB| {
            let mut rows = Vec::new();
            let mgr = db.store().get_collection("users").unwrap();
            mgr.try_for_each_entity(usize::MAX, |r| {
                if r.xmax == 0 {
                    rows.push((r.logical_id().raw(), r.id.raw()));
                }
                true
            })
            .unwrap();
            rows.sort_unstable();
            rows
        };
        let exp = |base: u64| -> Vec<_> { (1..=ROWS).map(|r| (r, base + r)).collect() };
        let run = |db: &RedDB, a: &LogicalChangeApplier, lsn: &mut u64, base: u64, each: bool| {
            let fv = db.store().format_version();
            for row in 1..=ROWS {
                *lsn += 1;
                let id = base + row;
                let mut e = row_entity(
                    "users",
                    id,
                    row,
                    100 + row,
                    *lsn,
                    &[("id", Value::UnsignedInteger(row))],
                );
                e.set_xmin(*lsn);
                let op = if id == row { Op::Insert } else { Op::Update };
                apply_ok(a, db, &row_rec(*lsn, op, "users", "row", &e, fv));
                if each {
                    assert_eq!(live(db).len(), ROWS as usize);
                }
            }
        };
        let (a, mut lsn) = (ap(0), 0);
        run(&db, &a, &mut lsn, 0, false);
        reset_walks();
        for round in 1..=3 {
            run(&db, &a, &mut lsn, round * 1000, false);
        }
        assert_eq!(walks(), 1);
        assert_eq!(live(&db), exp(3000));
        reset_walks();
        db.flush().unwrap();
        drop(db);
        let db = RedDB::open(&path).unwrap();
        run(&db, &ap(lsn), &mut lsn, 4000, false);
        assert_eq!(walks(), 1);
        assert_eq!(live(&db), exp(4000));
        db.flush().unwrap();
        drop(db);
        let db = RedDB::open(&path).unwrap();
        assert_eq!(live(&db), exp(4000));
        reset_walks();
        run(&db, &ap(lsn), &mut lsn, 5000, true);
        assert_eq!(walks(), 1);
        assert_eq!(live(&db), exp(5000));
        let mut replay = lsn - ROWS;
        run(&db, &ap(replay), &mut replay, 5000, false);
        assert_eq!(live(&db), exp(5000));
    }
    #[test]
    fn failed_same_id_replay_restores_the_secondary_index() {
        let rx = RedDBRuntime::mem();
        rx.exec("CREATE TABLE users (balance INT)");
        rx.exec("CREATE INDEX by_balance ON users (balance) USING BTREE");
        let db = rx.db();
        let chg = |lsn, op, val| {
            let r = row_entity("users", 1, 1, 101, 1, &[("balance", Value::Integer(val))]);
            row_rec(lsn, op, "users", "row", &r, db.store().format_version())
        };
        let check = |exp: [usize; 2]| {
            let idxs = rx.index_store_ref().list_indices("users");
            assert!(idxs.iter().any(|i| i.name == "by_balance"));
            let q = |v| {
                rows_n(
                    &rx,
                    &format!("SELECT balance FROM users WHERE balance = {v}"),
                )
            };
            assert_eq!([q(10), q(17)], exp);
        };
        apply_ok(&ap(0), &db, &chg(1, Op::Insert, 10));
        check([1, 0]);
        let tx = ChangeRecord::for_transaction(2, 102, vec![chg(2, Op::Update, 17)]);
        fail_wal(&db);
        ap(1).apply(&db, &tx, Mode::Replica).expect_err("refuse");
        check([1, 0]);
        apply_ok(&ap(1), &db, &tx);
        check([0, 1]);
    }
    fn assert_refused_wal(rx: &RedDBRuntime, a: &LogicalChangeApplier, prior: u64) {
        assert!(!wal_fail_flag(rx));
        assert_eq!(a.last_applied_lsn(), 1);
        assert_eq!(rx.current_durable_logical_lsn(), prior);
    }
    fn reopen_rx(opts: &RedDBOptions, rx: RedDBRuntime, cp: bool) -> RedDBRuntime {
        if cp {
            rx.checkpoint().unwrap();
        }
        drop(rx);
        RedDBRuntime::with_options(opts.clone()).unwrap()
    }
    #[cfg(all(feature = "server", not(target_family = "wasm")))]
    #[test]
    fn failed_same_id_counter_replay_restores_rows_and_progress_after_restart() {
        for (batch, prog) in [(false, false), (true, false), (true, true)] {
            let dir = tempfile::tempdir().unwrap();
            let opts = dev_opts(dir.path().join("receiver.rdb"));
            let cfg = EcFieldConfig::new("wallets", "balance");
            let log = cfg.tx_collection_name();
            let seed = RedDBRuntime::with_options(opts.clone()).unwrap();
            let id = seed_wallet(&seed);
            let tx = seed
                .ec_add("wallets", "balance", id.raw(), 7.0, None)
                .unwrap();
            let st = seed.db().store();
            let before_m = metadata_from_json(&crate::json!({"source":"before"})).unwrap();
            st.set_metadata("wallets", id, before_m).unwrap();
            let after_j = crate::json!({"source":"after"});
            let (errs, ms) = consolidate_updates(&st, &cfg, id.raw(), 2, Some(after_j.clone()));
            assert_eq!((errs, ms.len()), (0, 2));
            let wave = [
                ChangeRecord::for_transaction(2, 102, ms.clone()),
                ChangeRecord::for_transaction(3, 103, ms),
            ];
            seed.checkpoint().unwrap();
            drop((st, seed));
            let ropts = opts.with_replication(ReplicationConfig::replica("127.0.0.1:1"));
            let check = |rt: &RedDBRuntime, ok: bool| {
                assert_eq!(ec_pair(rt, id), if ok { (17.0, 0) } else { (10.0, 1) });
                let st = rt.db().store();
                let (m, meta) = st
                    .try_get_with_metadata(&log, eid(tx), usize::MAX)
                    .unwrap()
                    .unwrap();
                assert_eq!(row_applied(&m), Some(&Value::Boolean(ok)));
                let exp_m = if ok {
                    after_j.clone()
                } else {
                    crate::json!({})
                };
                assert_eq!(metadata_to_json(&meta.unwrap_or_default()), exp_m);
                let wm = get_meta(&st, "wallets", id.raw()).unwrap();
                let src = if ok { "after" } else { "before" };
                assert_eq!(metadata_to_json(&wm), crate::json!({"source": src}));
            };
            let replay = |rt: &RedDBRuntime, a: &LogicalChangeApplier| {
                if !batch {
                    return a.apply(&rt.db(), &wave[0], Mode::Replica).map(|_| ());
                }
                if prog {
                    return batch_with_lsn(a, rt, &wave).map(|_| ());
                }
                a.apply_replica_batch_with_progress(&rt.db(), &wave, None, None)
                    .map(|_| ())
            };
            let rx = RedDBRuntime::with_options(ropts.clone()).unwrap();
            check(&rx, false);
            let prior = rx.current_durable_logical_lsn();
            let a = ap(1);
            fail_wal(&rx.db());
            replay(&rx, &a).expect_err("refuse");
            assert_refused_wal(&rx, &a, prior);
            check(&rx, false);
            let rx = reopen_rx(&ropts, rx, true);
            check(&rx, false);
            assert_eq!(rx.current_durable_logical_lsn(), prior);
            for _ in 0..2 {
                let a = ap(1);
                replay(&rx, &a).unwrap();
                assert_eq!(a.last_applied_lsn(), if batch { 3 } else { 2 });
                check(&rx, true);
            }
            let rx = reopen_rx(&ropts, rx, false);
            check(&rx, true);
            if prog {
                assert_eq!(rx.current_durable_logical_lsn(), 3);
            }
        }
    }
    #[test]
    fn failed_mixed_replay_restores_the_predecessor_of_a_new_version() {
        check_failed_version_replay(true);
    }
    #[test]
    fn failed_update_only_replay_restores_the_predecessor_of_a_new_version() {
        check_failed_version_replay(false);
    }
    fn check_failed_version_replay(mixed: bool) {
        let rx = RedDBRuntime::mem();
        let db = rx.db();
        let st = db.store();
        let fv = st.format_version();
        let chg = |id, lid| {
            let cols = [("id", Value::UnsignedInteger(id))];
            let r = row_entity("users", id, lid, 100 + id, id, &cols);
            let op = if id == lid { Op::Insert } else { Op::Update };
            row_rec(id, op, "users", "row", &r, fv)
        };
        let a = ap(0);
        apply_ok(&a, &db, &chg(1, 1));
        let wave = if mixed {
            vec![
                chg(2, 2),
                chg(3, 1),
                ChangeRecord::for_transaction(4, 104, vec![chg(4, 4)]),
            ]
        } else {
            vec![chg(2, 1)]
        };
        let mut refused = false;
        let mut pub_fn = |_: DeferredStoreWalActions| {
            refused = true;
            Err(err_int("refused progress"))
        };
        a.apply_replica_batch_with_progress(&db, &wave, None, Some(&mut pub_fn))
            .expect_err("refuse");
        assert!(refused);
        assert_eq!(a.last_applied_lsn(), 1);
        assert_eq!(get_row(&st, "users", 1).unwrap().xmax, 0);
        for id in 2..=4 {
            assert!(get_row(&st, "users", id).is_none());
        }
        let mut pub_fn = |_| Ok(());
        a.apply_replica_batch_with_progress(&db, &wave, None, Some(&mut pub_fn))
            .unwrap();
        assert_eq!(a.last_applied_lsn(), wave.last().unwrap().lsn);
        let head = st
            .get_table_row_by_logical_id("users", EntityId::new(1))
            .unwrap();
        assert_eq!(head.id.raw(), if mixed { 3 } else { 2 });
        assert_eq!(head.xmax, 0);
    }
    #[cfg(all(feature = "server", not(target_family = "wasm")))]
    #[test]
    fn failed_mixed_counter_replay_removes_new_marker_before_restart_and_retry() {
        check_counter_replay_after_refused_progress(2);
    }
    #[cfg(all(feature = "server", not(target_family = "wasm")))]
    #[test]
    fn failed_plain_counter_replay_removes_new_marker_before_restart_and_retry() {
        check_counter_replay_after_refused_progress(1);
    }
    #[cfg(all(feature = "server", not(target_family = "wasm")))]
    fn check_counter_replay_after_refused_progress(batch_len: usize) {
        use crate::ec::transactions::{set_applied, transaction_row, EcOperation};
        use crate::storage::unified::store::RowPublication;
        let dir = tempfile::tempdir().unwrap();
        let opts = dev_opts(dir.path().join("receiver.rdb"));
        let seed = RedDBRuntime::with_options(opts.clone()).unwrap();
        let id = seed_wallet(&seed);
        let st = seed.db().store();
        let cfg = EcFieldConfig::new("wallets", "balance");
        let log = cfg.tx_collection_name();
        let marker = transaction_row(&st, &log, id.raw(), "balance", 7.0, EcOperation::Add, None);
        let wallet = get_row(&st, "wallets", id.raw()).unwrap();
        let mut applied = marker.clone();
        set_applied(&mut applied, true, true).unwrap();
        let mut rows = RowPublication {
            replacements: vec![(log.clone(), applied, None)],
            ..Default::default()
        };
        consolidation::set_counter_value(&mut rows, &st, &cfg, wallet, 17.0).unwrap();
        let fv = st.format_version();
        let ms = rows
            .replacements
            .iter()
            .map(|(c, r, _)| row_rec(3, Op::Update, c, "row", r, fv))
            .collect();
        let wave = [
            row_rec(2, Op::Insert, &log, "row", &marker, fv),
            ChangeRecord::for_transaction(3, 103, ms),
        ];
        let batch = &wave[..batch_len];
        seed.checkpoint().unwrap();
        drop((st, seed));
        let ropts = opts.with_replication(ReplicationConfig::replica("127.0.0.1:1"));
        let check = |rt: &RedDBRuntime, bal: f64, pend: u64, ok: Option<bool>| {
            assert_eq!(ec_pair(rt, id), (bal, pend));
            let row = get_row(&rt.db().store(), &log, marker.id.raw());
            if let Some(a) = ok {
                assert_eq!(row_applied(&row.unwrap()), Some(&Value::Boolean(a)));
            } else {
                assert!(row.is_none());
            }
        };
        let rx = RedDBRuntime::with_options(ropts.clone()).unwrap();
        check(&rx, 10.0, 0, None);
        let prior = rx.current_durable_logical_lsn();
        for _ in 0..2 {
            let a = ap(1);
            fail_wal(&rx.db());
            batch_with_lsn(&a, &rx, batch).expect_err("refuse");
            assert_refused_wal(&rx, &a, prior);
            check(&rx, 10.0, 0, None);
        }
        let rx = reopen_rx(&ropts, rx, true);
        assert_eq!(rx.current_durable_logical_lsn(), prior);
        check(&rx, 10.0, 0, None);
        let a = ap(1);
        assert_eq!(batch_with_lsn(&a, &rx, batch).unwrap(), batch_len);
        if batch_len == 1 {
            assert_eq!(a.last_applied_lsn(), 2);
            check(&rx, 10.0, 1, Some(false));
            assert_eq!(batch_with_lsn(&a, &rx, &wave[1..]).unwrap(), 1);
        }
        assert_eq!(a.last_applied_lsn(), 3);
        check(&rx, 17.0, 0, Some(true));
        let rx = reopen_rx(&ropts, rx, false);
        assert_eq!(rx.current_durable_logical_lsn(), 3);
        check(&rx, 17.0, 0, Some(true));
    }
    #[cfg(all(feature = "server", not(target_family = "wasm")))]
    #[test]
    fn replay_of_existing_counter_markers_walks_versions_once_per_collection() {
        let dir = tempfile::tempdir().unwrap();
        let opts = RedDBOptions::persistent(dir.path().join("receiver.rdb"))
            .with_background_work(false)
            .with_auto_checkpoint(0);
        let seed = RedDBRuntime::with_options(opts.clone()).unwrap();
        let id = seed_wallet(&seed);
        let add = || {
            for _ in 0..100 {
                seed.ec_add("wallets", "balance", id.raw(), 1.0, None)
                    .unwrap();
            }
        };
        add();
        let c = seed
            .ec_consolidate("wallets", "balance", Some(id.raw()))
            .unwrap();
        assert_eq!(c.transactions_applied, 100);
        add();
        let cfg = EcFieldConfig::new("wallets", "balance");
        let st = seed.db().store();
        let (_, ms) = consolidate_updates(&st, &cfg, id.raw(), 1, None);
        assert_eq!(ms.len(), 101);
        let tx = ChangeRecord::for_transaction(1, 101, ms);
        seed.checkpoint().unwrap();
        drop((st, seed));
        let rx = RedDBRuntime::with_options(opts).unwrap();
        reset_walks();
        apply_ok(&ap(0), &rx.db(), &tx);
        assert!(walks() <= 2);
        assert_eq!(ec_pair(&rx, id), (210.0, 0));
    }
    #[test]
    fn failed_replay_cannot_hide_an_already_committed_transaction() {
        let rep = mem_rt();
        rep.exec("CREATE TABLE users (id INT, payload BLOB)");
        let tx = ChangeRecord::for_transaction(1, 1, vec![record(1, b"a"), record(2, b"b")]);
        let db = rep.db();
        apply_ok(&ap(0), db.as_ref(), &tx);
        fail_wal(db.as_ref());
        assert!(ap(0).apply(db.as_ref(), &tx, Mode::Replica).is_err());
        assert_eq!(rows_n(&rep, "SELECT * FROM users"), 2);
    }
    #[test]
    fn a_replica_refuses_an_insert_without_its_row() {
        let t = TestApplier::new();
        for op in [Op::Insert, Op::Update] {
            let mut r = del_rec(1, "users", 50);
            r.operation = op;
            t.err(&r);
        }
        assert_eq!(t.lsn(), 0);
        t.ok(&del_rec(1, "users", 50));
        assert_eq!(t.lsn(), 1);
    }
    #[test]
    fn delete_against_missing_collection_records_apply_miss() {
        let (db, _dir, _) = open_db();
        assert_eq!(apply_del_miss(&db, "no_such_collection", 42), 1);
    }
    #[test]
    fn delete_against_missing_entity_records_apply_miss() {
        let (db, _dir, _) = open_db();
        let _ = db.store().get_or_create_collection("users");
        assert_eq!(apply_del_miss(&db, "users", 9999), 1);
    }
    #[test]
    fn delete_of_present_target_records_no_apply_miss() {
        let (db, _dir, _) = open_db();
        let st = db.store();
        let _ = st.get_or_create_collection("users");
        let e = row_entity("users", 1, 1, 101, 1, &[("id", Value::UnsignedInteger(1))]);
        let id = st.insert_auto("users", e).unwrap();
        assert_eq!(apply_del_miss(&db, "users", id.raw()), 0);
        assert!(st.get("users", id).is_none());
    }
    #[test]
    fn stateful_apply_surfaces_delete_miss_via_metrics_handle() {
        let (t, m) = TestApplier::with_metrics();
        t.ok(&del_rec(1, "ghost", 7));
        assert_eq!(m.apply_miss_total.load(Ordering::Relaxed), 1);
        assert_eq!(t.lsn(), 1);
    }
    #[test]
    fn throughput_counters_reflect_applied_bytes_and_records() {
        let (t, m) = TestApplier::with_metrics();
        let recs = [
            record(1, b"hello"),
            record(2, b"world-longer-payload"),
            record(3, b"x"),
        ];
        let exp: u64 = recs
            .iter()
            .map(|r| r.entity_bytes.as_ref().map_or(0, |b| b.len() as u64))
            .sum();
        assert!(exp > 0);
        for r in &recs {
            assert_eq!(t.ok(r), Out::Applied);
        }
        assert_eq!(m.snapshot_throughput(), (exp, 3));
        assert_eq!(t.ok(&recs[2]), Out::Idempotent);
        assert_eq!(m.snapshot_throughput(), (exp, 3));
        t.ok(&del_rec(4, "ghost_collection", 999));
        assert_eq!(m.snapshot_throughput(), (exp, 4));
    }
    #[test]
    fn apply_advances_on_monotonic_lsn() {
        let t = TestApplier::new();
        assert_eq!(t.ok(&record(1, b"a")), Out::Applied);
        assert_eq!(t.lsn(), 1);
        assert_eq!(t.ok(&record(2, b"b")), Out::Applied);
        assert_eq!(t.lsn(), 2);
    }
    #[test]
    fn replay_publication_error_discards_the_prepared_insert_for_retry() {
        let dir = tempfile::tempdir().unwrap();
        let opts = RedDBOptions::persistent(dir.path().join("replica.rdb"));
        let db = RedDB::open_with_options(&opts).unwrap();
        let st = db.store();
        st.create_collection("users").unwrap();
        let a = ap(0);
        let mut r = record(1, b"row for retry");
        let meta = crate::json!({"source": "primary"});
        r.metadata = Some(crate::replication::cdc::server_json_to_wire_json(
            meta.clone(),
        ));
        let mut fail = |actions: DeferredStoreWalActions| {
            assert!(!actions.is_empty());
            Err(err_int("injected relay write failure"))
        };
        assert!(a
            .apply_fenced_with_progress(&db, &r, Mode::Replica, None, Some(&mut fail))
            .is_err());
        assert_eq!(a.last_applied_lsn(), 0);
        assert!(get_row(&st, "users", r.entity_id).is_none());
        let mut ok = publish_lsn(&st, 1);
        let out = a
            .apply_fenced_with_progress(&db, &r, Mode::Replica, None, Some(&mut ok))
            .unwrap();
        assert_eq!(out, Out::Applied);
        assert_eq!(a.last_applied_lsn(), 1);
        assert!(get_row(&st, "users", r.entity_id).is_some());
        assert_eq!(
            metadata_to_json(&st.get_metadata("users", eid(r.entity_id)).unwrap()),
            meta
        );
    }
    #[test]
    fn bookmark_timeout_does_not_wait_for_inflight_apply_lock() {
        let a = Arc::new(ap(0));
        let lock = a.apply_lock.lock().unwrap();
        let r = Arc::clone(&a);
        let (tx, rx) = std::sync::mpsc::channel();
        let h = std::thread::spawn(move || {
            let bm = crate::replication::CausalBookmark::new(1, 1);
            tx.send(r.wait_for_bookmark(&bm, Duration::from_millis(20)))
                .unwrap();
        });
        let res = rx.recv_timeout(Duration::from_secs(2));
        drop(lock);
        h.join().unwrap();
        assert!(matches!(
            res.unwrap(),
            Err(BookmarkWaitError::Timeout { .. })
        ));
    }
    #[test]
    fn apply_idempotent_on_duplicate_lsn_same_payload() {
        let t = TestApplier::new();
        let r = record(5, b"same");
        t.ok(&r);
        assert_eq!(t.ok(&r), Out::Idempotent);
        assert_eq!(t.lsn(), 5);
    }
    #[test]
    fn apply_fails_closed_on_lsn_collision_diff_payload() {
        let t = TestApplier::new();
        t.ok(&record(7, b"first"));
        assert!(matches!(
            t.err(&record(7, b"different")),
            Lae::Divergence { lsn: 7, .. }
        ));
    }
    #[test]
    fn apply_fails_closed_on_same_lsn_different_term() {
        let t = TestApplier::new();
        t.ok(&record(7, b"same").with_term(1));
        let err = t.err(&record(7, b"same").with_term(2));
        assert!(matches!(
            err,
            Lae::Divergence {
                lsn: 7,
                expected_term: 1,
                got_term: 2,
                ..
            }
        ));
        assert_eq!((t.term(), t.lsn()), (1, 7));
    }
    #[test]
    fn apply_fences_stale_term_record() {
        let t = TestApplier::new();
        t.ok(&record(1, b"a").with_term(5));
        assert_eq!((t.term(), t.lsn()), (5, 1));
        let before = t.fenced_n();
        let err = t.err(&record(2, b"b").with_term(4));
        assert!(matches!(
            err,
            Lae::StaleTermFenced {
                record_term: 4,
                current_term: 5,
                lsn: 2
            }
        ));
        assert_eq!(err.kind(), ApplyErrorKind::Fenced);
        assert_eq!(t.fenced_n(), before + 1);
        assert_eq!((t.lsn(), t.term(), t.frontier()), (1, 5, 1));
    }
    #[test]
    fn apply_admits_same_term_and_adopts_higher_term() {
        let t = TestApplier::new();
        t.ok(&record(1, b"a").with_term(3));
        t.ok(&record(2, b"b").with_term(3));
        assert_eq!(t.term(), 3);
        t.ok(&record(3, b"c").with_term(7));
        assert_eq!((t.term(), t.lsn()), (7, 3));
        assert!(matches!(
            t.err(&record(4, b"d").with_term(3)),
            Lae::StaleTermFenced { .. }
        ));
    }
    #[test]
    fn apply_fenced_rejects_stale_ownership_epoch() {
        let t = TestApplier::new();
        let before = t.fenced_n();
        let r = record(1, b"a").with_range_authority(7, 4);
        let err = t.ferr(&r, Mode::Replica, &fence(7, 1, 5));
        assert!(matches!(
            err,
            Lae::RangeFenced {
                range_id: 7,
                lsn: 1,
                reason: RangeAdmitError::StaleOwnershipEpoch {
                    record_epoch: 4,
                    accepted_epoch: 5
                },
            }
        ));
        assert_eq!(err.kind(), ApplyErrorKind::Fenced);
        assert_eq!((t.fenced_n(), t.lsn(), t.frontier()), (before + 1, 0, 0));
    }
    #[test]
    fn apply_fenced_rejects_stale_range_term_on_restore() {
        let t = TestApplier::new();
        let err = t.ferr(&stamped(1, 4, 3, 9, b"a"), Mode::Restore, &fence(3, 6, 1));
        assert!(matches!(
            err,
            Lae::RangeFenced {
                range_id: 3,
                reason: RangeAdmitError::StaleTerm {
                    record_term: 4,
                    accepted_term: 6
                },
                ..
            }
        ));
    }
    #[test]
    fn apply_fenced_admits_current_and_ignores_other_ranges() {
        let (t, auth) = (TestApplier::new(), fence(7, 1, 5));
        t.fok(&record(1, b"a").with_range_authority(7, 5), &auth);
        assert_eq!(t.lsn(), 1);
        t.fok(&record(2, b"b").with_range_authority(99, 1), &auth);
        assert_eq!(t.lsn(), 2);
    }
    #[test]
    fn range_catchup_plan_applies_only_its_range_through_the_fence() {
        use crate::replication::cdc::{plan_range_catchup, RangeStreamPosition, RangeStreamReject};
        let t = TestApplier::new();
        let stream = [
            record(1, b"a").with_range_authority(7, 5),
            record(2, b"b").with_range_authority(7, 5),
            record(3, b"c").with_range_authority(7, 5),
            record(4, b"d").with_range_authority(9, 2),
            record(5, b"e").with_range_authority(9, 2),
            record(6, b"f").with_range_authority(7, 4),
        ];
        let pos = RangeStreamPosition::new(7, 0, 1, 5);
        let plan = plan_range_catchup(&pos, &stream);
        assert_eq!(plan.apply, vec![0, 1, 2]);
        let exp_err = RangeAdmitError::StaleOwnershipEpoch {
            record_epoch: 4,
            accepted_epoch: 5,
        };
        assert_eq!(
            plan.rejected,
            vec![RangeStreamReject {
                lsn: 6,
                error: exp_err
            }]
        );
        assert_eq!(plan.resume.applied_lsn, 3);
        let auth = pos.authority();
        for &i in &plan.apply {
            t.fok(&stream[i], &auth);
        }
        assert_eq!(t.lsn(), 3);
        assert!(matches!(
            t.ferr(&stream[5], Mode::Replica, &auth),
            Lae::RangeFenced { range_id: 7, .. }
        ));
        assert_eq!(t.lsn(), 3);
    }
    #[test]
    fn apply_skips_older_lsn() {
        let t = TestApplier::new();
        t.ok(&record(1, b"a"));
        t.ok(&record(2, b"b"));
        assert_eq!(t.ok(&record(1, b"a")), Out::Skipped);
        assert_eq!(t.lsn(), 2);
    }
    #[test]
    fn apply_returns_gap_on_future_lsn() {
        let t = TestApplier::new();
        t.ok(&record(1, b"a"));
        assert!(matches!(
            t.err(&record(5, b"e")),
            Lae::Gap { last: 1, next: 5 }
        ));
        assert_eq!(t.lsn(), 1);
    }
    #[test]
    fn apply_fenced_batch_commits_atomically_and_enforces_fencing_and_gaps() {
        let (t, auth) = (TestApplier::new(), fence(4, 2, 3));
        let b: Vec<_> = (1..=5)
            .map(|i| stamped(i, 2, 4, 3, format!("r{i}").as_bytes()))
            .collect();
        assert_eq!(t.batch(&b, &auth).unwrap(), 5);
        assert_eq!(t.lsn(), 5);
        assert_eq!(t.batch(&b, &auth).unwrap(), 0);
        assert_eq!(t.lsn(), 5);
        let bad = [stamped(6, 2, 4, 3, b"r6"), stamped(7, 2, 4, 2, b"stale")];
        assert!(matches!(
            t.batch(&bad, &auth).unwrap_err(),
            Lae::RangeFenced { range_id: 4, .. }
        ));
        assert_eq!(t.lsn(), 5);
        let gap = [stamped(6, 2, 4, 3, b"r6"), stamped(8, 2, 4, 3, b"gap")];
        assert!(matches!(
            t.batch(&gap, &auth).unwrap_err(),
            Lae::Gap { last: 6, next: 8 }
        ));
        assert_eq!(t.lsn(), 5);
    }
    #[test]
    fn range_batches_reject_foreign_series_ids_before_publishing_progress() {
        let rep = RedDBRuntime::mem();
        rep.exec("CREATE TIMESERIES samples");
        let db = rep.db();
        let st = db.store();
        let tags = std::collections::HashMap::from([("host".into(), "west".into())]);
        let id = crate::runtime::intern_timeseries_series(&st, "samples", "cpu", &tags).unwrap();
        let pt = ts_point(42, "cpu", Some(id), 1, 42.0, Default::default());
        let chg = row_rec(1, Op::Insert, "samples", "row", &pt, st.format_version())
            .with_range_authority(4, 3);
        let (auth, a) = (fence(4, chg.term, 3), ap(0));
        let rs = std::slice::from_ref(&chg);
        for snap in [true, false] {
            let res = if snap {
                a.apply_fenced_batch(&db, rs, Mode::Replica, Some(&auth))
            } else {
                a.apply_range_batch(&db, rs, &auth)
            };
            assert!(matches!(
                res,
                Err(Lae::Apply {
                    source: RedDBError::InvalidOperation(_),
                    ..
                })
            ));
            assert_eq!(a.last_applied_lsn(), 0);
            assert!(st.range_cursor("samples", 4).unwrap().is_none());
            assert!(st.get("samples", pt.id).is_none());
        }
    }
    #[test]
    fn a_replica_finds_the_points_through_an_index() {
        let pt = |id: u64, m: &str| {
            let f =
                std::collections::HashMap::from([("region".into(), Value::text(format!("r{id}")))]);
            ts_point(id, m, None, id * 100, id as f64, f)
        };
        let pts = [pt(41, "cpu"), pt(42, "ram"), pt(43, "cpu")];
        let conds = ["metric = 'cpu'", "timestamp_ns > 4150", "region = 'r42'"];
        for idx in [
            "",
            "metric) USING BTREE",
            "metric) USING HASH",
            "timestamp_ns) USING BTREE",
            "region) USING HASH",
        ] {
            let rep = RedDBRuntime::mem();
            rep.exec("CREATE TIMESERIES samples");
            if !idx.is_empty() {
                rep.exec(&format!("CREATE INDEX i ON samples ({idx}"));
            }
            let (db, a) = (rep.db(), ap(0));
            let fv = db.store().format_version();
            for (lsn, p) in (1..).zip(&pts) {
                apply_ok(&a, &db, &row_rec(lsn, Op::Insert, "samples", "row", p, fv));
            }
            let got = conds.map(|c| rows_n(&rep, &format!("SELECT metric FROM samples WHERE {c}")));
            assert_eq!(got, [2, 2, 1]);
        }
    }
    #[test]
    fn range_batch_position_survives_a_reopen_and_never_passes_its_rows() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("range.rdb");
        let auth = fence(4, 2, 3);
        let rec = |lsn| stamped(lsn, 2, 4, 3, b"row");
        let pos = |db: &RedDB| db.store().range_cursor("users", 4).unwrap();
        let rows = |db: &RedDB| {
            (1..=5)
                .take_while(|l| db.store().get("users", eid(*l)).is_some())
                .count() as u64
        };
        {
            let (db, a) = (RedDB::open(&path).unwrap(), ap(0));
            assert_eq!(pos(&db), None);
            a.apply_range_batch(&db, &[rec(1), rec(2)], &auth).unwrap();
            a.apply_range_batch(&db, &[rec(3)], &auth).unwrap();
            let exp = RangeCursor {
                epoch: 3,
                term: 2,
                lsn: 3,
                tail: Some(range_position_hash(&rec(3))),
            };
            assert_eq!(pos(&db), Some(exp));
            fail_wal(&db);
            a.apply_range_batch(&db, &[rec(4), rec(5)], &auth)
                .expect_err("wal");
        }
        let db = RedDB::open(&path).unwrap();
        let c = pos(&db).unwrap();
        assert_eq!((c.epoch, c.term, c.lsn), (3, 2, rows(&db)));
        assert!(c.lsn >= 3);
    }
    #[test]
    fn apply_fenced_batch_fresh_inserts_skip_mvcc_scan_updates_supersede_and_lazy_hash_catches_divergence(
    ) {
        let rep = mem_rt();
        rep.exec("CREATE TABLE metrics (id INT, val INT)");
        let db = rep.db();
        let fv = db.store().format_version();
        let (a, auth) = (ap(0), fence(9, 1, 1));
        let mk = |lsn, op, id, lid, val| {
            let cols = [
                ("id", Value::Integer(lid as i64)),
                ("val", Value::Integer(val)),
            ];
            let mut r = row_entity("metrics", id, lid, 100 + lsn, lsn, &cols);
            r.set_logical_id(eid(lid));
            row_rec(lsn, op, "metrics", "row", &r, fv)
                .with_range_authority(9, 1)
                .with_term(1)
        };
        let batch =
            |rs: &[ChangeRecord]| a.apply_fenced_batch(db.as_ref(), rs, Mode::Replica, Some(&auth));
        let ins: Vec<_> = (1..=64)
            .map(|i| mk(i, Op::Insert, i, i, i as i64 * 10))
            .collect();
        assert_eq!(batch(&ins).unwrap(), 64);
        assert_eq!(a.last_applied_lsn(), 64);
        assert_eq!(rows_n(&rep, "SELECT id FROM metrics"), 64);
        let div1 = batch(&[mk(64, Op::Insert, 64, 64, 999_999)]).unwrap_err();
        assert!(matches!(div1, Lae::Divergence { lsn: 64, .. }));
        let div2 = batch(&[
            mk(65, Op::Insert, 65, 65, 650),
            mk(65, Op::Insert, 65, 65, 651),
        ])
        .unwrap_err();
        assert!(matches!(div2, Lae::Divergence { lsn: 65, .. }));
        assert_eq!(a.last_applied_lsn(), 64);
        assert_eq!(batch(&[mk(65, Op::Update, 1001, 1, 42_000)]).unwrap(), 1);
        assert_eq!(a.last_applied_lsn(), 65);
        assert_eq!(rows_n(&rep, "SELECT id, val FROM metrics WHERE id = 1"), 1);
        assert_eq!(rows_n(&rep, "SELECT id FROM metrics"), 64);
    }
    #[test]
    fn a_checkpoint_saves_a_logged_transaction_of_a_replica() {
        use crate::runtime::MutationTestPhase;
        let dir = tempfile::tempdir().unwrap();
        let open = |p: &Path| {
            let o = RedDBOptions::persistent(p)
                .with_durability_mode(crate::api::DurabilityMode::WalDurableGrouped)
                .with_auto_checkpoint(0)
                .with_replication(ReplicationConfig::replica("http://127.0.0.1:1"))
                .with_replica_loop_enabled(false);
            RedDBRuntime::with_options(o).unwrap()
        };
        let rep = open(&dir.path().join("replica.rdb"));
        let fv = rep.db().store().format_version();
        let a = Arc::new(ap(0));
        apply_ok(&a, rep.db().as_ref(), &kv_ins(1, 400, "alpha", "old", fv));
        rep.checkpoint().unwrap();
        let batch = [
            kv_rep(2, 400, 401, "alpha", "new", fv),
            kv_ins(3, 402, "beta", "second", fv),
        ];
        let (logged, is_logged) = std::sync::mpsc::channel();
        let (go, may_go) = std::sync::mpsc::channel::<()>();
        let may_go = Mutex::new(may_go);
        rep.index_store_ref()
            .set_mutation_test_hook(Some(Arc::new(move |_, ph| {
                if ph == MutationTestPhase::LoggedBeforeCommit {
                    logged.send(()).unwrap();
                    let _ = may_go.lock().unwrap().recv_timeout(Duration::from_secs(60));
                }
            })));
        let copy = tempfile::tempdir().unwrap();
        std::thread::scope(|s| {
            let w = s.spawn(|| a.apply_replica_batch(rep.db().as_ref(), &batch, None));
            is_logged.recv_timeout(Duration::from_secs(60)).unwrap();
            rep.checkpoint().unwrap();
            copy_files(dir.path(), copy.path());
            go.send(()).unwrap();
            w.join().unwrap().unwrap();
        });
        rep.index_store_ref().set_mutation_test_hook(None);
        for rt in [&rep, &open(&copy.path().join("replica.rdb"))] {
            let rows = rt.rows("SELECT value FROM cache ORDER BY key");
            let vals: Vec<_> = rows.iter().map(|r| r.get("value").cloned()).collect();
            assert_eq!(
                vals,
                [Some(Value::text("new")), Some(Value::text("second"))]
            );
        }
    }
    fn copy_files(from: &Path, to: &Path) {
        for f in std::fs::read_dir(from).unwrap() {
            let f = f.unwrap();
            if f.file_type().unwrap().is_file() {
                std::fs::copy(f.path(), to.join(f.file_name())).unwrap();
            }
        }
    }
    #[test]
    fn b48_batched_dml_transactions_coalesce_in_single_wave_and_rollback_cleanly() {
        let o = RedDBOptions::in_memory()
            .with_replication(ReplicationConfig::replica("http://127.0.0.1:1"))
            .with_replica_loop_enabled(false);
        let rep = RedDBRuntime::with_options(o).unwrap();
        let db = rep.db();
        let (fv, a) = (db.store().format_version(), ap(0));
        let kv = |k: &str| {
            rep.rows(&format!("KV GET cache.{k}"))[0]
                .get("value")
                .cloned()
        };
        apply_ok(&a, db.as_ref(), &kv_ins(1, 400, "alpha", "v0", fv));
        assert_eq!(kv("alpha"), Some(Value::text("v0")));
        let wave = [
            kv_ins(2, 500, "beta", "b0", fv),
            kv_rep(3, 400, 501, "alpha", "v1", fv),
            kv_rep(4, 501, 502, "alpha", "v2", fv),
        ];
        let mut fail_p = |_: DeferredStoreWalActions| Err(err_int("injected progress failure"));
        let res = a.apply_replica_batch_with_progress(db.as_ref(), &wave, None, Some(&mut fail_p));
        assert!(res.is_err());
        assert_eq!(a.last_applied_lsn(), 1);
        assert_eq!(kv("alpha"), Some(Value::text("v0")));
        let mut calls = 0usize;
        let mut ok_p = |acts: DeferredStoreWalActions| {
            calls += 1;
            db.store()
                .append_deferred_store_wal_actions(acts)
                .map_err(err_int)
        };
        let n = a
            .apply_replica_batch_with_progress(db.as_ref(), &wave, None, Some(&mut ok_p))
            .unwrap();
        assert_eq!((n, calls, a.last_applied_lsn()), (3, 1, 4));
        assert_eq!(kv("alpha"), Some(Value::text("v2")));
        assert_eq!(kv("beta"), Some(Value::text("b0")));
        assert_eq!(rows_n(&rep, "SELECT key, value FROM cache"), 2);
    }
    #[cfg(all(feature = "server", not(target_family = "wasm")))]
    #[test]
    fn range_batch_atomically_applies_op_dedup_records_and_rejects_tampered_payloads() {
        use crate::cluster::op_dedup::{
            compute_request_fingerprint, encode_record, OpOutcomeSummary, OperationId,
        };
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("mirror_op_dedup.rdb");
        let auth = fence(4, 2, 3);
        let stamp = |r: ChangeRecord| r.with_range_authority(4, 3).with_term(2);
        let urow = |lsn: u64, id: u64, fv: u32| {
            let cols = [("id", Value::Integer(id as i64))];
            let e = row_entity("users", id, id, 10_000 + lsn, lsn, &cols);
            stamp(row_rec(lsn, Op::Insert, "users", "row", &e, fv))
        };
        let mk_op = |id: &str, lsn: u64, p: &[u8]| OpDedupRecord {
            operation_id: OperationId::new(id, 10_000 + lsn).unwrap(),
            request_fingerprint_blake3: compute_request_fingerprint("users", 4, p),
            outcome: OpOutcomeSummary {
                applied_lsn: lsn,
                ownership_epoch: 3,
                affected_rows: 1,
                result_digest_blake3: *blake3::hash(&lsn.to_le_bytes()).as_bytes(),
            },
        };
        let dedup = |lsn, id, b| {
            stamp(ChangeRecord::for_op_dedup(
                lsn,
                10_000 + lsn,
                "users",
                4,
                id,
                b,
            ))
        };
        let tx = |lsn, ms| stamp(ChangeRecord::for_transaction(lsn, 10_000 + lsn, ms));
        let enc = |o: &OpDedupRecord| encode_record(o).unwrap();
        let has = |db: &RedDB, id| db.store().get("users", eid(id)).is_some();
        let ops = |db: &RedDB| db.store().load_range_op_dedup_table("users", 4).unwrap();
        let clsns = |db: &RedDB| {
            let r = db
                .store()
                .range_cursor_with_committed_lsn("users", 4)
                .unwrap();
            r.map(|(c, cl)| (c.lsn, cl))
        };
        let op1 = mk_op("op-top-level", 2, b"row1");
        let op2 = mk_op("op-tx-envelope", 3, b"row2");
        let op3 = mk_op("op-tampered", 5, b"row3");
        {
            let (db, a) = (RedDB::open(&path).unwrap(), ap(0));
            let fv = db.store().format_version();
            let rb = |rs: &[ChangeRecord]| a.apply_range_batch(&db, rs, &auth);
            let n = rb(&[urow(1, 101, fv), dedup(2, "op-top-level", enc(&op1))]).unwrap();
            assert_eq!((n, a.last_applied_lsn()), (2, 2));
            assert!(has(&db, 101));
            assert_eq!(ops(&db).get("op-top-level"), Some(&op1));
            assert_eq!(
                db.store().stage_range_committed_lsn("users", 4, 2).unwrap(),
                2
            );
            let env = tx(
                3,
                vec![urow(3, 102, fv), dedup(3, "op-tx-envelope", enc(&op2))],
            );
            assert_eq!(rb(&[env]).unwrap(), 1);
            assert_eq!(a.last_applied_lsn(), 3);
            assert!(has(&db, 102));
            assert_eq!(clsns(&db), Some((3, 2)));
            let r3 = urow(4, 103, fv);
            let mut bad = enc(&op3);
            *bad.last_mut().unwrap() ^= 0x01;
            assert!(rb(&[r3.clone(), dedup(5, "op-tampered", bad.clone())]).is_err());
            assert_eq!(a.last_applied_lsn(), 3);
            assert!(!has(&db, 103));
            assert!(rb(&[tx(4, vec![r3, dedup(4, "op-tampered", bad)])]).is_err());
            assert_eq!(a.last_applied_lsn(), 3);
            assert!(!has(&db, 103));
        }
        let db = RedDB::open(&path).unwrap();
        assert!(has(&db, 101) && has(&db, 102) && !has(&db, 103));
        let tbl = ops(&db);
        assert_eq!(tbl.len(), 2);
        assert_eq!(tbl.get("op-top-level"), Some(&op1));
        assert_eq!(tbl.get("op-tx-envelope"), Some(&op2));
        assert_eq!(clsns(&db), Some((3, 2)));
    }
    #[test]
    fn replica_batch_rejects_incomparable_columns_and_oversized_rows() {
        let db = RedDBRuntime::mem();
        let version = db.db().store().format_version();
        let insert = |id, value| {
            let cols = [("id", value)];
            let row = row_entity("users", id, id, 100, id, &cols);
            change_record_from_entity(id, 100, Op::Insert, "users", "row", &row, version, None)
        };
        let fits = |left, right, budget| {
            LogicalChangeApplier::decode_replica_inserts(
                &[&insert(1, left), &insert(2, right)],
                &Arc::new(vec!["id".to_owned()]),
                version,
                budget,
            )
            .is_some()
        };
        assert!(fits(Value::Integer(1), Value::Integer(2), 4096));
        assert!(!fits(Value::Integer(1), Value::Integer(2), 1));
        assert!(!fits(Value::Integer(1), Value::text("2"), 4096));
        assert!(!fits(Value::Float(f64::NAN), Value::Float(9.0), 4096));
    }
    #[test]
    fn replica_insert_batch_decodes_in_schema_order_and_rejects_other_shapes() {
        let rt = RedDBRuntime::mem();
        let version = rt.db().store().format_version();
        let schema = Arc::new(vec!["note".to_owned(), "id".to_owned()]);
        let record = |id, name| {
            let fields = [
                ("id", Value::Integer(id as i64)),
                (name, Value::text("open")),
            ];
            let row = row_entity("users", id, id, 100, id, &fields);
            row_rec(id, Op::Insert, "users", "row", &row, version)
        };
        let decode = |second| {
            LogicalChangeApplier::decode_replica_inserts(
                &[&record(1, "note"), &second],
                &schema,
                version,
                4096,
            )
        };
        let (rows, _, _) = decode(record(2, "note")).unwrap();
        for (i, row) in rows.iter().enumerate() {
            let data = row.data.as_row().unwrap();
            assert!(data.named.is_none());
            assert!(Arc::ptr_eq(data.schema.as_ref().unwrap(), &schema));
            assert_eq!(
                data.columns,
                [Value::text("open"), Value::Integer(i as i64 + 1)]
            );
            assert_eq!(
                UnifiedStore::serialize_entity(row, version),
                record(i as u64 + 1, "note").entity_bytes.unwrap()
            );
        }
        assert!(decode(record(2, "other")).is_none());
        let mut broken = record(2, "note");
        broken.entity_bytes.as_mut().unwrap().truncate(4);
        assert!(decode(broken).is_none());
    }
    #[test]
    fn replica_insert_batch_preserves_wide_rows_at_the_decoder_boundary() {
        let version = RedDBRuntime::mem().db().store().format_version();
        for width in [64, 65] {
            let schema = Arc::new(
                (0..width)
                    .rev()
                    .map(|i| format!("c{i:02}"))
                    .collect::<Vec<_>>(),
            );
            let mut fields: Vec<_> = schema
                .iter()
                .enumerate()
                .map(|(i, name)| (name.as_str(), Value::Integer(i as i64)))
                .collect();
            let record = |fields: &[(&str, Value)]| {
                let row = row_entity("wide", 1, 1, 100, 1, fields);
                row_rec(1, Op::Insert, "wide", "row", &row, version)
            };
            let decode = |r: &ChangeRecord| {
                LogicalChangeApplier::decode_replica_inserts(&[r], &schema, version, 65536)
            };
            let good = record(&fields);
            let (rows, _, _) = decode(&good).unwrap();
            let data = rows[0].data.as_row().unwrap();
            assert!(Arc::ptr_eq(data.schema.as_ref().unwrap(), &schema));
            for (i, value) in data.columns.iter().enumerate() {
                assert_eq!(*value, Value::Integer(i as i64));
            }
            assert_eq!(
                UnifiedStore::serialize_entity(&rows[0], version),
                good.entity_bytes.unwrap()
            );
            fields[0].0 = "unexpected";
            assert!(decode(&record(&fields)).is_none());
        }
    }
    #[test]
    fn replica_inserts_publish_indexed_rows_and_progress_together() {
        check_replica_inserts(false);
        check_replica_inserts(true);
    }
    fn check_replica_inserts(refuse_first: bool) {
        use crate::replication::ReplicationConfig;
        let dir = tempfile::tempdir().unwrap();
        let options = dev_opts(dir.path().join("replica.rdb"));
        let seed = RedDBRuntime::with_options(options.clone()).unwrap();
        seed.exec("CREATE TABLE users (team TEXT, id INT, note TEXT)");
        seed.exec("CREATE INDEX users_id ON users (id) USING HASH");
        seed.exec("CREATE INDEX users_team_id ON users (team, id) USING BTREE");
        seed.checkpoint().unwrap();
        drop(seed);
        let options = options.with_replication(ReplicationConfig::replica("127.0.0.1:1"));
        let open = || RedDBRuntime::with_options(options.clone()).unwrap();
        let receiver = open();
        let db = receiver.db();
        let store = db.store();
        let start = store.next_entity_id_snapshot();
        let wave: Vec<_> = [3, 1, 2, 7]
            .into_iter()
            .enumerate()
            .map(|(i, id)| {
                let cols = [
                    ("id", Value::Integer(id as i64)),
                    ("note", Value::text("unindexed")),
                    ("team", Value::text("red")),
                ];
                let row = row_entity("users", start + id, start + id, 100, id, &cols);
                change_record_from_entity(
                    i as u64 + 1,
                    100,
                    Op::Insert,
                    "users",
                    "row",
                    &row,
                    store.format_version(),
                    None,
                )
            })
            .collect();
        let check = |rt: &RedDBRuntime, rows: usize| {
            assert_eq!(rt.exec("SELECT id FROM users").result.records.len(), rows);
            let indexes = rt.index_store_ref();
            let composite = indexes
                .list_indices("users")
                .into_iter()
                .find(|index| index.name == "users_team_id")
                .unwrap();
            assert_eq!(indexes.entries_indexed(&composite), Some(rows as u64));
            assert_eq!(
                rt.exec(
                    "SELECT id FROM users WHERE team = 'red' AND id = 2 AND note = 'unindexed'"
                )
                .result
                .records
                .len(),
                usize::from(rows > 0)
            );
            assert_eq!(
                rt.exec("SELECT id FROM users WHERE id = 2")
                    .result
                    .records
                    .len(),
                usize::from(rows > 0)
            );
            let candidates = rt
                .index_store_ref()
                .hash_lookup("users", "users_id", &2i64.to_le_bytes())
                .unwrap();
            if rows == 0 {
                assert!(candidates.is_empty());
            } else {
                assert_eq!(&*candidates, &[EntityId::new(start + 2)]);
            }
            assert!(rt
                .index_store_ref()
                .list_indices("users")
                .iter()
                .any(|idx| idx.name == "users_id"));
        };
        let applier = LogicalChangeApplier::new(0);
        let mut retained = Vec::new();
        let mut publish = |actions| {
            let (snapshot, guard) = receiver.snapshot_manager().fresh_retained_snapshot();
            for record in &wave {
                let row = store
                    .try_get("users", EntityId::new(record.entity_id), usize::MAX)
                    .unwrap()
                    .unwrap();
                assert!(!snapshot.sees(row.xmin, row.xmax));
            }
            retained.push((snapshot, guard));
            store
                .publish_replica_control_with_wal(
                    &[],
                    &crate::json!({"last_applied_lsn": 4}),
                    actions,
                )
                .map_err(RedDBError::from)
        };
        if refuse_first {
            let before = receiver.current_durable_logical_lsn();
            store
                .test_fail_deferred_wal_append
                .store(true, Ordering::Release);
            applier
                .apply_replica_batch_with_progress(&db, &wave, None, Some(&mut publish))
                .expect_err("refuse cursor publication");
            assert!(!store.test_fail_deferred_wal_append.load(Ordering::Acquire));
            assert_eq!(applier.metrics.bulk_insert_waves.load(Ordering::Relaxed), 1);
            assert_eq!(applier.last_applied_lsn(), 0);
            assert_eq!(receiver.current_durable_logical_lsn(), before);
            check(&receiver, 0);
        }
        assert_eq!(
            applier
                .apply_replica_batch_with_progress(&db, &wave, None, Some(&mut publish))
                .unwrap(),
            4
        );
        assert_eq!(applier.last_applied_lsn(), 4);
        let attempts = 1 + u64::from(refuse_first);
        assert_eq!(
            applier.metrics.bulk_insert_waves.load(Ordering::Relaxed),
            attempts
        );
        assert_eq!(retained.len() as u64, attempts);
        for record in &wave {
            let row = store
                .try_get("users", EntityId::new(record.entity_id), usize::MAX)
                .unwrap()
                .unwrap();
            for (snapshot, _) in &retained {
                assert!(!snapshot.sees(row.xmin, row.xmax));
            }
            assert!(receiver
                .snapshot_manager()
                .fresh_read_snapshot()
                .sees(row.xmin, row.xmax));
        }
        drop(retained);
        check(&receiver, 4);
        drop(store);
        drop(db);
        drop(receiver);
        let receiver = open();
        assert_eq!(receiver.current_durable_logical_lsn(), 4);
        check(&receiver, 4);
    }
    #[test]
    fn replica_inserts_with_repeated_or_existing_ids_keep_replacement_order() {
        let rt = RedDBRuntime::mem();
        rt.exec("CREATE TABLE users (id INT)");
        rt.exec("CREATE INDEX users_id ON users (id) USING HASH");
        let db = rt.db();
        let applier = LogicalChangeApplier::new(0);
        let insert = |lsn, id, value| {
            let cols = [("id", Value::Integer(value))];
            let row = row_entity("users", id, id, 100, id, &cols);
            change_record_from_entity(
                lsn,
                100,
                Op::Insert,
                "users",
                "row",
                &row,
                db.store().format_version(),
                None,
            )
        };
        let mut publish = |_| Ok(());
        for wave in [
            [insert(1, 10, 1), insert(2, 10, 2)],
            [insert(3, 11, 3), insert(4, 10, 4)],
        ] {
            applier
                .apply_replica_batch_with_progress(&db, &wave, None, Some(&mut publish))
                .unwrap();
        }
        assert_eq!(applier.metrics.bulk_insert_waves.load(Ordering::Relaxed), 0);
        assert_eq!(applier.last_applied_lsn(), 4);
        for id in 1..=4 {
            let result = rt.exec(&format!("SELECT id FROM users WHERE id = {id}"));
            assert_eq!(result.result.records.len(), usize::from(id >= 3));
        }
    }
    #[test]
    fn replica_inserts_with_partial_index_keep_full_schema_on_apply_and_rollback() {
        use crate::replication::ReplicationConfig;
        let dir = tempfile::tempdir().unwrap();
        let options = dev_opts(dir.path().join("partial_replica.rdb"));
        let seed = RedDBRuntime::with_options(options.clone()).unwrap();
        seed.exec("CREATE TABLE orders (id INT, status TEXT, note TEXT)");
        seed.exec("CREATE INDEX orders_hot_id ON orders (id) WHERE status = 'hot'");
        seed.checkpoint().unwrap();
        drop(seed);
        let options = options.with_replication(ReplicationConfig::replica("127.0.0.1:1"));
        let receiver = RedDBRuntime::with_options(options.clone()).unwrap();
        let db = receiver.db();
        let store = db.store();
        let start = store.next_entity_id_snapshot();
        let wave: Vec<_> = [(1, "hot"), (2, "cold"), (3, "hot")]
            .into_iter()
            .enumerate()
            .map(|(i, (id, status))| {
                let cols = [
                    ("id", Value::Integer(id)),
                    ("status", Value::text(status)),
                    ("note", Value::text("unindexed")),
                ];
                let row = row_entity(
                    "orders",
                    start + id as u64,
                    start + id as u64,
                    100,
                    id as u64,
                    &cols,
                );
                change_record_from_entity(
                    i as u64 + 1,
                    100,
                    Op::Insert,
                    "orders",
                    "row",
                    &row,
                    store.format_version(),
                    None,
                )
            })
            .collect();
        let applier = LogicalChangeApplier::new(0);
        let mut publish = |actions| {
            store
                .publish_replica_control_with_wal(
                    &[],
                    &crate::json!({"last_applied_lsn": 3}),
                    actions,
                )
                .map_err(RedDBError::from)
        };
        let indexed_count = |rt: &RedDBRuntime| {
            let indexes = rt.index_store_ref();
            let idx = indexes
                .list_indices("orders")
                .into_iter()
                .find(|i| i.name == "orders_hot_id")
                .unwrap();
            indexes.entries_indexed(&idx)
        };
        store
            .test_fail_deferred_wal_append
            .store(true, Ordering::Release);
        applier
            .apply_replica_batch_with_progress(&db, &wave, None, Some(&mut publish))
            .expect_err("refuse cursor publication");
        assert_eq!(applier.metrics.bulk_insert_waves.load(Ordering::Relaxed), 1);
        assert_eq!(indexed_count(&receiver), Some(0));
        assert_eq!(
            applier
                .apply_replica_batch_with_progress(&db, &wave, None, Some(&mut publish))
                .unwrap(),
            3
        );
        assert_eq!(applier.metrics.bulk_insert_waves.load(Ordering::Relaxed), 2);
        assert_eq!(indexed_count(&receiver), Some(2));
        assert_eq!(
            receiver
                .exec("SELECT id FROM orders WHERE status = 'hot' AND id = 3")
                .result
                .records
                .len(),
            1
        );
    }
    #[test]
    fn replica_preserialized_xmin_patch_matches_serialize_entity_record_and_reopens() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("replica_patch.rdb");
        let receiver = RedDBRuntime::with_options(RedDBOptions::persistent(&path)).unwrap();
        receiver
            .exec("CREATE TABLE orders (id INT, customer INT, state TEXT, amount INT, note TEXT)");
        receiver.exec("CREATE INDEX orders_id ON orders USING HASH (id)");
        let db = receiver.db();
        let store = db.store();
        let fv = store.format_version();
        let schema = store
            .get_collection("orders")
            .unwrap()
            .column_schema()
            .unwrap();
        let mut wave = Vec::new();
        for idx in 1..=8u64 {
            let mut row = UnifiedEntity::table_row(
                EntityId::new(10_000 + idx),
                "orders",
                idx,
                vec![
                    Value::Integer(idx as i64),
                    Value::Integer((idx * 2) as i64),
                    Value::text("open"),
                    Value::Integer((idx * 17) as i64),
                    Value::text(format!("note-{idx}")),
                ],
            );
            if let EntityData::Row(r) = &mut row.data {
                r.schema = Some(Arc::clone(&schema));
            }
            row.ensure_table_logical_id();
            row.sequence_id = 500 + idx;
            row.set_xmin(777);
            let mut raw = Vec::new();
            reddb_engine::storage::entity_codec::write_entity_binary(&mut raw, &row, fv);
            // Verify patched RER1 matches full serialize_entity_record byte-for-byte.
            let mut dec =
                reddb_engine::storage::entity_codec::table_row_batch_decoder_with_xmin_offset(
                    "orders",
                    Arc::clone(&schema),
                    fv,
                );
            let (mut decoded, xmin_off) = dec(&raw).unwrap();
            let off = xmin_off.expect("xmin offset recorded for standard table row");
            let new_xid = 9_999u64;
            decoded.set_xmin(new_xid);
            let mut patched = Vec::new();
            patched.extend_from_slice(&raw[..off]);
            reddb_file::native_store::write_native_varu64(&mut patched, new_xid);
            patched.push(0);
            if fv >= reddb_file::native_store::STORE_VERSION_V14 {
                patched.push(0);
            }
            let patched_frame = reddb_file::encode_native_entity_record_frame(&patched, None);
            let expected_rer1 =
                reddb_engine::storage::metadata_codec::serialize_entity_record(&decoded, None, fv);
            assert_eq!(patched_frame, expected_rer1);
            let (roundtripped, meta) =
                UnifiedStore::deserialize_entity_record(&patched_frame, fv).unwrap();
            assert!(meta.is_none());
            assert_eq!(roundtripped.id, decoded.id);
            assert_eq!(roundtripped.xmin, new_xid);
            assert_eq!(roundtripped.xmax, 0);
            assert_eq!(roundtripped.sequence_id, decoded.sequence_id);
            assert_eq!(
                roundtripped.data.as_row().unwrap().get_field("amount"),
                Some(&Value::Integer((idx * 17) as i64))
            );
            wave.push(ChangeRecord {
                term: 1,
                lsn: idx,
                timestamp: 1,
                operation: Op::Insert,
                collection: "orders".into(),
                entity_id: row.id.raw(),
                entity_kind: "row".into(),
                entity_bytes: Some(raw),
                ..Default::default()
            });
        }
        let applier = LogicalChangeApplier::new(0);
        let mut publish = |actions| {
            store
                .publish_replica_control_with_wal(
                    &[],
                    &crate::json!({"last_applied_lsn": 8}),
                    actions,
                )
                .map_err(RedDBError::from)
        };
        assert_eq!(
            applier
                .apply_replica_batch_with_progress(&db, &wave, None, Some(&mut publish))
                .unwrap(),
            8
        );
        assert_eq!(applier.metrics.bulk_insert_waves.load(Ordering::Relaxed), 1);
        drop((db, store, receiver));
        let reopened = RedDBRuntime::with_options(RedDBOptions::persistent(&path)).unwrap();
        assert_eq!(reopened.rows("SELECT id FROM orders").len(), 8);
        for idx in 1..=8i64 {
            let found = reopened.rows(&format!("SELECT amount FROM orders WHERE id = {idx}"));
            assert_eq!(found.len(), 1);
            assert_eq!(found[0].get("amount"), Some(&Value::Integer(idx * 17)));
        }
    }
}
