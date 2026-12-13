//! Logical replication helpers shared by replica apply and point-in-time restore.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Condvar, Mutex};

use crate::api::{RedDBError, RedDBResult};
use crate::application::entity::metadata_from_json;
use crate::replication::cdc::{
    wire_json_to_server_json, ChangeOperation, ChangeRecord, RangeAdmitError, RangeAuthority,
};
use crate::replication::fence::{FenceVerdict, SharedTermStore, TermFence};
use crate::storage::unified::DeferredStoreWalActions;
use crate::storage::{EntityId, EntityKind, RedDB, UnifiedStore};
use reddb_engine::storage::store_wal::StoreWalAction;

// Checkpoints upgrade each peer independently. The range payload must carry
// its own codec version even when the receiver still stores v11 pages.
pub(crate) use reddb_wire::replication::change_record::RANGE_METRICS_KIND;
pub(crate) const RANGE_METRICS_FORMAT: u32 = reddb_file::native_store::STORE_VERSION_V14;

pub(crate) type ReplicaProgressPublisher<'a> =
    dyn FnMut(DeferredStoreWalActions) -> RedDBResult<()> + 'a;

#[derive(Default, serde::Deserialize, serde::Serialize)]
pub(crate) struct CatalogCreateOptions {
    pub owner: Option<String>,
    pub tenant_column: Option<String>,
    pub partition: Option<(String, String)>,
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
    let (model, options) = match record.operation {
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
                CollectionModel::Kv,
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
            (CollectionModel::Table, options)
        }
        _ => return Err(invalid()),
    };
    let bytes = record.entity_bytes.as_deref().ok_or_else(invalid)?;
    let mut contracts =
        crate::physical::deserialize_collection_contracts(bytes).map_err(|_| invalid())?;
    let contract = contracts.pop().ok_or_else(invalid)?;
    if !contracts.is_empty()
        || contract.name != record.collection
        || contract.declared_model != model
    {
        return Err(invalid());
    }
    Ok((contract, options))
}

pub(crate) fn validate_catalog_create(db: &RedDB, record: &ChangeRecord) -> RedDBResult<()> {
    let (contract, options) = decode_catalog_create(db, record)?;
    catalog_already_installed(db, &contract, &options)?;
    Ok(())
}

pub(crate) fn apply_catalog_create(db: &RedDB, record: &ChangeRecord) -> RedDBResult<()> {
    let (contract, options) = decode_catalog_create(db, record)?;
    let store = db.store();
    let _publication = store.vault_publication_lock.lock();
    let name = &record.collection;
    let exists = catalog_already_installed(db, &contract, &options)?;
    let runtime = db
        .runtime
        .get()
        .and_then(crate::runtime::WeakRuntime::upgrade);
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
            runtime.install_tenant_policy(name, column);
        }
    }
    if !exists {
        // Install ownership and the model before exposing the collection.
        // After a crash, either metadata write may already be durable.
        if let Some(owner) = options.owner {
            store
                .try_set_config_tree(&format!("collection_tenants.{name}"), &crate::json!(owner))?;
        }
        if let Some((kind, column)) = options.partition {
            store.try_set_config_tree(
                &format!("partition.{name}"),
                &crate::json!({"by": kind, "column": column}),
            )?;
        }
        let columns: Vec<_> = contract
            .declared_columns
            .iter()
            .map(|column| column.name.clone())
            .collect();
        db.save_collection_contract(contract)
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
    if let Some(runtime) = runtime {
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
    let owner = db
        .store()
        .try_get_config(&format!("collection_tenants.{name}"))?;
    let mut tenant_conflict = false;
    if let Some(column) = &options.tenant_column {
        let marker = db
            .store()
            .try_get_config(&format!("tenant_tables.{name}.column"))?
            .filter(|value| !matches!(value, reddb_types::Value::Null));
        tenant_conflict = (exists || marker.is_some())
            && marker != Some(reddb_types::Value::text(column.as_str()));
    }
    reject_if!(
        saved.as_ref().is_some_and(|saved| {
            collection_contract_to_json(saved) != collection_contract_to_json(contract)
        }) || (exists && saved.is_none())
            || ((exists || owner.is_some())
                && owner != options.owner.as_deref().map(reddb_types::Value::text))
            || tenant_conflict,
        InvalidOperation,
        "replicated collection creation conflicts with {name}"
    );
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
    pub gap_total: AtomicU64,
    pub divergence_total: AtomicU64,
    pub apply_error_total: AtomicU64,
    pub decode_error_total: AtomicU64,
    /// Issue #814 — a delete (or other apply) that found no target on the
    /// replica: a missing collection or a missing entity. Non-fatal (the
    /// LSN chain still advances so idempotent re-pull converges, see
    /// #813), but recorded so a missed delete that drives collection-count
    /// drift leaves a trail instead of being swallowed by `let _ =`.
    pub apply_miss_total: AtomicU64,
    /// Issue #835 — a record carrying a term *behind* the replica's current
    /// term was fenced at the apply boundary (a returning ex-primary on a
    /// stale term). Fail-closed: the record is rejected and the LSN/term
    /// chain does not advance, so the deposed primary cannot move any
    /// watermark until it re-syncs under the new term.
    pub fenced_total: AtomicU64,
    /// Issue #1242 — entity-payload bytes from successfully applied WAL
    /// records (entity_bytes for insert/update, refresh payload for
    /// refresh; deletes carry no payload and contribute 0). Monotonic
    /// within one process lifetime; reset-aware for readers after restart.
    /// Surfaced via `reddb_replication_apply_bytes_total`.
    pub bytes_applied_total: AtomicU64,
    /// Issue #1242 — count of WAL records successfully applied (Applied
    /// outcome only; Idempotent and Skipped are excluded). Monotonic
    /// within one process lifetime. Surfaced via
    /// `reddb_replication_apply_records_total`.
    pub records_applied_total: AtomicU64,
}

impl ReplicaApplyMetrics {
    pub fn record(&self, kind: ApplyErrorKind) {
        let counter = match kind {
            ApplyErrorKind::Gap => &self.gap_total,
            ApplyErrorKind::Divergence => &self.divergence_total,
            ApplyErrorKind::Apply => &self.apply_error_total,
            ApplyErrorKind::Decode => &self.decode_error_total,
            ApplyErrorKind::Miss => &self.apply_miss_total,
            ApplyErrorKind::Fenced => &self.fenced_total,
        };
        counter.fetch_add(1, Ordering::Relaxed);
    }

    pub fn snapshot(&self) -> [(ApplyErrorKind, u64); 6] {
        [
            (ApplyErrorKind::Gap, self.gap_total.load(Ordering::Relaxed)),
            (
                ApplyErrorKind::Divergence,
                self.divergence_total.load(Ordering::Relaxed),
            ),
            (
                ApplyErrorKind::Apply,
                self.apply_error_total.load(Ordering::Relaxed),
            ),
            (
                ApplyErrorKind::Decode,
                self.decode_error_total.load(Ordering::Relaxed),
            ),
            (
                ApplyErrorKind::Miss,
                self.apply_miss_total.load(Ordering::Relaxed),
            ),
            (
                ApplyErrorKind::Fenced,
                self.fenced_total.load(Ordering::Relaxed),
            ),
        ]
    }

    /// Issue #1242 — throughput snapshot: `(bytes_applied_total,
    /// records_applied_total)`. Both are monotonic within a process
    /// lifetime and zero after restart, so callers that track rate must
    /// detect a reset (new value < prior value) and treat it as a restart.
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

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum BookmarkWaitError {
    #[error("timed out waiting for causal bookmark lsn {target_lsn}; applied={applied_lsn}")]
    Timeout { target_lsn: u64, applied_lsn: u64 },
    #[error("causal bookmark term mismatch: target={target_term} applied={applied_term}")]
    TermMismatch { target_term: u64, applied_term: u64 },
    #[error("causal bookmark LSN {target_lsn} precedes verified WAL replay starting at {first_lsn} in term {term}")]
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

/// Shared logical change applier so replica replay and PITR converge on the
/// same semantics. Stateful (PLAN.md Phase 11.5): tracks the last applied
/// LSN + payload hash so duplicates / older LSNs / gaps / divergences are
/// detected explicitly.
pub struct LogicalChangeApplier {
    last_applied_term: AtomicU64,
    term_fence: TermFence<SharedTermStore>,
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
            SharedTermStore::memory(starting_term),
            metrics,
        )
    }

    pub(crate) fn with_watermark_and_term_store(
        starting_lsn: u64,
        starting_term: u64,
        term_store: SharedTermStore,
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

    fn check_fences(
        &self,
        record: &ChangeRecord,
        range_fence: Option<&RangeAuthority>,
    ) -> Result<(), LogicalApplyError> {
        // Per-range authority fence (issue #991) runs before global term fence.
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
        // Stale-term fence (issue #835, ADR 0030) fails closed and adopts higher terms.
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
        Ok(())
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

        self.check_fences(record, range_fence)?;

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
        if records.is_empty() {
            return Ok(0);
        }
        if records.len() == 1
            || records.iter().any(|rec| {
                rec.operation == ChangeOperation::Transaction || rec.operation.is_catalog_create()
            })
        {
            let mut applied = 0usize;
            for rec in records {
                if matches!(
                    self.apply_fenced(db, rec, mode, range_fence)?,
                    ApplyOutcome::Applied
                ) {
                    applied += 1;
                }
            }
            return Ok(applied);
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
            self.check_fences(record, range_fence)?;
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
            return Ok(0);
        }

        let store = db.store();
        let last_rec = *to_apply.last().expect("non-empty batch");
        let last_hash = expected_hash.unwrap_or_else(|| record_payload_hash(last_rec));
        let runtime = db
            .runtime
            .get()
            .and_then(crate::runtime::WeakRuntime::upgrade);
        let indexes = runtime.as_ref().map(|rt| rt.index_store_ref());
        let _publication = indexes.map(|idx| idx.begin_unscoped_indexed_mutation());
        let mut collections: Vec<&str> = to_apply.iter().map(|r| r.collection.as_str()).collect();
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
        let _topology: Vec<_> = topology.iter().map(|lock| lock.read_recursive()).collect();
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
        let invalidate_tables = || {
            if let Some(rt) = &runtime {
                for &coll in &collections {
                    rt.invalidate_result_cache_for_table(coll);
                }
            }
        };
        let capture = crate::storage::unified::store::StoreWalCaptureGuard::begin(None);
        invalidate_tables();
        let apply_res = (|| -> Result<(), LogicalApplyError> {
            for rec in &to_apply {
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
                    Some((runtime.as_ref(), has_idx)),
                )
                .map_err(|source| LogicalApplyError::Apply {
                    lsn: rec.lsn,
                    source,
                })?;
            }
            Ok(())
        })();
        let wal_actions = capture.finish();
        if let Err(err) = apply_res {
            invalidate_tables();
            return Err(err);
        }
        let pending_wal = store
            .enqueue_deferred_store_wal_actions(wal_actions)
            .map_err(|error| LogicalApplyError::Apply {
                lsn: last_rec.lsn,
                source: RedDBError::Internal(error.to_string()),
            })?;
        // Release `vault_publication_lock` and index topology guards before
        // awaiting the coalesced `WalDurableGrouped` fsync so concurrent
        // hot-mirror range streams and local owner writes share ONE fsync!
        drop(_storage_publication);
        drop(_topology);
        drop(_publication);
        if let Some((mut pending, fallback_actions)) = pending_wal {
            store
                .complete_grouped_actions(&mut pending, &fallback_actions)
                .map_err(|error| LogicalApplyError::Apply {
                    lsn: last_rec.lsn,
                    source: RedDBError::Internal(error.to_string()),
                })?;
        }
        invalidate_tables();
        self.publish_applied(last_rec, last_hash);
        Ok(to_apply.len())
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
            Self::apply_member(db, record, &self.metrics, None, Some(publish_progress))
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
        reject_if!(
            record.operation.is_catalog_create(),
            InvalidOperation,
            "replicated catalog creation requires a transaction envelope"
        );
        Self::apply_member(db, record, metrics, None, None)
    }

    fn apply_member(
        db: &RedDB,
        record: &ChangeRecord,
        metrics: &ReplicaApplyMetrics,
        transaction_xid: Option<u64>,
        publish_progress: Option<&mut ReplicaProgressPublisher<'_>>,
    ) -> RedDBResult<()> {
        Self::apply_member_inner(db, record, metrics, transaction_xid, publish_progress, None)
    }

    fn apply_member_inner(
        db: &RedDB,
        record: &ChangeRecord,
        metrics: &ReplicaApplyMetrics,
        transaction_xid: Option<u64>,
        publish_progress: Option<&mut ReplicaProgressPublisher<'_>>,
        batch_ctx: Option<(Option<&crate::RedDBRuntime>, bool)>,
    ) -> RedDBResult<()> {
        reject_if!(
            db.options().read_only,
            InvalidOperation,
            "cannot apply logical changes to a read-only database"
        );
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
        let runtime: Option<&crate::RedDBRuntime> = match batch_ctx {
            Some((rt, _)) => rt,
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
        // Transaction apply already holds this read guard. Recursive reads
        // must not wait behind an index DDL writer waiting for the outer guard.
        let _topology = topology.as_ref().map(|lock| lock.read_recursive());
        let _storage_publication = if batch_ctx.is_none() {
            Some(store.vault_publication_lock.lock())
        } else {
            None
        };
        let has_indexes = match batch_ctx {
            Some((_, has_idx)) => has_idx,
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
        reject_if!(
            incoming
                .as_ref()
                .is_some_and(|entity| entity.id.raw() != record.entity_id),
            Internal,
            "replication entity identity does not match its payload"
        );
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
            _ if publish_progress.is_some() => store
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
                previous.extend(
                    store
                        .table_row_versions_by_logical_id(&record.collection, entity.logical_id())
                        .into_iter()
                        .filter(|version| {
                            version.id != entity.id
                                && (version.xmax == 0
                                    || runtime.is_some_and(|runtime| {
                                        runtime.snapshot_manager().is_aborted(version.xmax)
                                    }))
                        }),
                );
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
                let deletion = if let (Some(runtime), Some(entity)) = (
                    runtime.as_ref(),
                    previous
                        .first()
                        .filter(|entity| matches!(entity.kind, EntityKind::TableRow { .. })),
                ) {
                    let mut tombstone = entity.clone();
                    if tombstone.xmax == 0 || runtime.snapshot_manager().is_aborted(tombstone.xmax)
                    {
                        tombstone.set_xmax(
                            transaction_xid.unwrap_or_else(|| {
                                runtime.snapshot_manager().allocate_replayed_xid()
                            }),
                        );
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
                        tracing::warn!(
                            target: "reddb::replication::apply",
                            lsn = record.lsn,
                            collection = %record.collection,
                            entity_id = record.entity_id,
                            "replica delete found no matching entity; recorded apply miss (non-fatal divergence signal)"
                        );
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
                store
                    .refresh_collection_from_records(&record.collection, records)
                    .map_err(|err| RedDBError::Internal(err.to_string()))?;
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
                        .filter(|version| {
                            version.id != new_id
                                && (version.xmax == 0
                                    || runtime.is_some_and(|runtime| {
                                        runtime.snapshot_manager().is_aborted(version.xmax)
                                    }))
                        })
                        .cloned()
                        .collect();
                    if !stale.is_empty() {
                        let manager = store
                            .get_collection(&record.collection)
                            .ok_or_else(|| RedDBError::NotFound(record.collection.clone()))?;
                        let mut changed = Vec::with_capacity(stale.len());
                        for mut version in stale {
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

                let exists = previous.iter().any(|old| old.id == entity.id);
                if exists {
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
                // Keep HypertableRegistry chunk bounds synchronized on hot-mirrors
                // and rebalanced nodes so promoted owners retain accurate chunk
                // pruning and columnar sealing metadata without full scans.
                if let Some(spec) = db.hypertables().get(&record.collection) {
                    if let crate::storage::EntityData::Row(ref row) = entity.data {
                        let ts_val = if let Some(ref named) = row.named {
                            named.get(&spec.time_column)
                        } else if let Some(ref schema) = row.schema {
                            schema
                                .iter()
                                .position(|c| c == &spec.time_column)
                                .and_then(|idx| row.columns.get(idx))
                        } else {
                            None
                        };
                        match ts_val {
                            Some(&reddb_types::Value::Integer(n))
                            | Some(&reddb_types::Value::BigInt(n))
                            | Some(&reddb_types::Value::Timestamp(n))
                                if n >= 0 =>
                            {
                                let _ = db.hypertables().route(&record.collection, n as u64);
                            }
                            Some(&reddb_types::Value::UnsignedInteger(n)) => {
                                let _ = db.hypertables().route(&record.collection, n);
                            }
                            _ => {}
                        }
                    }
                }
                // Publish the visibility floor only after this record's WAL
                // batch and metadata have become durable.
                replayed_xid = entity.max_transaction_id();
            }
            ChangeOperation::CreateKv
            | ChangeOperation::CreateTenantTable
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
                            &crate::application::ports::entity_row_fields_snapshot(entity),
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
                        | ChangeOperation::Transaction => {
                            unreachable!("transaction members are validated")
                        }
                    };
                    for entity in &current {
                        indexes.index_entity_insert(
                            &record.collection,
                            entity.id,
                            &crate::application::ports::entity_row_fields_snapshot(entity),
                        )?;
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
        reject_if!(
            encoded.is_empty()
                || encoded.len() > 65_536
                || encoded.iter().map(Vec::len).sum::<usize>() > 16 * 1024 * 1024,
            InvalidOperation,
            "invalid replication transaction size"
        );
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
            reject_if!(
                !matches!(
                    member.operation,
                    ChangeOperation::Insert | ChangeOperation::Update | ChangeOperation::Delete
                ),
                InvalidOperation,
                "unsupported replication transaction member"
            );
            if let Some(bytes) = &member.entity_bytes {
                let entity = UnifiedStore::deserialize_entity(bytes, store.format_version())
                    .map_err(|error| RedDBError::Internal(error.to_string()))?;
                reject_if!(
                    entity.id.raw() != member.entity_id,
                    Internal,
                    "replication member identity mismatch"
                );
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
        let capture = crate::storage::unified::store::StoreWalCaptureGuard::begin(None);
        let applied = (|| -> RedDBResult<()> {
            for member in &members {
                Self::apply_member(db, member, metrics, xid, None)?;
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
            store
                .append_deferred_store_wal_actions(capture.finish())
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
                if let Some(indexes) = indexes {
                    for member in &members {
                        for index in indexes.list_indices(&member.collection) {
                            indexes.drop_index(&index.name, &member.collection);
                        }
                    }
                }
                Err(error)
            }
        }
    }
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
    use crate::replication::cdc::change_record_from_entity;
    use crate::storage::{EntityData, RowData, UnifiedEntity};
    use reddb_types::Value;
    use std::sync::Arc;

    struct TestDb {
        db: RedDB,
        _dir: tempfile::TempDir,
    }

    fn open_db() -> TestDb {
        let dir = tempfile::tempdir().expect("tempdir");
        let db = RedDB::open(&dir.path().join("logical.rdb")).unwrap();
        TestDb { db, _dir: dir }
    }

    fn in_memory_replica(ddl: &str) -> crate::RedDBRuntime {
        let replica =
            crate::RedDBRuntime::with_options(crate::RedDBOptions::in_memory()).expect("replica");
        replica.execute_query(ddl).expect("ddl");
        replica
    }

    fn query_len(rt: &crate::RedDBRuntime, sql: &str) -> usize {
        rt.execute_query(sql).expect("query").result.records.len()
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

    #[test]
    fn transaction_members_become_visible_together() {
        let replica = in_memory_replica("CREATE TABLE users (id INT, payload BLOB)");
        assert_eq!(query_len(&replica, "SELECT id FROM users"), 0);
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
        worker.join().expect("worker").expect("apply transaction");
        assert!(during.expect("concurrent query").result.records.is_empty());
        assert_eq!(query_len(&replica, "SELECT id FROM users"), 2);
    }

    #[test]
    fn transaction_retry_supersedes_versions_from_aborted_apply() {
        let replica = in_memory_replica("CREATE TABLE users (id INT, payload BLOB)");
        let applier = LogicalChangeApplier::new(0);
        applier
            .apply(
                replica.db().as_ref(),
                &record(1, b"old"),
                ApplyMode::Replica,
            )
            .expect("initial record");
        let mut update = record(2, b"new");
        let mut entity = UnifiedStore::deserialize_entity(
            update.entity_bytes.as_ref().expect("entity bytes"),
            crate::api::REDDB_FORMAT_VERSION,
        )
        .expect("deserialize");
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
        assert_eq!(query_len(&replica, "SELECT * FROM users"), 1);
        applier
            .apply(replica.db().as_ref(), &transaction, ApplyMode::Replica)
            .expect("transaction retry");
        assert_eq!(query_len(&replica, "SELECT * FROM users"), 1);
        assert_eq!(applier.last_applied_lsn(), 2);
    }

    #[test]
    fn failed_replay_cannot_hide_an_already_committed_transaction() {
        let replica = in_memory_replica("CREATE TABLE users (id INT, payload BLOB)");
        let transaction =
            ChangeRecord::for_transaction(1, 1, vec![record(1, b"a"), record(2, b"b")]);
        LogicalChangeApplier::new(0)
            .apply(replica.db().as_ref(), &transaction, ApplyMode::Replica)
            .expect("initial apply");
        replica
            .db()
            .store()
            .test_fail_deferred_wal_append
            .store(true, Ordering::Release);
        assert!(LogicalChangeApplier::new(0)
            .apply(replica.db().as_ref(), &transaction, ApplyMode::Replica)
            .is_err());
        assert_eq!(query_len(&replica, "SELECT * FROM users"), 2);
    }

    #[test]
    fn delete_apply_miss_and_present_target_metrics() {
        // Missing collection -> apply_miss = 1, non-fatal.
        let t1 = open_db();
        let m1 = ReplicaApplyMetrics::default();
        LogicalChangeApplier::apply_record_with_metrics(
            &t1.db,
            &delete_record(1, "no_such_collection", 42),
            ApplyMode::Replica,
            &m1,
        )
        .expect("missing-collection delete");
        assert_eq!(m1.apply_miss_total.load(Ordering::Relaxed), 1);

        // Existing collection, missing entity -> apply_miss = 1, non-fatal.
        let t2 = open_db();
        let _ = t2.db.store().get_or_create_collection("users");
        let m2 = ReplicaApplyMetrics::default();
        LogicalChangeApplier::apply_record_with_metrics(
            &t2.db,
            &delete_record(1, "users", 9999),
            ApplyMode::Replica,
            &m2,
        )
        .expect("missing-entity delete");
        assert_eq!(m2.apply_miss_total.load(Ordering::Relaxed), 1);

        // Present target -> deletes cleanly, apply_miss = 0.
        let t3 = open_db();
        let store = t3.db.store();
        let _ = store.get_or_create_collection("users");
        let id = store
            .insert_auto("users", table_row_entity(1))
            .expect("insert");
        let m3 = ReplicaApplyMetrics::default();
        LogicalChangeApplier::apply_record_with_metrics(
            &t3.db,
            &delete_record(1, "users", id.raw()),
            ApplyMode::Replica,
            &m3,
        )
        .expect("present-target delete");
        assert_eq!(m3.apply_miss_total.load(Ordering::Relaxed), 0);
        assert!(store.get("users", id).is_none());

        // Stateful applier surfaces miss via shared metrics handle and advances LSN.
        let t4 = open_db();
        let applier =
            LogicalChangeApplier::with_metrics(0, Arc::new(ReplicaApplyMetrics::default()));
        applier
            .apply(&t4.db, &delete_record(1, "ghost", 7), ApplyMode::Replica)
            .expect("stateful delete miss");
        assert_eq!(
            applier.metrics().apply_miss_total.load(Ordering::Relaxed),
            1
        );
        assert_eq!(applier.last_applied_lsn(), 1);
    }

    #[test]
    fn throughput_counters_reflect_applied_bytes_and_records() {
        let t = open_db();
        let metrics = Arc::new(ReplicaApplyMetrics::default());
        let applier = LogicalChangeApplier::with_metrics(0, Arc::clone(&metrics));
        let recs = [
            record(1, b"hello"),
            record(2, b"world-longer-payload"),
            record(3, b"x"),
        ];
        let expected_bytes: u64 = recs
            .iter()
            .map(|r| r.entity_bytes.as_ref().map_or(0, |b| b.len() as u64))
            .sum();
        assert!(expected_bytes > 0);
        for r in &recs {
            assert_eq!(
                applier.apply(&t.db, r, ApplyMode::Replica).unwrap(),
                ApplyOutcome::Applied
            );
        }
        assert_eq!(metrics.snapshot_throughput(), (expected_bytes, 3));
        assert_eq!(
            applier.apply(&t.db, &recs[2], ApplyMode::Replica).unwrap(),
            ApplyOutcome::Idempotent
        );
        assert_eq!(metrics.snapshot_throughput(), (expected_bytes, 3));
        applier
            .apply(
                &t.db,
                &delete_record(4, "ghost_collection", 999),
                ApplyMode::Replica,
            )
            .expect("delete miss");
        assert_eq!(metrics.snapshot_throughput(), (expected_bytes, 4));
    }

    #[test]
    fn apply_lsn_state_machine_monotonic_idempotent_skip_gap_and_divergence() {
        // Monotonic advance, skip older, and gap fail-closed.
        let t = open_db();
        let applier = LogicalChangeApplier::new(0);
        assert_eq!(
            applier
                .apply(&t.db, &record(1, b"a"), ApplyMode::Replica)
                .unwrap(),
            ApplyOutcome::Applied
        );
        assert_eq!(
            applier
                .apply(&t.db, &record(2, b"b"), ApplyMode::Replica)
                .unwrap(),
            ApplyOutcome::Applied
        );
        assert_eq!(applier.last_applied_lsn(), 2);
        assert_eq!(
            applier
                .apply(&t.db, &record(1, b"a"), ApplyMode::Replica)
                .unwrap(),
            ApplyOutcome::Skipped
        );
        assert_eq!(applier.last_applied_lsn(), 2);
        let gap = applier
            .apply(&t.db, &record(5, b"e"), ApplyMode::Replica)
            .unwrap_err();
        assert!(
            matches!(gap, LogicalApplyError::Gap { last: 2, next: 5 }),
            "got {gap:?}"
        );
        assert_eq!(applier.last_applied_lsn(), 2);

        // Idempotent duplicate LSN with same payload.
        let t2 = open_db();
        let a2 = LogicalChangeApplier::new(0);
        let r5 = record(5, b"same");
        a2.apply(&t2.db, &r5, ApplyMode::Replica).unwrap();
        assert_eq!(
            a2.apply(&t2.db, &r5, ApplyMode::Replica).unwrap(),
            ApplyOutcome::Idempotent
        );
        assert_eq!(a2.last_applied_lsn(), 5);

        // Collision on same LSN with different payload -> Divergence.
        let t3 = open_db();
        let a3 = LogicalChangeApplier::new(0);
        a3.apply(&t3.db, &record(7, b"first"), ApplyMode::Replica)
            .unwrap();
        let err = a3
            .apply(&t3.db, &record(7, b"different"), ApplyMode::Replica)
            .unwrap_err();
        assert!(
            matches!(err, LogicalApplyError::Divergence { lsn: 7, .. }),
            "got {err:?}"
        );

        // Same LSN with different term -> Divergence; term/lsn do not advance.
        let t4 = open_db();
        let a4 = LogicalChangeApplier::new(0);
        a4.apply(&t4.db, &record(7, b"same").with_term(1), ApplyMode::Replica)
            .unwrap();
        let err = a4
            .apply(&t4.db, &record(7, b"same").with_term(2), ApplyMode::Replica)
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
        assert_eq!((a4.last_applied_term(), a4.last_applied_lsn()), (1, 7));
    }

    #[test]
    fn replay_publication_error_discards_the_prepared_insert_for_retry() {
        let directory = tempfile::tempdir().expect("tempdir");
        let db = RedDB::open_with_options(&crate::RedDBOptions::persistent(
            directory.path().join("replica.rdb"),
        ))
        .expect("open native replica");
        let store = db.store();
        store.create_collection("users").expect("create table");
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
                    None,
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
                .expect("retry"),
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
        let applier = Arc::new(LogicalChangeApplier::new(0));
        let apply = applier.apply_lock.lock().expect("inflight apply");
        let reader = Arc::clone(&applier);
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
            result.expect("bookmark deadline"),
            Err(BookmarkWaitError::Timeout { .. })
        ));
    }

    #[test]
    fn apply_term_fence_blocks_stale_and_adopts_higher_term() {
        let t1 = open_db();
        let a1 = LogicalChangeApplier::new(0);
        a1.apply(&t1.db, &record(1, b"a").with_term(5), ApplyMode::Replica)
            .unwrap();
        assert_eq!((a1.last_applied_term(), a1.last_applied_lsn()), (5, 1));
        let err = a1
            .apply(&t1.db, &record(2, b"b").with_term(4), ApplyMode::Replica)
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
        assert_eq!(a1.metrics().fenced_total.load(Ordering::Relaxed), 1);
        assert_eq!(
            (
                a1.last_applied_lsn(),
                a1.last_applied_term(),
                a1.received_frontier_lsn()
            ),
            (1, 5, 1)
        );

        let t2 = open_db();
        let a2 = LogicalChangeApplier::new(0);
        a2.apply(&t2.db, &record(1, b"a").with_term(3), ApplyMode::Replica)
            .unwrap();
        a2.apply(&t2.db, &record(2, b"b").with_term(3), ApplyMode::Replica)
            .unwrap();
        assert_eq!(a2.last_applied_term(), 3);
        a2.apply(&t2.db, &record(3, b"c").with_term(7), ApplyMode::Replica)
            .unwrap();
        assert_eq!((a2.last_applied_term(), a2.last_applied_lsn()), (7, 3));
        let err = a2
            .apply(&t2.db, &record(4, b"d").with_term(3), ApplyMode::Replica)
            .unwrap_err();
        assert!(
            matches!(err, LogicalApplyError::StaleTermFenced { .. }),
            "got {err:?}"
        );
    }

    #[test]
    fn apply_range_fence_enforces_epoch_and_term_and_ignores_other_ranges() {
        // Stale ownership epoch rejected on Replica.
        let t1 = open_db();
        let a1 = LogicalChangeApplier::new(0);
        let f7 = RangeAuthority {
            range_id: 7,
            min_term: 1,
            min_ownership_epoch: 5,
        };
        let err = a1
            .apply_fenced(
                &t1.db,
                &record(1, b"a").with_range_authority(7, 4),
                ApplyMode::Replica,
                Some(&f7),
            )
            .unwrap_err();
        assert!(
            matches!(
                err,
                LogicalApplyError::RangeFenced {
                    range_id: 7,
                    lsn: 1,
                    reason: RangeAdmitError::StaleOwnershipEpoch {
                        record_epoch: 4,
                        accepted_epoch: 5
                    },
                }
            ),
            "got {err:?}"
        );
        assert_eq!(err.kind(), ApplyErrorKind::Fenced);
        assert_eq!(a1.metrics().fenced_total.load(Ordering::Relaxed), 1);
        assert_eq!((a1.last_applied_lsn(), a1.received_frontier_lsn()), (0, 0));

        // Stale range term rejected on Restore.
        let t2 = open_db();
        let a2 = LogicalChangeApplier::new(0);
        let f3 = RangeAuthority {
            range_id: 3,
            min_term: 6,
            min_ownership_epoch: 1,
        };
        let err = a2
            .apply_fenced(
                &t2.db,
                &record(1, b"a").with_term(4).with_range_authority(3, 9),
                ApplyMode::Restore,
                Some(&f3),
            )
            .unwrap_err();
        assert!(
            matches!(
                err,
                LogicalApplyError::RangeFenced {
                    range_id: 3,
                    reason: RangeAdmitError::StaleTerm {
                        record_term: 4,
                        accepted_term: 6
                    },
                    ..
                }
            ),
            "got {err:?}"
        );

        // Current epoch applies and different range bypasses fence.
        let t3 = open_db();
        let a3 = LogicalChangeApplier::new(0);
        a3.apply_fenced(
            &t3.db,
            &record(1, b"a").with_range_authority(7, 5),
            ApplyMode::Replica,
            Some(&f7),
        )
        .expect("current applies");
        a3.apply_fenced(
            &t3.db,
            &record(2, b"b").with_range_authority(99, 1),
            ApplyMode::Replica,
            Some(&f7),
        )
        .expect("other range bypasses");
        assert_eq!(a3.last_applied_lsn(), 2);
    }

    #[test]
    fn range_catchup_plan_applies_only_its_range_through_the_fence() {
        use crate::replication::cdc::{plan_range_catchup, RangeStreamPosition, RangeStreamReject};

        let t = open_db();
        let applier = LogicalChangeApplier::new(0);
        let stream = vec![
            record(1, b"a").with_range_authority(7, 5),
            record(2, b"b").with_range_authority(7, 5),
            record(3, b"c").with_range_authority(7, 5),
            record(4, b"d").with_range_authority(9, 2),
            record(5, b"e").with_range_authority(9, 2),
            record(6, b"f").with_range_authority(7, 4),
        ];
        let position = RangeStreamPosition::new(7, 0, 1, 5);
        let plan = plan_range_catchup(&position, &stream);
        assert_eq!(plan.apply, vec![0, 1, 2]);
        assert_eq!(
            plan.rejected,
            vec![RangeStreamReject {
                lsn: 6,
                error: RangeAdmitError::StaleOwnershipEpoch {
                    record_epoch: 4,
                    accepted_epoch: 5
                },
            }]
        );
        assert_eq!(plan.resume.applied_lsn, 3);

        let fence = position.authority();
        for index in &plan.apply {
            applier
                .apply_fenced(&t.db, &stream[*index], ApplyMode::Replica, Some(&fence))
                .expect("planned record applies");
        }
        assert_eq!(applier.last_applied_lsn(), 3);
        let err = applier
            .apply_fenced(&t.db, &stream[5], ApplyMode::Replica, Some(&fence))
            .unwrap_err();
        assert!(
            matches!(err, LogicalApplyError::RangeFenced { range_id: 7, .. }),
            "got {err:?}"
        );
        assert_eq!(applier.last_applied_lsn(), 3);
    }

    #[test]
    fn apply_fenced_batch_commits_atomically_and_enforces_fencing_and_gaps() {
        let t = open_db();
        let applier = LogicalChangeApplier::new(0);
        let fence = RangeAuthority {
            range_id: 4,
            min_term: 2,
            min_ownership_epoch: 3,
        };
        let stamped = |lsn: u64, term: u64, epoch: u64, payload: &[u8]| {
            record(lsn, payload)
                .with_term(term)
                .with_range_authority(4, epoch)
        };

        let batch: Vec<_> = (1..=5)
            .map(|i| stamped(i, 2, 3, format!("r{i}").as_bytes()))
            .collect();
        assert_eq!(
            applier
                .apply_fenced_batch(&t.db, &batch, ApplyMode::Replica, Some(&fence))
                .unwrap(),
            5
        );
        assert_eq!(applier.last_applied_lsn(), 5);
        assert_eq!(
            applier
                .apply_fenced_batch(&t.db, &batch, ApplyMode::Replica, Some(&fence))
                .unwrap(),
            0
        );
        assert_eq!(applier.last_applied_lsn(), 5);

        let poisoned = vec![stamped(6, 2, 3, b"r6"), stamped(7, 2, 2, b"stale")];
        assert!(matches!(
            applier.apply_fenced_batch(&t.db, &poisoned, ApplyMode::Replica, Some(&fence)),
            Err(LogicalApplyError::RangeFenced { range_id: 4, .. })
        ));
        assert_eq!(applier.last_applied_lsn(), 5);

        let gapped = vec![stamped(6, 2, 3, b"r6"), stamped(8, 2, 3, b"gap")];
        assert!(matches!(
            applier.apply_fenced_batch(&t.db, &gapped, ApplyMode::Replica, Some(&fence)),
            Err(LogicalApplyError::Gap { last: 6, next: 8 })
        ));
        assert_eq!(applier.last_applied_lsn(), 5);
    }

    #[test]
    fn apply_fenced_batch_fresh_inserts_skip_mvcc_scan_updates_supersede_and_lazy_hash_catches_divergence(
    ) {
        let replica = in_memory_replica("CREATE TABLE metrics (id INT, val INT)");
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
                change_record_from_entity(
                    lsn,
                    100 + lsn,
                    op,
                    "metrics",
                    "row",
                    &row,
                    format_version,
                    None,
                )
                .with_term(1)
                .with_range_authority(9, 1)
            };

        let inserts: Vec<_> = (1..=64)
            .map(|i| make_row_record(i, ChangeOperation::Insert, i, i, i as i64 * 10))
            .collect();
        assert_eq!(
            applier
                .apply_fenced_batch(db.as_ref(), &inserts, ApplyMode::Replica, Some(&fence))
                .unwrap(),
            64
        );
        assert_eq!(applier.last_applied_lsn(), 64);
        assert_eq!(query_len(&replica, "SELECT id FROM metrics"), 64);

        let err = applier
            .apply_fenced_batch(
                db.as_ref(),
                &[make_row_record(
                    64,
                    ChangeOperation::Insert,
                    64,
                    64,
                    999_999,
                )],
                ApplyMode::Replica,
                Some(&fence),
            )
            .unwrap_err();
        assert!(
            matches!(err, LogicalApplyError::Divergence { lsn: 64, .. }),
            "got {err:?}"
        );

        let err = applier
            .apply_fenced_batch(
                db.as_ref(),
                &[
                    make_row_record(65, ChangeOperation::Insert, 65, 65, 650),
                    make_row_record(65, ChangeOperation::Insert, 65, 65, 651),
                ],
                ApplyMode::Replica,
                Some(&fence),
            )
            .unwrap_err();
        assert!(
            matches!(err, LogicalApplyError::Divergence { lsn: 65, .. }),
            "got {err:?}"
        );
        assert_eq!(applier.last_applied_lsn(), 64);

        assert_eq!(
            applier
                .apply_fenced_batch(
                    db.as_ref(),
                    &[make_row_record(
                        65,
                        ChangeOperation::Update,
                        1001,
                        1,
                        42_000
                    )],
                    ApplyMode::Replica,
                    Some(&fence),
                )
                .unwrap(),
            1
        );
        assert_eq!(applier.last_applied_lsn(), 65);
        assert_eq!(
            query_len(&replica, "SELECT id, val FROM metrics WHERE id = 1"),
            1
        );
        assert_eq!(query_len(&replica, "SELECT id FROM metrics"), 64);
    }
}
