//! Opt-in same-cut in-flight aggregate deduplication (`B-84a`).
//!
//! Coalesces genuinely concurrent identical read-only aggregate `SELECT` queries
//! executing against the exact same pinned MVCC & collection cut while a leader
//! is actively in flight. Strictly off by default (`runtime.dashboard_dedupe.mode = 'off'`),
//! with `'shadow'` (measure sharing opportunity without sharing results) and
//! `'enabled'` (share same-cut in-flight results) modes.
//!
//! # Core Invariants
//! - **Zero artificial wait & zero cross-cut caching:** entries are removed from
//!   the in-flight table *before* waking waiters on completion, so post-completion
//!   calls never reuse a prior cut and leaders never pause waiting for peers.
//! - **Fail-closed scope isolation:** keys bind canonical span-free AST (with
//!   bound parameter values), exact MVCC snapshot (`xid` + sorted `in_progress`),
//!   per-collection mutation generation + backing/checkpoint revisions + count +
//!   schema epoch, global DDL epoch, contract version, tenant, auth identity,
//!   credential principal, projected user/role, anonymous/privileged flags, RLS
//!   policy fingerprint, active column-masking plan, and read-only mode.
//!   Explicit transactions (`BEGIN`), branches, SSI readers, TTL/retention tables,
//!   secret columns, volatile/session/config/subquery expressions, and
//!   `HAVING EXISTS` queries always bypass dedupe cleanly.
//! - **Anti-livelock:** once a leader starts executing on its pinned cut, concurrent
//!   writes to the same table never abort or restart it; newer arrivals naturally
//!   land on a distinct cut key and run cleanly in parallel.
//! - **RAII cancellation / drop / error safety:** an RAII drop guard guarantees
//!   the in-flight entry is always removed (`active_inflight == 0`), even on panic
//!   or leader cancellation; leader-local cancellation/timeout wakes waiting
//!   followers to execute independently rather than inheriting the leader's abort.

use std::cell::RefCell;
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, AtomicU8, Ordering};
use std::sync::{Arc, LazyLock, Weak};
use std::time::Duration;

use parking_lot::{Condvar, Mutex};
use reddb_rql::ast::{
    AsOfClause, Expr, FieldRef, Filter, OrderByClause, Projection, SelectItem, TableQuery,
    TableSource,
};
use reddb_types::Value;

use crate::api::{RedDBError, RedDBResult};
use crate::runtime::execution_context::{
    anonymous_request_active, capture_current_snapshot, current_auth_identity,
    current_auth_principal, current_caller_is_privileged, current_connection_id,
    current_role_projected, current_tenant, current_user_projected, UncachedResults,
};
use crate::runtime::masking::active_plan_for_table;
use crate::runtime::query_budget::QueryCancellationHandle;
use crate::runtime::rls_injection::{rls_is_enabled, rls_policy_filter};
use crate::runtime::RedDBRuntime;
use crate::storage::query::is_universal_entity_source;
use crate::storage::query::unified::UnifiedResult;
use crate::storage::{RedDB, UnifiedStore};

/// Managed `red.config` key controlling opt-in same-cut aggregate dedupe.
pub const DASHBOARD_DEDUPE_MODE_CONFIG_KEY: &str = "runtime.dashboard_dedupe.mode";

/// Operating mode for same-cut in-flight aggregate deduplication.
#[repr(u8)]
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) enum DashboardDedupeMode {
    #[default]
    Off = 0,
    Shadow = 1,
    Enabled = 2,
}

impl DashboardDedupeMode {
    #[inline]
    pub(crate) fn from_u8(raw: u8) -> Self {
        match raw {
            1 => Self::Shadow,
            2 => Self::Enabled,
            _ => Self::Off,
        }
    }

    #[inline]
    pub(crate) fn as_u8(self) -> u8 {
        self as u8
    }

    /// Parse a strict `SET CONFIG runtime.dashboard_dedupe.mode = '...'` value.
    pub(crate) fn parse_config_value(key: &str, value: &Value) -> Result<Self, String> {
        let raw = match value {
            Value::Text(text) => text.as_ref(),
            other => {
                return Err(format!(
                    "invalid {key} '{other}': expected 'off', 'shadow', or 'enabled'"
                ));
            }
        };
        Self::parse_str(key, raw)
    }

    pub(crate) fn parse_str(key: &str, raw: &str) -> Result<Self, String> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "off" => Ok(Self::Off),
            "shadow" => Ok(Self::Shadow),
            "enabled" => Ok(Self::Enabled),
            _ => Err(format!(
                "invalid {key} '{raw}': expected 'off', 'shadow', or 'enabled'"
            )),
        }
    }
}

/// Point-in-time snapshot of `B-84a` dedupe counters and mode.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct DashboardDedupeMetricsSnapshot {
    pub mode: DashboardDedupeMode,
    pub physical_executions_total: u64,
    pub shared_hits_total: u64,
    pub shadow_proposed_total: u64,
    pub discards_total: u64,
    pub bypassed_total: u64,
    pub active_inflight: usize,
}

#[derive(Clone, Debug)]
enum SharedError {
    Query(String),
    NotFound(String),
    InvalidOperation(String),
    ReadOnly(String),
    Catalog(String),
    Engine(String),
}

impl SharedError {
    fn from_reddb_error(err: &RedDBError) -> Option<Self> {
        match err {
            RedDBError::Query(msg) => Some(Self::Query(msg.clone())),
            RedDBError::NotFound(msg) => Some(Self::NotFound(msg.clone())),
            RedDBError::InvalidOperation(msg) => Some(Self::InvalidOperation(msg.clone())),
            RedDBError::ReadOnly(msg) => Some(Self::ReadOnly(msg.clone())),
            RedDBError::Catalog(msg) => Some(Self::Catalog(msg.clone())),
            RedDBError::Engine(msg) => Some(Self::Engine(msg.clone())),
            _ => None,
        }
    }

    fn into_reddb_error(self) -> RedDBError {
        match self {
            Self::Query(msg) => RedDBError::Query(msg),
            Self::NotFound(msg) => RedDBError::NotFound(msg),
            Self::InvalidOperation(msg) => RedDBError::InvalidOperation(msg),
            Self::ReadOnly(msg) => RedDBError::ReadOnly(msg),
            Self::Catalog(msg) => RedDBError::Catalog(msg),
            Self::Engine(msg) => RedDBError::Engine(msg),
        }
    }
}

#[expect(
    clippy::large_enum_variant,
    reason = "The in-flight slot already lives in an Arc. Keep the completed result inline."
)]
enum InFlightOutcome {
    Running,
    Completed(UnifiedResult),
    Failed(SharedError),
    LeaderCancelledOrDropped,
}

struct InFlightSlot {
    id: u64,
    state: Mutex<InFlightOutcome>,
    ready: Condvar,
}

impl InFlightSlot {
    fn new(id: u64) -> Self {
        Self {
            id,
            state: Mutex::new(InFlightOutcome::Running),
            ready: Condvar::new(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct DashboardDedupeKey {
    query_digest: [u8; 32],
    table_name: String,
    snapshot_xid: u64,
    in_progress_xids: Vec<u64>,
    collection_mutation_gen: u64,
    backing_revision: u64,
    checkpoint_revisions: Vec<(u64, u64)>,
    entity_count: usize,
    column_schema_epoch: u64,
    ddl_epoch: u64,
    contract_version: Option<(u32, u128)>,
    tenant: Option<String>,
    auth_identity: Option<(String, String)>,
    auth_principal: Option<String>,
    projected_user_role: (Option<String>, Option<String>),
    anonymous_and_privileged: (bool, bool),
    rls_fingerprint: (bool, [u8; 32]),
    masking_fingerprint: [u8; 32],
    read_only_mode: bool,
    as_of_clause: Option<String>,
}

/// Per-store coordinator for same-cut in-flight aggregate deduplication.
pub(crate) struct DashboardDedupeCoordinator {
    mode: AtomicU8,
    next_slot_id: AtomicU64,
    physical_executions_total: AtomicU64,
    shared_hits_total: AtomicU64,
    shadow_proposed_total: AtomicU64,
    discards_total: AtomicU64,
    bypassed_total: AtomicU64,
    inflight: Mutex<HashMap<DashboardDedupeKey, Arc<InFlightSlot>>>,
    #[cfg(test)]
    test_leader_hook: Mutex<Option<Arc<dyn Fn() + Send + Sync>>>,
}

impl DashboardDedupeCoordinator {
    pub(crate) fn new() -> Self {
        Self {
            mode: AtomicU8::new(DashboardDedupeMode::Off.as_u8()),
            next_slot_id: AtomicU64::new(1),
            physical_executions_total: AtomicU64::new(0),
            shared_hits_total: AtomicU64::new(0),
            shadow_proposed_total: AtomicU64::new(0),
            discards_total: AtomicU64::new(0),
            bypassed_total: AtomicU64::new(0),
            inflight: Mutex::new(HashMap::new()),
            #[cfg(test)]
            test_leader_hook: Mutex::new(None),
        }
    }

    #[inline]
    pub(crate) fn mode(&self) -> DashboardDedupeMode {
        DashboardDedupeMode::from_u8(self.mode.load(Ordering::Acquire))
    }

    pub(crate) fn set_mode(&self, mode: DashboardDedupeMode) {
        self.mode.store(mode.as_u8(), Ordering::Release);
    }

    pub(crate) fn metrics_snapshot(&self) -> DashboardDedupeMetricsSnapshot {
        let active_inflight = self.inflight.lock().len();
        DashboardDedupeMetricsSnapshot {
            mode: self.mode(),
            physical_executions_total: self.physical_executions_total.load(Ordering::Relaxed),
            shared_hits_total: self.shared_hits_total.load(Ordering::Relaxed),
            shadow_proposed_total: self.shadow_proposed_total.load(Ordering::Relaxed),
            discards_total: self.discards_total.load(Ordering::Relaxed),
            bypassed_total: self.bypassed_total.load(Ordering::Relaxed),
            active_inflight,
        }
    }

    /// Render `B-84a` Prometheus series into `/metrics`.
    pub(crate) fn render_metrics(&self, body: &mut String) {
        render_metrics_snapshot(self.metrics_snapshot(), body);
    }

    #[cfg(test)]
    pub(crate) fn set_test_leader_hook(&self, hook: Option<Arc<dyn Fn() + Send + Sync>>) {
        *self.test_leader_hook.lock() = hook;
    }

    #[cfg(test)]
    fn fire_test_leader_hook(&self) {
        let hook = self.test_leader_hook.lock().clone();
        if let Some(hook) = hook {
            hook();
        }
    }

    fn remove_slot(&self, key: &DashboardDedupeKey, slot_id: u64) {
        let mut map = self.inflight.lock();
        if map.get(key).is_some_and(|slot| slot.id == slot_id) {
            map.remove(key);
        }
    }
}

/// Render a [`DashboardDedupeMetricsSnapshot`] into Prometheus text exposition format.
pub(crate) fn render_metrics_snapshot(snap: DashboardDedupeMetricsSnapshot, body: &mut String) {
    use std::fmt::Write as _;

    let _ = writeln!(
        body,
        "# HELP reddb_dashboard_dedupe_mode Opt-in same-cut aggregate dedupe mode (0=off, 1=shadow, 2=enabled)."
    );
    let _ = writeln!(body, "# TYPE reddb_dashboard_dedupe_mode gauge");
    let _ = writeln!(body, "reddb_dashboard_dedupe_mode {}", snap.mode.as_u8());

    let _ = writeln!(
        body,
        "# HELP reddb_dashboard_dedupe_physical_executions_total Cumulative physical aggregate executions observed by the dashboard dedupe coordinator."
    );
    let _ = writeln!(
        body,
        "# TYPE reddb_dashboard_dedupe_physical_executions_total counter"
    );
    let _ = writeln!(
        body,
        "reddb_dashboard_dedupe_physical_executions_total {}",
        snap.physical_executions_total
    );

    let _ = writeln!(
        body,
        "# HELP reddb_dashboard_dedupe_shared_hits_total Cumulative follower queries served from an in-flight same-cut leader execution."
    );
    let _ = writeln!(
        body,
        "# TYPE reddb_dashboard_dedupe_shared_hits_total counter"
    );
    let _ = writeln!(
        body,
        "reddb_dashboard_dedupe_shared_hits_total {}",
        snap.shared_hits_total
    );

    let _ = writeln!(
        body,
        "# HELP reddb_dashboard_dedupe_shadow_proposed_total Cumulative same-cut sharing opportunities detected in shadow mode without sharing results."
    );
    let _ = writeln!(
        body,
        "# TYPE reddb_dashboard_dedupe_shadow_proposed_total counter"
    );
    let _ = writeln!(
        body,
        "reddb_dashboard_dedupe_shadow_proposed_total {}",
        snap.shadow_proposed_total
    );

    let _ = writeln!(
        body,
        "# HELP reddb_dashboard_dedupe_discards_total Cumulative in-flight leader slots discarded due to cancellation, drop, panic, or non-shareable failure."
    );
    let _ = writeln!(body, "# TYPE reddb_dashboard_dedupe_discards_total counter");
    let _ = writeln!(
        body,
        "reddb_dashboard_dedupe_discards_total {}",
        snap.discards_total
    );

    let _ = writeln!(
        body,
        "# HELP reddb_dashboard_dedupe_bypassed_total Cumulative aggregate queries that bypassed dashboard dedupe due to scope, transaction, volatility, or TTL safety gates."
    );
    let _ = writeln!(body, "# TYPE reddb_dashboard_dedupe_bypassed_total counter");
    let _ = writeln!(
        body,
        "reddb_dashboard_dedupe_bypassed_total {}",
        snap.bypassed_total
    );
}

static STORE_COORDINATORS: LazyLock<
    Mutex<Vec<(Weak<UnifiedStore>, Arc<DashboardDedupeCoordinator>)>>,
> = LazyLock::new(|| Mutex::new(Vec::new()));

/// Return (or initialize) the isolated [`DashboardDedupeCoordinator`] scoped to
/// one [`UnifiedStore`]. Automatically prunes dropped stores so multiple runtimes
/// never share state or leak memory.
pub(crate) fn coordinator_for_store(store: &Arc<UnifiedStore>) -> Arc<DashboardDedupeCoordinator> {
    let mut entries = STORE_COORDINATORS.lock();
    entries.retain(|(weak, _)| weak.strong_count() > 0);
    for (weak, coord) in entries.iter() {
        if let Some(live) = weak.upgrade() {
            if Arc::ptr_eq(&live, store) {
                return Arc::clone(coord);
            }
        }
    }
    let coord = Arc::new(DashboardDedupeCoordinator::new());
    entries.push((Arc::downgrade(store), Arc::clone(&coord)));
    coord
}

struct ActiveDedupeScope {
    coordinator: Arc<DashboardDedupeCoordinator>,
    in_transaction: bool,
    ddl_epoch: u64,
    read_only: bool,
    rls_enabled: bool,
    rls_policy_hash: [u8; 32],
    raw_sql_volatile: bool,
}

thread_local! {
    static ACTIVE_DEDUPE_SCOPE: RefCell<Option<ActiveDedupeScope>> = const { RefCell::new(None) };
}

/// RAII thread-local guard installing the caller's statement scope around
/// top-level relational table execution.
pub(crate) struct DashboardDedupeScopeGuard {
    installed: bool,
    previous: Option<ActiveDedupeScope>,
}

impl Drop for DashboardDedupeScopeGuard {
    fn drop(&mut self) {
        if self.installed {
            ACTIVE_DEDUPE_SCOPE.with(|cell| {
                *cell.borrow_mut() = self.previous.take();
            });
        }
    }
}

/// Install a statement-local `B-84a` scope for top-level table reads.
/// When mode is `'off'`, performs only a fast lookup and installs nothing.
pub(crate) fn enter_runtime_scope(
    runtime: &RedDBRuntime,
    table_name: &str,
    raw_sql: &str,
) -> DashboardDedupeScopeGuard {
    let store = runtime.inner.db.snapshot().store();
    let coordinator = coordinator_for_store(&store);
    if coordinator.mode() == DashboardDedupeMode::Off || runtime.has_subquery_policies() {
        // Ensure nested scopes never accidentally observe a stale outer scope.
        let had_outer = ACTIVE_DEDUPE_SCOPE.with(|cell| cell.borrow().is_some());
        if !had_outer {
            return DashboardDedupeScopeGuard {
                installed: false,
                previous: None,
            };
        }
        let previous = ACTIVE_DEDUPE_SCOPE.with(|cell| cell.borrow_mut().take());
        return DashboardDedupeScopeGuard {
            installed: true,
            previous,
        };
    }

    let conn_id = current_connection_id();
    let in_transaction =
        runtime.inner.transaction_state.in_transaction(conn_id) || runtime.current_xid().is_some();
    let ddl_epoch = runtime.ddl_epoch();
    let read_only = runtime.inner.write_gate.is_read_only();
    let rls_enabled = rls_is_enabled(runtime, table_name);
    let rls_policy_hash = if rls_enabled {
        let mut h = blake3::Hasher::new();
        h.update(b"rls:v1:");
        if let Ok(Some(filter)) =
            rls_policy_filter(runtime, table_name, reddb_rql::ast::PolicyAction::Select)
        {
            h.update(b"some:");
            hash_filter(&mut h, &filter);
        } else {
            h.update(b"none");
        }
        *h.finalize().as_bytes()
    } else {
        [0u8; 32]
    };
    let raw_sql_volatile = sql_text_has_volatile_token(raw_sql);

    let scope = ActiveDedupeScope {
        coordinator,
        in_transaction,
        ddl_epoch,
        read_only,
        rls_enabled,
        rls_policy_hash,
        raw_sql_volatile,
    };
    let previous = ACTIVE_DEDUPE_SCOPE.with(|cell| cell.borrow_mut().replace(scope));
    DashboardDedupeScopeGuard {
        installed: true,
        previous,
    }
}

struct LeaderGuard {
    coordinator: Arc<DashboardDedupeCoordinator>,
    key: DashboardDedupeKey,
    slot: Arc<InFlightSlot>,
    finished: bool,
    shadow_only: bool,
}

impl LeaderGuard {
    fn finish_ok(mut self, result: &UnifiedResult) {
        self.coordinator.remove_slot(&self.key, self.slot.id);
        if !self.shadow_only {
            let mut state = self.slot.state.lock();
            *state = InFlightOutcome::Completed(result.clone());
            self.slot.ready.notify_all();
        }
        self.finished = true;
    }

    fn finish_err(mut self, err: &RedDBError) {
        self.coordinator.remove_slot(&self.key, self.slot.id);
        if !self.shadow_only {
            let is_local_cancel = matches!(err, RedDBError::QuotaExceeded(_))
                || QueryCancellationHandle::capture().check().is_err();
            let outcome = if is_local_cancel {
                self.coordinator
                    .discards_total
                    .fetch_add(1, Ordering::Relaxed);
                InFlightOutcome::LeaderCancelledOrDropped
            } else if let Some(shared) = SharedError::from_reddb_error(err) {
                InFlightOutcome::Failed(shared)
            } else {
                self.coordinator
                    .discards_total
                    .fetch_add(1, Ordering::Relaxed);
                InFlightOutcome::LeaderCancelledOrDropped
            };
            let mut state = self.slot.state.lock();
            *state = outcome;
            self.slot.ready.notify_all();
        }
        self.finished = true;
    }
}

impl Drop for LeaderGuard {
    fn drop(&mut self) {
        if self.finished {
            return;
        }
        self.coordinator.remove_slot(&self.key, self.slot.id);
        if !self.shadow_only {
            let mut state = self.slot.state.lock();
            if matches!(*state, InFlightOutcome::Running) {
                *state = InFlightOutcome::LeaderCancelledOrDropped;
                self.coordinator
                    .discards_total
                    .fetch_add(1, Ordering::Relaxed);
                self.slot.ready.notify_all();
            }
        }
    }
}

struct ScopeRestoreGuard(Option<ActiveDedupeScope>);

impl Drop for ScopeRestoreGuard {
    fn drop(&mut self) {
        if let Some(scope) = self.0.take() {
            ACTIVE_DEDUPE_SCOPE.with(|cell| {
                *cell.borrow_mut() = Some(scope);
            });
        }
    }
}

/// Execute an aggregate query through the opt-in `B-84a` same-cut in-flight
/// deduplication coordinator when active and eligible, or run `execute_fn`
/// directly otherwise.
pub(crate) fn execute_aggregate_with_dedupe<F>(
    db: &RedDB,
    query: &TableQuery,
    index_store: Option<&crate::runtime::index_store::IndexStore>,
    has_exists_evaluator: bool,
    mut execute_fn: F,
) -> RedDBResult<UnifiedResult>
where
    F: FnMut() -> RedDBResult<UnifiedResult>,
{
    let Some(scope) = ACTIVE_DEDUPE_SCOPE.with(|cell| cell.borrow_mut().take()) else {
        return execute_fn();
    };
    let mode = scope.coordinator.mode();
    if mode == DashboardDedupeMode::Off {
        let _restore = ScopeRestoreGuard(Some(scope));
        return execute_fn();
    }

    let coordinator = Arc::clone(&scope.coordinator);
    let key = build_eligible_dedupe_key(db, query, index_store, has_exists_evaluator, &scope);
    // Keep ACTIVE_DEDUPE_SCOPE empty while executing `execute_fn()` so nested
    // helper queries inside the scan cannot accidentally re-enter this scope,
    // and restore on exit.
    let _restore = ScopeRestoreGuard(Some(scope));

    let Some(key) = key else {
        coordinator.bypassed_total.fetch_add(1, Ordering::Relaxed);
        return execute_fn();
    };

    match mode {
        DashboardDedupeMode::Off => execute_fn(),
        DashboardDedupeMode::Shadow => {
            let shadow_slot = {
                let mut map = coordinator.inflight.lock();
                if map.contains_key(&key) {
                    coordinator
                        .shadow_proposed_total
                        .fetch_add(1, Ordering::Relaxed);
                    None
                } else {
                    let id = coordinator.next_slot_id.fetch_add(1, Ordering::Relaxed);
                    let slot = Arc::new(InFlightSlot::new(id));
                    map.insert(key.clone(), Arc::clone(&slot));
                    Some(slot)
                }
            };
            coordinator
                .physical_executions_total
                .fetch_add(1, Ordering::Relaxed);
            if let Some(slot) = shadow_slot {
                let guard = LeaderGuard {
                    coordinator: Arc::clone(&coordinator),
                    key,
                    slot,
                    finished: false,
                    shadow_only: true,
                };
                #[cfg(test)]
                coordinator.fire_test_leader_hook();
                let res = execute_fn();
                match &res {
                    Ok(unified) => guard.finish_ok(unified),
                    Err(err) => guard.finish_err(err),
                }
                res
            } else {
                execute_fn()
            }
        }
        DashboardDedupeMode::Enabled => {
            let maybe_wait_slot = {
                let mut map = coordinator.inflight.lock();
                if let Some(existing) = map.get(&key) {
                    Err(Arc::clone(existing))
                } else {
                    let id = coordinator.next_slot_id.fetch_add(1, Ordering::Relaxed);
                    let slot = Arc::new(InFlightSlot::new(id));
                    map.insert(key.clone(), Arc::clone(&slot));
                    Ok(slot)
                }
            };

            match maybe_wait_slot {
                Ok(slot) => {
                    let guard = LeaderGuard {
                        coordinator: Arc::clone(&coordinator),
                        key,
                        slot,
                        finished: false,
                        shadow_only: false,
                    };
                    coordinator
                        .physical_executions_total
                        .fetch_add(1, Ordering::Relaxed);
                    #[cfg(test)]
                    coordinator.fire_test_leader_hook();
                    let res = execute_fn();
                    match &res {
                        Ok(unified) => guard.finish_ok(unified),
                        Err(err) => guard.finish_err(err),
                    }
                    res
                }
                Err(slot) => {
                    let cancel = QueryCancellationHandle::capture();
                    let mut state = slot.state.lock();
                    loop {
                        match &*state {
                            InFlightOutcome::Running => {
                                if cancel.is_active() {
                                    cancel.check()?;
                                    let _ =
                                        slot.ready.wait_for(&mut state, Duration::from_millis(5));
                                } else {
                                    slot.ready.wait(&mut state);
                                }
                            }
                            InFlightOutcome::Completed(result) => {
                                coordinator
                                    .shared_hits_total
                                    .fetch_add(1, Ordering::Relaxed);
                                return Ok(result.clone());
                            }
                            InFlightOutcome::Failed(shared_err) => {
                                return Err(shared_err.clone().into_reddb_error());
                            }
                            InFlightOutcome::LeaderCancelledOrDropped => {
                                drop(state);
                                coordinator
                                    .physical_executions_total
                                    .fetch_add(1, Ordering::Relaxed);
                                return execute_fn();
                            }
                        }
                    }
                }
            }
        }
    }
}

fn build_eligible_dedupe_key(
    db: &RedDB,
    query: &TableQuery,
    index_store: Option<&crate::runtime::index_store::IndexStore>,
    has_exists_evaluator: bool,
    scope: &ActiveDedupeScope,
) -> Option<DashboardDedupeKey> {
    if has_exists_evaluator
        || scope.in_transaction
        || scope.raw_sql_volatile
        || UncachedResults::active()
        || crate::runtime::function_budget::stored_function_active()
        || is_universal_entity_source(&query.table)
        || query.expand.is_some()
        || query.sessionize.is_some()
        || query.limit_param.is_some()
        || query.offset_param.is_some()
    {
        return None;
    }

    match &query.source {
        None | Some(TableSource::Name(_)) => {}
        Some(_) => return None,
    }

    if table_query_has_volatile_or_unsupported_expr(query) {
        return None;
    }

    let snap_ctx = capture_current_snapshot()?;
    if !snap_ctx.own_xids.is_empty()
        || snap_ctx.branch.is_some()
        || snap_ctx.serializable_reader.is_some()
    {
        return None;
    }

    let manager = db.store().get_collection(&query.table)?;

    // Fail-closed on TTL/retention collections (visibility depends on wall clock)
    // and collections declaring SECRET columns (statement-local decryption keys).
    if db.collection_default_ttl_ms(&query.table).is_some() {
        return None;
    }
    let contract = db.collection_contract(&query.table);
    if let Some(c) = contract.as_ref() {
        if c.default_ttl_ms.is_some()
            || c.retention_duration_ms.is_some()
            || c.declared_columns
                .iter()
                .any(|col| col.data_type.eq_ignore_ascii_case("secret"))
        {
            return None;
        }
    }

    let mut in_progress_xids: Vec<u64> = snap_ctx.snapshot.in_progress.iter().copied().collect();
    in_progress_xids.sort_unstable();

    let mut checkpoint_revisions = manager.checkpoint_revisions();
    checkpoint_revisions.sort_unstable();

    let collection_mutation_gen = index_store
        .map(|store| store.indexed_mutation_generation_for(&query.table))
        .unwrap_or(0);

    let masking_fingerprint = {
        let mut h = blake3::Hasher::new();
        h.update(b"mask:v1:");
        if let Some(plan) = active_plan_for_table(&query.table) {
            h.update(format!("{plan:?}").as_bytes());
        } else {
            h.update(b"none");
        }
        *h.finalize().as_bytes()
    };

    let mut query_hasher = blake3::Hasher::new();
    hash_table_query(&mut query_hasher, query);
    let query_digest = *query_hasher.finalize().as_bytes();

    Some(DashboardDedupeKey {
        query_digest,
        table_name: query.table.clone(),
        snapshot_xid: snap_ctx.snapshot.xid,
        in_progress_xids,
        collection_mutation_gen,
        backing_revision: manager.backing_revision(),
        checkpoint_revisions,
        entity_count: manager.count(),
        column_schema_epoch: manager.column_schema_epoch(),
        ddl_epoch: scope.ddl_epoch,
        contract_version: contract.map(|c| (c.version, c.updated_at_unix_ms)),
        tenant: current_tenant(),
        auth_identity: current_auth_identity().map(|(u, r)| (u, format!("{r:?}"))),
        auth_principal: current_auth_principal().map(|p| format!("{p:?}")),
        projected_user_role: (current_user_projected(), current_role_projected()),
        anonymous_and_privileged: (anonymous_request_active(), current_caller_is_privileged()),
        rls_fingerprint: (scope.rls_enabled, scope.rls_policy_hash),
        masking_fingerprint,
        read_only_mode: scope.read_only,
        as_of_clause: query.as_of.as_ref().map(canonical_as_of),
    })
}

fn canonical_as_of(clause: &AsOfClause) -> String {
    format!("{clause:?}")
}

fn sql_text_has_volatile_token(sql: &str) -> bool {
    const TOKENS: &[&[u8]] = &[
        b"now(",
        b"current_timestamp",
        b"current_date",
        b"current_time",
        b"clock_timestamp",
        b"statement_timestamp",
        b"transaction_timestamp",
        b"localtime",
        b"localtimestamp",
        b"timeofday(",
        b"random(",
        b"rand(",
        b"uuid(",
        b"uuidv4(",
        b"uuid_v4(",
        b"uuidv7(",
        b"uuid_v7(",
        b"gen_random_uuid(",
        b"pg_advisory_",
        b"$config",
        b"$secret",
        b"$red.secret",
        b"$kv",
        b"config(",
        b"secret(",
    ];
    let bytes = sql.as_bytes();
    TOKENS.iter().any(|needle| {
        if needle.len() > bytes.len() {
            return false;
        }
        bytes
            .windows(needle.len())
            .any(|w| w.eq_ignore_ascii_case(needle))
    })
}

fn is_volatile_function_name(name: &str) -> bool {
    let lower = name.trim().to_ascii_lowercase();
    matches!(
        lower.as_str(),
        "now"
            | "current_timestamp"
            | "current_date"
            | "current_time"
            | "clock_timestamp"
            | "statement_timestamp"
            | "transaction_timestamp"
            | "localtime"
            | "localtimestamp"
            | "timeofday"
            | "random"
            | "rand"
            | "uuid"
            | "uuidv4"
            | "uuid_v4"
            | "uuidv7"
            | "uuid_v7"
            | "gen_random_uuid"
            | "config"
            | "secret"
            | "kv"
            | "pg_advisory_lock"
            | "pg_try_advisory_lock"
            | "pg_advisory_unlock"
    )
}

fn table_query_has_volatile_or_unsupported_expr(query: &TableQuery) -> bool {
    query.select_items.iter().any(|item| match item {
        SelectItem::Wildcard => false,
        SelectItem::Expr { expr, .. } => expr_is_volatile_or_unsupported(expr),
    }) || query.columns.iter().any(projection_is_volatile)
        || query
            .where_expr
            .as_ref()
            .is_some_and(expr_is_volatile_or_unsupported)
        || query.filter.as_ref().is_some_and(filter_is_volatile)
        || query
            .group_by_exprs
            .iter()
            .any(expr_is_volatile_or_unsupported)
        || query
            .having_expr
            .as_ref()
            .is_some_and(expr_is_volatile_or_unsupported)
        || query.having.as_ref().is_some_and(filter_is_volatile)
        || query
            .order_by
            .iter()
            .any(|o| o.expr.as_ref().is_some_and(expr_is_volatile_or_unsupported))
        || query
            .distinct_on
            .iter()
            .any(expr_is_volatile_or_unsupported)
        || query
            .grouping_sets
            .iter()
            .any(|set| set.iter().any(expr_is_volatile_or_unsupported))
}

fn projection_is_volatile(proj: &Projection) -> bool {
    match proj {
        Projection::All
        | Projection::Column(_)
        | Projection::Alias(_, _)
        | Projection::Field(_, _) => false,
        Projection::Function(name, args) => {
            is_volatile_function_name(name) || args.iter().any(projection_is_volatile)
        }
        Projection::Expression(filter, _) => filter_is_volatile(filter),
        Projection::Window { name, args, .. } => {
            is_volatile_function_name(name) || args.iter().any(projection_is_volatile)
        }
    }
}

fn filter_is_volatile(filter: &Filter) -> bool {
    match filter {
        Filter::Compare { .. }
        | Filter::CompareFields { .. }
        | Filter::IsNull(_)
        | Filter::IsNotNull(_)
        | Filter::In { .. }
        | Filter::Between { .. }
        | Filter::Like { .. }
        | Filter::StartsWith { .. }
        | Filter::EndsWith { .. }
        | Filter::Contains { .. } => false,
        Filter::CompareExpr { lhs, rhs, .. } => {
            expr_is_volatile_or_unsupported(lhs) || expr_is_volatile_or_unsupported(rhs)
        }
        Filter::And(a, b) | Filter::Or(a, b) => filter_is_volatile(a) || filter_is_volatile(b),
        Filter::Not(inner) => filter_is_volatile(inner),
    }
}

fn expr_is_volatile_or_unsupported(expr: &Expr) -> bool {
    match expr {
        Expr::Literal { .. } => false,
        Expr::Column { field, .. } => {
            let s = format!("{field:?}");
            s.contains("$config") || s.contains("$secret") || s.contains("$kv")
        }
        Expr::Parameter { .. } | Expr::Subquery { .. } => true,
        Expr::BinaryOp { lhs, rhs, .. } => {
            expr_is_volatile_or_unsupported(lhs) || expr_is_volatile_or_unsupported(rhs)
        }
        Expr::UnaryOp { operand, .. } | Expr::IsNull { operand, .. } => {
            expr_is_volatile_or_unsupported(operand)
        }
        Expr::Cast { inner, .. } => expr_is_volatile_or_unsupported(inner),
        Expr::FunctionCall { name, args, .. } => {
            is_volatile_function_name(name) || args.iter().any(expr_is_volatile_or_unsupported)
        }
        Expr::Case {
            branches, else_, ..
        } => {
            branches.iter().any(|(c, v)| {
                expr_is_volatile_or_unsupported(c) || expr_is_volatile_or_unsupported(v)
            }) || else_
                .as_deref()
                .is_some_and(expr_is_volatile_or_unsupported)
        }
        Expr::InList { target, values, .. } => {
            expr_is_volatile_or_unsupported(target)
                || values.iter().any(expr_is_volatile_or_unsupported)
        }
        Expr::Between {
            target, low, high, ..
        } => {
            expr_is_volatile_or_unsupported(target)
                || expr_is_volatile_or_unsupported(low)
                || expr_is_volatile_or_unsupported(high)
        }
        Expr::WindowFunctionCall { name, args, .. } => {
            is_volatile_function_name(name) || args.iter().any(expr_is_volatile_or_unsupported)
        }
    }
}

fn hash_str(h: &mut blake3::Hasher, s: &str) {
    h.update(&(s.len() as u64).to_le_bytes());
    h.update(s.as_bytes());
}

fn hash_opt_str(h: &mut blake3::Hasher, s: Option<&str>) {
    match s {
        Some(v) => {
            h.update(&[1]);
            hash_str(h, v);
        }
        None => {
            h.update(&[0]);
        }
    }
}

fn hash_field_ref(h: &mut blake3::Hasher, field: &FieldRef) {
    hash_str(h, &format!("{field:?}"));
}

fn hash_value(h: &mut blake3::Hasher, value: &Value) {
    match value {
        Value::Null => {
            h.update(&[0]);
        }
        Value::Boolean(b) => {
            h.update(&[1, u8::from(*b)]);
        }
        Value::Integer(n) => {
            h.update(&[2]);
            h.update(&n.to_le_bytes());
        }
        Value::BigInt(n) => {
            h.update(&[3]);
            h.update(&n.to_le_bytes());
        }
        Value::UnsignedInteger(n) => {
            h.update(&[4]);
            h.update(&n.to_le_bytes());
        }
        Value::Float(f) => {
            h.update(&[5]);
            h.update(&f.to_bits().to_le_bytes());
        }
        Value::Text(s) => {
            h.update(&[6]);
            hash_str(h, s);
        }
        Value::Timestamp(n) => {
            h.update(&[8]);
            h.update(&n.to_le_bytes());
        }
        Value::Duration(n) => {
            h.update(&[9]);
            h.update(&n.to_le_bytes());
        }
        Value::Array(items) => {
            h.update(&[10]);
            h.update(&(items.len() as u64).to_le_bytes());
            for item in items {
                hash_value(h, item);
            }
        }
        other => {
            h.update(&[255]);
            hash_str(h, &format!("{other:?}"));
        }
    }
}

fn hash_expr(h: &mut blake3::Hasher, expr: &Expr) {
    match expr {
        Expr::Literal { value, .. } => {
            h.update(&[1]);
            hash_value(h, value);
        }
        Expr::Column { field, .. } => {
            h.update(&[2]);
            hash_field_ref(h, field);
        }
        Expr::Parameter { index, .. } => {
            h.update(&[3]);
            h.update(&(*index as u64).to_le_bytes());
        }
        Expr::BinaryOp { op, lhs, rhs, .. } => {
            h.update(&[4]);
            hash_str(h, &format!("{op:?}"));
            hash_expr(h, lhs);
            hash_expr(h, rhs);
        }
        Expr::UnaryOp { op, operand, .. } => {
            h.update(&[5]);
            hash_str(h, &format!("{op:?}"));
            hash_expr(h, operand);
        }
        Expr::Cast { inner, target, .. } => {
            h.update(&[6]);
            hash_str(h, &format!("{target:?}"));
            hash_expr(h, inner);
        }
        Expr::FunctionCall { name, args, .. } => {
            h.update(&[7]);
            hash_str(h, &name.to_ascii_lowercase());
            h.update(&(args.len() as u64).to_le_bytes());
            for arg in args {
                hash_expr(h, arg);
            }
        }
        Expr::Case {
            branches, else_, ..
        } => {
            h.update(&[8]);
            h.update(&(branches.len() as u64).to_le_bytes());
            for (c, v) in branches {
                hash_expr(h, c);
                hash_expr(h, v);
            }
            match else_ {
                Some(e) => {
                    h.update(&[1]);
                    hash_expr(h, e);
                }
                None => {
                    h.update(&[0]);
                }
            }
        }
        Expr::IsNull {
            operand, negated, ..
        } => {
            h.update(&[9, u8::from(*negated)]);
            hash_expr(h, operand);
        }
        Expr::InList {
            target,
            values,
            negated,
            ..
        } => {
            h.update(&[10, u8::from(*negated)]);
            hash_expr(h, target);
            h.update(&(values.len() as u64).to_le_bytes());
            for v in values {
                hash_expr(h, v);
            }
        }
        Expr::Between {
            target,
            low,
            high,
            negated,
            ..
        } => {
            h.update(&[11, u8::from(*negated)]);
            hash_expr(h, target);
            hash_expr(h, low);
            hash_expr(h, high);
        }
        Expr::Subquery { query, .. } => {
            h.update(&[12]);
            hash_str(h, &format!("{:?}", query.query));
        }
        Expr::WindowFunctionCall {
            name, args, window, ..
        } => {
            h.update(&[13]);
            hash_str(h, &name.to_ascii_lowercase());
            h.update(&(args.len() as u64).to_le_bytes());
            for arg in args {
                hash_expr(h, arg);
            }
            hash_str(h, &format!("{window:?}"));
        }
    }
}

fn hash_filter(h: &mut blake3::Hasher, filter: &Filter) {
    match filter {
        Filter::Compare { field, op, value } => {
            h.update(&[1]);
            hash_field_ref(h, field);
            hash_str(h, &format!("{op:?}"));
            hash_value(h, value);
        }
        Filter::CompareFields { left, op, right } => {
            h.update(&[2]);
            hash_field_ref(h, left);
            hash_str(h, &format!("{op:?}"));
            hash_field_ref(h, right);
        }
        Filter::CompareExpr { lhs, op, rhs } => {
            h.update(&[3]);
            hash_expr(h, lhs);
            hash_str(h, &format!("{op:?}"));
            hash_expr(h, rhs);
        }
        Filter::And(a, b) => {
            h.update(&[4]);
            hash_filter(h, a);
            hash_filter(h, b);
        }
        Filter::Or(a, b) => {
            h.update(&[5]);
            hash_filter(h, a);
            hash_filter(h, b);
        }
        Filter::Not(inner) => {
            h.update(&[6]);
            hash_filter(h, inner);
        }
        Filter::IsNull(field) => {
            h.update(&[7]);
            hash_field_ref(h, field);
        }
        Filter::IsNotNull(field) => {
            h.update(&[8]);
            hash_field_ref(h, field);
        }
        Filter::In { field, values } => {
            h.update(&[9]);
            hash_field_ref(h, field);
            h.update(&(values.len() as u64).to_le_bytes());
            for v in values {
                hash_value(h, v);
            }
        }
        Filter::Between { field, low, high } => {
            h.update(&[10]);
            hash_field_ref(h, field);
            hash_value(h, low);
            hash_value(h, high);
        }
        Filter::Like { field, pattern } => {
            h.update(&[11]);
            hash_field_ref(h, field);
            hash_str(h, pattern);
        }
        Filter::StartsWith { field, prefix } => {
            h.update(&[12]);
            hash_field_ref(h, field);
            hash_str(h, prefix);
        }
        Filter::EndsWith { field, suffix } => {
            h.update(&[13]);
            hash_field_ref(h, field);
            hash_str(h, suffix);
        }
        Filter::Contains { field, substring } => {
            h.update(&[14]);
            hash_field_ref(h, field);
            hash_str(h, substring);
        }
    }
}

fn hash_projection(h: &mut blake3::Hasher, proj: &Projection) {
    match proj {
        Projection::All => {
            h.update(&[1]);
        }
        Projection::Column(col) => {
            h.update(&[2]);
            hash_str(h, col);
        }
        Projection::Alias(col, alias) => {
            h.update(&[3]);
            hash_str(h, col);
            hash_str(h, alias);
        }
        Projection::Function(name, args) => {
            h.update(&[4]);
            hash_str(h, &name.to_ascii_lowercase());
            h.update(&(args.len() as u64).to_le_bytes());
            for arg in args {
                hash_projection(h, arg);
            }
        }
        Projection::Expression(filter, alias) => {
            h.update(&[5]);
            hash_filter(h, filter);
            hash_opt_str(h, alias.as_deref());
        }
        Projection::Field(field, alias) => {
            h.update(&[6]);
            hash_field_ref(h, field);
            hash_opt_str(h, alias.as_deref());
        }
        Projection::Window {
            name,
            args,
            window,
            alias,
        } => {
            h.update(&[7]);
            hash_str(h, &name.to_ascii_lowercase());
            h.update(&(args.len() as u64).to_le_bytes());
            for arg in args {
                hash_projection(h, arg);
            }
            hash_str(h, &format!("{window:?}"));
            hash_opt_str(h, alias.as_deref());
        }
    }
}

fn hash_order_by(h: &mut blake3::Hasher, clause: &OrderByClause) {
    hash_field_ref(h, &clause.field);
    h.update(&[u8::from(clause.ascending), u8::from(clause.nulls_first)]);
    match &clause.expr {
        Some(expr) => {
            h.update(&[1]);
            hash_expr(h, expr);
        }
        None => {
            h.update(&[0]);
        }
    }
}

/// Hash the semantic AST of `query` while ignoring source `Span` byte offsets so
/// whitespace/formatting differences normalize identically while preserving exact
/// bound parameter values and injected RLS predicates.
fn hash_table_query(h: &mut blake3::Hasher, query: &TableQuery) {
    h.update(b"b84a:tq:v1:");
    hash_str(h, &query.table);
    hash_opt_str(h, query.alias.as_deref());
    h.update(&[u8::from(query.distinct)]);

    h.update(&(query.select_items.len() as u64).to_le_bytes());
    for item in &query.select_items {
        match item {
            SelectItem::Wildcard => {
                h.update(&[0]);
            }
            SelectItem::Expr { expr, alias } => {
                h.update(&[1]);
                hash_expr(h, expr);
                hash_opt_str(h, alias.as_deref());
            }
        }
    }

    h.update(&(query.columns.len() as u64).to_le_bytes());
    for col in &query.columns {
        hash_projection(h, col);
    }

    match &query.where_expr {
        Some(expr) => {
            h.update(&[1]);
            hash_expr(h, expr);
        }
        None => {
            h.update(&[0]);
        }
    }
    match &query.filter {
        Some(filter) => {
            h.update(&[1]);
            hash_filter(h, filter);
        }
        None => {
            h.update(&[0]);
        }
    }

    h.update(&(query.group_by_exprs.len() as u64).to_le_bytes());
    for expr in &query.group_by_exprs {
        hash_expr(h, expr);
    }
    h.update(&(query.group_by.len() as u64).to_le_bytes());
    for col in &query.group_by {
        hash_str(h, col);
    }

    match &query.having_expr {
        Some(expr) => {
            h.update(&[1]);
            hash_expr(h, expr);
        }
        None => {
            h.update(&[0]);
        }
    }
    match &query.having {
        Some(filter) => {
            h.update(&[1]);
            hash_filter(h, filter);
        }
        None => {
            h.update(&[0]);
        }
    }

    h.update(&(query.order_by.len() as u64).to_le_bytes());
    for o in &query.order_by {
        hash_order_by(h, o);
    }

    match query.limit {
        Some(lim) => {
            h.update(&[1]);
            h.update(&lim.to_le_bytes());
        }
        None => {
            h.update(&[0]);
        }
    }
    match query.offset {
        Some(off) => {
            h.update(&[1]);
            h.update(&off.to_le_bytes());
        }
        None => {
            h.update(&[0]);
        }
    }

    h.update(&(query.distinct_on.len() as u64).to_le_bytes());
    for expr in &query.distinct_on {
        hash_expr(h, expr);
    }

    h.update(&(query.grouping_sets.len() as u64).to_le_bytes());
    for set in &query.grouping_sets {
        h.update(&(set.len() as u64).to_le_bytes());
        for expr in set {
            hash_expr(h, expr);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::RedDBOptions;
    use crate::auth::{Role, UserId};
    use crate::runtime::execution_context::{
        clear_current_auth_identity, clear_current_connection_id, clear_current_tenant,
        set_current_auth_principal, set_current_connection_id, set_current_tenant,
    };
    use crate::runtime::query_budget::RequestCancellation;
    use std::sync::atomic::AtomicBool;
    use std::sync::Barrier;

    fn extract_i64(res: &crate::runtime::RuntimeQueryResult, col: &str) -> i64 {
        match res.result.records[0].get(col) {
            Some(Value::Integer(n)) | Some(Value::BigInt(n)) => *n,
            Some(Value::Float(f)) => *f as i64,
            other => panic!("expected numeric '{col}', got {other:?}"),
        }
    }

    fn seed_metrics_table(rt: &RedDBRuntime, table: &str, rows: usize) {
        rt.execute_query("SET CONFIG runtime.result_cache.enabled = false")
            .expect("disable result cache");
        rt.execute_query(&format!(
            "CREATE TABLE {table} (id INT PRIMARY KEY, region TEXT, tenant_id TEXT, amount INT)"
        ))
        .expect("create table");
        for chunk_start in (0..rows).step_by(100) {
            let end = (chunk_start + 100).min(rows);
            let vals = (chunk_start..end)
                .map(|i| {
                    let region = if i % 2 == 0 { "us" } else { "eu" };
                    let tenant = if i % 3 == 0 { "t1" } else { "t2" };
                    format!("({}, '{region}', '{tenant}', 10)", i + 1)
                })
                .collect::<Vec<_>>()
                .join(",");
            rt.execute_query(&format!(
                "INSERT INTO {table} (id, region, tenant_id, amount) VALUES {vals}"
            ))
            .expect("seed rows");
        }
    }

    #[test]
    fn b84a_default_off_set_config_validation_boot_reload_and_metrics() {
        let dir = tempfile::tempdir().expect("tempdir");
        let db_path = dir.path().join("b84a_cfg.rdb");
        let make_opts = || RedDBOptions::persistent(&db_path).with_memory_budget(64 * 1024 * 1024);

        {
            let rt = RedDBRuntime::with_options(make_opts()).expect("open");
            let coord = coordinator_for_store(&rt.db().store());
            assert_eq!(
                coord.mode(),
                DashboardDedupeMode::Off,
                "dashboard dedupe must default to OFF"
            );

            // Invalid modes must be rejected BEFORE persistence.
            for bad in ["'on'", "'true'", "'invalid'", "''", "1", "true"] {
                let err = rt
                    .execute_query(&format!(
                        "SET CONFIG {DASHBOARD_DEDUPE_MODE_CONFIG_KEY} = {bad}"
                    ))
                    .expect_err("invalid mode must fail");
                assert!(
                    matches!(err, RedDBError::Query(_)),
                    "expected Query error for {bad}, got {err:?}"
                );
            }
            assert_eq!(
                rt.db().store().get_config(DASHBOARD_DEDUPE_MODE_CONFIG_KEY),
                None,
                "invalid SET CONFIG must never persist"
            );

            // OFF mode executes with zero shared hits.
            seed_metrics_table(&rt, "off_tbl", 40);
            let r = rt
                .execute_query("SELECT COUNT(*) AS n, SUM(amount) AS s FROM off_tbl")
                .expect("off agg");
            assert_eq!(extract_i64(&r, "n"), 40);
            assert_eq!(extract_i64(&r, "s"), 400);
            assert_eq!(coord.metrics_snapshot().shared_hits_total, 0);

            // Switch to 'shadow' and verify /metrics rendering.
            rt.execute_query(&format!(
                "SET CONFIG {DASHBOARD_DEDUPE_MODE_CONFIG_KEY} = 'shadow'"
            ))
            .expect("set shadow");
            assert_eq!(coord.mode(), DashboardDedupeMode::Shadow);
            let mut metrics_body = String::new();
            rt.execution_admission()
                .render_gate_metrics(&mut metrics_body);
            assert!(metrics_body.contains("reddb_dashboard_dedupe_mode 1"));
            assert!(metrics_body.contains("reddb_dashboard_dedupe_physical_executions_total "));
            assert!(metrics_body.contains("reddb_dashboard_dedupe_shared_hits_total "));
            assert!(metrics_body.contains("reddb_dashboard_dedupe_shadow_proposed_total "));
            assert!(metrics_body.contains("reddb_dashboard_dedupe_discards_total "));
            assert!(metrics_body.contains("reddb_dashboard_dedupe_bypassed_total "));

            // Switch to 'enabled' and checkpoint for cold boot reload.
            rt.execute_query(&format!(
                "SET CONFIG {DASHBOARD_DEDUPE_MODE_CONFIG_KEY} = 'enabled'"
            ))
            .expect("set enabled");
            assert_eq!(coord.mode(), DashboardDedupeMode::Enabled);
            rt.checkpoint().expect("checkpoint");
        }

        // Reopen: persisted 'enabled' mode reloads cleanly.
        let rt = RedDBRuntime::with_options(make_opts()).expect("reopen");
        let coord = coordinator_for_store(&rt.db().store());
        assert_eq!(
            coord.mode(),
            DashboardDedupeMode::Enabled,
            "persisted enabled mode must reload on boot"
        );
        let mut metrics_body = String::new();
        rt.execution_admission()
            .render_gate_metrics(&mut metrics_body);
        assert!(metrics_body.contains("reddb_dashboard_dedupe_mode 2"));
    }

    #[test]
    fn b84a_same_cut_concurrent_dedupe_enabled_vs_shadow_exact_parity() {
        let rt = Arc::new(
            RedDBRuntime::with_options(
                RedDBOptions::in_memory().with_memory_budget(64 * 1024 * 1024),
            )
            .expect("runtime"),
        );
        seed_metrics_table(&rt, "dash_orders", 200);
        let sql = "SELECT region, COUNT(*) AS n, SUM(amount) AS s FROM dash_orders GROUP BY region ORDER BY region";
        let expected = rt.execute_query(sql).expect("oracle").result;

        let coord = coordinator_for_store(&rt.db().store());

        // 1. ENABLED mode: 8 simultaneous identical aggregate queries -> 1 physical + 7 shared hits.
        rt.execute_query(&format!(
            "SET CONFIG {DASHBOARD_DEDUPE_MODE_CONFIG_KEY} = 'enabled'"
        ))
        .expect("enable dedupe");
        let release = Arc::new((Mutex::new(false), Condvar::new()));
        let leader_entered = Arc::new((Mutex::new(false), Condvar::new()));
        {
            let release = Arc::clone(&release);
            let leader_entered = Arc::clone(&leader_entered);
            coord.set_test_leader_hook(Some(Arc::new(move || {
                {
                    let mut entered = leader_entered.0.lock();
                    *entered = true;
                    leader_entered.1.notify_all();
                }
                let mut open = release.0.lock();
                while !*open {
                    release.1.wait(&mut open);
                }
            })));
        }

        let before = coord.metrics_snapshot();
        let mut handles = Vec::new();
        // Spawn leader first so it deterministically registers the in-flight slot.
        {
            let rt = Arc::clone(&rt);
            handles.push(std::thread::spawn(move || {
                rt.execute_query(sql).expect("leader")
            }));
        }
        {
            let mut entered = leader_entered.0.lock();
            if !*entered {
                let res = leader_entered
                    .1
                    .wait_for(&mut entered, Duration::from_secs(5));
                assert!(
                    *entered && !res.timed_out(),
                    "baseline leader must enter in-flight dedupe hook (not bypass)"
                );
            }
        }
        // Spawn 7 followers while leader holds the in-flight slot.
        let follower_start = Arc::new(Barrier::new(8));
        for _ in 0..7 {
            let rt = Arc::clone(&rt);
            let barrier = Arc::clone(&follower_start);
            handles.push(std::thread::spawn(move || {
                barrier.wait();
                rt.execute_query(sql).expect("follower")
            }));
        }
        follower_start.wait();
        // Give followers a brief moment to enter wait on the Condvar before releasing leader.
        std::thread::sleep(Duration::from_millis(25));
        {
            let mut open = release.0.lock();
            *open = true;
            release.1.notify_all();
        }
        for h in handles {
            let res = h.join().expect("thread join");
            assert_eq!(res.result.columns, expected.columns);
            assert_eq!(res.result.records.len(), expected.records.len());
            for (got, exp) in res.result.records.iter().zip(expected.records.iter()) {
                assert_eq!(got.get("region"), exp.get("region"));
                assert_eq!(got.get("n"), exp.get("n"));
                assert_eq!(got.get("s"), exp.get("s"));
            }
        }
        let after_enabled = coord.metrics_snapshot();
        assert_eq!(
            after_enabled.physical_executions_total - before.physical_executions_total,
            1,
            "8 concurrent identical queries in enabled mode must execute physically once"
        );
        assert_eq!(
            after_enabled.shared_hits_total - before.shared_hits_total,
            7,
            "7 concurrent followers in enabled mode must hit shared in-flight result"
        );
        assert_eq!(after_enabled.active_inflight, 0);

        // 2. SHADOW mode: 8 simultaneous identical aggregate queries -> 8 physical + shadow_proposed >= 7 + 0 shared hits.
        rt.execute_query(&format!(
            "SET CONFIG {DASHBOARD_DEDUPE_MODE_CONFIG_KEY} = 'shadow'"
        ))
        .expect("shadow dedupe");
        let release2 = Arc::new((Mutex::new(false), Condvar::new()));
        let leader_entered2 = Arc::new((Mutex::new(false), Condvar::new()));
        {
            let release2 = Arc::clone(&release2);
            let leader_entered2 = Arc::clone(&leader_entered2);
            coord.set_test_leader_hook(Some(Arc::new(move || {
                {
                    let mut entered = leader_entered2.0.lock();
                    *entered = true;
                    leader_entered2.1.notify_all();
                }
                let mut open = release2.0.lock();
                while !*open {
                    release2.1.wait(&mut open);
                }
            })));
        }

        let before_shadow = coord.metrics_snapshot();
        let mut shadow_handles = Vec::new();
        {
            let rt = Arc::clone(&rt);
            shadow_handles.push(std::thread::spawn(move || {
                rt.execute_query(sql).expect("shadow leader")
            }));
        }
        {
            let mut entered = leader_entered2.0.lock();
            while !*entered {
                leader_entered2.1.wait(&mut entered);
            }
        }
        for _ in 0..7 {
            let rt = Arc::clone(&rt);
            shadow_handles.push(std::thread::spawn(move || {
                rt.execute_query(sql).expect("shadow follower")
            }));
        }
        // Wait until all 7 shadow followers have independently completed while leader is still held!
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while coord.metrics_snapshot().shadow_proposed_total - before_shadow.shadow_proposed_total
            < 7
        {
            assert!(
                std::time::Instant::now() < deadline,
                "shadow followers must not wait on leader"
            );
            std::thread::sleep(Duration::from_millis(5));
        }
        {
            let mut open = release2.0.lock();
            *open = true;
            release2.1.notify_all();
        }
        for h in shadow_handles {
            let res = h.join().expect("shadow join");
            assert_eq!(res.result.records.len(), expected.records.len());
        }
        coord.set_test_leader_hook(None);
        let after_shadow = coord.metrics_snapshot();
        assert_eq!(
            after_shadow.physical_executions_total - before_shadow.physical_executions_total,
            8,
            "shadow mode must execute all 8 queries independently"
        );
        assert_eq!(
            after_shadow.shared_hits_total - before_shadow.shared_hits_total,
            0,
            "shadow mode must never share results"
        );
        assert!(
            after_shadow.shadow_proposed_total - before_shadow.shadow_proposed_total >= 7,
            "shadow mode must record >= 7 proposed sharing opportunities"
        );
        assert_eq!(after_shadow.active_inflight, 0);
    }

    #[test]
    fn b84a_eight_way_negative_isolation_controls_zero_cross_scope_leaks() {
        let rt = Arc::new(
            RedDBRuntime::with_options(
                RedDBOptions::in_memory().with_memory_budget(64 * 1024 * 1024),
            )
            .expect("runtime"),
        );
        rt.execute_query("SET CONFIG runtime.result_cache.enabled = false")
            .expect("disable result cache");
        rt.execute_query(&format!(
            "SET CONFIG {DASHBOARD_DEDUPE_MODE_CONFIG_KEY} = 'enabled'"
        ))
        .expect("enable dedupe");
        rt.execute_query(
            "CREATE TABLE iso_tbl (id INT PRIMARY KEY, region TEXT, tenant_id TEXT, secret_code TEXT MASKED WITH REDACT, amount INT)",
        )
        .expect("create iso_tbl");
        rt.execute_query(
            "INSERT INTO iso_tbl (id, region, tenant_id, secret_code, amount) VALUES \
             (1, 'us', 't1', 'ALPHA', 10), \
             (2, 'us', 't2', 'BETA', 20), \
             (3, 'eu', 't1', 'GAMMA', 30), \
             (4, 'eu', 't2', 'DELTA', 40)",
        )
        .expect("seed iso_tbl");
        rt.execute_query("ALTER TABLE iso_tbl ENABLE ROW LEVEL SECURITY")
            .expect("enable rls");
        rt.execute_query(
            "CREATE POLICY tenant_iso ON iso_tbl FOR SELECT USING (tenant_id = CURRENT_TENANT())",
        )
        .expect("create rls policy");

        let coord = coordinator_for_store(&rt.db().store());
        let start_hits = coord.metrics_snapshot().shared_hits_total;

        // Hold a baseline leader in-flight on (region='us', tenant='t1', alice Reader) while
        // running every single one of the 8 negative isolation controls concurrently!
        let release = Arc::new((Mutex::new(false), Condvar::new()));
        let leader_entered = Arc::new((Mutex::new(false), Condvar::new()));
        let hold_once = Arc::new(AtomicBool::new(true));
        {
            let release = Arc::clone(&release);
            let leader_entered = Arc::clone(&leader_entered);
            let hold_once = Arc::clone(&hold_once);
            coord.set_test_leader_hook(Some(Arc::new(move || {
                if !hold_once.swap(false, Ordering::AcqRel) {
                    return;
                }
                {
                    let mut entered = leader_entered.0.lock();
                    *entered = true;
                    leader_entered.1.notify_all();
                }
                let mut open = release.0.lock();
                while !*open {
                    release.1.wait(&mut open);
                }
            })));
        }

        let base_sql = "SELECT COUNT(*) AS n, SUM(amount) AS s FROM iso_tbl WHERE region = $1";
        let leader_rt = Arc::clone(&rt);
        let leader_handle = std::thread::spawn(move || {
            set_current_connection_id(101);
            set_current_tenant("t1".to_string());
            set_current_auth_principal(UserId::platform("alice".to_string()), Role::Read);
            let res = leader_rt
                .execute_query_with_params(base_sql, &[Value::text("us")])
                .expect("baseline leader");
            clear_current_auth_identity();
            clear_current_tenant();
            clear_current_connection_id();
            res
        });

        {
            let mut entered = leader_entered.0.lock();
            if !*entered {
                let res = leader_entered
                    .1
                    .wait_for(&mut entered, Duration::from_secs(5));
                assert!(
                    *entered && !res.timed_out(),
                    "baseline leader must enter in-flight dedupe hook (not bypass)"
                );
            }
        }

        // (a) Different parameter value ('eu' vs 'us'): must NOT hit leader.
        set_current_connection_id(102);
        set_current_tenant("t1".to_string());
        set_current_auth_principal(UserId::platform("alice".to_string()), Role::Read);
        let r_param = rt
            .execute_query_with_params(base_sql, &[Value::text("eu")])
            .expect("param eu");
        assert_eq!(extract_i64(&r_param, "s"), 30);

        // (b) Different tenant ('t2' vs 't1'): must NOT hit leader.
        set_current_tenant("t2".to_string());
        let r_tenant = rt
            .execute_query_with_params(base_sql, &[Value::text("us")])
            .expect("tenant t2");
        assert_eq!(extract_i64(&r_tenant, "s"), 20);

        // (c) Different principal/role (bob Admin vs alice Reader, same tenant 't1' & param 'us').
        set_current_tenant("t1".to_string());
        set_current_auth_principal(UserId::platform("bob".to_string()), Role::Admin);
        let r_role = rt
            .execute_query_with_params(base_sql, &[Value::text("us")])
            .expect("role bob admin");
        assert_eq!(extract_i64(&r_role, "s"), 10);

        // (d) Masking policy difference: Reader sees masked secret_code, Admin sees unmasked.
        set_current_auth_principal(UserId::platform("alice".to_string()), Role::Read);
        let r_mask_reader = rt
            .execute_query("SELECT MIN(secret_code) AS sc FROM iso_tbl WHERE region = 'us'")
            .expect("masked reader");
        set_current_auth_principal(UserId::platform("bob".to_string()), Role::Admin);
        let r_mask_admin = rt
            .execute_query("SELECT MIN(secret_code) AS sc FROM iso_tbl WHERE region = 'us'")
            .expect("unmasked admin");
        assert_ne!(
            r_mask_reader.result.records[0].get("sc"),
            r_mask_admin.result.records[0].get("sc"),
            "masked Reader and unmasked Admin must see distinct values"
        );

        // (g) Explicit BEGIN transaction (same tenant 't1', alice Reader, param 'us'): must bypass!
        set_current_connection_id(103);
        set_current_tenant("t1".to_string());
        set_current_auth_principal(UserId::platform("alice".to_string()), Role::Read);
        let bypassed_before_tx = coord.metrics_snapshot().bypassed_total;
        rt.execute_query("BEGIN").expect("begin");
        let r_tx = rt
            .execute_query_with_params(base_sql, &[Value::text("us")])
            .expect("in-tx agg");
        assert_eq!(extract_i64(&r_tx, "s"), 10);
        rt.execute_query("ROLLBACK").expect("rollback");
        assert!(
            coord.metrics_snapshot().bypassed_total > bypassed_before_tx,
            "explicit BEGIN transaction must bypass dashboard dedupe"
        );

        // (h) Volatile expressions (NOW() / GEN_RANDOM_UUID() / RANDOM()): must bypass!
        set_current_connection_id(104);
        let bypassed_before_vol = coord.metrics_snapshot().bypassed_total;
        let _ = rt
            .execute_query("SELECT COUNT(*) AS n, MAX(NOW()) AS t FROM iso_tbl")
            .expect("volatile NOW()");
        let _ = rt
            .execute_query("SELECT COUNT(*) AS n, MAX(GEN_RANDOM_UUID()) AS u FROM iso_tbl")
            .expect("volatile GEN_RANDOM_UUID()");
        assert!(sql_text_has_volatile_token(
            "SELECT COUNT(*), AVG(RANDOM()) FROM iso_tbl"
        ));
        assert!(
            coord.metrics_snapshot().bypassed_total >= bypassed_before_vol + 2,
            "volatile NOW() and GEN_RANDOM_UUID() queries must bypass dashboard dedupe"
        );

        // (e) Post-write snapshot/generation cut: commit a transactional INSERT (stamping
        // xmin > leader snapshot.xid) for (us, t1) while leader is held on the older cut ->
        // new reader sees updated sum (10 + 500 = 510) and NEVER hits old leader, while the
        // older leader still observes its pinned cut (n=1, s=10)!
        clear_current_auth_identity();
        clear_current_tenant();
        set_current_connection_id(105);
        rt.execute_query("BEGIN").expect("begin post-cut tx");
        rt.execute_query(
            "INSERT INTO iso_tbl (id, region, tenant_id, secret_code, amount) VALUES (5, 'us', 't1', 'EPSILON', 500)",
        )
        .expect("insert post-cut row");
        rt.execute_query("COMMIT").expect("commit post-cut tx");
        set_current_tenant("t1".to_string());
        set_current_auth_principal(UserId::platform("alice".to_string()), Role::Read);
        let r_post_write = rt
            .execute_query_with_params(base_sql, &[Value::text("us")])
            .expect("post-write agg");
        assert_eq!(extract_i64(&r_post_write, "s"), 510);

        // Release baseline leader before DDL (ALTER TABLE requires an exclusive table lock
        // while the baseline SELECT holds IntentShared), and confirm (a)-(e),(g),(h) had 0 hits!
        clear_current_auth_identity();
        clear_current_tenant();
        clear_current_connection_id();
        {
            let mut open = release.0.lock();
            *open = true;
            release.1.notify_all();
        }
        let r_leader = leader_handle.join().expect("leader join");
        assert_eq!(extract_i64(&r_leader, "n"), 1);
        assert_eq!(extract_i64(&r_leader, "s"), 10);

        // (f) DDL/schema epoch change: ALTER TABLE bumps ddl_epoch & contract version;
        // verify the pre-DDL key never collides with post-DDL execution (0 shared hits).
        let ddl_before = rt.ddl_epoch();
        rt.execute_query("ALTER TABLE iso_tbl ADD COLUMN extra_tag TEXT")
            .expect("alter table");
        assert!(
            rt.ddl_epoch() > ddl_before,
            "ALTER TABLE must advance ddl_epoch"
        );
        set_current_connection_id(106);
        set_current_tenant("t1".to_string());
        set_current_auth_principal(UserId::platform("alice".to_string()), Role::Read);
        let r_post_ddl = rt
            .execute_query_with_params(base_sql, &[Value::text("us")])
            .expect("post-ddl agg");
        assert_eq!(extract_i64(&r_post_ddl, "s"), 510);
        clear_current_auth_identity();
        clear_current_tenant();
        clear_current_connection_id();

        coord.set_test_leader_hook(None);
        let end_snap = coord.metrics_snapshot();
        assert_eq!(
            end_snap.shared_hits_total, start_hits,
            "all 8 negative isolation controls must produce ZERO shared hits"
        );
        assert_eq!(end_snap.active_inflight, 0);
    }

    #[test]
    fn b84a_concurrent_same_table_writes_anti_livelock_and_valid_prefix_sums() {
        let rt = Arc::new(
            RedDBRuntime::with_options(
                RedDBOptions::in_memory().with_memory_budget(64 * 1024 * 1024),
            )
            .expect("runtime"),
        );
        seed_metrics_table(&rt, "live_tbl", 50);
        rt.execute_query(&format!(
            "SET CONFIG {DASHBOARD_DEDUPE_MODE_CONFIG_KEY} = 'enabled'"
        ))
        .expect("enable dedupe");
        let coord = coordinator_for_store(&rt.db().store());
        let before = coord.metrics_snapshot();

        let stop_writer = Arc::new(AtomicBool::new(false));
        let writes_done = Arc::new(AtomicU64::new(0));
        let writer_rt = Arc::clone(&rt);
        let stop_clone = Arc::clone(&stop_writer);
        let writes_clone = Arc::clone(&writes_done);
        let writer = std::thread::spawn(move || {
            let mut next_id = 51i64;
            while !stop_clone.load(Ordering::Acquire) {
                writer_rt
                    .execute_query(&format!(
                        "INSERT INTO live_tbl (id, region, tenant_id, amount) VALUES ({next_id}, 'us', 't1', 10)"
                    ))
                    .expect("concurrent write");
                next_id += 1;
                writes_clone.fetch_add(1, Ordering::Release);
                std::thread::sleep(Duration::from_millis(2));
            }
        });

        // Run 4 waves of 8 concurrent aggregate readers while continuous writes land on live_tbl.
        let sql = "SELECT COUNT(*) AS n, SUM(amount) AS s FROM live_tbl";
        for _wave in 0..4 {
            let barrier = Arc::new(Barrier::new(8));
            let mut readers = Vec::new();
            for _ in 0..8 {
                let rt = Arc::clone(&rt);
                let b = Arc::clone(&barrier);
                readers.push(std::thread::spawn(move || {
                    b.wait();
                    let res = rt.execute_query(sql).expect("concurrent agg read");
                    (extract_i64(&res, "n"), extract_i64(&res, "s"))
                }));
            }
            for r in readers {
                let (n, s) = r.join().expect("reader join");
                assert!(n >= 50, "prefix count must be >= initial 50, got {n}");
                assert_eq!(s, n * 10, "exact prefix sum invariant s == n * 10");
            }
        }

        stop_writer.store(true, Ordering::Release);
        writer.join().expect("writer join");
        assert!(
            writes_done.load(Ordering::Acquire) > 0,
            "writer must have committed concurrent writes during reader waves"
        );

        let final_rows = 50 + writes_done.load(Ordering::Acquire) as i64;
        let final_res = rt.execute_query(sql).expect("final agg");
        assert_eq!(extract_i64(&final_res, "n"), final_rows);
        assert_eq!(extract_i64(&final_res, "s"), final_rows * 10);

        let after = coord.metrics_snapshot();
        assert_eq!(
            after.discards_total - before.discards_total,
            0,
            "anti-livelock: concurrent same-table writes must never discard or abort active leaders"
        );
        assert_eq!(after.active_inflight, 0);
    }

    #[test]
    fn b84a_leader_cancellation_error_and_drop_raii_cleanup_zero_deadlock() {
        let rt = Arc::new(
            RedDBRuntime::with_options(
                RedDBOptions::in_memory().with_memory_budget(64 * 1024 * 1024),
            )
            .expect("runtime"),
        );
        seed_metrics_table(&rt, "cancel_tbl", 100);
        rt.execute_query(&format!(
            "SET CONFIG {DASHBOARD_DEDUPE_MODE_CONFIG_KEY} = 'enabled'"
        ))
        .expect("enable dedupe");
        let coord = coordinator_for_store(&rt.db().store());
        let sql = "SELECT COUNT(*) AS n, SUM(amount) AS s FROM cancel_tbl";

        // 1. Leader cancellation while follower waits: leader errors, follower wakes and succeeds!
        let before_cancel = coord.metrics_snapshot();
        let release = Arc::new((Mutex::new(false), Condvar::new()));
        let leader_entered = Arc::new((Mutex::new(false), Condvar::new()));
        let hold_once = Arc::new(AtomicBool::new(true));
        {
            let release = Arc::clone(&release);
            let leader_entered = Arc::clone(&leader_entered);
            let hold_once = Arc::clone(&hold_once);
            coord.set_test_leader_hook(Some(Arc::new(move || {
                if !hold_once.swap(false, Ordering::AcqRel) {
                    return;
                }
                {
                    let mut entered = leader_entered.0.lock();
                    *entered = true;
                    leader_entered.1.notify_all();
                }
                let mut open = release.0.lock();
                while !*open {
                    release.1.wait(&mut open);
                }
            })));
        }

        let cancel_token = RequestCancellation::new();
        let leader_cancel = cancel_token.clone();
        let leader_rt = Arc::clone(&rt);
        let leader_h = std::thread::spawn(move || {
            let _scope = leader_cancel.install();
            leader_rt.execute_query(sql)
        });
        {
            let mut entered = leader_entered.0.lock();
            if !*entered {
                let res = leader_entered
                    .1
                    .wait_for(&mut entered, Duration::from_secs(5));
                assert!(
                    *entered && !res.timed_out(),
                    "baseline leader must enter in-flight dedupe hook (not bypass)"
                );
            }
        }
        let follower_rt = Arc::clone(&rt);
        let follower_h = std::thread::spawn(move || follower_rt.execute_query(sql));
        std::thread::sleep(Duration::from_millis(25));
        cancel_token.cancel();
        {
            let mut open = release.0.lock();
            *open = true;
            release.1.notify_all();
        }
        let leader_res = leader_h.join().expect("leader join");
        assert!(
            matches!(leader_res, Err(RedDBError::QuotaExceeded(_))),
            "cancelled leader must observe QuotaExceeded, got {leader_res:?}"
        );
        let follower_res = follower_h
            .join()
            .expect("follower join")
            .expect("follower must NOT inherit leader cancellation");
        assert_eq!(extract_i64(&follower_res, "n"), 100);
        assert_eq!(extract_i64(&follower_res, "s"), 1000);
        let after_cancel = coord.metrics_snapshot();
        assert!(after_cancel.discards_total > before_cancel.discards_total);
        assert_eq!(after_cancel.active_inflight, 0);

        // 2. Leader panic / early RAII drop: wakes follower cleanly with zero leaked entries!
        let before_panic = coord.metrics_snapshot();
        let release2 = Arc::new((Mutex::new(false), Condvar::new()));
        let leader_entered2 = Arc::new((Mutex::new(false), Condvar::new()));
        let panic_once = Arc::new(AtomicBool::new(true));
        {
            let release2 = Arc::clone(&release2);
            let leader_entered2 = Arc::clone(&leader_entered2);
            let panic_once = Arc::clone(&panic_once);
            coord.set_test_leader_hook(Some(Arc::new(move || {
                if !panic_once.swap(false, Ordering::AcqRel) {
                    return;
                }
                {
                    let mut entered = leader_entered2.0.lock();
                    *entered = true;
                    leader_entered2.1.notify_all();
                }
                let mut open = release2.0.lock();
                while !*open {
                    release2.1.wait(&mut open);
                }
                panic!("simulated leader drop/panic");
            })));
        }
        let leader_rt2 = Arc::clone(&rt);
        let leader_h2 = std::thread::spawn(move || {
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                leader_rt2.execute_query(sql)
            }))
        });
        {
            let mut entered = leader_entered2.0.lock();
            while !*entered {
                leader_entered2.1.wait(&mut entered);
            }
        }
        let follower_rt2 = Arc::clone(&rt);
        let follower_h2 = std::thread::spawn(move || follower_rt2.execute_query(sql));
        std::thread::sleep(Duration::from_millis(25));
        {
            let mut open = release2.0.lock();
            *open = true;
            release2.1.notify_all();
        }
        assert!(leader_h2.join().expect("outer join").is_err());
        let follower_res2 = follower_h2
            .join()
            .expect("follower2 join")
            .expect("follower must recover cleanly after leader panic/drop");
        assert_eq!(extract_i64(&follower_res2, "n"), 100);
        let after_panic = coord.metrics_snapshot();
        assert!(after_panic.discards_total > before_panic.discards_total);
        assert_eq!(after_panic.active_inflight, 0);

        // 3. Genuine deterministic query error: propagates cleanly to both leader and follower with 0 leaks!
        let release3 = Arc::new((Mutex::new(false), Condvar::new()));
        let leader_entered3 = Arc::new((Mutex::new(false), Condvar::new()));
        let err_once = Arc::new(AtomicBool::new(true));
        {
            let release3 = Arc::clone(&release3);
            let leader_entered3 = Arc::clone(&leader_entered3);
            let err_once = Arc::clone(&err_once);
            coord.set_test_leader_hook(Some(Arc::new(move || {
                if !err_once.swap(false, Ordering::AcqRel) {
                    return;
                }
                {
                    let mut entered = leader_entered3.0.lock();
                    *entered = true;
                    leader_entered3.1.notify_all();
                }
                let mut open = release3.0.lock();
                while !*open {
                    release3.1.wait(&mut open);
                }
            })));
        }
        let err_sql = "SELECT SUM(amount / 0) AS bad FROM cancel_tbl";
        let leader_rt3 = Arc::clone(&rt);
        let leader_h3 = std::thread::spawn(move || leader_rt3.execute_query(err_sql));
        {
            let mut entered = leader_entered3.0.lock();
            while !*entered {
                leader_entered3.1.wait(&mut entered);
            }
        }
        let follower_rt3 = Arc::clone(&rt);
        let follower_h3 = std::thread::spawn(move || follower_rt3.execute_query(err_sql));
        std::thread::sleep(Duration::from_millis(25));
        {
            let mut open = release3.0.lock();
            *open = true;
            release3.1.notify_all();
        }
        assert!(leader_h3.join().expect("leader3 join").is_err());
        assert!(follower_h3.join().expect("follower3 join").is_err());

        coord.set_test_leader_hook(None);
        assert_eq!(coord.metrics_snapshot().active_inflight, 0);
    }
}
