//! Queue DDL and command execution

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use crate::auth::store::AccountWatch;
use crate::runtime::audit_log::{AuditAuthSource, AuditEvent, AuditFieldEscaper, Outcome};
use crate::runtime::impl_core::{
    clear_current_auth_identity, current_auth_identity, current_connection_id,
    set_current_auth_principal,
};
use crate::runtime::lock_order::ThisCollection;
use crate::runtime::queue_telemetry::NackOutcomeLabel;
use crate::storage::queue::QueueMode;
use crate::storage::unified::entity::{QueueMessageData, RowData};
use crate::storage::unified::store::publication_fence::PublicationFenceGuard;
use crate::storage::unified::store::RowPublication;
use crate::storage::unified::{Metadata, MetadataValue, UnifiedStore};
use crate::telemetry::operator_event::OperatorEvent;
use reddb_engine::query::runtime::filter::like_matches;

use super::*;

use super::execution_context::{fresh_current_snapshot, with_snapshot_bundle, SnapshotBundle};
use super::primary_queue_store::PrimaryQueueStore;
use super::queue_lifecycle::{QueueLifecycle, RetirementOutcome};
use super::queue_policies::KnownKey;
use super::vcs_queue::Access;
use crate::storage::queue::lifecycle::{
    QueueSide as LcQueueSide, QueueStore as _, QueueStoreError, QueueTxn,
};

/// Build a [`QueueLifecycle`] backed by a fresh [`PrimaryQueueStore`] for
/// the given `queue`, plus a `QueueTxn` bound to the live runtime
/// connection. The store inside the lifecycle and the standalone
/// [`PrimaryQueueStore`] returned for ack/nack lookups share the same
/// underlying [`UnifiedStore`] — calls against either are observable on
/// the other.
pub(super) fn runtime_lifecycle(
    runtime: &RedDBRuntime,
    queue: &str,
) -> (
    QueueLifecycle<PrimaryQueueStore>,
    PrimaryQueueStore,
    QueueTxn,
) {
    let primary_for_lookup = PrimaryQueueStore::new(runtime.clone());
    let primary_for_lifecycle = PrimaryQueueStore::new(runtime.clone());
    let txn = primary_for_lifecycle.new_txn();
    let cfg = primary_for_lifecycle.lifecycle_config(queue);
    (
        QueueLifecycle::new(primary_for_lifecycle, cfg)
            .with_telemetry(Arc::clone(&runtime.inner.queue_telemetry)),
        primary_for_lookup,
        txn,
    )
}

/// Slice C of PRD #718 — error surfaced to callers when the wait
/// registry is cancelled (server shutdown) while a `QUEUE READ … WAIT`
/// is parked. Kept as a plain `RedDBError::Query` so transports
/// inherit the message unchanged — there is no separate `Cancelled`
/// variant on the public error today.
pub(crate) const QUEUE_READ_WAIT_CANCELLED: &str =
    "QUEUE READ WAIT cancelled — server shutting down";

/// Slice B of PRD #718 — `red.config` key naming the maximum WAIT
/// budget the runtime will honour. Values above the cap are rejected
/// before any waiter is registered.
pub(crate) const QUEUE_MAX_WAIT_MS_CONFIG_KEY: &str = "queue.max_wait_ms";

/// Default cap when the operator has not set
/// [`QUEUE_MAX_WAIT_MS_CONFIG_KEY`] — 60 seconds, in milliseconds.
pub(crate) const QUEUE_MAX_WAIT_MS_DEFAULT: u64 = 60_000;

/// Outcome of the async live queue-wait edge ([`RedDBRuntime::redwire_queue_wait_json`],
/// issue #919). Carries the three non-error terminal states the RedWire
/// session maps to distinct frames, so a timeout never aliases an empty
/// delivery and a cancellation never aliases a timeout:
///   - `Delivered` → one `QueueEventPush` per message.
///   - `TimedOut`  → a distinct `QueueWaitTimeout` frame.
///   - `Cancelled` → a `StreamError` with the cancellation code.
///
/// A genuine runtime failure (bad queue, read error) stays an `Err` on
/// the surrounding `RedDBResult`.
#[derive(Debug)]
pub(crate) enum RedwireWaitOutcome {
    Delivered(Vec<crate::serde_json::Value>),
    TimedOut,
    Cancelled,
}

/// Who waits on a queue over RedWire. Every probe runs as this caller.
#[derive(Clone, Default)]
pub(crate) struct QueueCaller {
    pub(crate) auth_identity: Option<(String, crate::auth::Role)>,
    pub(crate) auth_principal: Option<crate::auth::UserId>,
    pub(crate) tenant: Option<String>,
    pub(crate) account: Option<AccountWatch>,
    #[cfg(not(target_family = "wasm"))]
    pub(crate) browser_login: Option<Arc<crate::auth::browser_token::VerifiedBrowserCredential>>,
}

impl QueueCaller {
    fn with_context<T>(&self, f: impl FnOnce() -> T) -> T {
        with_redwire_wait_context(&self.auth_identity, &self.auth_principal, &self.tenant, f)
    }

    /// Whether the login of the connection still stands.
    fn check_login(&self, _runtime: &RedDBRuntime) -> RedDBResult<()> {
        #[cfg(not(target_family = "wasm"))]
        if let Some(login) = &self.browser_login {
            _runtime
                .browser_token_authority()
                .ok_or(crate::auth::browser_token::BrowserTokenError::Unavailable)
                .and_then(|authority| authority.require_live(login, crate::auth::now_ms()))
                .map_err(|error| RedDBError::Query(error.to_string()))?;
        }
        check_waiting_account(&self.account)
    }
}

/// A wait keeps the role it started with, so it ends when the account changes.
fn check_waiting_account(account: &Option<AccountWatch>) -> RedDBResult<()> {
    if account.clone().is_some_and(|mut account| account.ended()) {
        return Err(RedDBError::Query(
            "permission denied: the user was removed or changed".to_string(),
        ));
    }
    Ok(())
}

/// Owned identity + request of one live queue wait, shared with the
/// blocking-pool probes so each runs under the session's auth/tenant
/// context regardless of which thread picks it up.
struct RedwireWaitProbe {
    queue: String,
    consumer: String,
    count: usize,
    caller: QueueCaller,
}

impl RedwireWaitProbe {
    fn with_context<T>(&self, f: impl FnOnce() -> T) -> T {
        self.caller.with_context(f)
    }

    fn resolve_group(&self, runtime: &RedDBRuntime, group: Option<&str>) -> RedDBResult<String> {
        self.with_context(|| {
            #[cfg(not(target_family = "wasm"))]
            let is_clustered = runtime.cluster_coordinator().is_some();
            #[cfg(target_family = "wasm")]
            let is_clustered = false;

            if is_clustered {
                let sql = match group {
                    Some(g) => format!(
                        "QUEUE READ {} GROUP {} CONSUMER {} COUNT 0",
                        self.queue, g, self.consumer
                    ),
                    None => format!(
                        "QUEUE READ {} CONSUMER {} COUNT 0",
                        self.queue, self.consumer
                    ),
                };
                let expr = reddb_rql::ast::QueryExpr::QueueCommand(
                    reddb_rql::ast::QueueCommand::GroupRead {
                        queue: self.queue.clone(),
                        group: group.map(str::to_string),
                        consumer: self.consumer.clone(),
                        count: 0,
                        wait_ms: None,
                    },
                );
                // Route validation through the cluster coordinator so the queue's
                // authoritative range owner checks privileges, queue existence,
                // and consumer group existence with zero message claim (`COUNT 0`).
                runtime.execute_prepared_query_clustered(&sql, expr)?;
                if let Some(g) = group {
                    return Ok(g.to_string());
                }
                let store = runtime.inner.db.snapshot().store();
                let config = load_queue_config(store.as_ref(), &self.queue);
                return Ok(match config.mode {
                    QueueMode::Work => WORK_DEFAULT_GROUP.to_string(),
                    QueueMode::Fanout => format!("{FANOUT_GROUP_PREFIX}{}", self.consumer),
                });
            }

            runtime.check_live_read(&self.queue, group, &self.consumer)?;
            let store = runtime.inner.db.snapshot().store();
            ensure_queue_exists(store.as_ref(), &self.queue)?;
            let config = load_queue_config(store.as_ref(), &self.queue);
            runtime.cached_resolve_read_group(
                store.as_ref(),
                &self.queue,
                group,
                &self.consumer,
                &config,
            )
        })
    }

    /// One arbitrated delivery probe (the same path as the synchronous
    /// `QUEUE READ`), plus the soonest future `available_at_ns` when nothing
    /// was deliverable (the park horizon for delayed messages, issue #722).
    fn read(
        &self,
        runtime: &RedDBRuntime,
        group: &str,
    ) -> RedDBResult<(
        Vec<crate::runtime::queue_lifecycle::DeliveredMessage>,
        Option<u64>,
    )> {
        self.caller.check_login(runtime)?;
        #[cfg(not(target_family = "wasm"))]
        let is_clustered = runtime.cluster_coordinator().is_some();
        #[cfg(target_family = "wasm")]
        let is_clustered = false;
        if is_clustered {
            return self.with_context(|| {
                let sql = format!(
                    "QUEUE READ {} GROUP {} CONSUMER {} COUNT {}",
                    self.queue, group, self.consumer, self.count
                );
                let expr = reddb_rql::ast::QueryExpr::QueueCommand(
                    reddb_rql::ast::QueueCommand::GroupRead {
                        queue: self.queue.clone(),
                        group: Some(group.to_string()),
                        consumer: self.consumer.clone(),
                        count: self.count,
                        wait_ms: None,
                    },
                );
                let qr = runtime.execute_prepared_query_clustered(&sql, expr)?;
                let mut delivered = Vec::with_capacity(qr.result.records.len());
                for rec in qr.result.records {
                    let msg_id = match rec.get("message_id") {
                        Some(Value::Text(s)) => parse_message_id(s)?.raw(),
                        Some(Value::UnsignedInteger(u)) => *u,
                        Some(Value::Integer(i)) if *i >= 0 => *i as u64,
                        _ => continue,
                    };
                    let delivery_id = match rec.get("delivery_id") {
                        Some(Value::Text(s)) => s.to_string(),
                        _ => String::new(),
                    };
                    let payload = rec.get("payload").cloned().unwrap_or(Value::Null);
                    let delivery_count = match rec.get("delivery_count") {
                        Some(Value::UnsignedInteger(u)) => *u as u32,
                        Some(Value::Integer(i)) if *i >= 0 => *i as u32,
                        _ => 1,
                    };
                    delivered.push(crate::runtime::queue_lifecycle::DeliveredMessage {
                        delivery_id,
                        message_id: msg_id,
                        payload,
                        consumer: self.consumer.clone(),
                        delivery_count,
                    });
                }
                Ok((delivered, None))
            });
        }
        #[cfg(test)]
        redwire_wait_probe_test_stall(&self.queue);
        self.with_context(|| {
            let delivered = runtime.group_read_arbitrated(
                &self.queue,
                group,
                &self.consumer,
                self.count,
                true,
            )?;
            let next_available_at_ns = if delivered.is_empty() {
                earliest_future_available_at(&runtime.inner.db.snapshot().store(), &self.queue)
            } else {
                None
            };
            Ok((delivered, next_available_at_ns))
        })
    }
}

/// Test hook: queues whose live-wait probes stall (bounded) on the blocking
/// pool, standing in for a storage call held up by a lock or slow I/O.
#[cfg(test)]
pub(crate) static REDWIRE_WAIT_PROBE_STALLS: std::sync::Mutex<Vec<(String, std::time::Instant)>> =
    std::sync::Mutex::new(Vec::new());

#[cfg(test)]
fn redwire_wait_probe_test_stall(queue: &str) {
    loop {
        let until = REDWIRE_WAIT_PROBE_STALLS
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .iter()
            .find(|(stalled, _)| stalled == queue)
            .map(|(_, until)| *until);
        match until {
            Some(until) if std::time::Instant::now() < until => {
                std::thread::sleep(std::time::Duration::from_millis(1))
            }
            _ => return,
        }
    }
}

/// Slice C of PRD #718 — scope key for the queue wait registry.
/// Today every connection in the process shares a single namespace;
/// the helper exists so multi-tenant scoping (e.g. tenant id) can be
/// threaded through later without touching every call site.
pub(super) fn queue_wait_scope() -> String {
    crate::runtime::impl_core::current_tenant().unwrap_or_default()
}

/// Adaptive remote-wake poll interval for clustered live queue waits and
/// credit-based `QueueSubscribe` streams. Because another cluster node may
/// push to the queue's range owner without firing this node's local
/// [`QueueWaitRegistry`], an empty claim backs off smoothly from 2 ms during
/// active traffic to 50 ms when idle instead of stalling for 5 seconds.
pub(crate) fn clustered_wait_poll_interval(consecutive_empty: u32) -> std::time::Duration {
    match consecutive_empty {
        0..=4 => std::time::Duration::from_millis(2),
        5..=19 => std::time::Duration::from_millis(5),
        20..=59 => std::time::Duration::from_millis(15),
        _ => std::time::Duration::from_millis(50),
    }
}

fn with_redwire_wait_context<T>(
    auth_identity: &Option<(String, crate::auth::Role)>,
    auth_principal: &Option<crate::auth::UserId>,
    tenant: &Option<String>,
    f: impl FnOnce() -> T,
) -> T {
    let previous_auth = current_auth_identity();
    let previous_principal = super::execution_context::current_auth_principal();
    let _tenant = super::execution_context::SessionTenantGuard::install(tenant.clone());
    match (auth_identity, auth_principal) {
        (Some((_, role)), Some(principal)) => set_current_auth_principal(principal.clone(), *role),
        _ => clear_current_auth_identity(),
    }
    let result = f();
    match (previous_auth, previous_principal) {
        (Some((_, role)), Some(principal)) => set_current_auth_principal(principal, role),
        _ => clear_current_auth_identity(),
    }
    result
}

/// Convert a lifecycle `QueueSide` view into the AST flavour we accept
/// from `QueueCommand` callers. Both enums are isomorphic but live in
/// different modules.
fn ast_side_to_lc(side: reddb_rql::ast::QueueSide) -> LcQueueSide {
    use reddb_rql::ast::QueueSide as Ast;
    match side {
        Ast::Left => LcQueueSide::Left,
        Ast::Right => LcQueueSide::Right,
    }
}

/// Map a `QueueStoreError` (returned by lifecycle methods) onto the
/// runtime-facing `RedDBError`.
fn map_qse(err: QueueStoreError) -> RedDBError {
    match err {
        QueueStoreError::UnknownDelivery(id) => RedDBError::NotFound(format!(
            "delivery_id '{id}' does not resolve to a live pending delivery"
        )),
        QueueStoreError::UnknownQueue(q) => RedDBError::NotFound(format!("queue '{q}' not found")),
        conflict @ QueueStoreError::Conflict(_) => RedDBError::Query(conflict.to_string()),
        QueueStoreError::NotRecorded => RedDBError::CommitUncertain {
            lsn: 0,
            detail: err.to_string(),
        },
    }
}

// ---------------------------------------------------------------------------
// Outbox metrics (exposed via /metrics)
// ---------------------------------------------------------------------------

/// Total event push attempts that failed (queue full or other error) and
/// triggered DLQ routing.
pub static EVENTS_DRAIN_RETRIES_TOTAL: AtomicU64 = AtomicU64::new(0);

/// Total events routed to the dead-letter queue.
pub static EVENTS_DLQ_TOTAL: AtomicU64 = AtomicU64::new(0);

/// Total events successfully enqueued to their target queue.
pub static EVENTS_ENQUEUED_TOTAL: AtomicU64 = AtomicU64::new(0);

pub(super) const QUEUE_META_COLLECTION: &str = "red.queue.meta";
pub(super) const KIND_QUEUE_PUSH_DEDUP: &str = "queue_push_dedup";
pub(super) const QUEUE_POSITION_CENTER: u64 = u64::MAX / 2;
const WORK_DEFAULT_GROUP: &str = "_work_default";
const FANOUT_GROUP_PREFIX: &str = "_fanout_";

#[derive(Debug, Clone)]
pub(super) struct QueueRuntimeConfig {
    pub(super) mode: QueueMode,
    pub(super) priority: bool,
    pub(super) max_size: Option<usize>,
    pub(super) ttl_ms: Option<u64>,
    pub(super) dlq: Option<String>,
    pub(super) max_attempts: u32,
    pub(super) lock_deadline_ms: u64,
    pub(super) in_flight_cap_per_group: u32,
    /// Default retry delay (issue #723) applied to NACK-requeued
    /// messages before they become re-deliverable. `None` keeps the
    /// pre-#723 immediate-requeue behaviour. Overridden per-failure by
    /// an authorized `NACK ... WITH DELAY <duration>`.
    pub(super) retry_delay_ms: Option<u64>,
    /// Queue-scoped push idempotency window. `None` means use the engine
    /// default from the RQL AST crate.
    pub(super) dedup_window_ms: Option<u64>,
    /// Consumer delivery-lease durability (`Durable` default, `Volatile` zero-fsync RAM leases).
    pub(super) lease_durability: reddb_rql::ast::QueueLeaseDurability,
}

pub(super) struct PreparedQueuePush<'a> {
    pub(super) entity: UnifiedEntity,
    pub(super) position: u64,
    pub(super) guard: Option<super::queue_hot_index::PushPositionGuard>,
    pub(super) admission: super::memory_admission::MemoryReservation<'a>,
}

#[derive(Debug, Clone)]
struct QueueGroupEntry {
    entity_id: EntityId,
    group: String,
}

#[derive(Debug, Clone)]
pub(super) struct QueuePendingEntry {
    pub(super) entity_id: EntityId,
    group: String,
    pub(super) message_id: EntityId,
    consumer: String,
    pub(super) delivered_at_ns: u64,
    pub(super) delivery_count: u32,
}

#[derive(Debug, Clone)]
pub(super) struct QueueAckEntry {
    entity_id: EntityId,
    group: String,
    pub(super) message_id: EntityId,
}

#[derive(Debug, Clone)]
pub(super) struct QueueMessageView {
    pub(super) id: EntityId,
    position: u64,
    priority: i32,
    pub(super) payload: Value,
    attempts: u32,
    pub(super) max_attempts: u32,
    enqueued_at_ns: u64,
    /// First-delivery instant for delayed messages (issue #722). `None`
    /// means immediate availability. Sourced from the
    /// `_available_at_ns` metadata field, populated on push.
    pub(super) available_at_ns: Option<u64>,
    /// Optional grouped-delivery ordering key, sourced from message metadata.
    pub(super) ordering_key: Option<String>,
}

impl QueueMessageView {
    /// Whether this message is currently deliverable. Messages whose
    /// `available_at_ns` lies in the future remain durable and
    /// inspectable but are filtered out of `QUEUE READ` / `QUEUE POP`
    /// projections.
    pub(super) fn is_available_now(&self) -> bool {
        match self.available_at_ns {
            Some(at) => at <= now_ns(),
            None => true,
        }
    }
}

impl RedDBRuntime {
    /// Execute a prepared `QueryExpr` with full Sharded Cluster coordinator
    /// interception (owner routing + quorum hot-mirror replication), falling
    /// back directly to [`Self::execute_prepared_query`] on Standalone and
    /// Primary-Replica runtimes.
    pub(crate) fn execute_prepared_query_clustered(
        &self,
        sql: &str,
        expr: reddb_rql::ast::QueryExpr,
    ) -> RedDBResult<RuntimeQueryResult> {
        #[cfg(not(target_family = "wasm"))]
        if let Some(cluster) = self.cluster_coordinator() {
            if let Some(cluster_result) =
                cluster.intercept_query_with_expr(sql, &[], Some(&expr), None, 0, false)?
            {
                return Ok(cluster_result);
            }
        }
        self.execute_prepared_query(sql, expr)
    }

    /// What a reader needs when its wait starts and again before each
    /// delivery, because its rights can change while it waits.
    fn check_live_read(&self, queue: &str, group: Option<&str>, consumer: &str) -> RedDBResult<()> {
        self.check_write(crate::runtime::write_gate::WriteKind::Delete)?;
        let read =
            reddb_rql::ast::QueryExpr::QueueCommand(reddb_rql::ast::QueueCommand::GroupRead {
                queue: queue.to_string(),
                group: group.map(str::to_string),
                consumer: consumer.to_string(),
                count: 0,
                wait_ms: None,
            });
        self.check_query_privilege(&read).map_err(RedDBError::Query)
    }

    /// The checks of a delivery for a subscription that has no credit left, so
    /// that it ends too when its caller loses the right to read.
    pub(crate) async fn redwire_queue_subscribe_check(
        &self,
        queue: &str,
        group: &str,
        consumer: &str,
        caller: QueueCaller,
    ) -> RedDBResult<()> {
        let runtime = self.clone();
        let (queue, group, consumer) = (queue.to_string(), group.to_string(), consumer.to_string());
        tokio::task::spawn_blocking(move || {
            caller.check_login(&runtime)?;
            caller.with_context(|| runtime.check_live_read(&queue, Some(&group), &consumer))
        })
        .await
        .map_err(|error| RedDBError::Internal(format!("queue access check failed: {error}")))?
    }

    /// One delivery probe through the normal `group_read` path, shared by
    /// the synchronous `QUEUE READ` and the RedWire live wait so both get the
    /// same arbitration: the batched fast path, then the #1371 per-queue read
    /// lock + publication lock so one available message is claimed by
    /// exactly one competing consumer. `live` re-reads under a fresh snapshot
    /// so each retry of a wait observes commits since the previous probe, and
    /// checks the caller's rights before it claims a message.
    pub(super) fn group_read_arbitrated(
        &self,
        queue: &str,
        group: &str,
        consumer: &str,
        count: usize,
        live: bool,
    ) -> RedDBResult<Vec<crate::runtime::queue_lifecycle::DeliveredMessage>> {
        if live {
            self.check_live_read(queue, Some(group), consumer)?;
        }
        if count == 0 {
            return Ok(Vec::new());
        }
        let runtime = self;
        let _row_policies =
            self.prepare_entity_policies(queue, &[reddb_rql::ast::PolicyAction::Select])?;
        super::vcs_queue::with_operation(runtime, &[queue], Access::Deliver, || {
            // WAIT is an autocommit live subscription: each retry must see
            // commits since the previous probe. Keep identity/tenant fixed
            // and restore the enclosing statement snapshot after the read.
            let _snapshot_guard = live
                .then(crate::runtime::impl_core::capture_current_snapshot)
                .flatten()
                .map(|mut context| {
                    context.snapshot = context.manager.fresh_read_snapshot();
                    crate::runtime::execution_context::CurrentSnapshotGuard::install(context)
                });
            let adapter = PrimaryQueueStore::new(runtime.clone());
            if let Some(delivered) = adapter
                .try_group_read_batched(queue, group, consumer, count)
                .map_err(map_qse)?
            {
                return Ok(delivered);
            }
            // #1371 — serialize concurrent group consumers on this queue so
            // a single available message is claimed (mark_pending) and
            // returned by exactly one consumer. Without this, woken
            // competing waiters all observe the message as available and
            // each delivers it (double-delivery across the wake-all).
            let read_lock = runtime
                .inner
                .rmw_locks
                .lock_for(queue, "__queue_group_read__");
            let _read_guard = read_lock.lock();
            // The fallback must also exclude prepared concurrent READs
            // between candidate selection and reservation.
            let store = runtime.inner.db.snapshot().store();
            let _publication = store.vault_publication_lock.lock();
            let (lifecycle, _ps, txn) = runtime_lifecycle(runtime, queue);
            lifecycle
                .group_read(&txn, queue, group, consumer, count)
                .map_err(map_qse)
        })
    }

    /// Slice C of PRD #718 — non-blocking `group_read` plus optional
    /// `WAIT <duration>` retry. When `wait_ms` is `None` this is the
    /// pre-slice-C synchronous read. When `Some`, an immediate empty
    /// projection parks the caller on the shared
    /// [`crate::runtime::queue_wait_registry::QueueWaitRegistry`] and
    /// retries on wake until the deadline. Timeout returns an empty
    /// projection (zero records, no error). Shutdown cancellation
    /// returns [`QUEUE_READ_WAIT_CANCELLED`].
    pub(super) fn group_read_with_optional_wait(
        &self,
        queue: &str,
        group: &str,
        consumer: &str,
        count: usize,
        wait_ms: Option<u64>,
    ) -> RedDBResult<Vec<crate::runtime::queue_lifecycle::DeliveredMessage>> {
        let account = wait_ms.and_then(|_| {
            let store = self.inner.auth_store.read().clone()?;
            let principal = crate::runtime::execution_context::current_auth_principal()?;
            store.follow_account(&principal, None)
        });
        let do_read = |runtime: &RedDBRuntime| {
            check_waiting_account(&account)?;
            runtime.group_read_arbitrated(queue, group, consumer, count, wait_ms.is_some())
        };

        let delivered = do_read(self)?;
        let Some(wait_ms) = wait_ms else {
            return Ok(delivered);
        };
        if !delivered.is_empty() {
            return Ok(delivered);
        }
        // Empty under WAIT: park on the registry. WAIT 0 collapses to
        // a single re-probe of the registry's current state — useful
        // for tests but the timeout path returns immediately.
        //
        // Telemetry (slice D / PRD #718 / #729): we record exactly one
        // `wait_started` increment at entry, and exactly one terminal
        // outcome increment + histogram observation at exit, for the
        // (scope, queue) labels. The histogram measures wall-clock
        // started→resolved across all re-park iterations of this call.
        let registry = self.queue_wait_registry();
        let scope = queue_wait_scope();
        let deadline = std::time::Instant::now() + std::time::Duration::from_millis(wait_ms);
        let telemetry = self.queue_telemetry();
        telemetry.record_wait_started(&scope, queue);
        let wait_start = std::time::Instant::now();
        let observe = |outcome: crate::runtime::queue_telemetry::WaitOutcomeLabel| {
            let elapsed_ms = wait_start.elapsed().as_millis().min(u128::from(u64::MAX)) as u64;
            telemetry.record_wait_outcome(&scope, queue, outcome, elapsed_ms);
        };
        loop {
            // Snapshot BEFORE the re-probe so a notify that fires
            // between the probe and the park bumps the generation and
            // wait_until returns Woken without ever blocking.
            let snapshot = registry.snapshot(&scope, queue);
            let delivered = do_read(self)?;
            if !delivered.is_empty() {
                observe(crate::runtime::queue_telemetry::WaitOutcomeLabel::Woken);
                return Ok(delivered);
            }
            if registry.is_cancelled() {
                observe(crate::runtime::queue_telemetry::WaitOutcomeLabel::Cancelled);
                return Err(RedDBError::Query(QUEUE_READ_WAIT_CANCELLED.to_string()));
            }
            if std::time::Instant::now() >= deadline {
                observe(crate::runtime::queue_telemetry::WaitOutcomeLabel::Timeout);
                return Ok(Vec::new());
            }
            // Issue #722: a delayed message becomes deliverable when its
            // `available_at_ns` passes, but the registry only wakes on
            // producer commits — a quiet queue with a future due-time
            // would otherwise sit on the condvar until the user budget
            // expired. Cap the park horizon at the soonest future
            // `available_at_ns` so the next loop iteration probes the
            // queue at-or-just-after the message becomes due. A
            // `Timeout` from the capped park is not the final answer; we
            // loop and re-probe before deciding the user budget is up.
            let park_deadline =
                match earliest_future_available_at(&self.inner.db.snapshot().store(), queue) {
                    Some(at_ns) => {
                        let now_ns = now_ns();
                        if at_ns <= now_ns {
                            // Already due; re-probe immediately.
                            deadline.min(std::time::Instant::now())
                        } else {
                            let wait_ns = at_ns - now_ns;
                            let due_instant = std::time::Instant::now()
                                + std::time::Duration::from_nanos(wait_ns);
                            deadline.min(due_instant)
                        }
                    }
                    None => deadline,
                };
            // Only the park itself is exempt from the execution watchdog
            // deadline; the probes above still count as work, so a wedged
            // read keeps degrading readiness.
            let parked = {
                let _parked = crate::runtime::execution_watchdog::park_current_execution();
                registry.wait_until(&snapshot, park_deadline)
            };
            match parked {
                crate::runtime::queue_wait_registry::WaitOutcome::Woken => continue,
                crate::runtime::queue_wait_registry::WaitOutcome::Timeout => {
                    // If this was the user-supplied deadline, give up;
                    // otherwise loop and re-probe (a delayed message may
                    // have just become due).
                    if std::time::Instant::now() >= deadline {
                        observe(crate::runtime::queue_telemetry::WaitOutcomeLabel::Timeout);
                        return Ok(Vec::new());
                    }
                    continue;
                }
                crate::runtime::queue_wait_registry::WaitOutcome::Cancelled => {
                    observe(crate::runtime::queue_telemetry::WaitOutcomeLabel::Cancelled);
                    return Err(RedDBError::Query(QUEUE_READ_WAIT_CANCELLED.to_string()));
                }
            }
        }
    }

    /// Issue #917 — async live-wait edge used by the RedWire session.
    ///
    /// Unlike [`group_read_with_optional_wait`](Self::group_read_with_optional_wait)
    /// (the synchronous HTTP/condvar caller), this parks on the
    /// registry's async wake head and never holds a blocking OS thread:
    /// the awaiting tokio worker is released back to the runtime for the
    /// wait duration. On every wake it re-probes the *normal* queue
    /// delivery path (`group_read`), so a delivered message is genuinely
    /// claimed, not merely observed. Returns the delivered messages
    /// rendered as JSON values (so the transport edge stays free of
    /// runtime queue types); [`RedwireWaitOutcome::TimedOut`] means the
    /// deadline elapsed without a delivery (issue #919 surfaces this as
    /// a distinct timeout frame rather than an empty push), and a
    /// cancellation surfaces as [`RedwireWaitOutcome::Cancelled`] — the
    /// async analogue of the sync path's [`QUEUE_READ_WAIT_CANCELLED`].
    /// A genuine runtime failure stays an `Err`.
    pub(crate) async fn redwire_queue_wait_json(
        &self,
        queue: &str,
        group: Option<&str>,
        consumer: &str,
        count: usize,
        wait_ms: u64,
        caller: QueueCaller,
    ) -> RedDBResult<RedwireWaitOutcome> {
        // The wait budget runs from the open, so a slow first probe or a
        // queued admission spends it like any other part of the wait.
        let deadline = std::time::Instant::now() + std::time::Duration::from_millis(wait_ms);
        let probe = Arc::new(RedwireWaitProbe {
            queue: queue.to_string(),
            consumer: consumer.to_string(),
            count,
            caller,
        });

        let resolved = {
            let probe = Arc::clone(&probe);
            let group = group.map(str::to_string);
            self.redwire_wait_blocking(deadline, move |runtime| {
                probe.resolve_group(runtime, group.as_deref())
            })
            .await?
        };
        let Some(group_owned) = resolved.transpose()? else {
            return Ok(RedwireWaitOutcome::TimedOut);
        };
        let group_owned: Arc<str> = Arc::from(group_owned);
        let group_ref: &str = &group_owned;

        let read = |probe: &Arc<RedwireWaitProbe>| {
            let probe = Arc::clone(probe);
            let group = Arc::clone(&group_owned);
            move |runtime: &RedDBRuntime| probe.read(runtime, &group)
        };

        let render = |delivered: Vec<crate::runtime::queue_lifecycle::DeliveredMessage>| {
            RedwireWaitOutcome::Delivered(
                delivered.into_iter().map(delivered_message_json).collect(),
            )
        };

        // Fast path: a message is already deliverable at open time.
        if let Some(probed) = self.redwire_wait_blocking(deadline, read(&probe)).await? {
            let (delivered, _) = probed?;
            if !delivered.is_empty() {
                return Ok(render(delivered));
            }
        }

        let registry = self.queue_wait_registry();
        let scope = probe.with_context(queue_wait_scope);
        let telemetry = self.queue_telemetry();
        telemetry.record_wait_started(&scope, queue);
        let wait_start = std::time::Instant::now();
        tracing::debug!(
            target: "reddb::redwire::queue_wait",
            queue,
            group = group_ref,
            consumer,
            count,
            wait_ms,
            scope = scope.as_str(),
            "redwire queue wait parked"
        );
        let observe = |outcome: crate::runtime::queue_telemetry::WaitOutcomeLabel| {
            let elapsed_ms = wait_start.elapsed().as_millis().min(u128::from(u64::MAX)) as u64;
            telemetry.record_wait_outcome(&scope, queue, outcome, elapsed_ms);
            tracing::debug!(
                target: "reddb::redwire::queue_wait",
                queue,
                group = group_ref,
                consumer,
                count,
                wait_ms,
                scope = scope.as_str(),
                outcome = outcome.as_str(),
                duration_ms = elapsed_ms,
                "redwire queue wait resolved"
            );
        };
        #[cfg(not(target_family = "wasm"))]
        let is_clustered = self.cluster_coordinator().is_some();
        #[cfg(target_family = "wasm")]
        let is_clustered = false;
        let mut consecutive_empty: u32 = 0;
        loop {
            // Register the async waiter (snapshot the generation) BEFORE
            // the re-probe so a notify landing between probe and park is
            // observed as a generation move rather than a lost wake.
            let waiter = registry.async_waiter(&scope, queue);
            // The probe touches storage (lease reclaim publishes to the WAL
            // under the vault publication lock), so it runs on the blocking
            // pool. A stalled probe can neither pin this tokio worker nor
            // hold the wait past its deadline.
            let Some(probed) = self.redwire_wait_blocking(deadline, read(&probe)).await? else {
                observe(crate::runtime::queue_telemetry::WaitOutcomeLabel::Timeout);
                return Ok(RedwireWaitOutcome::TimedOut);
            };
            let (delivered, next_available_at_ns) = probed?;
            if !delivered.is_empty() {
                observe(crate::runtime::queue_telemetry::WaitOutcomeLabel::Woken);
                return Ok(render(delivered));
            }
            if registry.is_cancelled() {
                observe(crate::runtime::queue_telemetry::WaitOutcomeLabel::Cancelled);
                return Ok(RedwireWaitOutcome::Cancelled);
            }
            if std::time::Instant::now() >= deadline {
                observe(crate::runtime::queue_telemetry::WaitOutcomeLabel::Timeout);
                return Ok(RedwireWaitOutcome::TimedOut);
            }
            let max_park_deadline = if is_clustered {
                let tick = clustered_wait_poll_interval(consecutive_empty);
                consecutive_empty = consecutive_empty.saturating_add(1);
                deadline.min(std::time::Instant::now() + tick)
            } else {
                deadline
            };
            let park_deadline = match next_available_at_ns {
                Some(at_ns) => {
                    let now_ns = now_ns();
                    if at_ns <= now_ns {
                        max_park_deadline.min(std::time::Instant::now())
                    } else {
                        let wait_ns = at_ns - now_ns;
                        let due_instant =
                            std::time::Instant::now() + std::time::Duration::from_nanos(wait_ns);
                        max_park_deadline.min(due_instant)
                    }
                }
                None => max_park_deadline,
            };
            // The async waiter (and its `Arc<Slot>` clone) is a local
            // dropped on every return below, so an expired or cancelled
            // wait releases its registry slot reference and frees the
            // tokio worker the moment this future resolves (AC #4).
            match registry.wait_until_async(&waiter, park_deadline).await {
                crate::runtime::queue_wait_registry::WaitOutcome::Woken => {
                    consecutive_empty = 0;
                    continue;
                }
                crate::runtime::queue_wait_registry::WaitOutcome::Timeout => {
                    if std::time::Instant::now() >= deadline {
                        observe(crate::runtime::queue_telemetry::WaitOutcomeLabel::Timeout);
                        return Ok(RedwireWaitOutcome::TimedOut);
                    }
                    continue;
                }
                crate::runtime::queue_wait_registry::WaitOutcome::Cancelled => {
                    observe(crate::runtime::queue_telemetry::WaitOutcomeLabel::Cancelled);
                    return Ok(RedwireWaitOutcome::Cancelled);
                }
            }
        }
    }

    /// Run one storage probe of the live queue wait on the blocking pool
    /// under the shared execution admission, bounded by the wait deadline.
    ///
    /// `Ok(None)` means the deadline elapsed first — while queued for a
    /// permit or while the probe ran. A probe still running at that point
    /// finishes on its own and releases its permit; should it have claimed
    /// a message meanwhile, the claim's lease expires and the message is
    /// redelivered (the same at-least-once path as a consumer that dies
    /// holding a delivery).
    async fn redwire_wait_blocking<T, F>(
        &self,
        deadline: std::time::Instant,
        probe: F,
    ) -> RedDBResult<Option<T>>
    where
        T: Send + 'static,
        F: FnOnce(&RedDBRuntime) -> T + Send + 'static,
    {
        use crate::transport::execution_admission::ExecutionAdmissionError;

        let now = std::time::Instant::now();
        if now >= deadline {
            return Ok(None);
        }
        let queue_deadline = now + self.execution_queue_timeout();
        let acquire_until = tokio::time::Instant::from_std(deadline.min(queue_deadline));
        let admission = self.execution_admission();
        let permit = match tokio::time::timeout_at(acquire_until, admission.acquire()).await {
            Ok(Ok(permit)) => permit,
            Ok(Err(ExecutionAdmissionError::QueueFull)) => {
                return Err(RedDBError::Query(
                    "execution_queue_full: engine execution queue is full; retryable=true"
                        .to_string(),
                ))
            }
            Ok(Err(ExecutionAdmissionError::Closed)) => {
                return Err(RedDBError::Query(
                    "execution_admission_closed: engine execution admission is unavailable"
                        .to_string(),
                ))
            }
            Err(_) if std::time::Instant::now() >= deadline => return Ok(None),
            Err(_) => {
                return Err(RedDBError::Query(
                    "execution_queue_timeout: deadline expired while waiting to execute; retryable=true"
                        .to_string(),
                ))
            }
        };
        let runtime = self.clone();
        let task = tokio::task::spawn_blocking(move || {
            let _permit = permit;
            probe(&runtime)
        });
        match tokio::time::timeout_at(tokio::time::Instant::from_std(deadline), task).await {
            Ok(Ok(value)) => Ok(Some(value)),
            Ok(Err(error)) => Err(RedDBError::Internal(format!(
                "queue wait probe task failed: {error}"
            ))),
            Err(_) => Ok(None),
        }
    }

    /// Reject a live queue-wait open whose requested budget exceeds the
    /// server's maximum wait cap (issue #919), mirroring the SQL
    /// `QUEUE READ … WAIT` cap (slice B of PRD #718). Returns the
    /// operator-actionable message (naming the `red.config` key and the
    /// active cap) when `wait_ms` is over the cap, or `Ok(())` to
    /// proceed. The transport calls this *before* spawning the wait
    /// task, so an over-cap request is refused with an explicit error
    /// and never parks — not silently shortened (AC #3).
    pub(crate) fn redwire_queue_wait_cap_check(&self, wait_ms: u64) -> Result<(), String> {
        let cap = self.config_u64(QUEUE_MAX_WAIT_MS_CONFIG_KEY, QUEUE_MAX_WAIT_MS_DEFAULT);
        if wait_ms > cap {
            Err(format!(
                "queue-wait WAIT {wait_ms}ms exceeds server cap {QUEUE_MAX_WAIT_MS_CONFIG_KEY} = {cap}ms"
            ))
        } else {
            Ok(())
        }
    }

    /// Validate privileges, queue existence, and consumer group once when a
    /// persistent RedWire `QueueSubscribe` stream opens (`M-11` Wave 3).
    pub(crate) async fn redwire_queue_subscribe_resolve(
        &self,
        queue: &str,
        group: &str,
        consumer: &str,
        max_batch: usize,
        caller: QueueCaller,
    ) -> RedDBResult<(String, String)> {
        let probe = Arc::new(RedwireWaitProbe {
            queue: queue.to_string(),
            consumer: consumer.to_string(),
            count: max_batch.max(1),
            caller,
        });
        let scope = probe.with_context(queue_wait_scope);
        let group_owned = group.to_string();
        let deadline = std::time::Instant::now() + self.execution_queue_timeout();
        let resolved = self
            .redwire_wait_blocking(deadline, move |runtime| {
                probe.resolve_group(runtime, Some(&group_owned))
            })
            .await?;
        let Some(res) = resolved else {
            return Err(RedDBError::Query(
                "queue subscribe timed out while resolving group".to_string(),
            ));
        };
        Ok((res?, scope))
    }

    /// Claim up to `count` messages for an active credit-based `QueueSubscribe`
    /// stream, returning raw [`DeliveredMessage`]s (zero JSON/UnifiedRecord
    /// overhead on Standalone/Primary-Replica) plus the earliest future
    /// delayed-message timestamp when empty.
    pub(crate) async fn redwire_queue_subscribe_claim(
        &self,
        queue: &str,
        group: &str,
        consumer: &str,
        count: usize,
        caller: QueueCaller,
    ) -> RedDBResult<(
        Vec<crate::runtime::queue_lifecycle::DeliveredMessage>,
        Option<u64>,
    )> {
        let probe = RedwireWaitProbe {
            queue: queue.to_string(),
            consumer: consumer.to_string(),
            count: count.clamp(1, 256),
            caller,
        };
        let group_owned = group.to_string();
        let deadline = std::time::Instant::now() + self.execution_queue_timeout();
        let probed = self
            .redwire_wait_blocking(deadline, move |runtime| probe.read(runtime, &group_owned))
            .await?;
        let Some(res) = probed else {
            return Ok((Vec::new(), None));
        };
        res
    }

    pub(crate) fn enqueue_event_payload(
        &self,
        queue: &str,
        payload: Value,
    ) -> RedDBResult<EntityId> {
        if super::delete_publication::event_writer(self).is_none() {
            return super::vcs_queue::with_operation(self, &[queue], Access::Write, || {
                self.enqueue_event_payload_inner(queue, payload)
            });
        }
        self.enqueue_event_payload_inner(queue, payload)
    }

    fn enqueue_event_payload_inner(&self, queue: &str, payload: Value) -> RedDBResult<EntityId> {
        let _event_snapshot = super::delete_publication::event_context(self)
            .map(super::execution_context::CurrentSnapshotGuard::install);
        let store = self.inner.db.snapshot().store();
        // Auto-create the queue if it does not exist yet.
        if store.get_collection(queue).is_none() {
            crate::runtime::impl_ddl::ensure_event_target_queue_pub(self, queue)?;
        }

        let config = load_queue_config(store.as_ref(), queue);

        // If the target queue has a max_size and is full, route to DLQ.
        if let Some(max_size) = config.max_size {
            // Warn at 80% capacity.
            let near_capacity = max_size.saturating_mul(8).div_ceil(10);
            if self.event_queue_holds(store.as_ref(), queue, near_capacity)? {
                if self.event_queue_holds(store.as_ref(), queue, max_size)? {
                    EVENTS_DRAIN_RETRIES_TOTAL.fetch_add(1, Ordering::Relaxed);
                    return self.route_event_to_outbox_dlq(queue, payload, "queue_full");
                }
                tracing::warn!(
                    queue = %queue,
                    max = max_size,
                    "event target queue near capacity"
                );
            }
        }

        let id = self.enqueue_event_payload_raw(store.as_ref(), queue, &config, payload)?;
        EVENTS_ENQUEUED_TOTAL.fetch_add(1, Ordering::Relaxed);
        Ok(id)
    }

    /// Whether an event queue holds at least `limit` messages. Unlike
    /// `QUEUE PUSH`, this also counts messages a policy hides from the writer.
    fn event_queue_holds(
        &self,
        store: &UnifiedStore,
        queue: &str,
        limit: usize,
    ) -> RedDBResult<bool> {
        match super::queue_storage_index::capacity_reached(self, queue, limit)? {
            Some(reached) => Ok(reached),
            None => Ok(load_queue_message_views(store, queue)?.len() >= limit),
        }
    }

    /// Route a failed event to `<queue>_outbox_dlq`, auto-creating it if needed.
    fn route_event_to_outbox_dlq(
        &self,
        queue: &str,
        payload: Value,
        reason: &str,
    ) -> RedDBResult<EntityId> {
        let dlq_name = format!("{queue}_outbox_dlq");
        EVENTS_DLQ_TOTAL.fetch_add(1, Ordering::Relaxed);

        crate::telemetry::operator_event::OperatorEvent::OutboxDlqActivated {
            queue: queue.to_string(),
            dlq: dlq_name.clone(),
            reason: reason.to_string(),
        }
        .emit_global();

        let store = self.inner.db.snapshot().store();
        if store.get_collection(&dlq_name).is_none() {
            crate::runtime::impl_ddl::ensure_event_target_queue_pub(self, &dlq_name)?;
        }
        let dlq_config = load_queue_config(store.as_ref(), &dlq_name);
        let id = self.enqueue_event_payload_raw(store.as_ref(), &dlq_name, &dlq_config, payload)?;
        EVENTS_ENQUEUED_TOTAL.fetch_add(1, Ordering::Relaxed);
        Ok(id)
    }

    /// Sends stored messages to the replicas. All of them are tried, also when an
    /// earlier one could not be sent: each is stored and needs its record.
    pub(super) fn send_stored_messages(&self, queue: &str, ids: &[EntityId]) -> RedDBResult<()> {
        let operation = crate::replication::cdc::ChangeOperation::Insert;
        let store = self.inner.db.snapshot().store();
        let mut sent = Ok(());
        for &id in ids {
            if super::vcs_queue::record_change(store.as_ref(), operation, queue, id) {
                continue;
            }
            let result = self.cdc_emit(operation, queue, id.raw(), "queue_message");
            sent = sent.and(result.map(|_| ()));
        }
        sent
    }

    /// Sends stored or removed rows of `red.queue.meta` to the replicas. Those of
    /// an operation on a versioned queue go out with the rest of it.
    pub(super) fn send_queue_meta(
        &self,
        operation: crate::replication::cdc::ChangeOperation,
        ids: &[EntityId],
    ) -> RedDBResult<()> {
        let store = self.inner.db.snapshot().store();
        if self.primary_replication().is_none()
            || super::vcs_queue::runtime(store.as_ref()).is_some()
        {
            return Ok(());
        }
        self.cdc_emit_batch_no_cache_invalidate(operation, QUEUE_META_COLLECTION, ids, "queue_meta")
            .map(|_| ())
    }

    /// Low-level event message insert — no size checks, no DLQ routing.
    fn enqueue_event_payload_raw(
        &self,
        store: &UnifiedStore,
        queue: &str,
        config: &QueueRuntimeConfig,
        payload: Value,
    ) -> RedDBResult<EntityId> {
        let event_xid = super::delete_publication::event_writer(self);
        let (positions, _push) = self.reserve_queue_positions(store, queue, QueueSide::Right, 1)?;
        let position = positions[0];
        let mut entity = UnifiedEntity::new(
            EntityId::new(0),
            EntityKind::QueueMessage {
                queue: queue.to_string(),
                position,
            },
            EntityData::QueueMessage(Box::new(QueueMessageData {
                payload,
                priority: None,
                enqueued_at_ns: now_ns(),
                attempts: 0,
                max_attempts: config.max_attempts,
                acked: false,
            })),
        );
        if let Some(xid) = self.write_xid(queue).or(event_xid) {
            entity.set_xmin(xid);
        }
        if let Some(epoch) = self.vcs_writer_epoch(queue)? {
            entity.set_branch_origin(epoch);
        }
        super::vcs_queue::stamp_entity(store, queue, &mut entity)?;
        // Keep the resident message and transient WAL copies inside the same
        // engine budget as the source mutation, including outbox/DLQ writers.
        let bytes = crate::storage::unified::memory_size::entity_bytes(&entity) as u64;
        let _admission = self.admit_non_evictable_growth(
            crate::storage::memory_pools::MemoryPool::SegmentArena,
            "enqueue event",
            bytes.saturating_mul(3),
        )?;
        let metadata = config.ttl_ms.map(queue_message_ttl_metadata);
        if event_xid.is_none() && self.queue_autocommit(store) {
            entity.id = store.next_entity_id();
            let id = entity.id;
            let stored = self.store_queue_rows(RowPublication {
                inserts: vec![(queue.to_string(), entity, metadata)],
                ..Default::default()
            })?;
            self.queue_hot_index().invalidate_messages(queue);
            stored.send()?;
            return Ok(id);
        }
        let id = store
            .insert_auto(queue, entity)
            .map_err(|err| RedDBError::Internal(err.to_string()))?;
        if let Some(metadata) = metadata {
            store
                .set_metadata(queue, id, metadata)
                .map_err(|err| RedDBError::Internal(err.to_string()))?;
        }
        self.send_stored_messages(queue, &[id])?;
        self.queue_hot_index().reload_ready(queue);
        self.invalidate_result_cache_for_table(queue);
        Ok(id)
    }

    pub fn execute_create_queue(
        &self,
        raw_query: &str,
        query: &CreateQueueQuery,
    ) -> RedDBResult<RuntimeQueryResult> {
        self.check_write(crate::runtime::write_gate::WriteKind::Ddl)?;
        if super::impl_ddl::is_system_schema_name(&query.name) {
            return Err(RedDBError::Query("system schema is read-only".to_string()));
        }
        if query.dlq.as_deref() == Some(query.name.as_str()) {
            return Err(RedDBError::Query(
                "dead-letter queue must be different from the source queue".to_string(),
            ));
        }

        let store = self.inner.db.snapshot().store();
        let exists = store.get_collection(&query.name).is_some();
        if exists {
            if query.if_not_exists {
                return Ok(RuntimeQueryResult::ok_message(
                    raw_query.to_string(),
                    &format!("queue '{}' already exists", query.name),
                    "create",
                ));
            }
            return Err(RedDBError::Query(format!(
                "queue '{}' already exists",
                query.name
            )));
        }
        self.refuse_name_of_a_view(&query.name)?;

        store
            .create_collection(&query.name)
            .map_err(|err| RedDBError::Internal(err.to_string()))?;
        super::queue_storage_index::prepare_queue(self, &query.name)?;
        if let Some(ttl_ms) = query.ttl_ms {
            self.inner
                .db
                .snapshot()
                .set_collection_default_ttl_ms(&query.name, ttl_ms);
        }
        self.inner
            .db
            .snapshot()
            .save_collection_contract(queue_collection_contract(
                &query.name,
                query.priority,
                query.ttl_ms,
            ))
            .map_err(|err| RedDBError::Internal(err.to_string()))?;
        let created_config = QueueRuntimeConfig {
            mode: query.mode,
            priority: query.priority,
            max_size: query.max_size,
            ttl_ms: query.ttl_ms,
            dlq: query.dlq.clone(),
            max_attempts: query.max_attempts,
            lock_deadline_ms: query.lock_deadline_ms,
            in_flight_cap_per_group: query.in_flight_cap_per_group,
            retry_delay_ms: query.retry_delay_ms,
            dedup_window_ms: query.dedup_window_ms,
            lease_durability: query.lease_durability,
        };
        let saved = self.store_queue_config(store.as_ref(), &query.name, &created_config);
        self.queue_hot_index().invalidate_queue(&query.name);
        saved?;
        if self.queue_hot_eligible(store.as_ref(), &query.name) {
            self.queue_hot_index()
                .set_config(&query.name, created_config);
        }

        if let Some(dlq) = &query.dlq {
            if store.get_collection(dlq).is_none()
                && super::ddl::polymorphic_resolver::create_if_missing(
                    &self.inner.db.snapshot(),
                    dlq,
                    crate::catalog::CollectionModel::Queue,
                )?
            {
                super::queue_storage_index::prepare_queue(self, dlq)?;
                self.inner
                    .db
                    .snapshot()
                    .save_collection_contract(queue_collection_contract(dlq, false, None))
                    .map_err(|err| RedDBError::Internal(err.to_string()))?;
            }
        }

        self.invalidate_result_cache();
        self.inner
            .db
            .snapshot()
            .persist_metadata()
            .map_err(|err| RedDBError::Internal(err.to_string()))?;
        // Issue #120 — feed the queue into the schema-vocabulary so
        // AskPipeline (#121) can resolve queue references. Queues
        // have an opaque payload column, so we expose `payload` and
        // (when configured) the DLQ partner as type-tag context.
        let mut type_tags = Vec::new();
        if let Some(dlq) = &query.dlq {
            type_tags.push(format!("dlq:{}", dlq));
        }
        self.schema_vocabulary_apply(
            crate::runtime::schema_vocabulary::DdlEvent::CreateCollection {
                collection: query.name.clone(),
                columns: vec!["payload".to_string()],
                type_tags,
                description: None,
            },
        );

        let mut msg = format!("queue '{}' created", query.name);
        msg.push_str(&format!(" (mode={})", query.mode.as_str()));
        if query.priority {
            msg.push_str(" (priority)");
        }
        if let Some(max_size) = query.max_size {
            msg.push_str(&format!(" (max_size={max_size})"));
        }
        if let Some(ttl_ms) = query.ttl_ms {
            msg.push_str(&format!(" (ttl={ttl_ms}ms)"));
        }
        if let Some(dlq) = &query.dlq {
            msg.push_str(&format!(
                " (dlq={dlq}, max_attempts={})",
                query.max_attempts
            ));
        }

        Ok(RuntimeQueryResult::ok_message(
            raw_query.to_string(),
            &msg,
            "create",
        ))
    }

    pub fn execute_alter_queue(
        &self,
        raw_query: &str,
        query: &AlterQueueQuery,
    ) -> RedDBResult<RuntimeQueryResult> {
        self.check_write(crate::runtime::write_gate::WriteKind::Ddl)?;
        let store = self.inner.db.snapshot().store();
        ensure_queue_exists(store.as_ref(), &query.name)?;

        let mut config = load_queue_config(store.as_ref(), &query.name);
        let mut summary: Vec<String> = Vec::new();

        if let Some(new_mode) = query.mode {
            let pending =
                load_pending_entries(store.as_ref(), &query.name, None, None).unwrap_or_default();
            if !pending.is_empty() {
                tracing::warn!(
                    queue = %query.name,
                    pending_count = pending.len(),
                    new_mode = %new_mode.as_str(),
                    "ALTER QUEUE SET MODE: {} in-flight messages will drain with old mode; \
                     new reads use {}",
                    pending.len(),
                    new_mode.as_str(),
                );
            }
            config.mode = new_mode;
            summary.push(format!("mode={}", new_mode.as_str()));
        }
        if let Some(max_attempts) = query.max_attempts {
            config.max_attempts = max_attempts;
            summary.push(format!("max_attempts={max_attempts}"));
        }
        if let Some(lock_deadline_ms) = query.lock_deadline_ms {
            config.lock_deadline_ms = lock_deadline_ms;
            summary.push(format!("lock_deadline_ms={lock_deadline_ms}"));
        }
        if let Some(in_flight_cap) = query.in_flight_cap_per_group {
            config.in_flight_cap_per_group = in_flight_cap;
            summary.push(format!("in_flight_cap_per_group={in_flight_cap}"));
        }
        if let Some(dlq) = &query.dlq {
            if dlq == &query.name {
                return Err(RedDBError::Query(
                    "dead-letter queue must be different from the source queue".to_string(),
                ));
            }
            config.dlq = Some(dlq.clone());
            summary.push(format!("dlq={dlq}"));
        }
        if let Some(retry_delay_ms) = query.retry_delay_ms {
            config.retry_delay_ms = if retry_delay_ms == 0 {
                None
            } else {
                Some(retry_delay_ms)
            };
            summary.push(format!("retry_delay_ms={retry_delay_ms}"));
        }
        if let Some(dedup_window_ms) = query.dedup_window_ms {
            config.dedup_window_ms = Some(dedup_window_ms);
            summary.push(format!("dedup_window_ms={dedup_window_ms}"));
        }
        if let Some(lease_durability) = query.lease_durability {
            config.lease_durability = lease_durability;
            summary.push(format!("lease_durability={}", lease_durability.as_str()));
        }

        let saved = self.store_queue_config(store.as_ref(), &query.name, &config);
        self.queue_hot_index().invalidate_queue(&query.name);
        saved?;
        if self.queue_hot_eligible(store.as_ref(), &query.name) {
            self.queue_hot_index()
                .set_config(&query.name, config.clone());
        }

        self.invalidate_result_cache();
        self.inner
            .db
            .snapshot()
            .persist_metadata()
            .map_err(|err| RedDBError::Internal(err.to_string()))?;

        Ok(RuntimeQueryResult::ok_message(
            raw_query.to_string(),
            &format!("queue '{}' altered: {}", query.name, summary.join(", ")),
            "alter",
        ))
    }

    pub fn execute_drop_queue(
        &self,
        raw_query: &str,
        query: &DropQueueQuery,
    ) -> RedDBResult<RuntimeQueryResult> {
        self.check_write(crate::runtime::write_gate::WriteKind::Drop)?;
        let locks = self.locks_to_change(&query.name);
        let _held = locks.lock();
        let store = self.inner.db.snapshot().store();
        self.vcs_reject_destructive_ddl(&query.name)?;
        if super::impl_ddl::is_system_schema_name(&query.name) {
            return Err(RedDBError::Query("system schema is read-only".to_string()));
        }
        if store.get_collection(&query.name).is_none() {
            if query.if_exists {
                return Ok(RuntimeQueryResult::ok_message(
                    raw_query.to_string(),
                    &format!("queue '{}' does not exist", query.name),
                    "drop",
                ));
            }
            return Err(RedDBError::NotFound(format!(
                "queue '{}' not found",
                query.name
            )));
        }
        let actual = crate::runtime::ddl::polymorphic_resolver::resolve(
            &query.name,
            &self.inner.db.snapshot(),
        )?;
        crate::runtime::ddl::polymorphic_resolver::ensure_model_match(
            crate::catalog::CollectionModel::Queue,
            actual,
        )?;

        self.publish_collection_drop(&query.name)?;
        store
            .drop_collection(&query.name)
            .map_err(|err| RedDBError::Internal(err.to_string()))?;
        self.inner
            .db
            .snapshot()
            .clear_collection_default_ttl_ms(&query.name);
        self.inner
            .db
            .snapshot()
            .remove_collection_contract(&query.name)
            .map_err(|err| RedDBError::Internal(err.to_string()))?;
        let deleted_meta_ids = remove_queue_metadata(store.as_ref(), &query.name);
        self.queue_hot_index().invalidate_queue(&query.name);
        self.invalidate_result_cache();
        self.inner
            .db
            .snapshot()
            .persist_metadata()
            .map_err(|err| RedDBError::Internal(err.to_string()))?;
        // Issue #120 — invalidate the schema-vocabulary entry.
        self.schema_vocabulary_apply(
            crate::runtime::schema_vocabulary::DdlEvent::DropCollection {
                collection: query.name.clone(),
            },
        );
        drop(_held);
        if self.primary_replication().is_some() && !deleted_meta_ids.is_empty() {
            self.cdc_emit_batch_no_cache_invalidate(
                crate::replication::cdc::ChangeOperation::Delete,
                QUEUE_META_COLLECTION,
                &deleted_meta_ids,
                "queue_meta",
            )?;
        }

        Ok(RuntimeQueryResult::ok_message(
            raw_query.to_string(),
            &format!("queue '{}' dropped", query.name),
            "drop",
        ))
    }

    fn create_queue_group(
        &self,
        store: &UnifiedStore,
        queue: &str,
        group: &str,
    ) -> RedDBResult<()> {
        self.store_queue_setting(store, Vec::new(), queue_group_fields(queue, group))
    }

    fn store_queue_config(
        &self,
        store: &UnifiedStore,
        queue: &str,
        config: &QueueRuntimeConfig,
    ) -> RedDBResult<()> {
        let old = queue_config_rows(store, queue)?;
        self.store_queue_setting(store, old, queue_config_fields(queue, config))
    }

    /// Replaces the `old` rows of a setting or a group with a new one.
    fn store_queue_setting(
        &self,
        store: &UnifiedStore,
        old: Vec<EntityId>,
        fields: HashMap<String, Value>,
    ) -> RedDBResult<()> {
        let insert = crate::replication::cdc::ChangeOperation::Insert;
        if !self.queue_autocommit(store) {
            for id in old {
                let _ = super::vcs_queue::delete_metadata(store, id);
            }
            let id = insert_meta_row(store, fields)?;
            self.cdc_emit(insert, QUEUE_META_COLLECTION, id.raw(), "queue_meta")?;
            return Ok(());
        }
        let row = new_meta_row(store, fields)?;
        let id = row.id;
        self.store_queue_rows(RowPublication {
            inserts: vec![(QUEUE_META_COLLECTION.to_string(), row, None)],
            deletes: old
                .into_iter()
                .map(|id| (QUEUE_META_COLLECTION.to_string(), id))
                .collect(),
            ..Default::default()
        })?
        .send()?;
        if self.primary_replication().is_none() {
            self.cdc_emit(insert, QUEUE_META_COLLECTION, id.raw(), "queue_meta")?;
        }
        Ok(())
    }

    fn queue_hot_eligible(&self, store: &UnifiedStore, queue: &str) -> bool {
        self.current_xid().is_none()
            && !UnifiedStore::deferred_store_wal_capture_active()
            && !self.is_rls_enabled(queue)
            && super::impl_core::capture_current_snapshot()
                .is_none_or(|snapshot| snapshot.branch.is_none())
            && super::vcs_queue::runtime(store).is_none()
    }

    pub(super) fn invalidate_queue_result_cache(&self, queue: &str) {
        self.invalidate_result_cache_for_table(queue);
        self.invalidate_result_cache_for_table(QUEUE_META_COLLECTION);
    }

    fn cached_queue_config(&self, store: &UnifiedStore, queue: &str) -> QueueRuntimeConfig {
        if self.queue_hot_eligible(store, queue) {
            self.queue_hot_index()
                .get_or_load_config(queue, || load_queue_config(store, queue))
        } else {
            load_queue_config(store, queue)
        }
    }

    fn cached_require_queue_group(
        &self,
        store: &UnifiedStore,
        queue: &str,
        group: &str,
    ) -> RedDBResult<()> {
        let eligible = self.queue_hot_eligible(store, queue);
        if eligible && self.queue_hot_index().has_known_group(queue, group) {
            return Ok(());
        }
        require_queue_group(store, queue, group)?;
        if eligible {
            self.queue_hot_index().record_known_group(queue, group);
        }
        Ok(())
    }

    fn cached_resolve_read_group(
        &self,
        store: &UnifiedStore,
        queue: &str,
        group: Option<&str>,
        consumer: &str,
        config: &QueueRuntimeConfig,
    ) -> RedDBResult<String> {
        let eligible = self.queue_hot_eligible(store, queue);
        if let Some(group) = group {
            self.cached_require_queue_group(store, queue, group)?;
            return Ok(group.to_string());
        }
        match config.mode {
            QueueMode::Work => {
                if eligible
                    && self
                        .queue_hot_index()
                        .has_known_group(queue, WORK_DEFAULT_GROUP)
                {
                    return Ok(WORK_DEFAULT_GROUP.to_string());
                }
                if !queue_group_exists(store, queue, WORK_DEFAULT_GROUP)? {
                    self.create_queue_group(store, queue, WORK_DEFAULT_GROUP)?;
                }
                if eligible {
                    self.queue_hot_index()
                        .record_known_group(queue, WORK_DEFAULT_GROUP);
                }
                Ok(WORK_DEFAULT_GROUP.to_string())
            }
            QueueMode::Fanout => {
                let fanout_group = format!("{FANOUT_GROUP_PREFIX}{consumer}");
                if eligible && self.queue_hot_index().has_known_group(queue, &fanout_group) {
                    return Ok(fanout_group);
                }
                if !queue_group_exists(store, queue, &fanout_group)? {
                    if self.current_xid().is_some() {
                        return Err(RedDBError::InvalidOperation(
                            "QUEUE READ implicit consumer-group creation is autocommit-only: create the consumer group outside an explicit BEGIN/ROLLBACK transaction"
                                .to_string(),
                        ));
                    }
                    self.create_queue_group(store, queue, &fanout_group)?;
                }
                if eligible {
                    self.queue_hot_index()
                        .record_known_group(queue, &fanout_group);
                }
                Ok(fanout_group)
            }
        }
    }

    /// Whether `added` more messages fit into the queue.
    fn check_queue_capacity(
        &self,
        store: &UnifiedStore,
        queue: &str,
        max_size: usize,
        added: usize,
    ) -> RedDBResult<()> {
        let threshold = max_size.saturating_sub(added).saturating_add(1);
        // Counting the messages takes longer with every waiting one. It isn't
        // needed while the queue has fewer rows than that, visible or not.
        let rows = store.get_collection(queue).map(|rows| rows.count());
        if added <= max_size && rows.is_some_and(|rows| rows < threshold) {
            return Ok(());
        }
        let full = added > max_size
            || match super::queue_storage_index::capacity_reached(self, queue, threshold)? {
                Some(full) => full,
                None => queue_capacity_reached_by_scan(self, store, queue, threshold)?,
            };
        if full {
            return Err(RedDBError::Query(format!(
                "queue '{queue}' is full (max_size={max_size})"
            )));
        }
        Ok(())
    }

    /// The last checks of an autocommit PUSH, for
    /// [`Self::store_queue_rows_unless`]. Other PUSHes can have stored a
    /// message since the first checks, or can be stored in the same write.
    /// `key` is the deduplication key, with the rows that the first look found.
    ///
    /// No one else can write while this runs, so it runs no query. Where only a
    /// query can tell, the first checks count for the size, and a key that
    /// somebody else has pushed since then is only reported.
    fn refuse_queue_push(
        &self,
        queue: &str,
        this: ThisCollection,
        key: Option<(&str, Vec<EntityId>)>,
        max_size: Option<usize>,
        added: usize,
    ) -> impl FnOnce(&UnifiedStore, &[RowPublication]) -> RedDBResult<Option<SameKey>> + Send + 'static
    {
        let max_size = max_size.filter(|_| !self.is_rls_enabled(queue));
        let report = key.is_some() && self.checks_queue_messages(queue);
        let checks = key.is_some() || max_size.is_some();
        let caller = checks.then(|| (self.clone(), super::execution_context::snapshot_bundle()));
        let queue = queue.to_string();
        let key = key.map(|(key, known)| (key.to_string(), known));
        move |store, previous| {
            if !this.is_still(store, &queue) {
                return Err(queue_not_found(&queue));
            }
            let Some((runtime, caller)) = caller else {
                return Ok(None);
            };
            with_snapshot_bundle(&caller, || {
                // The snapshot is from before the wait for this turn. It hides
                // a transaction that has committed in the meantime.
                if let Some(now) = fresh_current_snapshot() {
                    super::execution_context::set_current_snapshot(now);
                }
                let waiting = || previous.iter().flat_map(|rows| &rows.inserts);
                if let Some((dedup_key, known)) = &key {
                    let same_key = waiting().find_map(|(collection, entity, _)| {
                        let row = entity.data.as_row()?;
                        (collection == QUEUE_META_COLLECTION
                            && row_text(row, "kind").as_deref() == Some(KIND_QUEUE_PUSH_DEDUP)
                            && row_text(row, "queue").as_deref() == Some(queue.as_str())
                            && row_text(row, "dedup_key").as_deref() == Some(dedup_key.as_str()))
                        .then(|| row_u64(row, "message_id"))?
                    });
                    if report {
                        // One more row than the known ones is a new one.
                        let new = same_key.is_some()
                            || super::queue_storage_index::dedup_rows(
                                store,
                                &queue,
                                Some(dedup_key.as_str()),
                                now_ns(),
                                known.len() + 1,
                            )?
                            .iter()
                            .any(|(row, _)| !known.contains(row));
                        return Ok(new.then_some(SameKey::LookAgain));
                    }
                    if let Some(message) = same_key {
                        return Ok(Some(SameKey::Message(EntityId::new(message))));
                    }
                    if let Some(message) = find_queue_dedup(store, &queue, dedup_key, now_ns())? {
                        return Ok(Some(SameKey::Message(message)));
                    }
                }
                if let Some(max_size) = max_size {
                    let waiting = waiting().filter(|(name, _, _)| *name == queue).count();
                    runtime.check_queue_capacity(store, &queue, max_size, added + waiting)?;
                }
                Ok(None)
            })
        }
    }

    /// Share target policy, position reservation and admission between PUSH
    /// and dead-letter promotion. Hold both reservations through publication.
    pub(super) fn prepare_queue_push(
        &self,
        store: &UnifiedStore,
        queue: &str,
        config: &QueueRuntimeConfig,
        side: QueueSide,
        value: Value,
        priority: Option<i32>,
    ) -> RedDBResult<PreparedQueuePush<'_>> {
        if let Some(max_size) = config.max_size {
            self.check_queue_capacity(store, queue, max_size, 1)?;
        }

        let (positions, push_guard) = self.reserve_queue_positions(store, queue, side, 1)?;
        let position = positions[0];
        let mut entity = UnifiedEntity::new(
            EntityId::new(0),
            EntityKind::QueueMessage {
                queue: queue.to_string(),
                position,
            },
            EntityData::QueueMessage(Box::new(QueueMessageData {
                payload: value,
                priority,
                enqueued_at_ns: now_ns(),
                attempts: 0,
                max_attempts: config.max_attempts,
                acked: false,
            })),
        );
        // Phase 1.1 MVCC universal: stamp xmin so other
        // connections don't see this message until COMMIT.
        if let Some(xid) = self.write_xid(queue) {
            entity.set_xmin(xid);
        }
        super::vcs_queue::stamp_entity(store, queue, &mut entity)?;
        // As for event inserts, reserve resident/WAL payload overlap
        // before publishing either the message or its metadata.
        let bytes = crate::storage::unified::memory_size::entity_bytes(&entity) as u64;
        self.check_memory_line(queue, bytes)?;
        let admission = self.admit_non_evictable_growth(
            crate::storage::memory_pools::MemoryPool::SegmentArena,
            "queue push",
            bytes.saturating_mul(3),
        )?;
        Ok(PreparedQueuePush {
            entity,
            position,
            guard: push_guard,
            admission,
        })
    }

    /// Positions for new messages. The guard is for the time until they are
    /// stored; for the rest of an open transaction the index remembers them.
    pub(super) fn reserve_queue_positions(
        &self,
        store: &UnifiedStore,
        queue: &str,
        side: QueueSide,
        count: usize,
    ) -> RedDBResult<(Vec<u64>, Option<super::queue_hot_index::PushPositionGuard>)> {
        if count == 0 {
            return Ok((Vec::new(), None));
        }
        // A group gets nothing in front of the position that it has finished. With
        // such a group, the message goes to the end and every group gets it. No
        // ACK is published between this check and the reservation.
        let mut side = side;
        let _publication = if side == QueueSide::Left
            && self.cached_queue_config(store, queue).mode == QueueMode::Fanout
        {
            let publication = store.vault_publication_lock.lock();
            if !super::primary_queue_store::group_progress(store, queue)?.is_empty() {
                side = QueueSide::Right;
            }
            Some(publication)
        } else {
            None
        };
        let on_a_branch = super::vcs_queue::runtime(store).is_some()
            || super::impl_core::capture_current_snapshot()
                .is_some_and(|snapshot| snapshot.branch.is_some());
        if !on_a_branch {
            // The events of a DELETE appear with it, as if in a transaction.
            let unseen = self.current_xid().is_some()
                || super::delete_publication::event_writer(self).is_some();
            return self.queue_hot_index().reserve_positions(
                store,
                queue,
                ast_side_to_lc(side),
                count,
                unseen.then(current_connection_id),
                |read_progress| {
                    Ok(super::queue_hot_index::StoredPositions {
                        messages: seed_queue_position_bounds(store, queue)?,
                        finished: if read_progress {
                            super::primary_queue_store::finished_position(store, queue)?
                        } else {
                            None
                        },
                    })
                },
            );
        }
        let first = next_queue_position(store, queue, side)?;
        let mut out = Vec::with_capacity(count);
        for offset in 0..count {
            let pos = match side {
                QueueSide::Right => first.saturating_add(offset as u64),
                QueueSide::Left => first.saturating_sub(offset as u64),
            };
            out.push(pos);
        }
        Ok((out, None))
    }

    pub fn execute_queue_command(
        &self,
        raw_query: &str,
        cmd: &QueueCommand,
    ) -> RedDBResult<RuntimeQueryResult> {
        let answer = self.run_queue_command(raw_query, cmd);
        // "This message is gone", "the queue is empty", "this group exists":
        // an answer without a write of its own must stay true after a crash.
        let may_rest_on_others = match (&answer, cmd) {
            (Err(_), _) => true,
            (
                _,
                QueueCommand::Purge { .. }
                | QueueCommand::Move { .. }
                | QueueCommand::GroupCreate { .. },
            ) => true,
            (
                Ok(answer),
                QueueCommand::Pop { .. }
                | QueueCommand::GroupRead { .. }
                | QueueCommand::Claim { .. },
            ) => answer.result.records.is_empty(),
            _ => false,
        };
        if may_rest_on_others {
            self.wait_for_queued_log()?;
        }
        answer
    }

    fn wait_for_queued_log(&self) -> RedDBResult<()> {
        (self.db().store().wait_for_queued_log())
            .map_err(|error| RedDBError::Internal(error.to_string()))
    }

    fn run_queue_command(
        &self,
        raw_query: &str,
        cmd: &QueueCommand,
    ) -> RedDBResult<RuntimeQueryResult> {
        let queues = match cmd {
            QueueCommand::Move {
                source,
                destination,
                ..
            } => vec![source.as_str(), destination.as_str()],
            QueueCommand::Push { queue, .. }
            | QueueCommand::PushBatch { queue, .. }
            | QueueCommand::Pop { queue, .. }
            | QueueCommand::Peek { queue, .. }
            | QueueCommand::Len { queue }
            | QueueCommand::Purge { queue }
            | QueueCommand::GroupCreate { queue, .. }
            | QueueCommand::GroupSeek { queue, .. }
            | QueueCommand::GroupRead { queue, .. }
            | QueueCommand::Pending { queue, .. }
            | QueueCommand::Claim { queue, .. }
            | QueueCommand::Ack { queue, .. }
            | QueueCommand::AckBatch { queue, .. }
            | QueueCommand::Extend { queue, .. }
            | QueueCommand::Nack { queue, .. } => vec![queue.as_str()],
        };
        if self.current_xid().is_some()
            && !matches!(
                cmd,
                QueueCommand::Peek { .. } | QueueCommand::Len { .. } | QueueCommand::Pending { .. }
            )
        {
            let conn_id = current_connection_id();
            for q in &queues {
                self.queue_hot_index().mark_txn_dirty(conn_id, q);
            }
        }
        // READ owns a separate scope per probe, releasing its publication lock
        // before WAIT parks so a producer can make progress.
        if matches!(cmd, QueueCommand::GroupRead { .. }) {
            return self.execute_queue_command_inner(raw_query, cmd);
        }
        let _row_policies = self.prepare_queue_policies(cmd)?;
        let filled = self.fill_message_tenant(cmd);
        let cmd = filled.as_ref().unwrap_or(cmd);
        let access = match cmd {
            QueueCommand::Peek { .. } | QueueCommand::Len { .. } | QueueCommand::Pending { .. } => {
                Access::Read
            }
            QueueCommand::Pop { .. } | QueueCommand::Claim { .. } => Access::Deliver,
            _ => Access::Write,
        };
        super::vcs_queue::with_operation(self, &queues, access, || {
            self.execute_queue_command_inner(raw_query, cmd)
        })
    }

    fn execute_queue_command_inner(
        &self,
        raw_query: &str,
        cmd: &QueueCommand,
    ) -> RedDBResult<RuntimeQueryResult> {
        let is_read_only = matches!(
            cmd,
            QueueCommand::Peek { .. } | QueueCommand::Len { .. } | QueueCommand::Pending { .. }
        );
        if !is_read_only {
            // The others take messages out, also on an almost full disk.
            let puts_in = matches!(
                cmd,
                QueueCommand::Push { .. }
                    | QueueCommand::PushBatch { .. }
                    | QueueCommand::GroupCreate { .. }
                    | QueueCommand::Move { .. }
            );
            self.check_write(if puts_in {
                crate::runtime::write_gate::WriteKind::Dml
            } else {
                crate::runtime::write_gate::WriteKind::Delete
            })?;
        }
        let pushed = match cmd {
            QueueCommand::Push { value, .. } => std::slice::from_ref(value),
            QueueCommand::PushBatch { values, .. } => values.as_slice(),
            _ => &[],
        };
        let mut resolved;
        let cmd = if pushed
            .iter()
            .any(crate::storage::unified::store::secret_guard::has_plaintext_marker)
        {
            resolved = cmd.clone();
            self.resolve_crypto_sentinels(match &mut resolved {
                QueueCommand::Push { value, .. } => std::slice::from_mut(value),
                QueueCommand::PushBatch { values, .. } => values.as_mut_slice(),
                _ => &mut [],
            })?;
            &resolved
        } else {
            cmd
        };
        match cmd {
            QueueCommand::Push {
                queue,
                value,
                side,
                priority,
                key,
                available,
                dedup_key,
            } => {
                let store = self.inner.db.snapshot().store();
                let this = ensure_queue_exists(store.as_ref(), queue)?;
                let config = self.cached_queue_config(store.as_ref(), queue);
                if key.is_some() && config.priority {
                    return Err(RedDBError::Query(format!(
                        "ordering key is not supported on priority queue '{}'",
                        queue
                    )));
                }
                if priority.is_some() && !config.priority {
                    return Err(RedDBError::Query(format!(
                        "queue '{}' is not a priority queue",
                        queue
                    )));
                }
                self.check_queue_push(queue, [(value, *priority)], config.max_attempts)?;
                let mut known_rows = Vec::new();
                if let Some(dedup_key) = dedup_key.as_deref() {
                    let now = now_ns();
                    let expired = reclaim_expired_queue_dedup(store.as_ref(), queue, now)?;
                    // Replicas check the expiry too, so a key may stay longer there.
                    let _ = self.send_queue_meta(
                        crate::replication::cdc::ChangeOperation::Delete,
                        &expired,
                    );
                    match self.find_queue_duplicate(store.as_ref(), queue, dedup_key, now)? {
                        KnownKey::Duplicate(existing_id) => {
                            self.wait_for_queued_log()?;
                            return Ok(queue_push_answer(raw_query, queue, *side, existing_id));
                        }
                        KnownKey::Free { rows } => known_rows = rows,
                    }
                }
                let PreparedQueuePush {
                    mut entity,
                    position,
                    guard: push_guard,
                    admission,
                } = self.prepare_queue_push(
                    store.as_ref(),
                    queue,
                    &config,
                    *side,
                    value.clone(),
                    *priority,
                )?;
                // Resolve per-message availability (issue #722): DELAY is
                // relative to the push instant, AVAILABLE AT carries an
                // absolute unix-ms. Both collapse to a unix-ns timestamp
                // delivery paths compare against. `None` means immediate.
                let available_at_ns = available.map(|a| match a {
                    reddb_rql::ast::QueueAvailability::DelayMs(ms) => {
                        now_ns().saturating_add(ms.saturating_mul(1_000_000))
                    }
                    reddb_rql::ast::QueueAvailability::AtUnixMs(ms) => ms.saturating_mul(1_000_000),
                });
                let metadata = (config.ttl_ms.is_some()
                    || available_at_ns.is_some()
                    || key.is_some())
                .then(|| queue_message_metadata(config.ttl_ms, available_at_ns, key.as_deref()));
                let window_ms = config
                    .dedup_window_ms
                    .unwrap_or(reddb_rql::ast::DEFAULT_QUEUE_DEDUP_WINDOW_MS);
                let expires_at_ns = now_ns().saturating_add(window_ms.saturating_mul(1_000_000));
                let tenant = dedup_key
                    .as_ref()
                    .and_then(|_| self.queue_dedup_tenant(queue));
                let mut stored = None;
                let mut remembered = None;
                let id = if self.queue_autocommit(store.as_ref()) {
                    entity.id = store.next_entity_id();
                    let id = entity.id;
                    let mut rows = RowPublication {
                        inserts: vec![(queue.clone(), entity, metadata)],
                        ..Default::default()
                    };
                    if let Some(dedup_key) = dedup_key.as_deref() {
                        let row = new_meta_row(
                            store.as_ref(),
                            queue_dedup_fields(
                                queue,
                                dedup_key,
                                id,
                                expires_at_ns,
                                tenant.as_deref(),
                            ),
                        )?;
                        rows.inserts
                            .push((QUEUE_META_COLLECTION.to_string(), row, None));
                    }
                    let refuse = self.refuse_queue_push(
                        queue,
                        this,
                        dedup_key.as_deref().map(|key| (key, known_rows)),
                        config.max_size,
                        1,
                    );
                    // An open transaction with a push of the same key learns of
                    // this one at its COMMIT.
                    let pushed = dedup_key
                        .clone()
                        .map(|key| (self.snapshot_manager(), queue.clone(), tenant.clone(), key));
                    let refuse = move |store: &UnifiedStore, previous: &[RowPublication]| {
                        let refused = refuse(store, previous)?;
                        if let (None, Some((manager, queue, tenant, key))) = (&refused, &pushed) {
                            manager.note_committed_keys(
                                manager.allocate_committed_xid(),
                                QUEUE_META_COLLECTION,
                                [(queue.as_str(), tenant.as_deref(), key.as_str())],
                            );
                        }
                        Ok(refused)
                    };
                    match self.store_queue_rows_unless(rows, dedup_key.is_some(), refuse)? {
                        Ok(rows) => stored = Some(rows),
                        Err(SameKey::Message(existing_id)) => {
                            return Ok(queue_push_answer(raw_query, queue, *side, existing_id))
                        }
                        Err(SameKey::LookAgain) => {
                            drop((push_guard, admission));
                            let now = SnapshotBundle {
                                snapshot: fresh_current_snapshot(),
                                ..super::execution_context::snapshot_bundle()
                            };
                            return with_snapshot_bundle(&now, || {
                                self.execute_queue_command_inner(raw_query, cmd)
                            });
                        }
                    }
                    id
                } else {
                    let _publication = hold_queue(store.as_ref(), queue, &this)?;
                    let id = store
                        .insert_auto(queue, entity)
                        .map_err(|err| RedDBError::Internal(err.to_string()))?;
                    if let Some(dedup_key) = dedup_key.as_deref() {
                        let metadata_id = record_queue_dedup(
                            store.as_ref(),
                            queue,
                            dedup_key,
                            id,
                            expires_at_ns,
                            tenant.as_deref(),
                        )?;
                        remembered = Some(metadata_id);
                        self.stamp_xmin_if_in_txn(QUEUE_META_COLLECTION, metadata_id);
                        if self.current_xid().is_some() {
                            self.record_pending_queue_dedup(
                                current_connection_id(),
                                queue,
                                tenant.as_deref(),
                                dedup_key,
                                metadata_id,
                            );
                        } else {
                            // A versioned queue: a transaction of this one
                            // command, which holds the publication lock.
                            let manager = self.snapshot_manager();
                            let writer = self
                                .graph_insert_xid()
                                .unwrap_or_else(|| manager.allocate_committed_xid());
                            manager.note_committed_keys(
                                writer,
                                QUEUE_META_COLLECTION,
                                [(queue.as_str(), tenant.as_deref(), dedup_key)],
                            );
                        }
                    }
                    if let Some(metadata) = metadata {
                        store
                            .set_metadata(queue, id, metadata)
                            .map_err(|err| RedDBError::Internal(err.to_string()))?;
                    }
                    id
                };
                if self.queue_hot_eligible(store.as_ref(), queue) {
                    self.queue_hot_index().record_pushed(
                        queue,
                        &[(position, id.raw())],
                        available_at_ns.is_some(),
                        key.is_some(),
                    );
                }
                drop(push_guard);
                let sent = match stored {
                    Some(rows) => rows.send(),
                    None => self
                        .send_stored_messages(queue, &[id])
                        .and(self.send_queue_meta(
                            crate::replication::cdc::ChangeOperation::Insert,
                            remembered.as_slice(),
                        )),
                };
                // Slice C of PRD #718 — wake `QUEUE READ … WAIT` waiters.
                // Under autocommit this fires immediately; inside a txn
                // the wake is buffered and replayed on COMMIT (rollback
                // discards it so rolled-back enqueues do not deliver).
                self.record_queue_wake(&queue_wait_scope(), queue);
                self.invalidate_queue_result_cache(queue);
                sent?;

                Ok(queue_push_answer(raw_query, queue, *side, id))
            }
            QueueCommand::PushBatch {
                queue,
                values,
                side,
                priority,
                key,
                available,
            } => {
                if values.is_empty() || values.len() > 256 {
                    return Err(RedDBError::Query(
                        "QUEUE PUSH BATCH requires 1 to 256 messages".to_string(),
                    ));
                }
                let store = self.inner.db.snapshot().store();
                let this = ensure_queue_exists(store.as_ref(), queue)?;
                let config = self.cached_queue_config(store.as_ref(), queue);
                if key.is_some() && config.priority {
                    return Err(RedDBError::Query(format!(
                        "ordering key is not supported on priority queue '{}'",
                        queue
                    )));
                }
                if priority.is_some() && !config.priority {
                    return Err(RedDBError::Query(format!(
                        "queue '{}' is not a priority queue",
                        queue
                    )));
                }
                self.check_queue_push(
                    queue,
                    values.iter().map(|value| (value, *priority)),
                    config.max_attempts,
                )?;
                if let Some(max_size) = config.max_size {
                    self.check_queue_capacity(store.as_ref(), queue, max_size, values.len())?;
                }

                let (positions, push_guard) =
                    self.reserve_queue_positions(store.as_ref(), queue, *side, values.len())?;
                let enqueued_at_ns = now_ns();
                let available_at_ns = available.map(|a| match a {
                    reddb_rql::ast::QueueAvailability::DelayMs(ms) => {
                        enqueued_at_ns.saturating_add(ms.saturating_mul(1_000_000))
                    }
                    reddb_rql::ast::QueueAvailability::AtUnixMs(ms) => ms.saturating_mul(1_000_000),
                });
                let shared_meta =
                    if config.ttl_ms.is_some() || available_at_ns.is_some() || key.is_some() {
                        Some(queue_message_metadata(
                            config.ttl_ms,
                            available_at_ns,
                            key.as_deref(),
                        ))
                    } else {
                        None
                    };

                let xid = self.write_xid(queue);
                let mut entities = Vec::with_capacity(values.len());
                let mut total_bytes: u64 = 0;
                for (value, &position) in values.iter().zip(&positions) {
                    let mut entity = UnifiedEntity::new(
                        EntityId::new(0),
                        EntityKind::QueueMessage {
                            queue: queue.clone(),
                            position,
                        },
                        EntityData::QueueMessage(Box::new(QueueMessageData {
                            payload: value.clone(),
                            priority: if config.priority { *priority } else { None },
                            enqueued_at_ns,
                            attempts: 0,
                            max_attempts: config.max_attempts,
                            acked: false,
                        })),
                    );
                    if let Some(xid) = xid {
                        entity.set_xmin(xid);
                    }
                    super::vcs_queue::stamp_entity(store.as_ref(), queue, &mut entity)?;
                    total_bytes = total_bytes.saturating_add(
                        crate::storage::unified::memory_size::entity_bytes(&entity) as u64,
                    );
                    entities.push(entity);
                }

                self.check_memory_line(queue, total_bytes)?;
                let _admission = self.admit_non_evictable_growth(
                    crate::storage::memory_pools::MemoryPool::SegmentArena,
                    "queue push batch",
                    total_bytes.saturating_mul(3),
                )?;

                let mut pushed_ids = Vec::with_capacity(entities.len());
                let mut pushed_pairs = Vec::with_capacity(entities.len());
                let mut stored = None;
                if self.queue_autocommit(store.as_ref()) {
                    let mut inserts = Vec::with_capacity(entities.len());
                    for (mut entity, &position) in entities.into_iter().zip(&positions) {
                        let id = store.next_entity_id();
                        entity.id = id;
                        pushed_ids.push(id);
                        pushed_pairs.push((position, id.raw()));
                        inserts.push((queue.clone(), entity, shared_meta.clone()));
                    }
                    let rows = RowPublication {
                        inserts,
                        ..Default::default()
                    };
                    let refuse =
                        self.refuse_queue_push(queue, this, None, config.max_size, values.len());
                    stored = self.store_queue_rows_unless(rows, false, refuse)?.ok();
                } else {
                    for (entity, &position) in entities.into_iter().zip(&positions) {
                        let _publication = hold_queue(store.as_ref(), queue, &this)?;
                        let id = store
                            .insert_auto(queue, entity)
                            .map_err(|err| RedDBError::Internal(err.to_string()))?;
                        if let Some(meta) = &shared_meta {
                            store
                                .set_metadata(queue, id, meta.clone())
                                .map_err(|err| RedDBError::Internal(err.to_string()))?;
                        }
                        pushed_ids.push(id);
                        pushed_pairs.push((position, id.raw()));
                    }
                }

                if self.queue_hot_eligible(store.as_ref(), queue) {
                    self.queue_hot_index().record_pushed(
                        queue,
                        &pushed_pairs,
                        available_at_ns.is_some(),
                        key.is_some(),
                    );
                }
                drop(push_guard);
                let sent = match stored {
                    Some(rows) => rows.send(),
                    None => self.send_stored_messages(queue, &pushed_ids),
                };
                self.record_queue_wake(&queue_wait_scope(), queue);
                self.invalidate_queue_result_cache(queue);
                sent?;

                let side_str = match side {
                    QueueSide::Left => "left",
                    QueueSide::Right => "right",
                };
                let mut result = UnifiedResult::with_columns(vec![
                    "message_id".into(),
                    "side".into(),
                    "queue".into(),
                ]);
                for id in &pushed_ids {
                    let mut record = UnifiedRecord::new();
                    record.set("message_id", Value::text(message_id_string(*id)));
                    record.set("side", Value::text(side_str));
                    record.set("queue", Value::text(queue.clone()));
                    result.push(record);
                }

                Ok(RuntimeQueryResult {
                    query: raw_query.to_string(),
                    mode: QueryMode::Sql,
                    statement: "queue_push_batch",
                    engine: "runtime-queue",
                    result,
                    affected_rows: pushed_ids.len() as u64,
                    statement_type: "insert",
                    bookmark: None,
                    notice: None,
                })
            }
            QueueCommand::Pop { queue, side, count } => {
                let store = self.inner.db.snapshot().store();
                ensure_queue_exists(store.as_ref(), queue)?;
                let (lifecycle, _ps, txn) = runtime_lifecycle(self, queue);
                let popped = lifecycle
                    .pop(queue, ast_side_to_lc(*side), *count, &txn)
                    .map_err(map_qse)?;

                let mut result =
                    UnifiedResult::with_columns(vec!["message_id".into(), "payload".into()]);
                for (message_id, payload) in &popped {
                    let mut record = UnifiedRecord::new();
                    record.set(
                        "message_id",
                        Value::text(message_id_string(EntityId::new(*message_id))),
                    );
                    record.set("payload", payload.clone());
                    result.push(record);
                }
                let popped_count = popped.len() as u64;
                if popped_count > 0 {
                    self.invalidate_queue_result_cache(queue);
                }

                Ok(RuntimeQueryResult {
                    query: raw_query.to_string(),
                    mode: QueryMode::Sql,
                    statement: "queue_pop",
                    engine: "runtime-queue",
                    result,
                    affected_rows: popped_count,
                    statement_type: "delete",
                    bookmark: None,
                    notice: None,
                })
            }
            QueueCommand::Peek { queue, count } => {
                let store = self.inner.db.snapshot().store();
                ensure_queue_exists(store.as_ref(), queue)?;
                let (lifecycle, _ps, txn) = runtime_lifecycle(self, queue);
                let messages = lifecycle.peek(queue, *count, &txn);

                let mut result =
                    UnifiedResult::with_columns(vec!["message_id".into(), "payload".into()]);
                for message in messages {
                    let mut record = UnifiedRecord::new();
                    record.set(
                        "message_id",
                        Value::text(message_id_string(EntityId::new(message.message_id))),
                    );
                    record.set("payload", message.payload);
                    result.push(record);
                }

                Ok(RuntimeQueryResult {
                    query: raw_query.to_string(),
                    mode: QueryMode::Sql,
                    statement: "queue_peek",
                    engine: "runtime-queue",
                    result,
                    affected_rows: 0,
                    statement_type: "select",
                    bookmark: None,
                    notice: None,
                })
            }
            QueueCommand::Len { queue } => {
                let store = self.inner.db.snapshot().store();
                ensure_queue_exists(store.as_ref(), queue)?;
                let count =
                    load_queue_message_views_with_runtime(Some(self), store.as_ref(), queue)?.len()
                        as u64;
                let mut result = UnifiedResult::with_columns(vec!["len".into()]);
                let mut record = UnifiedRecord::new();
                record.set("len", Value::UnsignedInteger(count));
                result.push(record);

                Ok(RuntimeQueryResult {
                    query: raw_query.to_string(),
                    mode: QueryMode::Sql,
                    statement: "queue_len",
                    engine: "runtime-queue",
                    result,
                    affected_rows: 0,
                    statement_type: "select",
                    bookmark: None,
                    notice: None,
                })
            }
            QueueCommand::Purge { queue } => {
                let store = self.inner.db.snapshot().store();
                ensure_queue_exists(store.as_ref(), queue)?;
                let (lifecycle, _ps, txn) = runtime_lifecycle(self, queue);
                let count = lifecycle.purge(queue, &txn).map_err(map_qse)?;
                if count > 0 {
                    self.invalidate_result_cache();
                }

                Ok(RuntimeQueryResult::ok_message(
                    raw_query.to_string(),
                    &format!("{count} messages purged from queue '{queue}'"),
                    "delete",
                ))
            }
            QueueCommand::GroupCreate { queue, group } => {
                let store = self.inner.db.snapshot().store();
                ensure_queue_exists(store.as_ref(), queue)?;
                if self.current_xid().is_some() {
                    return Err(RedDBError::InvalidOperation(
                        "QUEUE GROUP CREATE is autocommit-only: explicit BEGIN/ROLLBACK transactions are not supported for consumer-group metadata"
                            .to_string(),
                    ));
                }
                if queue_group_exists(store.as_ref(), queue, group)? {
                    return Ok(RuntimeQueryResult::ok_message(
                        raw_query.to_string(),
                        &format!(
                            "consumer group '{}' already exists on queue '{}'",
                            group, queue
                        ),
                        "create",
                    ));
                }
                self.create_queue_group(store.as_ref(), queue, group)?;
                if self.queue_hot_eligible(store.as_ref(), queue) {
                    self.queue_hot_index().record_known_group(queue, group);
                }
                self.invalidate_queue_result_cache(queue);

                Ok(RuntimeQueryResult::ok_message(
                    raw_query.to_string(),
                    &format!("consumer group '{}' created on queue '{}'", group, queue),
                    "create",
                ))
            }
            QueueCommand::GroupSeek {
                queue,
                group,
                target,
            } => {
                let store = self.inner.db.snapshot().store();
                ensure_queue_exists(store.as_ref(), queue)?;
                let config = self.cached_queue_config(store.as_ref(), queue);
                if config.mode != QueueMode::Fanout {
                    return Err(RedDBError::Query(format!(
                        "QUEUE GROUP SEEK is only supported on FANOUT queues (queue '{}' has mode '{}')",
                        queue,
                        config.mode.as_str()
                    )));
                }
                // The position of a group counts every message, so a seek would
                // skip or repeat messages that the caller may not see.
                if self.is_rls_enabled(queue) && !self.caller_is_platform_admin() {
                    return Err(RedDBError::InvalidOperation(format!(
                        "queue '{queue}' has row policies or tenancy: QUEUE GROUP SEEK needs an administrator without a tenant"
                    )));
                }
                if self.current_xid().is_some() {
                    return Err(RedDBError::InvalidOperation(
                        "QUEUE GROUP SEEK is autocommit-only: explicit BEGIN/ROLLBACK transactions are not supported for FANOUT consumer-group progress"
                            .to_string(),
                    ));
                }
                self.cached_require_queue_group(store.as_ref(), queue, group)?;
                let ps = PrimaryQueueStore::new(self.clone());
                let outcome = ps
                    .seek_group_offset(queue, group, *target)
                    .map_err(map_qse)?;
                if outcome.lag > 0 {
                    self.record_queue_wake(&queue_wait_scope(), queue);
                }
                self.invalidate_queue_result_cache(queue);

                let mut result = UnifiedResult::with_columns(vec![
                    "queue".into(),
                    "group".into(),
                    "committed_position".into(),
                    "committed_offset".into(),
                    "lag".into(),
                ]);
                let mut record = UnifiedRecord::new();
                record.set("queue", Value::text(queue.clone()));
                record.set("group", Value::text(group.clone()));
                record.set(
                    "committed_position",
                    Value::UnsignedInteger(outcome.committed_position),
                );
                record.set(
                    "committed_offset",
                    Value::UnsignedInteger(outcome.committed_offset),
                );
                record.set("lag", Value::UnsignedInteger(outcome.lag));
                result.push(record);

                Ok(RuntimeQueryResult {
                    query: raw_query.to_string(),
                    mode: QueryMode::Sql,
                    statement: "queue_group_seek",
                    engine: "runtime-queue",
                    result,
                    affected_rows: 1,
                    statement_type: "update",
                    bookmark: None,
                    notice: None,
                })
            }
            QueueCommand::GroupRead {
                queue,
                group,
                consumer,
                count,
                wait_ms,
            } => {
                let store = self.inner.db.snapshot().store();
                ensure_queue_exists(store.as_ref(), queue)?;
                // Slice B of PRD #718: reject `WAIT` issued inside an
                // explicit transaction, and reject `WAIT > cap` before
                // any waiter is registered. Both checks fire before the
                // lifecycle is touched so a refused statement leaves
                // no side effects (no group auto-create, no parking).
                if let Some(ms) = *wait_ms {
                    if self.current_xid().is_some() {
                        return Err(RedDBError::Query(
                            "QUEUE READ … WAIT is autocommit-only: refusing to park inside an explicit transaction (BEGIN/COMMIT)"
                                .to_string(),
                        ));
                    }
                    let cap =
                        self.config_u64(QUEUE_MAX_WAIT_MS_CONFIG_KEY, QUEUE_MAX_WAIT_MS_DEFAULT);
                    if ms > cap {
                        return Err(RedDBError::Query(format!(
                            "QUEUE READ … WAIT {ms}ms exceeds server cap {QUEUE_MAX_WAIT_MS_CONFIG_KEY} = {cap}ms"
                        )));
                    }
                }
                // Resolve the consumer group up-front so the lifecycle
                // sees the same auto-created `_work_default` / fanout
                // group the legacy `read_messages` would have minted.
                let config = self.cached_queue_config(store.as_ref(), queue);
                if self.current_xid().is_some() && config.mode == QueueMode::Fanout {
                    return Err(RedDBError::InvalidOperation(
                        "QUEUE READ on a FANOUT queue is autocommit-only: explicit BEGIN/COMMIT/ROLLBACK transactions are not supported for FANOUT consumer-group delivery"
                            .to_string(),
                    ));
                }
                let group_owned = self.cached_resolve_read_group(
                    store.as_ref(),
                    queue,
                    group.as_deref(),
                    consumer,
                    &config,
                )?;
                let group_ref = group_owned.as_str();
                let delivered = self
                    .group_read_with_optional_wait(queue, group_ref, consumer, *count, *wait_ms)?;

                // Issue #742 — record consumer presence on every read,
                // including empty returns. Heartbeat-driven aliveness
                // is the contract; pending deliveries don't define it.
                {
                    let lease_count = u32::try_from(delivered.len()).unwrap_or(u32::MAX);
                    let now_ns = std::time::SystemTime::now()
                        .duration_since(std::time::UNIX_EPOCH)
                        .map(|d| d.as_nanos() as u64)
                        .unwrap_or(0);
                    self.queue_presence().heartbeat(
                        queue,
                        group_ref,
                        consumer,
                        lease_count,
                        now_ns,
                    );
                }

                let mut result = UnifiedResult::with_columns(vec![
                    "message_id".into(),
                    "delivery_id".into(),
                    "payload".into(),
                    "consumer".into(),
                    "delivery_count".into(),
                    "attempts".into(),
                ]);

                for message in delivered {
                    let mut record = UnifiedRecord::new();
                    record.set(
                        "message_id",
                        Value::text(message_id_string(EntityId::new(message.message_id))),
                    );
                    record.set("delivery_id", Value::text(message.delivery_id));
                    record.set("payload", message.payload);
                    record.set("consumer", Value::text(message.consumer));
                    record.set(
                        "delivery_count",
                        Value::UnsignedInteger(u64::from(message.delivery_count)),
                    );
                    record.set(
                        "attempts",
                        Value::UnsignedInteger(u64::from(message.delivery_count)),
                    );
                    result.push(record);
                }
                if !result.records.is_empty() {
                    self.invalidate_queue_result_cache(queue);
                }

                Ok(RuntimeQueryResult {
                    query: raw_query.to_string(),
                    mode: QueryMode::Sql,
                    statement: "queue_group_read",
                    engine: "runtime-queue",
                    result,
                    affected_rows: 0,
                    statement_type: "select",
                    bookmark: None,
                    notice: None,
                })
            }
            QueueCommand::Pending { queue, group } => {
                let store = self.inner.db.snapshot().store();
                ensure_queue_exists(store.as_ref(), queue)?;
                require_queue_group(store.as_ref(), queue, group)?;
                let mut pending = load_pending_entries(store.as_ref(), queue, Some(group), None)?;
                // A delivery that an open transaction replaces is listed once,
                // as it was: its row has the lower id.
                let mut listed = HashSet::new();
                pending.retain(|entry| listed.insert(entry.message_id));
                let current_time_ns = now_ns();
                for v in self.queue_hot_index().volatile().pending_entries(
                    queue,
                    Some(group),
                    current_time_ns,
                ) {
                    let eid = EntityId::new(v.message_id);
                    if !pending.iter().any(|p| p.message_id == eid) {
                        pending.push(QueuePendingEntry {
                            entity_id: EntityId::new(0),
                            group: v.group,
                            message_id: eid,
                            consumer: v.consumer,
                            delivered_at_ns: v.delivered_at_ns,
                            delivery_count: v.attempts,
                        });
                    }
                }
                for v in self.queue_hot_index().volatile().fanout_pending_entries(
                    queue,
                    group,
                    current_time_ns,
                ) {
                    let eid = EntityId::new(v.message_id);
                    if !pending.iter().any(|p| p.message_id == eid) {
                        pending.push(QueuePendingEntry {
                            entity_id: EntityId::new(0),
                            group: v.group,
                            message_id: eid,
                            consumer: v.consumer,
                            delivered_at_ns: v.delivered_at_ns,
                            delivery_count: v.attempts,
                        });
                    }
                }
                pending.retain(|entry| {
                    self.queue_message_admitted(
                        queue,
                        entry.message_id,
                        &[reddb_rql::ast::PolicyAction::Select],
                    )
                });
                pending.sort_by_key(|entry| entry.delivered_at_ns);

                let mut result = UnifiedResult::with_columns(vec![
                    "message_id".into(),
                    "consumer".into(),
                    "delivered_at_ns".into(),
                    "delivery_count".into(),
                    "idle_ms".into(),
                ]);
                for entry in pending {
                    let mut record = UnifiedRecord::new();
                    record.set(
                        "message_id",
                        Value::text(message_id_string(entry.message_id)),
                    );
                    record.set("consumer", Value::text(entry.consumer));
                    record.set(
                        "delivered_at_ns",
                        Value::UnsignedInteger(entry.delivered_at_ns),
                    );
                    record.set(
                        "delivery_count",
                        Value::UnsignedInteger(u64::from(entry.delivery_count)),
                    );
                    record.set(
                        "idle_ms",
                        Value::UnsignedInteger(
                            current_time_ns.saturating_sub(entry.delivered_at_ns) / 1_000_000,
                        ),
                    );
                    result.push(record);
                }

                Ok(RuntimeQueryResult {
                    query: raw_query.to_string(),
                    mode: QueryMode::Sql,
                    statement: "queue_pending",
                    engine: "runtime-queue",
                    result,
                    affected_rows: 0,
                    statement_type: "select",
                    bookmark: None,
                    notice: None,
                })
            }
            QueueCommand::Claim {
                queue,
                group,
                consumer,
                min_idle_ms,
            } => {
                let store = self.inner.db.snapshot().store();
                ensure_queue_exists(store.as_ref(), queue)?;
                require_queue_group(store.as_ref(), queue, group)?;
                let (lifecycle, _ps, txn) = runtime_lifecycle(self, queue);
                let delivered = lifecycle
                    .claim_delivering(queue, consumer, *min_idle_ms, &txn)
                    .map_err(map_qse)?;

                let mut result = UnifiedResult::with_columns(vec![
                    "message_id".into(),
                    "delivery_id".into(),
                    "payload".into(),
                    "consumer".into(),
                    "delivery_count".into(),
                ]);

                for message in delivered {
                    let mut record = UnifiedRecord::new();
                    record.set(
                        "message_id",
                        Value::text(message_id_string(EntityId::new(message.message_id))),
                    );
                    record.set("delivery_id", Value::text(message.delivery_id));
                    record.set("payload", message.payload);
                    record.set("consumer", Value::text(message.consumer));
                    record.set(
                        "delivery_count",
                        Value::UnsignedInteger(u64::from(message.delivery_count)),
                    );
                    result.push(record);
                }
                if !result.records.is_empty() {
                    self.invalidate_result_cache();
                }
                let affected_rows = result.records.len() as u64;

                Ok(RuntimeQueryResult {
                    query: raw_query.to_string(),
                    mode: QueryMode::Sql,
                    statement: "queue_claim",
                    engine: "runtime-queue",
                    result,
                    affected_rows,
                    statement_type: "update",
                    bookmark: None,
                    notice: None,
                })
            }
            QueueCommand::Ack {
                queue,
                group,
                message_id,
                delivery_id,
            } => {
                let store = self.inner.db.snapshot().store();
                ensure_queue_exists(store.as_ref(), queue)?;
                let ack_config = self.cached_queue_config(store.as_ref(), queue);
                if ack_config.mode == QueueMode::Fanout && self.current_xid().is_some() {
                    return Err(RedDBError::InvalidOperation(
                        "QUEUE ACK on FANOUT queues is autocommit-only: explicit BEGIN/ROLLBACK transactions are not supported for FANOUT consumer-group progress"
                            .to_string(),
                    ));
                }
                if self.queue_hot_eligible(store.as_ref(), queue) {
                    if let Some(did) = delivery_id.as_deref() {
                        if super::queue_striped_volatile::QueueVolatileRegistry::parse_delivery_id(
                            did,
                        )
                        .is_some()
                        {
                            let ps = PrimaryQueueStore::new(self.clone());
                            if let Some(lease) =
                                ps.ack_volatile_delivery(queue, did).map_err(map_qse)?
                            {
                                self.queue_telemetry().record_acked(
                                    queue,
                                    &lease.group,
                                    QueueMode::Work.as_str(),
                                );
                                self.invalidate_queue_result_cache(queue);
                                return Ok(RuntimeQueryResult::ok_message(
                                    raw_query.to_string(),
                                    "message acknowledged",
                                    "update",
                                ));
                            }
                        } else if super::queue_striped_volatile::QueueVolatileRegistry::is_fanout_delivery_id(did) {
                            let ps = PrimaryQueueStore::new(self.clone());
                            if let Some(lease) = ps
                                .ack_volatile_fanout_delivery(queue, did)
                                .map_err(map_qse)?
                            {
                                self.queue_telemetry().record_acked(
                                    queue,
                                    &lease.group,
                                    QueueMode::Fanout.as_str(),
                                );
                                self.invalidate_queue_result_cache(queue);
                                return Ok(RuntimeQueryResult::ok_message(
                                    raw_query.to_string(),
                                    "message acknowledged",
                                    "update",
                                ));
                            }
                        }
                    } else if !group.is_empty() && !message_id.is_empty() {
                        let config = self.cached_queue_config(store.as_ref(), queue);
                        if config.lease_durability == reddb_rql::ast::QueueLeaseDurability::Volatile
                        {
                            self.cached_require_queue_group(store.as_ref(), queue, group)?;
                            let parsed = parse_message_id(message_id)?;
                            let ps = PrimaryQueueStore::new(self.clone());
                            let acked = match config.mode {
                                QueueMode::Work => {
                                    ps.ack_volatile_batch(queue, group, &[parsed.raw()])
                                }
                                QueueMode::Fanout => {
                                    ps.ack_volatile_fanout_batch(queue, group, &[parsed.raw()])
                                }
                            };
                            if let Err(error @ QueueStoreError::NotRecorded) = acked {
                                self.invalidate_queue_result_cache(queue);
                                return Err(map_qse(error));
                            }
                            if acked.is_ok() {
                                self.queue_telemetry().record_acked(
                                    queue,
                                    group,
                                    config.mode.as_str(),
                                );
                                self.invalidate_queue_result_cache(queue);
                                return Ok(RuntimeQueryResult::ok_message(
                                    raw_query.to_string(),
                                    "message acknowledged",
                                    "update",
                                ));
                            }
                        }
                    }
                }
                let (group_owned, message_entity) = if let Some(did) = delivery_id.as_deref() {
                    if self.queue_hot_eligible(store.as_ref(), queue) {
                        if let Some(hit) = self
                            .queue_hot_index()
                            .resolve_ack_by_delivery(store.as_ref(), did)
                            .filter(|hit| hit.entry.queue == *queue)
                        {
                            (hit.entry.group, EntityId::new(hit.entry.message_id))
                        } else {
                            resolve_ack_nack_handle(
                                store.as_ref(),
                                queue,
                                group,
                                message_id,
                                Some(did),
                            )?
                        }
                    } else {
                        resolve_ack_nack_handle(
                            store.as_ref(),
                            queue,
                            group,
                            message_id,
                            Some(did),
                        )?
                    }
                } else {
                    resolve_ack_nack_handle(store.as_ref(), queue, group, message_id, None)?
                };
                let group_ref = group_owned.as_str();
                self.cached_require_queue_group(store.as_ref(), queue, group_ref)?;
                self.check_queue_delivery(
                    queue,
                    group_ref,
                    message_entity,
                    delivery_id.as_deref(),
                )?;
                self.check_queue_ack(queue, message_entity)?;
                let (lifecycle, ps, txn) = runtime_lifecycle(self, queue);
                let did = match delivery_id.as_deref() {
                    Some(d) => d.to_string(),
                    None => ps
                        .find_pending_by_key(queue, message_entity.raw(), group_ref)
                        .ok_or_else(|| {
                            RedDBError::NotFound(format!(
                                "no pending delivery for message '{}' on queue '{}' (group '{}')",
                                message_entity.raw(),
                                queue,
                                group_ref
                            ))
                        })?,
                };
                let acked = lifecycle.ack(&txn, &did);
                self.invalidate_queue_result_cache(queue);
                acked.map_err(map_qse)?;

                Ok(RuntimeQueryResult::ok_message(
                    raw_query.to_string(),
                    "message acknowledged",
                    "update",
                ))
            }
            QueueCommand::AckBatch {
                queue,
                group,
                message_ids,
            } => {
                if message_ids.is_empty() || message_ids.len() > 256 {
                    return Err(RedDBError::Query(
                        "QUEUE ACK BATCH requires 1 to 256 messages".to_string(),
                    ));
                }
                let store = self.inner.db.snapshot().store();
                ensure_queue_exists(store.as_ref(), queue)?;
                let config = self.cached_queue_config(store.as_ref(), queue);
                let fanout = config.mode == crate::storage::queue::QueueMode::Fanout;
                if fanout && self.current_xid().is_some() {
                    return Err(RedDBError::InvalidOperation(
                        "QUEUE ACK BATCH on FANOUT queues is autocommit-only: explicit BEGIN/ROLLBACK transactions are not supported for FANOUT consumer-group progress"
                            .to_string(),
                    ));
                }
                self.cached_require_queue_group(store.as_ref(), queue, group)?;
                let volatile = config.lease_durability
                    == reddb_rql::ast::QueueLeaseDurability::Volatile
                    && self.queue_hot_eligible(store.as_ref(), queue);
                let mut parsed_ids = Vec::with_capacity(message_ids.len());
                for message_id in message_ids {
                    // Resolve every opaque handle before acknowledging any member.
                    // Keep legacy numeric message IDs as a separate input form.
                    if volatile && message_id.starts_with('v') {
                        let leases = self.queue_hot_index().volatile();
                        let lease = if fanout {
                            leases.fanout_resolve_delivery(queue, message_id, now_ns())
                        } else {
                            leases.resolve_delivery(queue, message_id, now_ns())
                        };
                        let lease =
                            lease.filter(|lease| lease.group == *group).ok_or_else(|| {
                                RedDBError::NotFound(
                                    "no matching live delivery for batch ACK".to_string(),
                                )
                            })?;
                        parsed_ids.push(lease.message_id);
                    } else {
                        let (_, message) = resolve_ack_nack_handle(
                            store.as_ref(),
                            queue,
                            group,
                            message_id,
                            None,
                        )?;
                        parsed_ids.push(message.raw());
                    }
                }
                for &message_id in &parsed_ids {
                    self.check_queue_ack(queue, EntityId::new(message_id))?;
                }
                let ps = PrimaryQueueStore::new(self.clone());
                let mut acked = false;
                if volatile {
                    let result = if fanout {
                        ps.ack_volatile_fanout_batch(queue, group, &parsed_ids)
                    } else {
                        ps.ack_volatile_batch(queue, group, &parsed_ids)
                    };
                    acked = match result {
                        Ok(()) => true,
                        // They can be deliveries from before the queue changed
                        // to VOLATILE, which are stored.
                        Err(QueueStoreError::UnknownDelivery(_)) => false,
                        Err(error) => return Err(map_qse(error)),
                    };
                }
                if acked {
                    self.queue_telemetry().record_acked_many(
                        queue,
                        group,
                        config.mode.as_str(),
                        parsed_ids.len() as u64,
                    );
                    self.invalidate_queue_result_cache(queue);
                    return Ok(RuntimeQueryResult::ok_message(
                        raw_query.to_string(),
                        "messages acknowledged",
                        "update",
                    ));
                }
                let txn = ps.new_txn();
                let acked = ps.ack_batch_by_message_ids(&txn, queue, group, &parsed_ids, fanout);
                self.invalidate_queue_result_cache(queue);
                acked.map_err(map_qse)?;
                Ok(RuntimeQueryResult::ok_message(
                    raw_query.to_string(),
                    "messages acknowledged",
                    "update",
                ))
            }
            QueueCommand::Extend { queue, delivery_id } => {
                let store = self.inner.db.snapshot().store();
                ensure_queue_exists(store.as_ref(), queue)?;
                let config = self.cached_queue_config(store.as_ref(), queue);
                if self.queue_hot_eligible(store.as_ref(), queue) {
                    let is_work_volatile =
                        super::queue_striped_volatile::QueueVolatileRegistry::parse_delivery_id(
                            delivery_id,
                        )
                        .is_some();
                    let is_fanout_volatile =
                        super::queue_striped_volatile::QueueVolatileRegistry::is_fanout_delivery_id(
                            delivery_id,
                        );
                    if is_work_volatile || is_fanout_volatile {
                        let now_wall = now_ns();
                        let new_deadline_ns = now_wall
                            .saturating_add(config.lock_deadline_ms.saturating_mul(1_000_000));
                        let extended = if is_work_volatile {
                            self.queue_hot_index()
                                .volatile()
                                .extend_delivery(queue, delivery_id, new_deadline_ns, now_wall)
                                .is_some()
                        } else {
                            self.queue_hot_index()
                                .volatile()
                                .fanout_extend_delivery(
                                    queue,
                                    delivery_id,
                                    new_deadline_ns,
                                    now_wall,
                                )
                                .is_some()
                        };
                        if extended {
                            return Ok(RuntimeQueryResult::ok_message(
                                raw_query.to_string(),
                                "delivery lease extended",
                                "update",
                            ));
                        }
                        return Err(RedDBError::NotFound(format!(
                            "delivery_id '{delivery_id}' does not belong to queue '{queue}'"
                        )));
                    }
                }
                let (lifecycle, pending_store, txn) = runtime_lifecycle(self, queue);
                let pending = pending_store
                    .read_pending_attempt(delivery_id)
                    .map_err(map_qse)?;
                if pending.queue != *queue {
                    return Err(RedDBError::NotFound(format!(
                        "delivery_id does not belong to queue '{queue}'"
                    )));
                }
                if !self.queue_message_admitted(
                    queue,
                    EntityId::new(pending.message_id),
                    &[reddb_rql::ast::PolicyAction::Select],
                ) {
                    return Err(map_qse(QueueStoreError::UnknownDelivery(
                        delivery_id.clone(),
                    )));
                }
                let deadline = std::time::Instant::now()
                    + std::time::Duration::from_millis(config.lock_deadline_ms);
                lifecycle
                    .extend(&txn, delivery_id, deadline)
                    .map_err(map_qse)?;

                Ok(RuntimeQueryResult::ok_message(
                    raw_query.to_string(),
                    "delivery lease extended",
                    "update",
                ))
            }
            QueueCommand::Nack {
                queue,
                group,
                message_id,
                delivery_id,
                delay_ms,
            } => {
                let store = self.inner.db.snapshot().store();
                ensure_queue_exists(store.as_ref(), queue)?;
                let config = load_queue_config(store.as_ref(), queue);
                // Issue #723: a per-failure DELAY override is a write
                // operation that re-shapes retry behavior; readers must
                // not be able to silently re-schedule another worker's
                // work. Embedded callers (no auth identity attached)
                // are trusted and bypass the check.
                if delay_ms.is_some() {
                    if let Some((_, role)) = current_auth_identity() {
                        if !role.can_write() {
                            return Err(RedDBError::InvalidOperation(format!(
                                "role '{role}' is not authorized to override NACK retry delay on queue '{queue}'"
                            )));
                        }
                    }
                }
                if self.queue_hot_eligible(store.as_ref(), queue) {
                    if let Some(did) = delivery_id.as_deref() {
                        if super::queue_striped_volatile::QueueVolatileRegistry::parse_delivery_id(
                            did,
                        )
                        .is_some()
                        {
                            let now_wall = now_ns();
                            let effective_delay_ms =
                                delay_ms.or(config.retry_delay_ms).unwrap_or(0);
                            if let Some(lease) = self
                                .queue_hot_index()
                                .volatile()
                                .resolve_delivery(queue, did, now_wall)
                            {
                                let ps = PrimaryQueueStore::new(self.clone());
                                let max_attempts = ps.read_max_attempts(queue, lease.message_id);
                                if let Some(v_outcome) =
                                    self.queue_hot_index().volatile().nack_delivery(
                                        queue,
                                        did,
                                        max_attempts,
                                        now_wall,
                                        effective_delay_ms > 0,
                                    )
                                {
                                    let (outcome, nack_attempts, group_name, msg_id) =
                                        match v_outcome {
                                            super::queue_striped_volatile::VolatileNackResult::Requeued {
                                                message_id,
                                                group,
                                                attempts,
                                            } => {
                                                if effective_delay_ms > 0 {
                                                    let retry_available_at_ns = Some(
                                                        now_wall.saturating_add(
                                                            effective_delay_ms
                                                                .saturating_mul(1_000_000),
                                                        ),
                                                    );
                                                    set_message_available_at_ns(
                                                        store.as_ref(),
                                                        queue,
                                                        EntityId::new(message_id),
                                                        retry_available_at_ns,
                                                        config.ttl_ms,
                                                    )?;
                                                }
                                                (
                                                    RetirementOutcome::Requeued,
                                                    attempts,
                                                    group,
                                                    message_id,
                                                )
                                            }
                                            super::queue_striped_volatile::VolatileNackResult::Exhausted {
                                                message_id,
                                                group,
                                                attempts,
                                            } => {
                                                ps.retire_exhausted(queue, &group, message_id, did, true,
                                                    false, config.dlq.as_deref()).map_err(map_qse)?;
                                                let outcome = config.dlq.clone().map_or(
                                                    RetirementOutcome::Dropped, RetirementOutcome::MovedToDlq);
                                                (outcome, attempts, group, message_id)
                                            }
                                        };
                                    self.maybe_emit_nack_audit(
                                        queue,
                                        &group_name,
                                        did,
                                        *delay_ms,
                                        config.retry_delay_ms,
                                        &outcome,
                                    );
                                    let outcome_label = match &outcome {
                                        RetirementOutcome::Requeued => NackOutcomeLabel::Retry,
                                        RetirementOutcome::MovedToDlq(_) => NackOutcomeLabel::Dlq,
                                        RetirementOutcome::Dropped => NackOutcomeLabel::Drop,
                                    };
                                    self.queue_telemetry().record_nacked(
                                        queue,
                                        &group_name,
                                        config.mode.as_str(),
                                        outcome_label,
                                    );
                                    if let RetirementOutcome::MovedToDlq(dlq) = &outcome {
                                        OperatorEvent::QueueDlqPromoted {
                                            queue: queue.to_string(),
                                            group: group_name.clone(),
                                            dlq: dlq.clone(),
                                            message_id: msg_id,
                                            attempts: nack_attempts,
                                            reason: format!("lifecycle_nack:{did}"),
                                        }
                                        .emit(self.audit_log());
                                    }
                                    let message = match outcome {
                                        RetirementOutcome::Requeued => {
                                            if effective_delay_ms > 0 {
                                                format!("message requeued (delay={effective_delay_ms}ms)")
                                            } else {
                                                "message requeued".to_string()
                                            }
                                        }
                                        RetirementOutcome::MovedToDlq(dlq) => {
                                            format!("message moved to dead-letter queue '{}'", dlq)
                                        }
                                        RetirementOutcome::Dropped => {
                                            "message dropped after max attempts".to_string()
                                        }
                                    };
                                    self.invalidate_queue_result_cache(queue);
                                    return Ok(RuntimeQueryResult::ok_message(
                                        raw_query.to_string(),
                                        &message,
                                        "update",
                                    ));
                                }
                            }
                        } else if super::queue_striped_volatile::QueueVolatileRegistry::is_fanout_delivery_id(did) {
                            let now_wall = now_ns();
                            let effective_delay_ms =
                                delay_ms.or(config.retry_delay_ms).unwrap_or(0);
                            if let Some(lease) = self
                                .queue_hot_index()
                                .volatile()
                                .fanout_resolve_delivery(queue, did, now_wall)
                            {
                                let ps = PrimaryQueueStore::new(self.clone());
                                let max_attempts = ps.read_max_attempts(queue, lease.message_id);
                                if let Some(v_outcome) =
                                    self.queue_hot_index().volatile().fanout_nack_delivery(
                                        queue,
                                        did,
                                        max_attempts,
                                        now_wall,
                                        effective_delay_ms.saturating_mul(1_000_000),
                                    )
                                {
                                    let (outcome, nack_attempts, group_name, msg_id) =
                                        match v_outcome {
                                            super::queue_striped_volatile::VolatileNackResult::Requeued {
                                                message_id,
                                                group,
                                                attempts,
                                            } => (
                                                RetirementOutcome::Requeued,
                                                attempts,
                                                group,
                                                message_id,
                                            ),
                                            super::queue_striped_volatile::VolatileNackResult::Exhausted {
                                                message_id,
                                                group,
                                                attempts,
                                            } => {
                                                ps.retire_exhausted(queue, &group, message_id, did, true,
                                                    true, config.dlq.as_deref()).map_err(map_qse)?;
                                                let outcome = config.dlq.clone().map_or(
                                                    RetirementOutcome::Dropped, RetirementOutcome::MovedToDlq);
                                                (outcome, attempts, group, message_id)
                                            }
                                        };
                                    self.maybe_emit_nack_audit(
                                        queue,
                                        &group_name,
                                        did,
                                        *delay_ms,
                                        config.retry_delay_ms,
                                        &outcome,
                                    );
                                    let outcome_label = match &outcome {
                                        RetirementOutcome::Requeued => NackOutcomeLabel::Retry,
                                        RetirementOutcome::MovedToDlq(_) => NackOutcomeLabel::Dlq,
                                        RetirementOutcome::Dropped => NackOutcomeLabel::Drop,
                                    };
                                    self.queue_telemetry().record_nacked(
                                        queue,
                                        &group_name,
                                        config.mode.as_str(),
                                        outcome_label,
                                    );
                                    if let RetirementOutcome::MovedToDlq(dlq) = &outcome {
                                        OperatorEvent::QueueDlqPromoted {
                                            queue: queue.to_string(),
                                            group: group_name.clone(),
                                            dlq: dlq.clone(),
                                            message_id: msg_id,
                                            attempts: nack_attempts,
                                            reason: format!("lifecycle_nack:{did}"),
                                        }
                                        .emit(self.audit_log());
                                    }
                                    let message = match outcome {
                                        RetirementOutcome::Requeued => {
                                            if effective_delay_ms > 0 {
                                                format!("message requeued (delay={effective_delay_ms}ms)")
                                            } else {
                                                "message requeued".to_string()
                                            }
                                        }
                                        RetirementOutcome::MovedToDlq(dlq) => {
                                            format!("message moved to dead-letter queue '{}'", dlq)
                                        }
                                        RetirementOutcome::Dropped => {
                                            "message dropped after max attempts".to_string()
                                        }
                                    };
                                    self.invalidate_queue_result_cache(queue);
                                    return Ok(RuntimeQueryResult::ok_message(
                                        raw_query.to_string(),
                                        &message,
                                        "update",
                                    ));
                                }
                            }
                        }
                    }
                }
                let (group_owned, message_entity) = resolve_ack_nack_handle(
                    store.as_ref(),
                    queue,
                    group,
                    message_id,
                    delivery_id.as_deref(),
                )?;
                let group_ref = group_owned.as_str();
                require_queue_group(store.as_ref(), queue, group_ref)?;
                self.check_queue_delivery(
                    queue,
                    group_ref,
                    message_entity,
                    delivery_id.as_deref(),
                )?;
                let (lifecycle, ps, txn) = runtime_lifecycle(self, queue);
                let did = match delivery_id.as_deref() {
                    Some(d) => d.to_string(),
                    None => ps
                        .find_pending_by_key(queue, message_entity.raw(), group_ref)
                        .ok_or_else(|| {
                            RedDBError::NotFound(format!(
                                "no pending delivery for message '{}' on queue '{}' (group '{}')",
                                message_entity.raw(),
                                queue,
                                group_ref
                            ))
                        })?,
                };
                // Resolve the effective retry delay: per-failure
                // override wins, then queue default, then zero
                // (immediate requeue — pre-#723 behavior).
                let effective_delay_ms = delay_ms.or(config.retry_delay_ms).unwrap_or(0);
                let pending_attempt = ps.read_pending_attempt(&did).map_err(map_qse)?;
                let nack_attempts = lifecycle.deliveries(&pending_attempt);
                let retry_available_at_ns = if effective_delay_ms > 0 {
                    Some(now_ns().saturating_add(effective_delay_ms.saturating_mul(1_000_000)))
                } else {
                    None
                };
                let retry_deadline = if effective_delay_ms > 0 {
                    Some(
                        std::time::Instant::now()
                            + std::time::Duration::from_millis(effective_delay_ms),
                    )
                } else {
                    None
                };
                let outcome = lifecycle
                    .nack_with_retry_deadline(&txn, &did, retry_deadline)
                    .map_err(map_qse)?;
                // Apply delay only when the message was actually
                // requeued — DLQ promotion / drop terminate the
                // retry cycle and a delay would be meaningless.
                if matches!(outcome, RetirementOutcome::Requeued) && effective_delay_ms > 0 {
                    set_message_available_at_ns(
                        store.as_ref(),
                        queue,
                        message_entity,
                        retry_available_at_ns,
                        config.ttl_ms,
                    )?;
                    self.queue_hot_index().invalidate_messages(queue);
                }
                // Issue #723: routine retries do not flood audit
                // channels (telemetry already covers them via
                // `queue_nacked_total{outcome=...}`). Significant
                // overrides — large delays, destination changes,
                // drops — are audited so operators see the events
                // that re-shape operational risk.
                self.maybe_emit_nack_audit(
                    queue,
                    group_ref,
                    &did,
                    *delay_ms,
                    config.retry_delay_ms,
                    &outcome,
                );
                let outcome_label = match &outcome {
                    RetirementOutcome::Requeued => NackOutcomeLabel::Retry,
                    RetirementOutcome::MovedToDlq(_) => NackOutcomeLabel::Dlq,
                    RetirementOutcome::Dropped => NackOutcomeLabel::Drop,
                };
                self.queue_telemetry().record_nacked(
                    queue,
                    group_ref,
                    config.mode.as_str(),
                    outcome_label,
                );
                if let RetirementOutcome::MovedToDlq(dlq) = &outcome {
                    OperatorEvent::QueueDlqPromoted {
                        queue: queue.to_string(),
                        group: group_ref.to_string(),
                        dlq: dlq.clone(),
                        message_id: pending_attempt.message_id,
                        attempts: nack_attempts,
                        reason: format!("lifecycle_nack:{did}"),
                    }
                    .emit(self.audit_log());
                }
                let message = match outcome {
                    RetirementOutcome::Requeued => {
                        if effective_delay_ms > 0 {
                            format!("message requeued (delay={effective_delay_ms}ms)")
                        } else {
                            "message requeued".to_string()
                        }
                    }
                    RetirementOutcome::MovedToDlq(dlq) => {
                        format!("message moved to dead-letter queue '{}'", dlq)
                    }
                    RetirementOutcome::Dropped => "message dropped after max attempts".to_string(),
                };
                self.invalidate_queue_result_cache(queue);

                Ok(RuntimeQueryResult::ok_message(
                    raw_query.to_string(),
                    &message,
                    "update",
                ))
            }
            QueueCommand::Move {
                source,
                destination,
                filter,
                limit,
            } => self.execute_queue_move(raw_query, source, destination, filter.as_ref(), *limit),
        }
    }

    pub fn execute_queue_select(
        &self,
        raw_query: &str,
        query: &QueueSelectQuery,
    ) -> RedDBResult<RuntimeQueryResult> {
        super::vcs_queue::with_operation(self, &[&query.queue], Access::Read, || {
            self.execute_queue_select_inner(raw_query, query)
        })
    }

    fn execute_queue_select_inner(
        &self,
        raw_query: &str,
        query: &QueueSelectQuery,
    ) -> RedDBResult<RuntimeQueryResult> {
        let store = self.inner.db.snapshot().store();
        ensure_queue_exists(store.as_ref(), &query.queue)?;
        let config = load_queue_config(store.as_ref(), &query.queue);
        let dlq = queue_is_dead_letter_target(store.as_ref(), &query.queue);
        let columns = if query.columns.is_empty() {
            queue_projection_default_columns()
        } else {
            query.columns.clone()
        };

        let mut messages =
            load_queue_message_views_with_runtime(Some(self), store.as_ref(), &query.queue)?;
        sort_queue_messages(&mut messages, &config, QueueSide::Left);

        let mut result = UnifiedResult::with_columns(columns.clone());
        for message in messages {
            if query
                .filter
                .as_ref()
                .is_some_and(|filter| !queue_message_matches_filter(&message, dlq, filter))
            {
                continue;
            }
            let record = queue_projection_record(&columns, &message, dlq)?;
            result.push(record);
            if query
                .limit
                .is_some_and(|limit| result.records.len() >= limit as usize)
            {
                break;
            }
        }

        Ok(RuntimeQueryResult {
            query: raw_query.to_string(),
            mode: QueryMode::Sql,
            statement: "queue_select",
            engine: "runtime-queue",
            result,
            affected_rows: 0,
            statement_type: "select",
            bookmark: None,
            notice: None,
        })
    }

    fn execute_queue_move(
        &self,
        raw_query: &str,
        source: &str,
        destination: &str,
        filter: Option<&Filter>,
        limit: usize,
    ) -> RedDBResult<RuntimeQueryResult> {
        if source == destination {
            return Err(RedDBError::Query(
                "QUEUE MOVE source and destination must be different".to_string(),
            ));
        }
        let store = self.inner.db.snapshot().store();
        ensure_queue_exists(store.as_ref(), source)?;
        let this = ensure_queue_exists(store.as_ref(), destination)?;
        let source_config = load_queue_config(store.as_ref(), source);
        let destination_config = load_queue_config(store.as_ref(), destination);
        let source_dlq = queue_is_dead_letter_target(store.as_ref(), source);

        let mut messages =
            load_queue_message_views_with_runtime(Some(self), store.as_ref(), source)?;
        sort_queue_messages(&mut messages, &source_config, QueueSide::Left);
        let mut selected = Vec::new();
        for message in messages {
            if selected.len() >= limit {
                break;
            }
            let wanted = filter
                .is_none_or(|filter| queue_message_matches_filter(&message, source_dlq, filter))
                && self.queue_message_admitted(
                    source,
                    message.id,
                    super::queue_policies::TAKE_MESSAGE,
                );
            // As for POP: a message that another transaction is removing isn't here.
            if wanted && queue_message_is_free(self, store.as_ref(), source, message.id)? {
                selected.push(message);
            }
        }
        // All or nothing: a message that the destination refuses stays here
        // together with the others.
        self.check_queue_push(
            destination,
            selected.iter().map(|message| {
                (
                    &message.payload,
                    destination_config.priority.then_some(message.priority),
                )
            }),
            destination_config.max_attempts,
        )?;

        if let Some(max_size) = destination_config.max_size {
            let current_len =
                load_queue_message_views_with_runtime(Some(self), store.as_ref(), destination)?
                    .len();
            if current_len + selected.len() > max_size {
                return Err(RedDBError::Query(format!(
                    "queue '{}' is full (max_size={max_size})",
                    destination
                )));
            }
        }

        // Held until the messages are moved, so that no consumer takes one meanwhile.
        let locks = selected
            .iter()
            .map(|message| queue_message_lock_handle(self, source, message.id))
            .collect::<Vec<_>>();
        let mut guards = Vec::with_capacity(locks.len());
        for (message, lock) in selected.iter().zip(&locks) {
            let Some(guard) = lock.try_lock() else {
                return Err(RedDBError::Query(format!(
                    "message '{}' is locked on queue '{}'",
                    message.id.raw(),
                    source
                )));
            };
            guards.push(guard);
            if !queue_message_is_free(self, store.as_ref(), source, message.id)? {
                return Err(RedDBError::Query(format!(
                    "message '{}' is no longer available on queue '{}'",
                    message.id.raw(),
                    source
                )));
            }
        }

        let moved = if self.queue_autocommit(store.as_ref()) {
            self.move_queue_messages(
                &store,
                source,
                (destination, &this),
                &destination_config,
                &selected,
            )
        } else {
            self.move_queue_messages_in_transaction(
                &store,
                source,
                (destination, &this),
                &destination_config,
                &selected,
            )
        };
        // Also after an error: some of the messages can have moved.
        if !selected.is_empty() {
            self.queue_hot_index().invalidate_queue(source);
            self.queue_hot_index().invalidate_queue(destination);
            self.invalidate_queue_result_cache(source);
            self.invalidate_queue_result_cache(destination);
        }
        moved?;

        let selected_count = selected.len() as u64;
        self.audit_log().record_event(
            AuditEvent::builder("queue/move")
                .source(AuditAuthSource::System)
                .outcome(Outcome::Success)
                .resource(format!("queue:{source}->{destination}"))
                .fields([
                    AuditFieldEscaper::field("source", source),
                    AuditFieldEscaper::field("destination", destination),
                    AuditFieldEscaper::field("selected", selected_count),
                    AuditFieldEscaper::field("committed", selected_count),
                ])
                .build(),
        );

        let mut result = UnifiedResult::with_columns(vec![
            "source".into(),
            "destination".into(),
            "selected".into(),
            "committed".into(),
        ]);
        let mut record = UnifiedRecord::new();
        record.set("source", Value::text(source.to_string()));
        record.set("destination", Value::text(destination.to_string()));
        record.set("selected", Value::UnsignedInteger(selected_count));
        record.set("committed", Value::UnsignedInteger(selected_count));
        result.push(record);

        Ok(RuntimeQueryResult {
            query: raw_query.to_string(),
            mode: QueryMode::Sql,
            statement: "queue_move",
            engine: "runtime-queue",
            result,
            affected_rows: selected_count,
            statement_type: "update",
            bookmark: None,
            notice: None,
        })
    }

    /// Moves messages in writes that each store some of them in the destination
    /// and remove the same ones from the source, also for the replicas: after a
    /// crash, every message is in one of the two queues, on every server.
    fn move_queue_messages(
        &self,
        store: &UnifiedStore,
        source: &str,
        (destination, this): (&str, &ThisCollection),
        config: &QueueRuntimeConfig,
        messages: &[QueueMessageView],
    ) -> RedDBResult<()> {
        /// Together with the deliveries, far below the limits for one
        /// transaction on the way to a replica.
        const MESSAGES: usize = 1_024;
        const BYTES: usize = 512 * 1024;

        let mut rest = messages;
        while !rest.is_empty() {
            let mut bytes = 0;
            let count = rest
                .iter()
                .take(MESSAGES)
                .take_while(|message| {
                    let fits = bytes < BYTES;
                    bytes +=
                        crate::storage::unified::memory_size::value_heap_bytes(&message.payload);
                    fits
                })
                .count();
            let (now, later) = rest.split_at(count);
            rest = later;

            let (positions, positions_guard) =
                self.reserve_queue_positions(store, destination, QueueSide::Right, count)?;
            let mut rows = RowPublication::default();
            for (message, position) in now.iter().zip(positions) {
                let (mut entity, metadata) =
                    moved_queue_message(store, destination, config, message, position, None)?;
                entity.id = store.next_entity_id();
                rows.inserts
                    .push((destination.to_string(), entity, metadata));
                rows.deletes.push((source.to_string(), message.id));
                let state =
                    super::primary_queue_store::message_state_rows(store, source, message.id.raw());
                rows.deletes.extend(
                    state
                        .into_iter()
                        .map(|id| (QUEUE_META_COLLECTION.to_string(), id)),
                );
            }
            let too_many =
                self.refuse_queue_push(destination, this.clone(), None, config.max_size, count);
            let taken: Vec<EntityId> = now.iter().map(|message| message.id).collect();
            let from = source.to_string();
            let stored = self.store_queue_rows_unless(rows, true, move |store, previous| {
                for id in taken {
                    if super::queue_records::taken_before(previous, &from, id)
                        || store.try_get(&from, id, usize::MAX)?.is_none()
                    {
                        return Err(RedDBError::Query(format!(
                            "message '{}' is no longer available on queue '{from}'",
                            id.raw()
                        )));
                    }
                }
                too_many(store, previous)
            })?;
            drop(positions_guard);
            for message in now {
                forget_queue_message_lock(self, source, message.id);
            }
            if let Ok(stored) = stored {
                stored.send()?;
            }
        }
        Ok(())
    }

    /// MOVE inside a transaction or a versioned operation, which makes all of
    /// its changes visible together.
    fn move_queue_messages_in_transaction(
        &self,
        store: &UnifiedStore,
        source: &str,
        (destination, this): (&str, &ThisCollection),
        config: &QueueRuntimeConfig,
        messages: &[QueueMessageView],
    ) -> RedDBResult<()> {
        let xid = self.write_xid(destination);
        let (positions, _push) =
            self.reserve_queue_positions(store, destination, QueueSide::Right, messages.len())?;
        let mut inserted = Vec::new();
        for (message, &position) in messages.iter().zip(&positions) {
            let stored = hold_queue(store, destination, this).and_then(|_publication| {
                insert_moved_queue_message(store, destination, position, config, message, xid)
            });
            match stored {
                Ok(id) => inserted.push(id),
                Err(err) => {
                    for id in inserted {
                        let _ = store.delete(destination, id);
                    }
                    return Err(err);
                }
            }
        }
        // The replicas get the messages before they lose them in the source
        // queue: after an error they can be in both queues, but not in none.
        self.send_stored_messages(destination, &inserted)?;
        let (lifecycle, _store, txn) = runtime_lifecycle(self, source);
        for message in messages {
            lifecycle
                .delete_with_state(source, message.id.raw(), &txn)
                .map_err(map_qse)?;
        }
        Ok(())
    }

    /// Issue #723: routine retries are observable through metrics
    /// (`queue_nacked_total{outcome=...}`) so this is the audit
    /// shoulder for the *non-routine* cases: explicit NACK delay
    /// overrides whose magnitude or destination-changing impact would
    /// be invisible in metrics alone. Specifically:
    ///
    /// - Explicit override ≥ 60s (a worker decided to defer well past
    ///   the queue's default cadence — operators care).
    /// - Override that lands on a DLQ promotion or drop (destination
    ///   changed; the override may have influenced retire-vs-requeue
    ///   accounting on the caller's side and the audit trail needs to
    ///   show who asked).
    ///
    /// Calls with no override are intentionally silent here.
    fn maybe_emit_nack_audit(
        &self,
        queue: &str,
        group: &str,
        delivery_id: &str,
        override_ms: Option<u64>,
        default_ms: Option<u64>,
        outcome: &RetirementOutcome,
    ) {
        let Some(override_ms) = override_ms else {
            return;
        };
        let outcome_label = match outcome {
            RetirementOutcome::Requeued => "requeued",
            RetirementOutcome::MovedToDlq(_) => "dlq",
            RetirementOutcome::Dropped => "dropped",
        };
        const SIGNIFICANT_DELAY_MS: u64 = 60_000;
        let destination_changed = !matches!(outcome, RetirementOutcome::Requeued);
        if override_ms < SIGNIFICANT_DELAY_MS && !destination_changed {
            return;
        }
        self.audit_log().record_event(
            AuditEvent::builder("queue/nack/override")
                .source(AuditAuthSource::System)
                .outcome(Outcome::Success)
                .resource(format!("queue:{queue}"))
                .fields([
                    AuditFieldEscaper::field("queue", queue),
                    AuditFieldEscaper::field("group", group),
                    AuditFieldEscaper::field("delivery_id", delivery_id),
                    AuditFieldEscaper::field("override_delay_ms", override_ms),
                    AuditFieldEscaper::field("default_delay_ms", default_ms.unwrap_or(0)),
                    AuditFieldEscaper::field("outcome", outcome_label),
                ])
                .build(),
        );
    }

    /// Whether `collection` is declared as a queue model. Used to route a
    /// `CLAIM` through the [`QueueLifecycle`] seam instead of the raw
    /// row-update path (#1609).
    pub(super) fn is_queue_collection(&self, collection: &str) -> bool {
        self.db()
            .collection_contract_arc(collection)
            .map(|contract| contract.declared_model == crate::catalog::CollectionModel::Queue)
            .unwrap_or(false)
    }

    /// Route a queue-collection `CLAIM` through the [`QueueLifecycle`]
    /// delivery seam (ADR 0020, #1609).
    ///
    /// A `CLAIM` on a queue collection is a delivery *acquisition* — select
    /// and lock pending messages — not a raw UPDATE of the underlying queue
    /// rows. Dispatching here keeps the `QueueLifecycle` state machine
    /// (ACK/NACK, retry, DLQ, pending delivery) the sole
    /// authority for delivery state, instead of `execute_update_inner_tracked`
    /// mutating queue storage directly.
    ///
    /// Shapes the delivery seam cannot express are rejected up front with a
    /// clear [`RedDBError::InvalidOperation`] rather than silently falling
    /// back to raw storage mutation (see [`validate_queue_claim_shape`]).
    pub(super) fn execute_queue_shaped_claim(
        &self,
        raw_query: &str,
        query: &UpdateQuery,
    ) -> RedDBResult<RuntimeQueryResult> {
        validate_queue_claim_shape(query)?;

        let queue = query.table.as_str();
        let _row_policies =
            self.prepare_entity_policies(queue, &[reddb_rql::ast::PolicyAction::Select])?;
        let store = self.inner.db.snapshot().store();
        ensure_queue_exists(store.as_ref(), queue)?;

        // A queue-shaped CLAIM maps onto WORK-mode delivery: each message is
        // reserved for exactly one consumer. FANOUT queues fan every message
        // to every group, which a single-target CLAIM cannot express — those
        // must be consumed through GROUP READ.
        let config = load_queue_config(store.as_ref(), queue);
        if config.mode != QueueMode::Work {
            return Err(RedDBError::InvalidOperation(format!(
                "CLAIM on queue '{queue}' cannot be expressed: FANOUT delivery \
                 must be consumed through GROUP READ, not a queue-shaped CLAIM"
            )));
        }

        // Attribute the delivery to the WORK default consumer group (the same
        // group an unqualified `QUEUE READ` uses), so the pending locks the
        // lifecycle records resolve for a later ACK/NACK by delivery id.
        let group = self.cached_resolve_read_group(store.as_ref(), queue, None, "", &config)?;
        let count = query.claim_limit.unwrap_or(0) as usize;
        let (lifecycle, _ps, txn) = runtime_lifecycle(self, queue);
        let delivered = lifecycle
            .deliver(&txn, queue, &group, count)
            .map_err(map_qse)?;

        let mut result = UnifiedResult::with_columns(vec!["delivery_id".into(), "payload".into()]);
        for message in &delivered {
            let mut record = UnifiedRecord::new();
            record.set("delivery_id", Value::text(message.delivery_id.clone()));
            record.set("payload", message.payload.clone());
            result.push(record);
        }
        let affected_rows = delivered.len() as u64;
        if affected_rows > 0 {
            self.invalidate_result_cache();
        } else {
            self.wait_for_queued_log()?;
        }

        Ok(RuntimeQueryResult {
            query: raw_query.to_string(),
            mode: QueryMode::Sql,
            statement: "queue_claim",
            engine: "runtime-queue",
            result,
            affected_rows,
            statement_type: "update",
            bookmark: None,
            notice: None,
        })
    }
}

/// Reject `CLAIM` shapes that [`QueueLifecycle`] delivery cannot express
/// (#1609). Queue delivery is strictly FIFO (oldest-available first) and
/// acquires *up to* N available messages:
///
/// - a descending `ORDER BY` contradicts FIFO delivery order, and
/// - `CLAIM EXACT` demands an all-or-nothing batch the delivery seam does
///   not offer.
///
/// Both surface a clear [`RedDBError::InvalidOperation`] instead of a
/// silent raw storage mutation.
fn validate_queue_claim_shape(query: &UpdateQuery) -> RedDBResult<()> {
    if query.order_by.iter().any(|clause| !clause.ascending) {
        return Err(RedDBError::InvalidOperation(format!(
            "CLAIM on queue '{}' cannot be expressed: a descending ORDER BY \
             conflicts with FIFO queue delivery order",
            query.table
        )));
    }
    if query.claim_exact {
        return Err(RedDBError::InvalidOperation(format!(
            "CLAIM EXACT on queue '{}' cannot be expressed: queue delivery \
             acquires up to N available messages, not an exact-or-nothing batch",
            query.table
        )));
    }
    Ok(())
}

fn ensure_queue_exists(store: &UnifiedStore, queue: &str) -> RedDBResult<ThisCollection> {
    ThisCollection::named(store, queue).ok_or_else(|| queue_not_found(queue))
}

fn queue_not_found(queue: &str) -> RedDBError {
    RedDBError::NotFound(format!("queue '{queue}' not found"))
}

/// Why a push is not stored: somebody else has pushed its key.
enum SameKey {
    /// This message has it.
    Message(EntityId),
    /// The first look has to be repeated, without the lock.
    LookAgain,
}

/// Keeps `queue` from being dropped until a message of a transaction or of a
/// versioned operation is stored. Storing it would make a queue without a
/// definition if it is gone already. All other writers wait for this lock, so
/// it is taken for each message, as storing one does anyway.
fn hold_queue<'a>(
    store: &'a UnifiedStore,
    queue: &str,
    this: &ThisCollection,
) -> RedDBResult<PublicationFenceGuard<'a>> {
    #[cfg(test)]
    super::lock_order::before_storing();
    let publication = store.vault_publication_lock.lock();
    if this.is_still(store, queue) {
        Ok(publication)
    } else {
        Err(queue_not_found(queue))
    }
}

pub(super) fn load_queue_config(store: &UnifiedStore, queue: &str) -> QueueRuntimeConfig {
    let default = QueueRuntimeConfig {
        mode: QueueMode::Work,
        priority: false,
        max_size: None,
        ttl_ms: None,
        dlq: None,
        max_attempts: reddb_rql::ast::DEFAULT_QUEUE_MAX_ATTEMPTS,
        lock_deadline_ms: reddb_rql::ast::DEFAULT_QUEUE_LOCK_DEADLINE_MS,
        in_flight_cap_per_group: reddb_rql::ast::DEFAULT_QUEUE_IN_FLIGHT_CAP_PER_GROUP,
        retry_delay_ms: None,
        dedup_window_ms: None,
        lease_durability: reddb_rql::ast::QueueLeaseDurability::Durable,
    };

    let Some(manager) = store.get_collection(QUEUE_META_COLLECTION) else {
        return default;
    };
    let rows = match super::queue_storage_index::subject_rows_store(
        store,
        "queue_config",
        queue,
        None,
        None,
    ) {
        Ok(Some(rows)) => rows,
        Ok(None) | Err(_) => manager
            .query_all(|entity| {
                entity.data.as_row().is_some_and(|row| {
                    row_text(row, "kind").as_deref() == Some("queue_config")
                        && row_text(row, "queue").as_deref() == Some(queue)
                })
            })
            .into_iter()
            .filter_map(|entity| match entity.data {
                EntityData::Row(row) => Some((entity.id, row)),
                _ => None,
            })
            .collect(),
    };
    rows.into_iter()
        .next()
        .map(|(_, row)| QueueRuntimeConfig {
            mode: row_text(&row, "mode")
                .as_deref()
                .and_then(QueueMode::parse)
                .unwrap_or_default(),
            priority: row_bool(&row, "priority").unwrap_or(false),
            max_size: row_u64(&row, "max_size").map(|value| value as usize),
            ttl_ms: row_u64(&row, "ttl_ms"),
            dlq: row_text(&row, "dlq"),
            max_attempts: row_u64(&row, "max_attempts")
                .map(|value| value as u32)
                .unwrap_or(reddb_rql::ast::DEFAULT_QUEUE_MAX_ATTEMPTS),
            lock_deadline_ms: row_u64(&row, "lock_deadline_ms")
                .unwrap_or(reddb_rql::ast::DEFAULT_QUEUE_LOCK_DEADLINE_MS),
            in_flight_cap_per_group: row_u64(&row, "in_flight_cap_per_group")
                .map(|value| value as u32)
                .unwrap_or(reddb_rql::ast::DEFAULT_QUEUE_IN_FLIGHT_CAP_PER_GROUP),
            retry_delay_ms: row_u64(&row, "retry_delay_ms").filter(|v| *v > 0),
            dedup_window_ms: row_u64(&row, "dedup_window_ms"),
            lease_durability: row_text(&row, "lease_durability")
                .as_deref()
                .and_then(reddb_rql::ast::QueueLeaseDurability::parse)
                .unwrap_or_default(),
        })
        .unwrap_or(default)
}

pub(super) fn queue_mode_str(store: &UnifiedStore, queue: &str) -> &'static str {
    load_queue_config(store, queue).mode.as_str()
}

fn queue_config_rows(store: &UnifiedStore, queue: &str) -> RedDBResult<Vec<EntityId>> {
    let rows =
        super::queue_storage_index::subject_rows_store(store, "queue_config", queue, None, None)?;
    Ok(match rows {
        Some(rows) => rows.into_iter().map(|(id, _)| id).collect(),
        None => meta_row_ids(store, |row| {
            row_text(row, "kind").as_deref() == Some("queue_config")
                && row_text(row, "queue").as_deref() == Some(queue)
        }),
    })
}

fn queue_config_fields(queue: &str, config: &QueueRuntimeConfig) -> HashMap<String, Value> {
    let mut fields = HashMap::new();
    fields.insert("kind".to_string(), Value::text("queue_config".to_string()));
    fields.insert("queue".to_string(), Value::text(queue.to_string()));
    fields.insert(
        "mode".to_string(),
        Value::text(config.mode.as_str().to_string()),
    );
    fields.insert("priority".to_string(), Value::Boolean(config.priority));
    fields.insert(
        "max_size".to_string(),
        config
            .max_size
            .map(|value| Value::UnsignedInteger(value as u64))
            .unwrap_or(Value::Null),
    );
    fields.insert(
        "ttl_ms".to_string(),
        config
            .ttl_ms
            .map(Value::UnsignedInteger)
            .unwrap_or(Value::Null),
    );
    fields.insert(
        "dlq".to_string(),
        config.dlq.clone().map(Value::text).unwrap_or(Value::Null),
    );
    fields.insert(
        "max_attempts".to_string(),
        Value::UnsignedInteger(u64::from(config.max_attempts)),
    );
    fields.insert(
        "lock_deadline_ms".to_string(),
        Value::UnsignedInteger(config.lock_deadline_ms),
    );
    fields.insert(
        "in_flight_cap_per_group".to_string(),
        Value::UnsignedInteger(u64::from(config.in_flight_cap_per_group)),
    );
    fields.insert(
        "retry_delay_ms".to_string(),
        config
            .retry_delay_ms
            .map(Value::UnsignedInteger)
            .unwrap_or(Value::Null),
    );
    fields.insert(
        "dedup_window_ms".to_string(),
        config
            .dedup_window_ms
            .map(Value::UnsignedInteger)
            .unwrap_or(Value::Null),
    );
    fields.insert(
        "lease_durability".to_string(),
        Value::text(config.lease_durability.as_str().to_string()),
    );
    fields
}

impl RedDBRuntime {
    pub(crate) fn sync_replicated_queue_meta(&self, entity_id: u64) {
        let store = self.inner.db.snapshot().store();
        let _ = super::queue_storage_index::prepare_meta(self);
        let Some(entity) = store.get(QUEUE_META_COLLECTION, EntityId::new(entity_id)) else {
            self.queue_hot_index().invalidate_all();
            return;
        };
        let EntityData::Row(row) = &entity.data else {
            return;
        };
        if let Some(queue) = row_text(row, "queue") {
            self.queue_hot_index().invalidate_queue(&queue);
            self.queue_hot_index().invalidate_pending(&queue);
        } else {
            self.queue_hot_index().invalidate_all();
        }
        if row_text(row, "kind").as_deref() != Some("queue_config") {
            return;
        }
        let Some(queue) = row_text(row, "queue") else {
            return;
        };
        // The primary wrote a new row for the changed settings and deleted the
        // old one. Inside a transaction, that removal is not in the log.
        if let Some(meta) = store.get_collection(QUEUE_META_COLLECTION) {
            let old = meta.query_all(|other| {
                other.id != entity.id
                    && other.data.as_row().is_some_and(|row| {
                        row_text(row, "kind").as_deref() == Some("queue_config")
                            && row_text(row, "queue").as_ref() == Some(&queue)
                    })
            });
            for row in old {
                let _ = store.delete(QUEUE_META_COLLECTION, row.id);
            }
        }
        let priority = row_bool(row, "priority").unwrap_or(false);
        let ttl_ms = row_u64(row, "ttl_ms");
        let _ = store.get_or_create_collection(&queue);
        let _ = super::queue_storage_index::prepare_queue(self, &queue);
        if let Some(ttl) = ttl_ms {
            self.inner
                .db
                .snapshot()
                .set_collection_default_ttl_ms(&queue, ttl);
        }
        if self.db().collection_contract(&queue).is_none() {
            let contract = queue_collection_contract(&queue, priority, ttl_ms);
            let _ = self.db().save_received_contract(contract);
        }
    }

    pub(crate) fn ensure_replicated_queue_contract(&self, queue: &str) {
        if self
            .inner
            .db
            .snapshot()
            .collection_contract(queue)
            .is_some()
        {
            return;
        }
        let store = self.inner.db.snapshot().store();
        let cfg = load_queue_config(store.as_ref(), queue);
        let _ = super::queue_storage_index::prepare_queue(self, queue);
        let contract = queue_collection_contract(queue, cfg.priority, cfg.ttl_ms);
        let _ = self.db().save_received_contract(contract);
    }
}

pub(super) fn remove_queue_metadata(store: &UnifiedStore, queue: &str) -> Vec<EntityId> {
    remove_meta_rows(store, |row| {
        row_text(row, "queue").as_deref() == Some(queue)
    })
}

fn queue_group_exists(store: &UnifiedStore, queue: &str, group: &str) -> RedDBResult<bool> {
    Ok(load_queue_groups(store, queue)?
        .into_iter()
        .any(|entry| entry.group == group))
}

pub(super) fn require_queue_group(
    store: &UnifiedStore,
    queue: &str,
    group: &str,
) -> RedDBResult<()> {
    if queue_group_exists(store, queue, group)? {
        Ok(())
    } else {
        Err(RedDBError::NotFound(format!(
            "consumer group '{}' not found on queue '{}'",
            group, queue
        )))
    }
}

pub(super) fn resolve_read_group(
    store: &UnifiedStore,
    queue: &str,
    group: Option<&str>,
    consumer: &str,
    config: &QueueRuntimeConfig,
) -> RedDBResult<String> {
    if let Some(group) = group {
        require_queue_group(store, queue, group)?;
        return Ok(group.to_string());
    }

    match config.mode {
        QueueMode::Work => {
            if !queue_group_exists(store, queue, WORK_DEFAULT_GROUP)? {
                let _ = save_queue_group(store, queue, WORK_DEFAULT_GROUP)?;
            }
            Ok(WORK_DEFAULT_GROUP.to_string())
        }
        QueueMode::Fanout => {
            let fanout_group = format!("{FANOUT_GROUP_PREFIX}{consumer}");
            if !queue_group_exists(store, queue, &fanout_group)? {
                let _ = save_queue_group(store, queue, &fanout_group)?;
            }
            Ok(fanout_group)
        }
    }
}

fn load_queue_groups(store: &UnifiedStore, queue: &str) -> RedDBResult<Vec<QueueGroupEntry>> {
    let Some(manager) = store.get_collection(QUEUE_META_COLLECTION) else {
        return Ok(Vec::new());
    };
    if let Some(rows) =
        super::queue_storage_index::subject_rows_store(store, "queue_group", queue, None, None)?
    {
        return Ok(rows
            .into_iter()
            .filter_map(|(entity_id, row)| {
                Some(QueueGroupEntry {
                    entity_id,
                    group: row_text(&row, "group")?,
                })
            })
            .collect());
    }
    let _publication = manager
        .has_backing()
        .then(|| store.vault_publication_lock.lock());
    let mut groups = Vec::new();
    super::function_budget::try_scan(
        |visit| manager.try_for_each_entity(usize::MAX, visit),
        |entity| {
            let Some(row) = entity.data.as_row() else {
                return true;
            };
            if row_text(row, "kind").as_deref() == Some("queue_group")
                && row_text(row, "queue").as_deref() == Some(queue)
            {
                let Some(group) = row_text(row, "group") else {
                    return true;
                };
                groups.push(QueueGroupEntry {
                    entity_id: entity.id,
                    group,
                });
            }
            true
        },
    )?;
    Ok(groups)
}

fn save_queue_group(store: &UnifiedStore, queue: &str, group: &str) -> RedDBResult<EntityId> {
    insert_meta_row(store, queue_group_fields(queue, group))
}

fn queue_group_fields(queue: &str, group: &str) -> HashMap<String, Value> {
    let mut fields = HashMap::new();
    fields.insert("kind".to_string(), Value::text("queue_group".to_string()));
    fields.insert("queue".to_string(), Value::text(queue.to_string()));
    fields.insert("group".to_string(), Value::text(group.to_string()));
    fields.insert(
        "created_at_ns".to_string(),
        Value::UnsignedInteger(now_ns()),
    );
    fields
}

pub(super) fn load_pending_entries(
    store: &UnifiedStore,
    queue: &str,
    group: Option<&str>,
    message_id: Option<EntityId>,
) -> RedDBResult<Vec<QueuePendingEntry>> {
    if store.get_collection(QUEUE_META_COLLECTION).is_none() {
        return Ok(Vec::new());
    }
    let lock_deadline_ns = load_queue_config(store, queue)
        .lock_deadline_ms
        .saturating_mul(1_000_000);
    let indexed_attempts = super::queue_storage_index::subject_rows_store(
        store,
        "queue_attempts_lc",
        queue,
        group,
        message_id.map(|id| id.raw()),
    )?;
    let mut attempts = match indexed_attempts {
        Some(attempts) => attempts,
        None => super::vcs_queue::metadata_rows(store, |row| {
            row_text(row, "kind").as_deref() == Some("queue_attempts_lc")
                && row_text(row, "queue").as_deref() == Some(queue)
        })?,
    };
    // An open transaction can replace a row, and then the others find both.
    // The old one, with the lower id, counts for them.
    attempts.sort_unstable_by_key(|(id, _)| id.raw());
    let attempts_by_key: HashMap<(String, String, u64), u64> = attempts
        .into_iter()
        .rev()
        .filter_map(|(_, row)| {
            Some((
                (
                    row_text(&row, "queue")?,
                    row_text(&row, "group")?,
                    row_u64(&row, "message_id")?,
                ),
                row_u64(&row, "attempts").unwrap_or(1),
            ))
        })
        .collect();
    let mut pending = Vec::new();
    for kind in ["queue_pending", "queue_pending_lc"] {
        match super::queue_storage_index::subject_rows_store(
            store,
            kind,
            queue,
            group,
            message_id.map(|id| id.raw()),
        )? {
            Some(rows) => pending.extend(rows),
            None => pending.extend(super::vcs_queue::metadata_rows(store, |row| {
                row_text(row, "kind").as_deref() == Some(kind)
                    && row_text(row, "queue").as_deref() == Some(queue)
                    && group
                        .map(|group_name| row_text(row, "group").as_deref() == Some(group_name))
                        .unwrap_or(true)
                    && message_id
                        .map(|candidate| row_u64(row, "message_id") == Some(candidate.raw()))
                        .unwrap_or(true)
            })?),
        }
    }
    pending.sort_unstable_by_key(|(id, _)| id.raw());
    let snapshot = super::execution_context::capture_current_snapshot();
    if snapshot
        .as_ref()
        .is_some_and(|snapshot| snapshot.branch.is_some())
    {
        let mut visible = HashSet::new();
        for (id, row) in &pending {
            if let Some(message) = row_u64(row, "message_id") {
                if store
                    .try_get(queue, EntityId::new(message), usize::MAX)?
                    .is_some_and(|entity| {
                        super::execution_context::entity_visible_with_context(
                            snapshot.as_ref(),
                            &entity,
                        )
                    })
                {
                    visible.insert(*id);
                }
            }
        }
        pending.retain(|(id, _)| visible.contains(id));
    }
    Ok(pending
        .into_iter()
        .filter_map(|(entity_id, row)| {
            let group = row_text(&row, "group")?;
            let message_id = row_u64(&row, "message_id")?;
            let kind = row_text(&row, "kind")?;
            let delivered_at_ns = if kind == "queue_pending_lc" {
                row_u64(&row, "lock_deadline_ns")
                    .unwrap_or(0)
                    .saturating_sub(lock_deadline_ns)
            } else {
                row_u64(&row, "delivered_at_ns")?
            };
            let delivery_count = if kind == "queue_pending_lc" {
                attempts_by_key
                    .get(&(queue.to_string(), group.clone(), message_id))
                    .copied()
                    .unwrap_or(1)
            } else {
                row_u64(&row, "delivery_count").unwrap_or(1)
            };
            Some(QueuePendingEntry {
                entity_id,
                group,
                message_id: EntityId::new(message_id),
                consumer: row_text(&row, "consumer").unwrap_or_default(),
                delivered_at_ns,
                delivery_count: delivery_count as u32,
            })
        })
        .collect())
}

pub(super) fn require_pending_entry(
    store: &UnifiedStore,
    queue: &str,
    group: &str,
    message_id: EntityId,
) -> RedDBResult<QueuePendingEntry> {
    load_pending_entries(store, queue, Some(group), Some(message_id))?
        .into_iter()
        .next()
        .ok_or_else(|| {
            RedDBError::NotFound(format!(
                "message '{}' is not pending in group '{}' on queue '{}'",
                message_id.raw(),
                group,
                queue
            ))
        })
}

pub(super) fn load_ack_entries(
    store: &UnifiedStore,
    queue: &str,
    group: Option<&str>,
    message_id: Option<EntityId>,
) -> RedDBResult<Vec<QueueAckEntry>> {
    let Some(manager) = store.get_collection(QUEUE_META_COLLECTION) else {
        return Ok(Vec::new());
    };
    let rows = match super::queue_storage_index::subject_rows_store(
        store,
        "queue_ack",
        queue,
        group,
        message_id.map(|id| id.raw()),
    )? {
        Some(rows) => rows,
        None => manager
            .query_all(|entity| {
                entity.data.as_row().is_some_and(|row| {
                    row_text(row, "kind").as_deref() == Some("queue_ack")
                        && row_text(row, "queue").as_deref() == Some(queue)
                        && group
                            .map(|group_name| row_text(row, "group").as_deref() == Some(group_name))
                            .unwrap_or(true)
                        && message_id
                            .map(|candidate| row_u64(row, "message_id") == Some(candidate.raw()))
                            .unwrap_or(true)
                })
            })
            .into_iter()
            .filter_map(|entity| match entity.data {
                EntityData::Row(row) => Some((entity.id, row)),
                _ => None,
            })
            .collect(),
    };
    Ok(rows
        .into_iter()
        .filter_map(|(entity_id, row)| {
            Some(QueueAckEntry {
                entity_id,
                group: row_text(&row, "group")?,
                message_id: EntityId::new(row_u64(&row, "message_id")?),
            })
        })
        .collect())
}

pub(super) fn save_queue_ack(
    store: &UnifiedStore,
    queue: &str,
    group: &str,
    message_id: EntityId,
) -> RedDBResult<()> {
    let existing = load_ack_entries(store, queue, Some(group), Some(message_id))?;
    if !existing.is_empty() {
        return Ok(());
    }

    let mut fields = HashMap::new();
    fields.insert("kind".to_string(), Value::text("queue_ack".to_string()));
    fields.insert("queue".to_string(), Value::text(queue.to_string()));
    fields.insert("group".to_string(), Value::text(group.to_string()));
    fields.insert(
        "message_id".to_string(),
        Value::UnsignedInteger(message_id.raw()),
    );
    fields.insert("acked_at_ns".to_string(), Value::UnsignedInteger(now_ns()));
    insert_meta_row(store, fields).map(|_| ())
}

pub(super) fn queue_message_completed_for_all_groups(
    store: &UnifiedStore,
    queue: &str,
    message_id: EntityId,
) -> RedDBResult<bool> {
    let groups = load_queue_groups(store, queue)?;
    let pending = load_pending_entries(store, queue, None, Some(message_id))?;
    if !pending.is_empty() {
        return Ok(false);
    }
    if groups.is_empty() {
        return Ok(true);
    }

    let acked_groups = load_ack_entries(store, queue, None, Some(message_id))?
        .into_iter()
        .map(|entry| entry.group)
        .collect::<HashSet<_>>();
    Ok(groups
        .into_iter()
        .all(|group| acked_groups.contains(&group.group)))
}

fn load_queue_message_views(
    store: &UnifiedStore,
    queue: &str,
) -> RedDBResult<Vec<QueueMessageView>> {
    load_queue_message_views_with_runtime(None, store, queue)
}

/// Count visible messages without cloning payloads or loading ordering metadata.
fn queue_capacity_reached_by_scan(
    runtime: &RedDBRuntime,
    store: &UnifiedStore,
    queue: &str,
    limit: usize,
) -> RedDBResult<bool> {
    let manager = store
        .get_collection(queue)
        .ok_or_else(|| RedDBError::NotFound(format!("queue '{queue}' not found")))?;
    let snapshot = super::impl_core::capture_current_snapshot();
    let policy = super::impl_core::rls_policy_filter_for_kind(
        runtime,
        queue,
        reddb_rql::ast::PolicyAction::Select,
        reddb_rql::ast::PolicyTargetKind::Messages,
    )?;
    if runtime.is_rls_enabled(queue) && policy.is_none() {
        return Ok(limit == 0);
    }
    let mut count = 0usize;
    manager.try_scan_for_each(
        snapshot.as_ref(),
        manager.backing_read_bytes_max().unwrap_or(usize::MAX),
        |entity| {
            if !matches!(entity.kind, EntityKind::QueueMessage { .. })
                || !matches!(entity.data, EntityData::QueueMessage(_))
            {
                return true;
            }
            if policy.as_ref().is_none_or(|filter| {
                super::query_exec::evaluate_entity_filter_with_db(
                    Some(&runtime.inner.db.snapshot()),
                    entity,
                    filter,
                    queue,
                    queue,
                )
            }) {
                count += 1;
            }
            count < limit
        },
    )?;
    Ok(count >= limit)
}

/// Kind-aware queue scan (Phase 2.5.5 RLS universal). When the
/// caller has a `RedDBRuntime` reference, the gate also applies
/// any `CREATE POLICY ... ON MESSAGES OF <queue>` predicate. In
/// autocommit / embedded paths that only have the raw store (e.g.
/// purge loops) we skip RLS because there's no session identity
/// to match against.
pub(super) fn load_queue_message_views_with_runtime(
    runtime: Option<&RedDBRuntime>,
    store: &UnifiedStore,
    queue: &str,
) -> RedDBResult<Vec<QueueMessageView>> {
    let manager = store
        .get_collection(queue)
        .ok_or_else(|| RedDBError::NotFound(format!("queue '{}' not found", queue)))?;
    // Phase 1.2 MVCC universal: capture before parallel scan. Messages
    // inserted by another connection's open txn stay invisible to
    // consumers until that txn commits (prevents phantom POPs).
    let snap_ctx = crate::runtime::impl_core::capture_current_snapshot();
    let rls_filter = match runtime {
        Some(rt) => crate::runtime::impl_core::rls_policy_filter_for_kind(
            rt,
            queue,
            reddb_rql::ast::PolicyAction::Select,
            reddb_rql::ast::PolicyTargetKind::Messages,
        )?,
        None => None,
    };
    let rls_enabled_but_denied = runtime.map(|rt| rt.is_rls_enabled(queue)).unwrap_or(false)
        && rls_filter.is_none()
        && runtime.is_some();
    if rls_enabled_but_denied {
        // RLS on + no Messages policy for this role = deny-default.
        return Ok(Vec::new());
    }
    let mut views = Vec::new();
    manager.try_scan_for_each(
        snap_ctx.as_ref(),
        manager.backing_read_bytes_max().unwrap_or(usize::MAX),
        |entity| {
            if !matches!(entity.kind, EntityKind::QueueMessage { .. }) {
                return true;
            }
            if let (Some(filter), Some(rt)) = (rls_filter.as_ref(), runtime) {
                if !crate::runtime::query_exec::evaluate_entity_filter_with_db(
                    Some(&rt.inner.db.snapshot()),
                    entity,
                    filter,
                    queue,
                    queue,
                ) {
                    return true;
                }
            }
            views.extend(queue_message_view_from_entity(entity.clone()));
            true
        },
    )?;
    // Not during the scan: it keeps the rows of the queue locked. These reads
    // wait for a write in progress, and that write can wait for those rows.
    let attempts = match runtime {
        Some(rt) if !views.is_empty() => {
            PrimaryQueueStore::new(rt.clone()).recorded_attempts(queue)
        }
        _ => HashMap::new(),
    };
    for view in &mut views {
        view.available_at_ns = read_message_available_at_ns(store, queue, view.id);
        view.ordering_key = read_message_ordering_key(store, queue, view.id);
        if let Some(&attempts) = attempts.get(&view.id.raw()) {
            view.attempts = view.attempts.max(attempts as u32);
        }
    }
    Ok(views)
}

fn queue_message_view_from_entity(entity: UnifiedEntity) -> Option<QueueMessageView> {
    let (position, _) = match &entity.kind {
        EntityKind::QueueMessage { position, queue } => (*position, queue),
        _ => return None,
    };
    let data = match entity.data {
        EntityData::QueueMessage(data) => data,
        _ => return None,
    };
    Some(QueueMessageView {
        id: entity.id,
        position,
        priority: data.priority.unwrap_or(0),
        payload: data.payload,
        attempts: data.attempts,
        max_attempts: data.max_attempts,
        enqueued_at_ns: data.enqueued_at_ns,
        available_at_ns: None,
        ordering_key: None,
    })
}

/// Insert a moved payload onto `queue` using only the payload value —
/// priority / attempts / TTL fall back to the destination queue's
/// catalog config (mirrors a fresh enqueue rather than carrying source
/// metadata over). Used by `PrimaryQueueStore::move_to_queue`, the
/// `QueueLifecycle::move_between_queues` adapter that owns only
/// `(message_id, payload)` after `pop_messages` retires the source row.
pub(super) fn insert_moved_queue_message_payload(
    store: &UnifiedStore,
    queue: &str,
    position: u64,
    payload: &Value,
    xid: Option<u64>,
) -> RedDBResult<EntityId> {
    let config = load_queue_config(store, queue);
    let enqueued_at_ns = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0);
    let mut entity = UnifiedEntity::new(
        EntityId::new(0),
        EntityKind::QueueMessage {
            queue: queue.to_string(),
            position,
        },
        EntityData::QueueMessage(Box::new(QueueMessageData {
            payload: payload.clone(),
            priority: None,
            enqueued_at_ns,
            attempts: 0,
            max_attempts: config.max_attempts,
            acked: false,
        })),
    );
    if let Some(xid) = xid {
        entity.set_xmin(xid);
    }
    super::vcs_queue::stamp_entity(store, queue, &mut entity)?;
    let id = store
        .insert_auto(queue, entity)
        .map_err(|err| RedDBError::Internal(err.to_string()))?;
    if let Some(ttl_ms) = config.ttl_ms {
        store
            .set_metadata(queue, id, queue_message_ttl_metadata(ttl_ms))
            .map_err(|err| RedDBError::Internal(err.to_string()))?;
    }
    Ok(id)
}

/// `xid` is the open transaction, as for PUSH: the message appears with its
/// COMMIT, and ROLLBACK leaves no copy in the destination.
fn insert_moved_queue_message(
    store: &UnifiedStore,
    queue: &str,
    position: u64,
    config: &QueueRuntimeConfig,
    message: &QueueMessageView,
    xid: Option<u64>,
) -> RedDBResult<EntityId> {
    let (entity, metadata) = moved_queue_message(store, queue, config, message, position, xid)?;
    let id = store
        .insert_auto(queue, entity)
        .map_err(|err| RedDBError::Internal(err.to_string()))?;
    if let Some(metadata) = metadata {
        store
            .set_metadata(queue, id, metadata)
            .map_err(|err| RedDBError::Internal(err.to_string()))?;
    }
    Ok(id)
}

/// The row for `message` in the queue that it moves to.
fn moved_queue_message(
    store: &UnifiedStore,
    queue: &str,
    config: &QueueRuntimeConfig,
    message: &QueueMessageView,
    position: u64,
    xid: Option<u64>,
) -> RedDBResult<(UnifiedEntity, Option<Metadata>)> {
    let mut entity = UnifiedEntity::new(
        EntityId::new(0),
        EntityKind::QueueMessage {
            queue: queue.to_string(),
            position,
        },
        EntityData::QueueMessage(Box::new(QueueMessageData {
            payload: message.payload.clone(),
            priority: config.priority.then_some(message.priority),
            enqueued_at_ns: message.enqueued_at_ns,
            attempts: 0,
            max_attempts: config.max_attempts,
            acked: false,
        })),
    );
    if let Some(xid) = xid {
        entity.set_xmin(xid);
    }
    super::vcs_queue::stamp_entity(store, queue, &mut entity)?;
    let metadata = (config.ttl_ms.is_some() || message.ordering_key.is_some())
        .then(|| queue_message_metadata(config.ttl_ms, None, message.ordering_key.as_deref()));
    Ok((entity, metadata))
}

fn queue_push_answer(
    raw_query: &str,
    queue: &str,
    side: QueueSide,
    message: EntityId,
) -> RuntimeQueryResult {
    let mut result =
        UnifiedResult::with_columns(vec!["message_id".into(), "side".into(), "queue".into()]);
    let mut record = UnifiedRecord::new();
    record.set("message_id", Value::text(message_id_string(message)));
    record.set(
        "side",
        Value::text(match side {
            QueueSide::Left => "left".to_string(),
            QueueSide::Right => "right".to_string(),
        }),
    );
    record.set("queue", Value::text(queue.to_string()));
    result.push(record);

    RuntimeQueryResult {
        query: raw_query.to_string(),
        mode: QueryMode::Sql,
        statement: "queue_push",
        engine: "runtime-queue",
        result,
        affected_rows: 1,
        statement_type: "insert",
        bookmark: None,
        notice: None,
    }
}

fn queue_projection_default_columns() -> Vec<String> {
    [
        "id",
        "payload",
        "priority",
        "attempts",
        "last_error",
        "enqueued_at",
        "available_at",
        "key",
        "dlq",
        "tenant",
    ]
    .into_iter()
    .map(str::to_string)
    .collect()
}

fn queue_projection_record(
    columns: &[String],
    message: &QueueMessageView,
    dlq: bool,
) -> RedDBResult<UnifiedRecord> {
    let mut record = UnifiedRecord::new();
    for column in columns {
        let value = queue_projection_value(message, dlq, column).ok_or_else(|| {
            RedDBError::Query(format!("unknown queue projection column '{}'", column))
        })?;
        record.set(column, value);
    }
    Ok(record)
}

fn queue_projection_value(message: &QueueMessageView, dlq: bool, column: &str) -> Option<Value> {
    match column {
        "id" => Some(Value::text(message_id_string(message.id))),
        "payload" => Some(message.payload.clone()),
        "priority" => Some(Value::Integer(i64::from(message.priority))),
        "attempts" => Some(Value::UnsignedInteger(u64::from(message.attempts))),
        "last_error" => Some(Value::Null),
        "enqueued_at" => Some(Value::UnsignedInteger(message.enqueued_at_ns)),
        "available_at" => Some(Value::UnsignedInteger(
            message.available_at_ns.unwrap_or(message.enqueued_at_ns),
        )),
        "key" => Some(
            message
                .ordering_key
                .as_ref()
                .map(|key| Value::text(key.clone()))
                .unwrap_or(Value::Null),
        ),
        "dlq" => Some(Value::Boolean(dlq)),
        "tenant" => queue_message_tenant(&message.payload).or(Some(Value::Null)),
        _ => None,
    }
}

fn queue_message_tenant(payload: &Value) -> Option<Value> {
    let Value::Json(bytes) = payload else {
        return None;
    };
    let json: crate::json::Value = crate::json::from_slice(bytes).ok()?;
    json.get("tenant")
        .and_then(crate::json::Value::as_str)
        .map(|tenant| Value::text(tenant.to_string()))
}

fn queue_is_dead_letter_target(store: &UnifiedStore, queue: &str) -> bool {
    let Some(manager) = store.get_collection(QUEUE_META_COLLECTION) else {
        return false;
    };
    !manager
        .query_all(|entity| {
            entity.data.as_row().is_some_and(|row| {
                row_text(row, "kind").as_deref() == Some("queue_config")
                    && row_text(row, "dlq").as_deref() == Some(queue)
            })
        })
        .is_empty()
}

fn queue_message_matches_filter(message: &QueueMessageView, dlq: bool, filter: &Filter) -> bool {
    match filter {
        Filter::Compare { field, op, value } => queue_filter_field_value(message, dlq, field)
            .is_some_and(|candidate| queue_compare_values(&candidate, value, *op)),
        Filter::CompareFields { left, op, right } => {
            match (
                queue_filter_field_value(message, dlq, left),
                queue_filter_field_value(message, dlq, right),
            ) {
                (Some(left), Some(right)) => queue_compare_values(&left, &right, *op),
                _ => false,
            }
        }
        Filter::And(left, right) => {
            queue_message_matches_filter(message, dlq, left)
                && queue_message_matches_filter(message, dlq, right)
        }
        Filter::Or(left, right) => {
            queue_message_matches_filter(message, dlq, left)
                || queue_message_matches_filter(message, dlq, right)
        }
        Filter::Not(inner) => !queue_message_matches_filter(message, dlq, inner),
        Filter::IsNull(field) => queue_filter_field_value(message, dlq, field)
            .is_none_or(|value| matches!(value, Value::Null)),
        Filter::IsNotNull(field) => queue_filter_field_value(message, dlq, field)
            .is_some_and(|value| !matches!(value, Value::Null)),
        Filter::In { field, values } => {
            queue_filter_field_value(message, dlq, field).is_some_and(|candidate| {
                values
                    .iter()
                    .any(|value| queue_values_equal(&candidate, value))
            })
        }
        Filter::Between { field, low, high } => queue_filter_field_value(message, dlq, field)
            .is_some_and(|candidate| {
                queue_compare_values(&candidate, low, CompareOp::Ge)
                    && queue_compare_values(&candidate, high, CompareOp::Le)
            }),
        Filter::Like { field, pattern } => queue_filter_text(message, dlq, field)
            .is_some_and(|value| like_matches(&value, pattern)),
        Filter::StartsWith { field, prefix } => {
            queue_filter_text(message, dlq, field).is_some_and(|value| value.starts_with(prefix))
        }
        Filter::EndsWith { field, suffix } => {
            queue_filter_text(message, dlq, field).is_some_and(|value| value.ends_with(suffix))
        }
        Filter::Contains { field, substring } => {
            queue_filter_text(message, dlq, field).is_some_and(|value| value.contains(substring))
        }
        Filter::CompareExpr { .. } => false,
    }
}

fn queue_filter_field_value(
    message: &QueueMessageView,
    dlq: bool,
    field: &FieldRef,
) -> Option<Value> {
    match field {
        FieldRef::TableColumn { table, column } if table.is_empty() => {
            queue_projection_value(message, dlq, column)
                .or_else(|| queue_payload_field_value(&message.payload, column))
        }
        FieldRef::TableColumn { column, .. } => queue_projection_value(message, dlq, column)
            .or_else(|| queue_payload_field_value(&message.payload, column)),
        _ => None,
    }
}

fn queue_payload_field_value(payload: &Value, field: &str) -> Option<Value> {
    let Value::Json(bytes) = payload else {
        return None;
    };
    let json: crate::json::Value = crate::json::from_slice(bytes).ok()?;
    let value = json.get(field)?;
    json_value_to_schema_value(value)
}

fn json_value_to_schema_value(value: &crate::json::Value) -> Option<Value> {
    if matches!(value, crate::json::Value::Null) {
        Some(Value::Null)
    } else if let Some(value) = value.as_bool() {
        Some(Value::Boolean(value))
    } else if let Some(value) = value.as_i64() {
        Some(Value::Integer(value))
    } else if let Some(value) = value.as_u64() {
        Some(Value::UnsignedInteger(value))
    } else if let Some(value) = value.as_f64() {
        Some(Value::Float(value))
    } else if let Some(value) = value.as_str() {
        Some(Value::text(value.to_string()))
    } else {
        Some(Value::Json(value.to_string_compact().into_bytes()))
    }
}

fn queue_filter_text(message: &QueueMessageView, dlq: bool, field: &FieldRef) -> Option<String> {
    queue_filter_field_value(message, dlq, field).and_then(|value| match value {
        Value::Text(value) => Some(value.to_string()),
        Value::NodeRef(value) | Value::EdgeRef(value) | Value::TableRef(value) => Some(value),
        Value::Integer(value) => Some(value.to_string()),
        Value::UnsignedInteger(value) => Some(value.to_string()),
        Value::Float(value) => Some(value.to_string()),
        Value::Boolean(value) => Some(value.to_string()),
        _ => None,
    })
}

fn queue_compare_values(left: &Value, right: &Value, op: CompareOp) -> bool {
    match op {
        CompareOp::Eq => queue_values_equal(left, right),
        CompareOp::Ne => !queue_values_equal(left, right),
        CompareOp::Lt => queue_partial_cmp(left, right).is_some_and(|ord| ord.is_lt()),
        CompareOp::Le => queue_partial_cmp(left, right).is_some_and(|ord| !ord.is_gt()),
        CompareOp::Gt => queue_partial_cmp(left, right).is_some_and(|ord| ord.is_gt()),
        CompareOp::Ge => queue_partial_cmp(left, right).is_some_and(|ord| !ord.is_lt()),
    }
}

fn queue_values_equal(left: &Value, right: &Value) -> bool {
    if let (Some(left), Some(right)) = (queue_value_number(left), queue_value_number(right)) {
        return (left - right).abs() < f64::EPSILON;
    }
    match (left, right) {
        (Value::Text(left), Value::Text(right)) => left == right,
        (Value::Boolean(left), Value::Boolean(right)) => left == right,
        _ => left == right,
    }
}

fn queue_partial_cmp(left: &Value, right: &Value) -> Option<std::cmp::Ordering> {
    if let (Some(left), Some(right)) = (queue_value_number(left), queue_value_number(right)) {
        return left.partial_cmp(&right);
    }
    match (left, right) {
        (Value::Text(left), Value::Text(right)) => Some(left.cmp(right)),
        _ => None,
    }
}

fn queue_value_number(value: &Value) -> Option<f64> {
    match value {
        Value::Integer(value) => Some(*value as f64),
        Value::UnsignedInteger(value) => Some(*value as f64),
        Value::Float(value) => Some(*value),
        Value::Text(value) => value.parse().ok(),
        _ => None,
    }
}

impl RedDBRuntime {
    /// `xmax` of a message names a transaction that is removing it or has
    /// removed it. Until ROLLBACK clears it, the message belongs to that
    /// transaction: another consumer would receive it a second time.
    pub(super) fn queue_message_is_leaving(&self, xmax: u64) -> bool {
        xmax != 0 && !self.snapshot_manager().is_aborted(xmax)
    }
}

/// Whether this statement may take the message: it is still there, in memory
/// or on disk, and no transaction is removing it.
pub(super) fn queue_message_is_free(
    runtime: &RedDBRuntime,
    store: &UnifiedStore,
    queue: &str,
    message_id: EntityId,
) -> RedDBResult<bool> {
    let message = store.try_get(queue, message_id, usize::MAX)?;
    // VERSIONED queues find a conflict with another transaction at COMMIT.
    let versioned = super::vcs_queue::runtime(store).is_some();
    Ok(message.is_some_and(|message| versioned || !runtime.queue_message_is_leaving(message.xmax)))
}

pub(super) fn sort_queue_messages(
    messages: &mut [QueueMessageView],
    config: &QueueRuntimeConfig,
    side: QueueSide,
) {
    messages.sort_by(|left, right| {
        if config.priority {
            right
                .priority
                .cmp(&left.priority)
                .then_with(|| match side {
                    QueueSide::Left => left.position.cmp(&right.position),
                    QueueSide::Right => right.position.cmp(&left.position),
                })
                .then_with(|| left.id.raw().cmp(&right.id.raw()))
        } else {
            match side {
                QueueSide::Left => left.position.cmp(&right.position),
                QueueSide::Right => right.position.cmp(&left.position),
            }
            .then_with(|| left.id.raw().cmp(&right.id.raw()))
        }
    });
}

fn seed_queue_position_bounds(
    store: &UnifiedStore,
    queue: &str,
) -> RedDBResult<Option<(u64, u64)>> {
    if let (Some(min_pos), Some(max_pos)) = (
        super::queue_storage_index::position_boundary(store, queue, false)?,
        super::queue_storage_index::position_boundary(store, queue, true)?,
    ) {
        return Ok(min_pos.zip(max_pos));
    }
    let manager = store
        .get_collection(queue)
        .ok_or_else(|| RedDBError::NotFound(format!("queue '{queue}' not found")))?;
    let snapshot = crate::runtime::impl_core::capture_current_snapshot();
    let mut bounds: Option<(u64, u64)> = None;
    manager.try_scan_for_each(snapshot.as_ref(), usize::MAX, |entity| {
        let EntityKind::QueueMessage { position, .. } = &entity.kind else {
            return true;
        };
        if !matches!(entity.data, EntityData::QueueMessage(_)) {
            return true;
        }
        bounds = Some(bounds.map_or((*position, *position), |(lo, hi)| {
            (lo.min(*position), hi.max(*position))
        }));
        true
    })?;
    Ok(bounds)
}

/// The next position on a branch or in a VERSIONED queue, whose messages differ
/// from those that the shared index knows.
fn next_queue_position(store: &UnifiedStore, queue: &str, side: QueueSide) -> RedDBResult<u64> {
    let finished = super::primary_queue_store::finished_position(store, queue)?;
    let Some((first, last)) = seed_queue_position_bounds(store, queue)? else {
        return Ok(finished.map_or(QUEUE_POSITION_CENTER, |finished| {
            QUEUE_POSITION_CENTER.max(finished.saturating_add(1))
        }));
    };
    Ok(match side {
        QueueSide::Left => first.saturating_sub(1),
        QueueSide::Right => last.max(finished.unwrap_or(0)).saturating_add(1),
    })
}

pub(super) fn increment_queue_attempts(
    store: &UnifiedStore,
    queue: &str,
    message_id: EntityId,
) -> RedDBResult<u32> {
    let manager = queue_manager(store, queue)?;
    let mut entity = manager
        .get(message_id)
        .ok_or_else(|| RedDBError::NotFound(format!("message '{}' not found", message_id.raw())))?;
    match &mut entity.data {
        EntityData::QueueMessage(message) => {
            message.attempts = message.attempts.saturating_add(1);
            let attempts = message.attempts;
            manager
                .update(entity)
                .map_err(|err| RedDBError::Internal(err.to_string()))?;
            Ok(attempts)
        }
        _ => Err(RedDBError::Query(format!(
            "entity '{}' is not a queue message",
            message_id.raw()
        ))),
    }
}

pub(super) fn queue_message_attempts(
    store: &UnifiedStore,
    queue: &str,
    message_id: EntityId,
) -> RedDBResult<u32> {
    Ok(queue_message_data(store, queue, message_id)?.attempts)
}

pub(super) fn queue_message_max_attempts(
    store: &UnifiedStore,
    queue: &str,
    message_id: EntityId,
) -> RedDBResult<u32> {
    Ok(queue_message_data(store, queue, message_id)?.max_attempts)
}

pub(super) fn queue_message_payload(
    store: &UnifiedStore,
    queue: &str,
    message_id: EntityId,
) -> RedDBResult<Value> {
    Ok(queue_message_data(store, queue, message_id)?.payload)
}

pub(super) fn queue_message_pending_any(
    store: &UnifiedStore,
    queue: &str,
    message_id: EntityId,
) -> RedDBResult<bool> {
    Ok(!load_pending_entries(store, queue, None, Some(message_id))?.is_empty())
}

pub(super) fn queue_message_pending_for_group(
    store: &UnifiedStore,
    queue: &str,
    group: &str,
    message_id: EntityId,
) -> RedDBResult<bool> {
    Ok(!load_pending_entries(store, queue, Some(group), Some(message_id))?.is_empty())
}

pub(super) fn queue_message_acked_for_group(
    store: &UnifiedStore,
    queue: &str,
    group: &str,
    message_id: EntityId,
) -> RedDBResult<bool> {
    Ok(!load_ack_entries(store, queue, Some(group), Some(message_id))?.is_empty())
}

fn queue_manager(
    store: &UnifiedStore,
    queue: &str,
) -> RedDBResult<Arc<crate::storage::unified::SegmentManager>> {
    store
        .get_collection(queue)
        .ok_or_else(|| RedDBError::NotFound(format!("queue '{}' not found", queue)))
}

pub(super) fn queue_message_data(
    store: &UnifiedStore,
    queue: &str,
    message_id: EntityId,
) -> RedDBResult<QueueMessageData> {
    let manager = queue_manager(store, queue)?;
    let entity = manager
        .get(message_id)
        .ok_or_else(|| RedDBError::NotFound(format!("message '{}' not found", message_id.raw())))?;
    match entity.data {
        EntityData::QueueMessage(message) => Ok(*message),
        _ => Err(RedDBError::Query(format!(
            "entity '{}' is not a queue message",
            message_id.raw()
        ))),
    }
}

pub(super) fn insert_meta_row(
    store: &UnifiedStore,
    fields: HashMap<String, Value>,
) -> RedDBResult<EntityId> {
    let mut entity = new_meta_row(store, fields)?;
    super::queue_transactions::stamp(store, &mut entity);
    super::vcs_queue::stamp_entity(store, QUEUE_META_COLLECTION, &mut entity)?;
    // The commands that change settings and groups send those rows themselves.
    let operational = entity
        .data
        .as_row()
        .is_some_and(super::vcs_queue::operational);
    let id = store.insert_auto(QUEUE_META_COLLECTION, entity)?;
    super::queue_transactions::added(store, id);
    if operational {
        super::vcs_queue::record_change(
            store,
            crate::replication::cdc::ChangeOperation::Insert,
            QUEUE_META_COLLECTION,
            id,
        );
    }
    Ok(id)
}

/// A row for `red.queue.meta` that is not stored yet.
pub(super) fn new_meta_row(
    store: &UnifiedStore,
    fields: HashMap<String, Value>,
) -> RedDBResult<UnifiedEntity> {
    let created = store.get_collection(QUEUE_META_COLLECTION).is_none();
    let _ = store.get_or_create_collection(QUEUE_META_COLLECTION);
    if created {
        super::queue_storage_index::prepare_meta_store(store)?;
    }
    Ok(UnifiedEntity::new(
        store.next_entity_id(),
        EntityKind::TableRow {
            table: Arc::from(QUEUE_META_COLLECTION),
            row_id: 0,
        },
        EntityData::Row(RowData {
            columns: Vec::new(),
            named: Some(Box::new(fields)),
            schema: None,
        }),
    ))
}

pub(super) fn remove_meta_rows(
    store: &UnifiedStore,
    predicate: impl Fn(&RowData) -> bool + Sync,
) -> Vec<EntityId> {
    let mut rows = meta_row_ids(store, predicate);
    rows.retain(|&id| super::vcs_queue::delete_metadata(store, id).is_ok());
    rows
}

pub(super) fn meta_row_ids(
    store: &UnifiedStore,
    predicate: impl Fn(&RowData) -> bool + Sync,
) -> Vec<EntityId> {
    match super::vcs_queue::metadata_rows(store, predicate) {
        Ok(rows) => rows.into_iter().map(|(id, _)| id).collect(),
        Err(error) => {
            super::vcs_queue::record_error(error);
            Vec::new()
        }
    }
}

pub(super) fn reclaim_expired_queue_dedup(
    store: &UnifiedStore,
    queue: &str,
    now_ns: u64,
) -> RedDBResult<Vec<EntityId>> {
    // Expiry is authoritative at lookup even while cleanup has a backlog.
    let rows = super::queue_storage_index::dedup_rows(store, queue, None, now_ns, 64)?;
    let mut removed = Vec::with_capacity(rows.len());
    for (id, _) in rows {
        super::vcs_queue::delete_metadata(store, id)?;
        removed.push(id);
    }
    Ok(removed)
}

pub(super) fn find_queue_dedup(
    store: &UnifiedStore,
    queue: &str,
    dedup_key: &str,
    now_ns: u64,
) -> RedDBResult<Option<EntityId>> {
    Ok(
        super::queue_storage_index::dedup_rows(store, queue, Some(dedup_key), now_ns, 1)?
            .into_iter()
            .next()
            .and_then(|(_, message)| message)
            .map(EntityId::new),
    )
}

pub(super) fn record_queue_dedup(
    store: &UnifiedStore,
    queue: &str,
    dedup_key: &str,
    message_id: EntityId,
    expires_at_ns: u64,
    tenant: Option<&str>,
) -> RedDBResult<EntityId> {
    let fields = queue_dedup_fields(queue, dedup_key, message_id, expires_at_ns, tenant);
    insert_meta_row(store, fields)
}

fn queue_dedup_fields(
    queue: &str,
    dedup_key: &str,
    message_id: EntityId,
    expires_at_ns: u64,
    tenant: Option<&str>,
) -> HashMap<String, Value> {
    let mut fields = HashMap::new();
    if let Some(tenant) = tenant {
        fields.insert("tenant".to_string(), Value::text(tenant.to_string()));
    }
    fields.insert(
        "kind".to_string(),
        Value::text(KIND_QUEUE_PUSH_DEDUP.to_string()),
    );
    fields.insert("queue".to_string(), Value::text(queue.to_string()));
    fields.insert("dedup_key".to_string(), Value::text(dedup_key.to_string()));
    fields.insert(
        "message_id".to_string(),
        Value::UnsignedInteger(message_id.raw()),
    );
    fields.insert(
        "expires_at_ns".to_string(),
        Value::UnsignedInteger(expires_at_ns),
    );
    fields
}

pub(super) fn delete_meta_entity(store: &UnifiedStore, entity_id: EntityId) {
    let _ = super::vcs_queue::delete_metadata(store, entity_id);
}

fn queue_message_lock_key(queue: &str, message_id: EntityId) -> String {
    format!("{queue}:{}", message_id.raw())
}

pub(super) fn queue_message_lock_handle(
    runtime: &RedDBRuntime,
    queue: &str,
    message_id: EntityId,
) -> Arc<parking_lot::Mutex<()>> {
    let key = queue_message_lock_key(queue, message_id);
    if let Some(lock) = runtime.inner.queue_message_locks.read().get(&key).cloned() {
        return lock;
    }

    let mut locks = runtime.inner.queue_message_locks.write();
    locks
        .entry(key)
        .or_insert_with(|| Arc::new(parking_lot::Mutex::new(())))
        .clone()
}

pub(super) fn forget_queue_message_lock(runtime: &RedDBRuntime, queue: &str, message_id: EntityId) {
    runtime
        .inner
        .queue_message_locks
        .write()
        .remove(&queue_message_lock_key(queue, message_id));
}

fn parse_message_id(value: &str) -> RedDBResult<EntityId> {
    let raw = value.strip_prefix('e').unwrap_or(value);
    raw.parse::<u64>()
        .map(EntityId::new)
        .map_err(|_| RedDBError::Query(format!("invalid message id '{}'", value)))
}

/// ADR 0026: resolve the ACK/NACK handle. When `delivery_id` is supplied,
/// it wins unconditionally — strict failure if the handle does not resolve
/// to a live pending delivery on `queue`. When only the legacy tuple is
/// supplied, emit a rate-limited deprecation log line and use the tuple.
/// At least one handle must be present.
pub(super) fn resolve_ack_nack_handle(
    store: &UnifiedStore,
    queue: &str,
    group_hint: &str,
    message_id_hint: &str,
    delivery_id: Option<&str>,
) -> RedDBResult<(String, EntityId)> {
    if let Some(did) = delivery_id {
        return resolve_delivery_id(store, queue, did);
    }
    if group_hint.is_empty() || message_id_hint.is_empty() {
        return Err(RedDBError::Query(
            "ACK/NACK requires either GROUP <group> '<message_id>' or WITH delivery_id = '<id>'"
                .to_string(),
        ));
    }
    log_tuple_deprecation(queue);
    let entity = parse_message_id(message_id_hint)?;
    Ok((group_hint.to_string(), entity))
}

fn resolve_delivery_id(
    store: &UnifiedStore,
    queue: &str,
    delivery_id: &str,
) -> RedDBResult<(String, EntityId)> {
    if store.get_collection(QUEUE_META_COLLECTION).is_none() {
        return Err(RedDBError::Query(format!(
            "delivery_id '{}' does not resolve to a live pending delivery",
            delivery_id
        )));
    }
    let rows = match super::queue_storage_index::delivery_rows_store(store, delivery_id)? {
        Some(rows) => rows,
        None => super::vcs_queue::metadata_rows(store, |row| {
            row_text(row, "kind").as_deref() == Some("queue_pending_lc")
                && row_text(row, "delivery_id").as_deref() == Some(delivery_id)
        })?,
    };
    for (_, row) in rows {
        if row_text(&row, "kind").as_deref() == Some("queue_pending_lc") {
            let row_queue = row_text(&row, "queue").unwrap_or_default();
            let row_group = row_text(&row, "group").unwrap_or_default();
            let row_message = row_u64(&row, "message_id").unwrap_or(0);
            if row_queue != queue {
                return Err(RedDBError::Query(format!(
                    "delivery_id '{}' belongs to queue '{}', not '{}'",
                    delivery_id, row_queue, queue
                )));
            }
            return Ok((row_group, EntityId::new(row_message)));
        }
    }
    Err(RedDBError::Query(format!(
        "delivery_id '{}' does not resolve to a live pending delivery",
        delivery_id
    )))
}

/// Per-(connection, queue) rate-limited "tuple ACK is deprecated" log line.
/// One emission per minute matches ADR 0026's operational guidance.
fn log_tuple_deprecation(queue: &str) {
    use std::sync::atomic::Ordering;
    use std::sync::{Mutex, OnceLock};
    use std::time::Instant;

    static LAST_EMIT: OnceLock<Mutex<HashMap<(u64, String), Instant>>> = OnceLock::new();
    const COOLDOWN: std::time::Duration = std::time::Duration::from_secs(60);

    let map = LAST_EMIT.get_or_init(|| Mutex::new(HashMap::new()));
    let key = (
        super::request_connection::lasting_connection_id(),
        queue.to_string(),
    );
    let now = Instant::now();
    let mut guard = match map.lock() {
        Ok(g) => g,
        Err(_) => return,
    };
    let should_emit =
        !matches!(guard.get(&key), Some(prev) if now.duration_since(*prev) < COOLDOWN);
    if should_emit {
        guard.insert(key.clone(), now);
        drop(guard);
        TUPLE_DEPRECATION_EMITS.fetch_add(1, Ordering::Relaxed);
        tracing::warn!(
            target: "reddb::queue_lifecycle",
            queue = queue,
            connection_id = key.0,
            "ACK/NACK by (queue, group, message_id) tuple is deprecated; \
             switch to the server-issued delivery_id (ADR 0026). \
             The tuple path will be removed one minor release after introduction.",
        );
    }
}

/// Total count of tuple-deprecation log emissions since process start.
/// Intentionally process-wide and `pub` so the transport-bridge
/// integration tests can observe that the legacy tuple path emitted a
/// deprecation while the `delivery_id` path stayed silent, without
/// having to plumb a `tracing::Subscriber` through every test.
pub static TUPLE_DEPRECATION_EMITS: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);

fn message_id_string(message_id: EntityId) -> String {
    message_id.raw().to_string()
}

/// Issue #917 — render a delivered queue message as the JSON object the
/// RedWire `QueueEventPush` frame carries. Mirrors the column shape the
/// SQL `QUEUE READ` projection emits (`message_id` / `delivery_id` /
/// `payload` / `consumer` / `delivery_count`) so the wire push and the pull path
/// stay client-compatible.
fn delivered_message_json(
    message: crate::runtime::queue_lifecycle::DeliveredMessage,
) -> crate::serde_json::Value {
    use crate::serde_json::{Map, Value as JsonValue};
    let mut obj = Map::new();
    obj.insert(
        "message_id".to_string(),
        JsonValue::String(message_id_string(EntityId::new(message.message_id))),
    );
    obj.insert(
        "delivery_id".to_string(),
        JsonValue::String(message.delivery_id),
    );
    obj.insert("payload".to_string(), message.payload.to_json());
    obj.insert("consumer".to_string(), JsonValue::String(message.consumer));
    obj.insert(
        "delivery_count".to_string(),
        JsonValue::Number(message.delivery_count as f64),
    );
    JsonValue::Object(obj)
}

/// Slice 10 of issue #527 — render-time scan of pending entries
/// per (queue, group) for `queue_pending_gauge` exposition. Walks
/// `red.queue.meta` across both resident and paged storage so the
/// gauge reflects both active `queue_pending_lc` deliveries and
/// legacy `queue_pending` rows without drifting from the source of
/// truth.
pub(crate) fn pending_counts_by_group(
    store: &UnifiedStore,
) -> std::collections::BTreeMap<(String, String), u64> {
    let mut counts: std::collections::BTreeMap<(String, String), u64> =
        std::collections::BTreeMap::new();
    let Some(manager) = store.get_collection(QUEUE_META_COLLECTION) else {
        return counts;
    };
    let mut seen_pending: HashSet<(String, String, u64)> = HashSet::new();
    let record_entity =
        |entity: &UnifiedEntity,
         counts: &mut std::collections::BTreeMap<(String, String), u64>,
         seen_pending: &mut HashSet<(String, String, u64)>| {
            if !crate::storage::unified::SegmentManager::scan_entity_visible(None, entity) {
                return;
            }
            let Some(row) = entity.data.as_row() else {
                return;
            };
            if !matches!(
                row_text(row, "kind").as_deref(),
                Some("queue_pending") | Some("queue_pending_lc")
            ) {
                return;
            }
            let (Some(queue), Some(group)) = (row_text(row, "queue"), row_text(row, "group"))
            else {
                return;
            };
            if let Some(message_id) = row_u64(row, "message_id") {
                if !seen_pending.insert((queue.clone(), group.clone(), message_id)) {
                    return;
                }
            }
            *counts.entry((queue, group)).or_insert(0) += 1;
        };
    if manager
        .try_for_each_entity(usize::MAX, |entity| {
            record_entity(entity, &mut counts, &mut seen_pending);
            true
        })
        .is_err()
    {
        counts.clear();
        seen_pending.clear();
        manager.for_each_entity(|entity| {
            record_entity(entity, &mut counts, &mut seen_pending);
            true
        });
    }
    counts
}

pub(super) fn row_text(row: &RowData, field: &str) -> Option<String> {
    match row.get_field(field)?.clone() {
        Value::Text(value) => Some(value.to_string()),
        Value::NodeRef(value) => Some(value),
        Value::EdgeRef(value) => Some(value),
        Value::TableRef(value) => Some(value),
        _ => None,
    }
}

pub(super) fn row_u64(row: &RowData, field: &str) -> Option<u64> {
    match row.get_field(field)?.clone() {
        Value::UnsignedInteger(value) => Some(value),
        Value::Integer(value) if value >= 0 => Some(value as u64),
        Value::Float(value) if value >= 0.0 => Some(value as u64),
        Value::Text(value) => value.parse().ok(),
        _ => None,
    }
}

fn row_bool(row: &RowData, field: &str) -> Option<bool> {
    match row.get_field(field)?.clone() {
        Value::Boolean(value) => Some(value),
        Value::Text(value) => match value.to_ascii_lowercase().as_str() {
            "true" => Some(true),
            "false" => Some(false),
            _ => None,
        },
        _ => None,
    }
}

fn queue_collection_contract(
    name: &str,
    priority: bool,
    ttl_ms: Option<u64>,
) -> crate::physical::CollectionContract {
    let now = current_unix_ms();
    let mut context_index_fields = Vec::new();
    if priority {
        context_index_fields.push("priority".to_string());
    }

    crate::physical::CollectionContract {
        graph_contract: None,
        name: name.to_string(),
        description: None,
        description_generated: false,
        declared_model: crate::catalog::CollectionModel::Queue,
        schema_mode: crate::catalog::SchemaMode::Dynamic,
        origin: crate::physical::ContractOrigin::Explicit,
        version: 1,
        created_at_unix_ms: now,
        updated_at_unix_ms: now,
        default_ttl_ms: ttl_ms,
        vector_dimension: None,
        vector_metric: None,
        vector_index_strategy: crate::catalog::VectorIndexStrategy::Standard,
        context_index_fields,
        declared_columns: Vec::new(),
        table_def: None,
        timestamps_enabled: false,
        context_index_enabled: false,
        metrics_raw_retention_ms: None,
        pg_publications: Vec::new(),
        metrics_rollup_policies: Vec::new(),
        metrics_tenant_identity: None,
        metrics_namespace: None,
        // Queues manipulate messages via push/pop/ack — the row DML
        // paths never apply. Flag it as append_only so inadvertent
        // `UPDATE/DELETE FROM queue_name` statements fail loudly.
        append_only: true,
        subscriptions: Vec::new(),
        analytics_config: Vec::new(),
        session_key: None,
        session_gap_ms: None,
        retention_duration_ms: None,
        retention_column: None,
        analytical_storage: None,

        ai_policy: None,
    }
}

fn current_unix_ms() -> u128 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
}

pub(super) fn now_ns() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos() as u64
}

pub(super) fn queue_message_ttl_metadata(ttl_ms: u64) -> Metadata {
    queue_message_metadata(Some(ttl_ms), None, None)
}

/// Build the per-message metadata row attached to a queue message. Both
/// fields are optional — `_ttl_ms` carries the per-message TTL (existing
/// behaviour) and `_available_at_ns` carries the first-delivery instant
/// for delayed messages (issue #722). When both are present they share
/// the same row, since `UnifiedStore::set_metadata` replaces the entry.
pub(super) fn queue_message_metadata(
    ttl_ms: Option<u64>,
    available_at_ns: Option<u64>,
    ordering_key: Option<&str>,
) -> Metadata {
    let mut fields = HashMap::new();
    if let Some(ttl_ms) = ttl_ms {
        fields.insert(
            "_ttl_ms".to_string(),
            if ttl_ms <= i64::MAX as u64 {
                MetadataValue::Int(ttl_ms as i64)
            } else {
                MetadataValue::Timestamp(ttl_ms)
            },
        );
    }
    if let Some(at_ns) = available_at_ns {
        fields.insert(
            "_available_at_ns".to_string(),
            MetadataValue::Timestamp(at_ns),
        );
    }
    if let Some(key) = ordering_key {
        fields.insert(
            "_ordering_key".to_string(),
            MetadataValue::String(key.to_string()),
        );
    }
    Metadata::with_fields(fields)
}

/// Smallest future `available_at_ns` among messages currently sitting
/// on `queue`. Used by `QUEUE READ … WAIT` (issue #722) to cap the
/// condvar park horizon: without this, a waiter on a quiet queue with
/// only delayed messages would never wake when one became due, since
/// the wait registry is only notified by producer commits. Returns
/// `None` when no future-dated message exists (the common case — the
/// caller falls back to the user-supplied wait budget).
pub(super) fn earliest_future_available_at(store: &UnifiedStore, queue: &str) -> Option<u64> {
    let now_ns = now_ns();
    let views = load_queue_message_views_with_runtime(None, store, queue).ok()?;
    views
        .iter()
        .filter_map(|v| v.available_at_ns)
        .filter(|at| *at > now_ns)
        .min()
}

/// Update the `_available_at_ns` metadata for a queue message in place
/// without dropping any `_ttl_ms` already present (issue #723 — used by
/// NACK retry delay). `available_at_ns = None` clears the field. The
/// `fallback_ttl_ms` argument is consulted only when the existing
/// metadata row carries no `_ttl_ms` — keeps the per-message TTL in
/// sync with the queue default in the common case where no per-message
/// TTL was set explicitly. Tolerant of missing collections / entities:
/// returns `Ok(())` rather than failing the surrounding NACK if the
/// underlying message has gone away between resolution and metadata
/// update (a benign race; the next delivery cycle reflects truth).
pub(super) fn set_message_available_at_ns(
    store: &UnifiedStore,
    queue: &str,
    message_id: EntityId,
    available_at_ns: Option<u64>,
    fallback_ttl_ms: Option<u64>,
) -> RedDBResult<()> {
    if let Some(runtime) = super::vcs_queue::runtime(store) {
        if runtime.vcs_is_versioned(queue)? {
            let previous = super::vcs_queue::metadata_rows(store, |row| {
                row_text(row, "kind").as_deref() == Some("queue_retry")
                    && row_text(row, "queue").as_deref() == Some(queue)
                    && row_u64(row, "message_id") == Some(message_id.raw())
            })?;
            for (id, _) in previous {
                super::vcs_queue::delete_metadata(store, id)?;
            }
            insert_meta_row(
                store,
                HashMap::from([
                    ("kind".into(), Value::text("queue_retry")),
                    ("queue".into(), Value::text(queue)),
                    (
                        "message_id".into(),
                        Value::UnsignedInteger(message_id.raw()),
                    ),
                    (
                        "available_at_ns".into(),
                        Value::UnsignedInteger(available_at_ns.unwrap_or(0)),
                    ),
                ]),
            )?;
            return Ok(());
        }
    }
    super::queue_transactions::before_delay(store, queue, message_id);
    let existing_ttl_ms = store
        .get_metadata(queue, message_id)
        .and_then(|md| match md.get("_ttl_ms")? {
            MetadataValue::Int(i) if *i >= 0 => Some(*i as u64),
            MetadataValue::Timestamp(t) => Some(*t),
            _ => None,
        })
        .or(fallback_ttl_ms);
    let existing_ordering_key = read_message_ordering_key(store, queue, message_id);
    let metadata = queue_message_metadata(
        existing_ttl_ms,
        available_at_ns,
        existing_ordering_key.as_deref(),
    );
    match store.set_metadata(queue, message_id, metadata) {
        Ok(()) => Ok(()),
        Err(crate::storage::StoreError::CollectionNotFound(_)) => Ok(()),
        Err(err) => Err(RedDBError::Internal(err.to_string())),
    }
}

/// Read the `_ordering_key` metadata for a queue message. Returns `None`
/// for keyless messages or when the metadata row is absent.
pub(super) fn read_message_ordering_key(
    store: &UnifiedStore,
    queue: &str,
    message_id: EntityId,
) -> Option<String> {
    let md = store.get_metadata(queue, message_id)?;
    match md.get("_ordering_key")? {
        MetadataValue::String(value) => Some(value.clone()),
        _ => None,
    }
}

/// Read the `_available_at_ns` metadata for a queue message. Returns
/// `None` for messages with no delay (the common case) or when the
/// metadata row is missing entirely.
pub(super) fn read_message_available_at_ns(
    store: &UnifiedStore,
    queue: &str,
    message_id: EntityId,
) -> Option<u64> {
    if super::execution_context::capture_current_snapshot()
        .is_some_and(|snapshot| snapshot.branch.is_some())
    {
        match super::vcs_queue::metadata_rows(store, |row| {
            row_text(row, "kind").as_deref() == Some("queue_retry")
                && row_text(row, "queue").as_deref() == Some(queue)
                && row_u64(row, "message_id") == Some(message_id.raw())
        }) {
            Ok(rows) => {
                if let Some((_, row)) = rows.last() {
                    return row_u64(row, "available_at_ns");
                }
            }
            Err(error) => {
                super::vcs_queue::record_error(error);
                return None;
            }
        }
    }
    let md = store.get_metadata(queue, message_id)?;
    match md.get("_available_at_ns")? {
        MetadataValue::Timestamp(t) => Some(*t),
        MetadataValue::Int(i) if *i >= 0 => Some(*i as u64),
        _ => None,
    }
}

#[cfg(test)]
mod presence_integration_tests {
    use super::*;
    use crate::storage::queue::presence::{PresenceState, DEFAULT_PRESENCE_TTL_MS};
    use crate::{RedDBOptions, RedDBRuntime};

    /// The consumer keeps up, so no event may leave for the dead-letter queue,
    /// however many the server has sent since its start (B-575).
    #[test]
    fn consumed_events_do_not_count_against_later_ones() {
        let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
        rt.execute_query("CREATE QUEUE t_events").unwrap();
        rt.execute_query("CREATE TABLE t (id INT, v TEXT) WITH EVENTS TO t_events")
            .unwrap();
        for id in 0..8 {
            let v = "x".repeat(1024);
            rt.execute_query(&format!("INSERT INTO t (id, v) VALUES ({id}, '{v}')"))
                .unwrap();
            let popped = rt.execute_query("QUEUE POP t_events").unwrap();
            assert_eq!(popped.result.records.len(), 1, "event {id} is missing");
        }
        assert!(rt
            .db()
            .store()
            .get_collection("t_events_outbox_dlq")
            .is_none());
    }

    /// A reader once waited for a write while it kept the rows of the queue
    /// locked, and the write waited for those rows. Both waited forever, and
    /// with them every other write.
    #[test]
    fn reading_a_queue_does_not_block_writers_forever() {
        let directory = tempfile::tempdir().expect("temporary directory");
        for options in [
            RedDBOptions::in_memory(),
            RedDBOptions::persistent(directory.path().join("queue.rdb")),
            RedDBOptions::persistent(directory.path().join("primary.rdb"))
                .with_replication(crate::replication::ReplicationConfig::primary()),
        ] {
            let rt = RedDBRuntime::with_options(options).unwrap();
            rt.execute_query("CREATE QUEUE jobs").unwrap();
            for message in 0..200 {
                rt.execute_query(&format!("QUEUE PUSH jobs 'm{message}'"))
                    .unwrap();
            }
            let (finished, wait) = std::sync::mpsc::channel();
            for query in [
                "SELECT id, attempts FROM QUEUE jobs",
                "QUEUE LEN jobs",
                "QUEUE PUSH jobs 'more'",
                "QUEUE PUSH jobs 'even more'",
            ] {
                let (rt, finished) = (rt.clone(), finished.clone());
                std::thread::spawn(move || {
                    for _ in 0..150 {
                        rt.execute_query(query).unwrap();
                    }
                    finished.send(query).unwrap();
                });
            }
            for _ in 0..4 {
                wait.recv_timeout(std::time::Duration::from_secs(60))
                    .expect("a command still waits for another one");
            }
            assert_eq!(queue_len(&rt, "jobs"), 500);
        }
    }

    /// The same with a write that has begun when the reader comes.
    #[test]
    fn a_queue_reader_lets_a_write_in_progress_finish() {
        let directory = tempfile::tempdir().expect("temporary directory");
        let persistent = |name: &str| RedDBOptions::persistent(directory.path().join(name));
        let mut wrong = Vec::new();
        for (server, options) in [
            ("in memory", RedDBOptions::in_memory()),
            ("on disk", persistent("single.rdb")),
            (
                "primary",
                persistent("primary.rdb")
                    .with_replication(crate::replication::ReplicationConfig::primary()),
            ),
        ] {
            let rt = RedDBRuntime::with_options(options).unwrap();
            for (at, read) in [
                "SELECT id, attempts FROM QUEUE jobs",
                "QUEUE LEN jobs",
                "QUEUE MOVE FROM jobs TO others LIMIT 1",
            ]
            .into_iter()
            .enumerate()
            {
                let read = read
                    .replace("jobs", &format!("jobs{at}"))
                    .replace("others", &format!("others{at}"));
                rt.execute_query(&format!("CREATE QUEUE jobs{at}")).unwrap();
                rt.execute_query(&format!("CREATE QUEUE others{at}"))
                    .unwrap();
                rt.execute_query(&format!("QUEUE PUSH jobs{at} 'first'"))
                    .unwrap();
                let (finished, wait) = std::sync::mpsc::channel();
                let (writer, write_finished) = (rt.clone(), finished.clone());
                let (begun, wait_for_begin) = std::sync::mpsc::channel();
                std::thread::spawn(move || {
                    let store = writer.db().store();
                    let _write = store.vault_publication_lock.lock();
                    begun.send(()).unwrap();
                    std::thread::sleep(std::time::Duration::from_millis(500));
                    writer
                        .execute_query(&format!("QUEUE PUSH jobs{at} 'second'"))
                        .unwrap();
                    write_finished.send(()).unwrap();
                });
                wait_for_begin.recv().unwrap();
                let (reader, command) = (rt.clone(), read.clone());
                std::thread::spawn(move || {
                    reader.execute_query(&command).unwrap();
                    finished.send(()).unwrap();
                });
                let limit = std::time::Duration::from_secs(10);
                if (0..2).any(|_| wait.recv_timeout(limit).is_err()) {
                    wrong.push(format!("{server}: {read}"));
                    // Its lock is never released.
                    break;
                }
            }
        }
        assert!(wrong.is_empty(), "blocked forever: {wrong:?}");
    }

    /// The attempts that a reader shows are those of the deliveries.
    #[test]
    fn a_reader_sees_the_attempts_of_every_message() {
        let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
        for sql in [
            "CREATE QUEUE jobs MAX_ATTEMPTS 5",
            "QUEUE GROUP CREATE jobs workers",
            "QUEUE PUSH jobs 'one'",
            "QUEUE PUSH jobs 'two'",
            "QUEUE READ jobs GROUP workers CONSUMER w COUNT 1",
        ] {
            rt.execute_query(sql).unwrap();
        }
        let answer = rt.execute_query("SELECT attempts FROM QUEUE jobs").unwrap();
        let attempts: Vec<_> = answer
            .result
            .records
            .iter()
            .map(|record| record.get("attempts").expect("attempts").display_string())
            .collect();
        assert_eq!(attempts, ["1", "0"]);
    }

    fn queue_len(rt: &RedDBRuntime, queue: &str) -> u64 {
        let answer = rt.execute_query(&format!("QUEUE LEN {queue}")).unwrap();
        match answer.result.records[0].get("len") {
            Some(Value::UnsignedInteger(len)) => *len,
            other => panic!("length of {queue}: {other:?}"),
        }
    }

    /// Also when a policy hides every message from the writer.
    #[test]
    fn events_stop_exactly_at_max_size_with_one_writer() {
        for hidden in [false, true] {
            let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
            rt.execute_query("CREATE QUEUE t_events MAX_SIZE 5")
                .unwrap();
            rt.execute_query("CREATE TABLE t (id INT) WITH EVENTS TO t_events")
                .unwrap();
            if hidden {
                rt.execute_query("ALTER TABLE t_events ENABLE ROW LEVEL SECURITY")
                    .unwrap();
            }
            for id in 0..8 {
                rt.execute_query(&format!("INSERT INTO t (id) VALUES ({id})"))
                    .unwrap();
            }
            if hidden {
                rt.execute_query("ALTER TABLE t_events DISABLE ROW LEVEL SECURITY")
                    .unwrap();
            }
            assert_eq!(queue_len(&rt, "t_events"), 5, "hidden: {hidden}");
            assert_eq!(queue_len(&rt, "t_events_outbox_dlq"), 3, "hidden: {hidden}");
        }
    }

    /// Counting and inserting are two steps, so each other writer can add one
    /// event more. None may get lost.
    #[test]
    fn events_of_several_writers_stay_near_max_size() {
        const WRITERS: u64 = 4;
        const EACH: u64 = 10;
        let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
        rt.execute_query("CREATE QUEUE t_events MAX_SIZE 5")
            .unwrap();
        rt.execute_query("CREATE TABLE t (id INT) WITH EVENTS TO t_events")
            .unwrap();
        std::thread::scope(|scope| {
            for writer in 0..WRITERS {
                let rt = &rt;
                scope.spawn(move || {
                    for n in 0..EACH {
                        let id = writer * EACH + n;
                        rt.execute_query(&format!("INSERT INTO t (id) VALUES ({id})"))
                            .unwrap();
                    }
                });
            }
        });
        let kept = queue_len(&rt, "t_events");
        assert!((5..5 + WRITERS).contains(&kept), "{kept}");
        assert_eq!(kept + queue_len(&rt, "t_events_outbox_dlq"), WRITERS * EACH);
    }

    /// All look for the queue before one of them can create it.
    #[test]
    fn an_event_queue_created_by_another_writer_is_used() {
        let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
        let store = rt.db().store();
        std::thread::scope(|scope| {
            let publication = store.vault_publication_lock.lock();
            let writers: Vec<_> = (0..4)
                .map(|_| {
                    scope.spawn(|| {
                        crate::runtime::impl_ddl::ensure_event_target_queue_pub(&rt, "events")
                            .map_err(|err| err.to_string())
                    })
                })
                .collect();
            std::thread::sleep(std::time::Duration::from_millis(300));
            drop(publication);
            for writer in writers {
                assert_eq!(writer.join().unwrap(), Ok(()));
            }
        });
    }

    #[test]
    fn a_collection_of_another_kind_is_not_used_instead() {
        use crate::catalog::CollectionModel;
        use crate::runtime::ddl::polymorphic_resolver::create_if_missing;
        let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
        rt.execute_query("CREATE TABLE plain (id INT)").unwrap();
        let create = |name: &str, model| {
            create_if_missing(&rt.db(), name, model).map_err(|err| err.to_string())
        };
        for model in [
            CollectionModel::Queue,
            CollectionModel::KV,
            CollectionModel::CONFIG,
        ] {
            let error = create("plain", model).unwrap_err();
            assert!(error.contains("model mismatch"), "{error}");
        }
        assert!(rt.execute_query("KV PUT plain.a = 1").is_err());
        let rows = rt.execute_query("SELECT * FROM plain").unwrap();
        assert!(rows.result.records.is_empty());
        assert_eq!(create("plain", CollectionModel::TABLE), Ok(false));
        assert_eq!(create("fresh", CollectionModel::KV), Ok(true));
        assert_eq!(create("fresh", CollectionModel::KV), Ok(false));
    }

    /// The first write to a name creates its collection, also when several
    /// clients do it at once.
    #[test]
    fn first_writes_of_several_clients_all_succeed() {
        const WRITERS: usize = 8;
        let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
        let mut errors = Vec::new();
        for n in 0..40 {
            let start = std::sync::Barrier::new(WRITERS);
            std::thread::scope(|scope| {
                let writers: Vec<_> = (0..WRITERS)
                    .map(|id| {
                        let (rt, start) = (&rt, &start);
                        scope.spawn(move || {
                            start.wait();
                            rt.execute_query(&format!("KV PUT first{n}.k{id} = {id}"))
                                .map(|_| ())
                        })
                    })
                    .collect();
                for writer in writers {
                    errors.extend(writer.join().unwrap().err().map(|err| err.to_string()));
                }
            });
        }
        assert!(errors.is_empty(), "{errors:?}");
    }

    #[test]
    fn writers_that_fill_an_event_queue_together_all_succeed() {
        const WRITERS: u64 = 8;
        const QUEUES: usize = 40;
        let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
        for n in 0..QUEUES {
            rt.execute_query(&format!("CREATE QUEUE q{n} MAX_SIZE 1"))
                .unwrap();
            rt.execute_query(&format!("CREATE TABLE t{n} (id INT) WITH EVENTS TO q{n}"))
                .unwrap();
            rt.execute_query(&format!("INSERT INTO t{n} (id) VALUES (0)"))
                .unwrap();
            let start = std::sync::Barrier::new(WRITERS as usize);
            std::thread::scope(|scope| {
                for id in 1..=WRITERS {
                    let (rt, start) = (&rt, &start);
                    scope.spawn(move || {
                        start.wait();
                        rt.execute_query(&format!("INSERT INTO t{n} (id) VALUES ({id})"))
                            .unwrap();
                    });
                }
            });
            assert_eq!(queue_len(&rt, &format!("q{n}")), 1);
            assert_eq!(queue_len(&rt, &format!("q{n}_outbox_dlq")), WRITERS);
        }
    }

    /// Issue #742 acceptance: `QUEUE READ` must register and refresh
    /// consumer presence. The snapshot exposes the same `(queue, group,
    /// consumer)` triple the read named, with `state = Active`.
    #[test]
    fn queue_read_emits_consumer_presence_heartbeat() {
        let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
        rt.execute_query("CREATE QUEUE tasks").unwrap();
        rt.execute_query("QUEUE GROUP CREATE tasks workers")
            .unwrap();
        rt.execute_query("QUEUE PUSH tasks {'job':'a'}").unwrap();
        rt.execute_query("QUEUE READ tasks GROUP workers CONSUMER w1")
            .unwrap();

        let snap = rt.queue_consumer_presence_snapshot(DEFAULT_PRESENCE_TTL_MS);
        assert_eq!(snap.len(), 1, "exactly one heartbeat recorded");
        let row = &snap[0];
        assert_eq!(row.queue, "tasks");
        assert_eq!(row.group, "workers");
        assert_eq!(row.consumer, "w1");
        assert_eq!(row.state, PresenceState::Active);

        let counts = rt.queue_active_consumer_counts(DEFAULT_PRESENCE_TTL_MS);
        assert_eq!(
            counts[&("tasks".to_string(), "workers".to_string())],
            1,
            "active count reflects the live consumer"
        );
    }

    #[test]
    fn queue_read_returns_opaque_delivery_id() {
        let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
        rt.execute_query("CREATE QUEUE tasks").unwrap();
        rt.execute_query("QUEUE PUSH tasks 'job'").unwrap();

        let read = rt
            .execute_query("QUEUE READ tasks CONSUMER w1 COUNT 1 WAIT 1ms")
            .unwrap();
        let row = &read.result.records[0];
        assert!(matches!(
            row.get("delivery_id"),
            Some(Value::Text(delivery_id)) if !delivery_id.is_empty()
        ));
    }

    #[test]
    fn redwire_queue_wait_push_returns_opaque_delivery_id() {
        let message = crate::runtime::queue_lifecycle::DeliveredMessage {
            delivery_id: "opaque-delivery".to_string(),
            message_id: 7,
            payload: Value::text("job"),
            consumer: "w1".to_string(),
            delivery_count: 1,
        };
        let json = delivered_message_json(message);
        assert_eq!(
            json.get("delivery_id")
                .and_then(crate::serde_json::Value::as_str),
            Some("opaque-delivery")
        );
    }

    /// Issue #742 acceptance: a read that returns no messages must
    /// still heartbeat — aliveness is independent of pending
    /// deliveries.
    #[test]
    fn empty_queue_read_still_heartbeats() {
        let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
        rt.execute_query("CREATE QUEUE empty_q").unwrap();
        rt.execute_query("QUEUE GROUP CREATE empty_q workers")
            .unwrap();
        // No PUSH — the queue is empty.
        rt.execute_query("QUEUE READ empty_q GROUP workers CONSUMER w1")
            .unwrap();

        let snap = rt.queue_consumer_presence_snapshot(DEFAULT_PRESENCE_TTL_MS);
        assert_eq!(
            snap.len(),
            1,
            "empty read still registers consumer presence"
        );
        assert_eq!(snap[0].state, PresenceState::Active);
        assert_eq!(
            snap[0].lease_count, 0,
            "no messages delivered → zero leases"
        );
    }
}

#[cfg(test)]
mod redwire_wait_async_tests {
    use super::*;
    use crate::{RedDBOptions, RedDBRuntime};
    use std::time::{Duration, Instant};

    struct ProbeStall(String);

    impl ProbeStall {
        fn install(queue: &str, for_duration: Duration) -> Self {
            REDWIRE_WAIT_PROBE_STALLS
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .push((queue.to_string(), Instant::now() + for_duration));
            Self(queue.to_string())
        }
    }

    impl Drop for ProbeStall {
        fn drop(&mut self) {
            REDWIRE_WAIT_PROBE_STALLS
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .retain(|(queue, _)| queue != &self.0);
        }
    }

    fn runtime_with_queue(queue: &str) -> RedDBRuntime {
        let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
        rt.execute_query(&format!("CREATE QUEUE {queue}")).unwrap();
        rt
    }

    /// The live wait's storage probes (lease reclaim under the vault
    /// publication lock + WAL, delayed-message scan) run on the blocking
    /// pool. On a single-threaded runtime a probe stalled far past the wait
    /// budget must neither pin the only worker nor delay the timeout.
    #[tokio::test(flavor = "current_thread")]
    async fn live_wait_times_out_on_schedule_while_its_storage_probe_is_stalled() {
        const WAIT_MS: u64 = 300;
        let rt = runtime_with_queue("stalled_probe_q");
        let _stall = ProbeStall::install("stalled_probe_q", Duration::from_millis(1_500));

        let ticker = tokio::spawn(async {
            let started = Instant::now();
            tokio::time::sleep(Duration::from_millis(50)).await;
            started.elapsed()
        });
        let started = Instant::now();
        let outcome = rt
            .redwire_queue_wait_json(
                "stalled_probe_q",
                None,
                "w1",
                1,
                WAIT_MS,
                QueueCaller::default(),
            )
            .await
            .expect("live wait");
        let elapsed = started.elapsed();

        assert!(
            matches!(outcome, RedwireWaitOutcome::TimedOut),
            "{outcome:?}"
        );
        assert!(
            elapsed >= Duration::from_millis(WAIT_MS)
                && elapsed < Duration::from_millis(WAIT_MS + 500),
            "a stalled probe held the wait past its budget: {elapsed:?}"
        );
        let ticked = ticker.await.expect("ticker");
        assert!(
            ticked < Duration::from_millis(250),
            "a stalled probe pinned the tokio worker: 50ms timer took {ticked:?}"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn live_wait_delivers_through_the_blocking_probe() {
        let rt = runtime_with_queue("probe_delivery_q");
        rt.execute_query("QUEUE PUSH probe_delivery_q 'job'")
            .unwrap();

        let outcome = rt
            .redwire_queue_wait_json(
                "probe_delivery_q",
                None,
                "w1",
                1,
                1_000,
                QueueCaller::default(),
            )
            .await
            .expect("live wait");
        match outcome {
            RedwireWaitOutcome::Delivered(messages) => assert_eq!(messages.len(), 1),
            other => panic!("expected a delivery, got {other:?}"),
        }
    }

    /// Shutdown must release parked waits as `cancelled` promptly — both
    /// the async live wait and a synchronous `QUEUE READ … WAIT` — instead
    /// of leaving them parked until their budget or the process exit.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn graceful_shutdown_cancels_parked_queue_waits() {
        let rt = runtime_with_queue("shutdown_q");

        let live_rt = rt.clone();
        let live = tokio::spawn(async move {
            live_rt
                .redwire_queue_wait_json(
                    "shutdown_q",
                    None,
                    "live",
                    1,
                    30_000,
                    QueueCaller::default(),
                )
                .await
        });
        let sql_rt = rt.clone();
        let sql = std::thread::spawn(move || {
            sql_rt
                .execute_query("QUEUE READ shutdown_q CONSUMER sql WAIT 30000ms")
                .map(|_| ())
        });
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert!(!live.is_finished(), "live wait parked before shutdown");

        let shutdown_rt = rt.clone();
        let started = Instant::now();
        tokio::task::spawn_blocking(move || shutdown_rt.graceful_shutdown(false))
            .await
            .expect("shutdown task")
            .expect("graceful shutdown");

        let live = tokio::time::timeout(Duration::from_secs(2), live)
            .await
            .expect("live wait resolves promptly on shutdown")
            .expect("live wait task")
            .expect("live wait result");
        assert!(matches!(live, RedwireWaitOutcome::Cancelled), "{live:?}");
        let sql = sql.join().expect("sql wait thread");
        let error = sql.expect_err("sql wait is cancelled");
        assert!(
            error.to_string().contains(QUEUE_READ_WAIT_CANCELLED),
            "unexpected sql wait error: {error}"
        );
        assert!(
            started.elapsed() < Duration::from_secs(5),
            "waits must not sit out their 30s budget"
        );
    }

    fn first_message_id(result: &crate::runtime::RuntimeQueryResult) -> u64 {
        match result.result.records[0].get("message_id") {
            Some(Value::UnsignedInteger(id)) => *id,
            Some(Value::Text(id)) => id.parse().expect("numeric message_id"),
            other => panic!("unexpected message_id: {other:?}"),
        }
    }

    #[test]
    fn pending_counts_by_group_tracks_live_read_and_ack_lifecycle() {
        let rt = runtime_with_queue("metrics_live_q");
        rt.execute_query("QUEUE GROUP CREATE metrics_live_q workers")
            .unwrap();
        rt.execute_query("QUEUE PUSH metrics_live_q 'm1'").unwrap();
        rt.execute_query("QUEUE PUSH metrics_live_q 'm2'").unwrap();

        let store = rt.db().store();
        assert!(pending_counts_by_group(store.as_ref()).is_empty());

        let r1 = rt
            .execute_query("QUEUE READ metrics_live_q GROUP workers CONSUMER c1 COUNT 1")
            .unwrap();
        let id1 = first_message_id(&r1);
        assert_eq!(
            pending_counts_by_group(store.as_ref())
                .get(&("metrics_live_q".to_string(), "workers".to_string()))
                .copied(),
            Some(1)
        );

        let r2 = rt
            .execute_query("QUEUE READ metrics_live_q GROUP workers CONSUMER c2 COUNT 1")
            .unwrap();
        let id2 = first_message_id(&r2);
        assert_eq!(
            pending_counts_by_group(store.as_ref())
                .get(&("metrics_live_q".to_string(), "workers".to_string()))
                .copied(),
            Some(2)
        );

        rt.execute_query(&format!("QUEUE ACK metrics_live_q GROUP workers '{id1}'"))
            .unwrap();
        assert_eq!(
            pending_counts_by_group(store.as_ref())
                .get(&("metrics_live_q".to_string(), "workers".to_string()))
                .copied(),
            Some(1)
        );

        rt.execute_query(&format!("QUEUE ACK metrics_live_q GROUP workers '{id2}'"))
            .unwrap();
        assert!(pending_counts_by_group(store.as_ref()).is_empty());
    }

    #[test]
    fn pending_counts_by_group_survives_checkpoint_and_cold_reopen_on_paged_store() {
        let dir = tempfile::tempdir().expect("tempdir");
        let db_path = dir.path().join("queue_pending_paged.rdb");
        let id1 = {
            let rt = RedDBRuntime::with_options(RedDBOptions::persistent(&db_path)).unwrap();
            rt.execute_query("CREATE QUEUE metrics_paged_q").unwrap();
            rt.execute_query("QUEUE GROUP CREATE metrics_paged_q workers")
                .unwrap();
            rt.execute_query("QUEUE PUSH metrics_paged_q 'paged-job'")
                .unwrap();
            let read = rt
                .execute_query("QUEUE READ metrics_paged_q GROUP workers CONSUMER c1 COUNT 1")
                .unwrap();
            let id = first_message_id(&read);
            assert_eq!(
                pending_counts_by_group(rt.db().store().as_ref())
                    .get(&("metrics_paged_q".to_string(), "workers".to_string()))
                    .copied(),
                Some(1)
            );
            rt.checkpoint().expect("checkpoint");
            id
        };

        let rt = RedDBRuntime::with_options(RedDBOptions::persistent(&db_path)).unwrap();
        let store = rt.db().store();
        assert_eq!(
            pending_counts_by_group(store.as_ref())
                .get(&("metrics_paged_q".to_string(), "workers".to_string()))
                .copied(),
            Some(1),
            "pending gauge must still see paged-out queue_pending_lc rows after cold reopen"
        );

        rt.execute_query(&format!("QUEUE ACK metrics_paged_q GROUP workers '{id1}'"))
            .unwrap();
        assert!(
            pending_counts_by_group(store.as_ref()).is_empty(),
            "pending gauge must clear after acking paged delivery"
        );
    }

    #[test]
    fn pending_counts_by_group_counts_legacy_rows_dedups_and_skips_tombstones() {
        let rt = runtime_with_queue("metrics_legacy_q");
        rt.execute_query("QUEUE GROUP CREATE metrics_legacy_q workers")
            .unwrap();
        rt.execute_query("QUEUE PUSH metrics_legacy_q 'live-job'")
            .unwrap();
        let read = rt
            .execute_query("QUEUE READ metrics_legacy_q GROUP workers CONSUMER c1 COUNT 1")
            .unwrap();
        let live_id = first_message_id(&read);

        let store = rt.db().store();
        // Seed a legacy `queue_pending` row for a separate message id.
        let mut legacy_fields = HashMap::new();
        legacy_fields.insert("kind".to_string(), Value::text("queue_pending".to_string()));
        legacy_fields.insert(
            "queue".to_string(),
            Value::text("metrics_legacy_q".to_string()),
        );
        legacy_fields.insert("group".to_string(), Value::text("workers".to_string()));
        legacy_fields.insert(
            "message_id".to_string(),
            Value::UnsignedInteger(live_id + 100),
        );
        legacy_fields.insert("consumer".to_string(), Value::text("legacy-c".to_string()));
        legacy_fields.insert("delivered_at_ns".to_string(), Value::UnsignedInteger(1));
        legacy_fields.insert("delivery_count".to_string(), Value::UnsignedInteger(1));
        let legacy_row_id = insert_meta_row(store.as_ref(), legacy_fields).unwrap();

        // Seed a duplicate legacy `queue_pending` row for the same (queue, group, live_id).
        let mut dup_fields = HashMap::new();
        dup_fields.insert("kind".to_string(), Value::text("queue_pending".to_string()));
        dup_fields.insert(
            "queue".to_string(),
            Value::text("metrics_legacy_q".to_string()),
        );
        dup_fields.insert("group".to_string(), Value::text("workers".to_string()));
        dup_fields.insert("message_id".to_string(), Value::UnsignedInteger(live_id));
        dup_fields.insert("consumer".to_string(), Value::text("legacy-c".to_string()));
        dup_fields.insert("delivered_at_ns".to_string(), Value::UnsignedInteger(1));
        dup_fields.insert("delivery_count".to_string(), Value::UnsignedInteger(1));
        let dup_row_id = insert_meta_row(store.as_ref(), dup_fields).unwrap();

        // Seed an MVCC-retired (`xmax != 0`) legacy `queue_pending` tombstone that must not count.
        let mut dead_fields = HashMap::new();
        dead_fields.insert("kind".to_string(), Value::text("queue_pending".to_string()));
        dead_fields.insert(
            "queue".to_string(),
            Value::text("metrics_legacy_q".to_string()),
        );
        dead_fields.insert("group".to_string(), Value::text("workers".to_string()));
        dead_fields.insert(
            "message_id".to_string(),
            Value::UnsignedInteger(live_id + 200),
        );
        let dead_id = insert_meta_row(store.as_ref(), dead_fields).unwrap();
        let manager = store.get_collection(QUEUE_META_COLLECTION).unwrap();
        let mut dead_entity = store
            .try_get(QUEUE_META_COLLECTION, dead_id, usize::MAX)
            .unwrap()
            .expect("seeded tombstone");
        dead_entity.set_xmax(99);
        manager.update(dead_entity).unwrap();

        assert_eq!(
            pending_counts_by_group(store.as_ref())
                .get(&("metrics_legacy_q".to_string(), "workers".to_string()))
                .copied(),
            Some(2),
            "should count live queue_pending_lc + distinct legacy queue_pending, deduping overlap and skipping tombstones"
        );

        store.delete(QUEUE_META_COLLECTION, legacy_row_id).unwrap();
        store.delete(QUEUE_META_COLLECTION, dup_row_id).unwrap();
        rt.execute_query(&format!(
            "QUEUE ACK metrics_legacy_q GROUP workers '{live_id}'"
        ))
        .unwrap();
        assert!(pending_counts_by_group(store.as_ref()).is_empty());
    }

    #[test]
    fn b86d_queue_group_create_and_fanout_read_fail_closed_in_explicit_tx() {
        use crate::runtime::mvcc::{clear_current_connection_id, set_current_connection_id};

        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("b86d_queue_tx.rdb");
        let open_primary = || {
            RedDBRuntime::with_options(
                RedDBOptions::persistent(&path)
                    .with_replication(crate::replication::ReplicationConfig::primary()),
            )
            .expect("open primary")
        };

        let assert_tx_fails_closed = |rt: &RedDBRuntime,
                                      conn_id: u64,
                                      sql: &str,
                                      commit_tx: bool| {
            let head_before = rt.primary_logical_head_lsn();
            set_current_connection_id(conn_id);
            rt.execute_query("BEGIN").expect("begin");
            let outcome = rt.execute_query(sql);
            let head_during = rt.primary_logical_head_lsn();
            let finish_sql = if commit_tx { "COMMIT" } else { "ROLLBACK" };
            let _ = rt.execute_query(finish_sql);
            clear_current_connection_id();
            assert!(
                    matches!(outcome, Err(RedDBError::InvalidOperation(_))),
                    "{sql}: expected InvalidOperation inside explicit tx ({finish_sql}), got {outcome:?}"
                );
            assert_eq!(
                head_during, head_before,
                "{sql}: must not advance replication head inside BEGIN"
            );
            assert_eq!(
                rt.primary_logical_head_lsn(),
                head_before,
                "{sql}: must not advance replication head after {finish_sql}"
            );
        };

        {
            let rt = open_primary();
            // Seed DURABLE FANOUT, VOLATILE FANOUT, and WORK queues.
            rt.execute_query("CREATE QUEUE q_dur_fan FANOUT").unwrap();
            rt.execute_query("QUEUE GROUP CREATE q_dur_fan existing_dur")
                .unwrap();
            rt.execute_query("QUEUE PUSH q_dur_fan 'f1'").unwrap();

            rt.execute_query("CREATE QUEUE q_vol_fan FANOUT LEASE_DURABILITY VOLATILE")
                .unwrap();
            rt.execute_query("QUEUE GROUP CREATE q_vol_fan existing_vol")
                .unwrap();
            rt.execute_query("QUEUE PUSH q_vol_fan 'vf1'").unwrap();

            rt.execute_query("CREATE QUEUE q_work").unwrap();
            rt.execute_query("QUEUE PUSH q_work 'w1'").unwrap();

            // A) QUEUE GROUP CREATE inside explicit BEGIN must fail closed on DURABLE, VOLATILE, and WORK.
            assert_tx_fails_closed(&rt, 86_401, "QUEUE GROUP CREATE q_dur_fan third", false);
            assert_tx_fails_closed(&rt, 86_402, "QUEUE GROUP CREATE q_vol_fan third", false);
            assert_tx_fails_closed(&rt, 86_403, "QUEUE GROUP CREATE q_work third", false);

            // B) ALL FANOUT QUEUE READs inside explicit BEGIN must fail closed (ROLLBACK and COMMIT):
            //    both DURABLE and VOLATILE, both existing groups and implicit `_fanout_*` consumers.
            assert_tx_fails_closed(
                &rt,
                86_404,
                "QUEUE READ q_dur_fan GROUP existing_dur CONSUMER c1 COUNT 1",
                false,
            );
            assert_tx_fails_closed(
                &rt,
                86_405,
                "QUEUE READ q_dur_fan GROUP existing_dur CONSUMER c1 COUNT 1",
                true,
            );
            assert_tx_fails_closed(
                &rt,
                86_406,
                "QUEUE READ q_dur_fan CONSUMER auto_dur COUNT 1",
                false,
            );
            assert_tx_fails_closed(
                &rt,
                86_407,
                "QUEUE READ q_vol_fan GROUP existing_vol CONSUMER c1 COUNT 1",
                false,
            );
            assert_tx_fails_closed(
                &rt,
                86_408,
                "QUEUE READ q_vol_fan GROUP existing_vol CONSUMER c1 COUNT 1",
                true,
            );
            assert_tx_fails_closed(
                &rt,
                86_409,
                "QUEUE READ q_vol_fan CONSUMER auto_vol COUNT 1",
                false,
            );

            // C) Read-only queue inspection (`PEEK`, `LEN`, `PENDING`) & `WORK` queues stay untouched inside BEGIN.
            set_current_connection_id(86_410);
            rt.execute_query("BEGIN").expect("begin inspect");
            assert_eq!(
                rt.execute_query("QUEUE PEEK q_dur_fan COUNT 1")
                    .expect("peek inside tx")
                    .result
                    .records
                    .len(),
                1
            );
            rt.execute_query("QUEUE LEN q_dur_fan")
                .expect("len inside tx");
            rt.execute_query("QUEUE PENDING q_dur_fan GROUP existing_dur")
                .expect("pending inside tx");
            let work_in_tx = rt
                .execute_query("QUEUE READ q_work CONSUMER wc1 COUNT 1")
                .expect("WORK queue read remains allowed inside tx");
            assert_eq!(work_in_tx.result.records.len(), 1);
            rt.execute_query("ROLLBACK").expect("rollback inspect");
            clear_current_connection_id();

            rt.checkpoint().expect("checkpoint");
        }

        // Cold reopen: ZERO aborted groups or FANOUT pending leases leaked!
        let rt = open_primary();
        let store = rt.db().store();
        for (q, grp) in [
            ("q_dur_fan", "third".to_string()),
            ("q_vol_fan", "third".to_string()),
            ("q_work", "third".to_string()),
            ("q_dur_fan", format!("{FANOUT_GROUP_PREFIX}auto_dur")),
            ("q_vol_fan", format!("{FANOUT_GROUP_PREFIX}auto_vol")),
        ] {
            assert!(
                !queue_group_exists(store.as_ref(), q, &grp).unwrap(),
                "aborted group '{grp}' on '{q}' must not persist across reopen"
            );
        }
        assert!(
            pending_counts_by_group(store.as_ref())
                .keys()
                .all(|(q, _)| q != "q_dur_fan" && q != "q_vol_fan"),
            "zero FANOUT pending leases may leak across aborted BEGIN/ROLLBACK/COMMIT"
        );

        // Positive autocommit controls: GROUP CREATE, DURABLE FANOUT READ, VOLATILE FANOUT READ,
        // and implicit `_fanout_*` READ all succeed cleanly!
        rt.execute_query("QUEUE GROUP CREATE q_dur_fan third")
            .expect("autocommit group create");
        assert!(queue_group_exists(store.as_ref(), "q_dur_fan", "third").unwrap());

        let dur_read = rt
            .execute_query("QUEUE READ q_dur_fan GROUP existing_dur CONSUMER c1 COUNT 1")
            .expect("autocommit durable fanout read");
        assert_eq!(dur_read.result.records.len(), 1);

        let dur_auto_read = rt
            .execute_query("QUEUE READ q_dur_fan CONSUMER auto_dur COUNT 1")
            .expect("autocommit implicit fanout read");
        assert_eq!(dur_auto_read.result.records.len(), 1);

        let vol_read = rt
            .execute_query("QUEUE READ q_vol_fan GROUP existing_vol CONSUMER c1 COUNT 1")
            .expect("autocommit volatile fanout read");
        assert_eq!(vol_read.result.records.len(), 1);
    }
}
