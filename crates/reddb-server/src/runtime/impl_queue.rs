#[cfg(all(feature = "server", not(target_family = "wasm")))]
use crate::auth::browser_token::{BrowserTokenError, VerifiedBrowserCredential};
use crate::auth::store::AccountWatch;
use crate::catalog::CollectionModel;
use crate::physical::CollectionContract;
use crate::replication::cdc::ChangeOperation;
use crate::runtime::audit_log::{AuditAuthSource, AuditEvent, AuditFieldEscaper as Afe, Outcome};
use crate::runtime::execution_context::{self, CurrentSnapshotGuard, SessionTenantGuard};
use crate::runtime::impl_core::{
    self, clear_current_auth_identity, current_auth_identity, current_connection_id,
    set_current_auth_principal,
};
use crate::runtime::lock_order::ThisCollection;
use crate::runtime::queue_lifecycle::{DeliveredMessage, QueueLifecycle, RetirementOutcome};
use crate::runtime::queue_telemetry::{NackOutcomeLabel, WaitOutcomeLabel};
use crate::runtime::queue_wait_registry::WaitOutcome;
use crate::runtime::schema_vocabulary::DdlEvent;
use crate::runtime::write_gate::WriteKind;
use crate::storage::memory_pools::MemoryPool;
use crate::storage::queue::lifecycle::{
    QueueSide as LcQueueSide, QueueStore as _, QueueStoreError, QueueTxn,
};
use crate::storage::queue::QueueMode;
use crate::storage::unified::entity::{QueueMessageData, RowData};
use crate::storage::unified::memory_size;
use crate::storage::unified::store::publication_fence::PublicationFenceGuard;
use crate::storage::unified::store::RowPublication;
use crate::storage::unified::{Metadata, MetadataValue, SegmentManager, UnifiedStore};
use crate::telemetry::operator_event::OperatorEvent;
use reddb_engine::query::runtime::filter::like_matches;
use reddb_rql::ast::{
    PolicyAction, PolicyTargetKind, QueryExpr, QueueAvailability, QueueLeaseDurability,
};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use super::primary_queue_store::{self, PrimaryQueueStore};
use super::queue_hot_index::PushPositionGuard;
use super::queue_storage_index as qsi;
use super::queue_striped_volatile::{QueueVolatileRegistry, VolatileNackResult};
use super::vcs_queue::{self, Access};
use super::*;

type Res<T = ()> = RedDBResult<T>;
type QRes = Res<RuntimeQueryResult>;
type OptQRes = Res<Option<RuntimeQueryResult>>;
type Rqr = RuntimeQueryResult;
type Store = UnifiedStore;
type Cfg = QueueRuntimeConfig;
type Rt = RedDBRuntime;
type EId = EntityId;
type Ue = UnifiedEntity;
type OptMd = Option<Metadata>;
type Qmv = QueueMessageView;
type This = ThisCollection;
type Pqs = PrimaryQueueStore;
type Qse = QueueStoreError;
type Ro = RetirementOutcome;
type Rows = Vec<(EId, RowData)>;
type Fields = HashMap<String, Value>;
type MsgSpec = (u64, Option<i32>, u64, u32, Option<u64>);
type NackInfo<'a> = (&'a str, &'a str, u64, u32, Option<u64>);
const META: &str = QUEUE_META_COLLECTION;

fn int_err(e: impl std::fmt::Display) -> RedDBError {
    RedDBError::internal(e)
}

pub(super) fn runtime_lifecycle(
    rt: &RedDBRuntime,
    q: &str,
) -> (
    QueueLifecycle<PrimaryQueueStore>,
    PrimaryQueueStore,
    QueueTxn,
) {
    let (lookup, primary) = (
        PrimaryQueueStore::new(rt.clone()),
        PrimaryQueueStore::new(rt.clone()),
    );
    let (txn, cfg) = (primary.new_txn(), primary.lifecycle_config(q));
    let lc =
        QueueLifecycle::new(primary, cfg).with_telemetry(Arc::clone(&rt.inner.queue_telemetry));
    (lc, lookup, txn)
}

pub(crate) const QUEUE_READ_WAIT_CANCELLED: &str =
    "QUEUE READ WAIT cancelled — server shutting down";
pub(crate) const QUEUE_MAX_WAIT_MS_CONFIG_KEY: &str = "queue.max_wait_ms";
pub(crate) const QUEUE_MAX_WAIT_MS_DEFAULT: u64 = 60_000;

#[derive(Debug)]
pub(crate) enum RedwireWaitOutcome {
    Delivered(Vec<crate::serde_json::Value>),
    TimedOut,
    Cancelled,
}

#[derive(Clone, Default)]
pub(crate) struct QueueCaller {
    pub(crate) auth_identity: Option<(String, crate::auth::Role)>,
    pub(crate) auth_principal: Option<crate::auth::UserId>,
    pub(crate) tenant: Option<String>,
    pub(crate) account: Option<AccountWatch>,
    #[cfg(all(feature = "server", not(target_family = "wasm")))]
    pub(crate) browser_login: Option<Arc<VerifiedBrowserCredential>>,
}

impl QueueCaller {
    fn with_context<T>(&self, f: impl FnOnce() -> T) -> T {
        let set =
            |id: Option<(String, crate::auth::Role)>, p: Option<crate::auth::UserId>| match (id, p)
            {
                (Some((_, role)), Some(p)) => set_current_auth_principal(p, role),
                _ => clear_current_auth_identity(),
            };
        let (pid, pp) = (
            current_auth_identity(),
            execution_context::current_auth_principal(),
        );
        let _t = SessionTenantGuard::install(self.tenant.clone());
        set(self.auth_identity.clone(), self.auth_principal.clone());
        let out = f();
        set(pid, pp);
        out
    }
    fn check_login(&self, _rt: &Rt) -> Res {
        #[cfg(all(feature = "server", not(target_family = "wasm")))]
        if let Some(login) = &self.browser_login {
            _rt.browser_token_authority()
                .ok_or(BrowserTokenError::Unavailable)
                .and_then(|a| a.require_live(login, crate::auth::now_ms()))
                .map_err(RedDBError::query)?;
        }
        check_waiting_account(&self.account)
    }
}

fn check_waiting_account(account: &Option<AccountWatch>) -> Res {
    crate::bail_if!(
        account.clone().is_some_and(|mut a| a.ended()),
        RedDBError::query("permission denied: the user was removed or changed")
    );
    Ok(())
}

fn is_clustered(rt: &Rt) -> bool {
    #[cfg(all(feature = "server", not(target_family = "wasm")))]
    {
        rt.cluster_coordinator().is_some()
    }
    #[cfg(any(not(feature = "server"), target_family = "wasm"))]
    {
        let _ = rt;
        false
    }
}

fn clamp_park_deadline(max_deadline: Instant, next_at_ns: Option<u64>) -> Instant {
    next_at_ns.map_or(max_deadline, |at| {
        max_deadline.min(Instant::now() + Duration::from_nanos(at.saturating_sub(now_ns())))
    })
}

fn group_read_expr(queue: &str, group: Option<&str>, consumer: &str, count: usize) -> QueryExpr {
    QueryExpr::QueueCommand(QueueCommand::GroupRead {
        queue: queue.into(),
        group: group.map(str::to_string),
        consumer: consumer.into(),
        count,
        wait_ms: None,
    })
}

struct RedwireWaitProbe {
    queue: String,
    consumer: String,
    count: usize,
    caller: QueueCaller,
}

impl RedwireWaitProbe {
    fn resolve_group(&self, rt: &Rt, group: Option<&str>) -> Res<String> {
        self.caller.with_context(|| {
            if is_clustered(rt) {
                let g_part = group.map_or(String::new(), |g| format!(" GROUP {g}"));
                let sql = format!(
                    "QUEUE READ {}{g_part} CONSUMER {} COUNT 0",
                    self.queue, self.consumer
                );
                let expr = group_read_expr(&self.queue, group, &self.consumer, 0);
                rt.execute_prepared_query_clustered(&sql, expr)?;
                if let Some(g) = group {
                    return Ok(g.into());
                }
                return Ok(match load_queue_config(&rt.store(), &self.queue).mode {
                    QueueMode::Work => WORK_DEFAULT_GROUP.into(),
                    QueueMode::Fanout => format!("{FANOUT_GROUP_PREFIX}{}", self.consumer),
                });
            }
            rt.check_live_read(&self.queue, group, &self.consumer)?;
            let (st, _) = rt.open_queue(&self.queue)?;
            let cfg = load_queue_config(&st, &self.queue);
            rt.cached_resolve_read_group(&st, &self.queue, group, &self.consumer, &cfg)
        })
    }
    fn read(&self, rt: &Rt, g: &str) -> Res<(Vec<DeliveredMessage>, Option<u64>)> {
        self.caller.check_login(rt)?;
        if is_clustered(rt) {
            return self.caller.with_context(|| {
                let sql = format!(
                    "QUEUE READ {} GROUP {g} CONSUMER {} COUNT {}",
                    self.queue, self.consumer, self.count
                );
                let expr = group_read_expr(&self.queue, Some(g), &self.consumer, self.count);
                let qr = rt.execute_prepared_query_clustered(&sql, expr)?;
                let u64_f = |r: &UnifiedRecord, k| match r.get(k) {
                    Some(Value::UnsignedInteger(u)) => Some(*u),
                    Some(Value::Integer(i)) if *i >= 0 => Some(*i as u64),
                    _ => None,
                };
                let mut out = Vec::with_capacity(qr.result.records.len());
                for rec in qr.result.records {
                    let message_id = match rec.get("message_id") {
                        Some(Value::Text(s)) => parse_message_id(s)?.raw(),
                        _ => match u64_f(&rec, "message_id") {
                            Some(u) => u,
                            None => continue,
                        },
                    };
                    let delivery_id = match rec.get("delivery_id") {
                        Some(Value::Text(s)) => s.to_string(),
                        _ => String::new(),
                    };
                    out.push(DeliveredMessage {
                        delivery_id,
                        message_id,
                        payload: rec.get("payload").cloned().unwrap_or(Value::Null),
                        consumer: self.consumer.clone(),
                        delivery_count: u64_f(&rec, "delivery_count").map_or(1, |u| u as u32),
                    });
                }
                Ok((out, None))
            });
        }
        #[cfg(test)]
        redwire_wait_probe_test_stall(&self.queue);
        self.caller.with_context(|| {
            let d = rt.group_read_arbitrated(&self.queue, g, &self.consumer, self.count, true)?;
            let next = d
                .is_empty()
                .then(|| earliest_future_available_at(&rt.store(), &self.queue))
                .flatten();
            Ok((d, next))
        })
    }
}

#[cfg(test)]
pub(crate) static REDWIRE_WAIT_PROBE_STALLS: std::sync::Mutex<Vec<(String, Instant)>> =
    std::sync::Mutex::new(Vec::new());

#[cfg(test)]
fn redwire_wait_probe_test_stall(queue: &str) {
    loop {
        let until = REDWIRE_WAIT_PROBE_STALLS
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .iter()
            .find(|(q, _)| q == queue)
            .map(|(_, u)| *u);
        match until {
            Some(u) if Instant::now() < u => std::thread::sleep(Duration::from_millis(1)),
            _ => return,
        }
    }
}

pub(super) fn queue_wait_scope() -> String {
    impl_core::current_tenant().unwrap_or_default()
}

pub(crate) fn clustered_wait_poll_interval(consecutive_empty: u32) -> Duration {
    Duration::from_millis(match consecutive_empty {
        0..=4 => 2,
        5..=19 => 5,
        20..=59 => 15,
        _ => 50,
    })
}

fn ast_side_to_lc(side: QueueSide) -> LcQueueSide {
    match side {
        QueueSide::Left => LcQueueSide::Left,
        QueueSide::Right => LcQueueSide::Right,
    }
}

fn map_qse(err: QueueStoreError) -> RedDBError {
    match err {
        QueueStoreError::UnknownDelivery(id) => {
            crate::err!(
                NotFound,
                "delivery_id '{id}' does not resolve to a live pending delivery"
            )
        }
        QueueStoreError::UnknownQueue(q) => queue_not_found(&q),
        c @ QueueStoreError::Conflict(_) => RedDBError::Query(c.to_string()),
        QueueStoreError::NotRecorded => RedDBError::CommitUncertain {
            lsn: 0,
            detail: err.to_string(),
        },
    }
}

pub static EVENTS_DRAIN_RETRIES_TOTAL: AtomicU64 = AtomicU64::new(0);
pub static EVENTS_DLQ_TOTAL: AtomicU64 = AtomicU64::new(0);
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
    pub(super) retry_delay_ms: Option<u64>,
    pub(super) dedup_window_ms: Option<u64>,
    pub(super) lease_durability: QueueLeaseDurability,
}

impl Default for QueueRuntimeConfig {
    fn default() -> Self {
        Self {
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
            lease_durability: QueueLeaseDurability::Durable,
        }
    }
}

pub(super) struct PreparedQueuePush<'a> {
    pub(super) entity: UnifiedEntity,
    pub(super) position: u64,
    pub(super) guard: Option<PushPositionGuard>,
    pub(super) admission: super::memory_admission::MemoryReservation<'a>,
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
pub(super) struct QueueMessageView {
    pub(super) id: EntityId,
    position: u64,
    priority: i32,
    pub(super) payload: Value,
    attempts: u32,
    pub(super) max_attempts: u32,
    enqueued_at_ns: u64,
    pub(super) available_at_ns: Option<u64>,
    pub(super) ordering_key: Option<String>,
}

impl RedDBRuntime {
    fn store(&self) -> Arc<Store> {
        self.inner.db.snapshot().store()
    }
    fn open_queue(&self, q: &str) -> Res<(Arc<Store>, This)> {
        let st = self.store();
        let this = ensure_queue_exists(&st, q)?;
        Ok((st, this))
    }
    pub(crate) fn execute_prepared_query_clustered(
        &self,
        sql: &str,
        expr: QueryExpr,
    ) -> RedDBResult<RuntimeQueryResult> {
        #[cfg(all(feature = "server", not(target_family = "wasm")))]
        if let Some(c) = self.cluster_coordinator() {
            if let Some(res) = c.intercept_query_with_expr(sql, &[], Some(&expr), None, 0, false)? {
                return Ok(res);
            }
        }
        self.execute_prepared_query(sql, expr)
    }
    fn check_live_read(&self, q: &str, g: Option<&str>, c: &str) -> Res {
        self.check_write(WriteKind::Delete)?;
        self.check_query_privilege(&group_read_expr(q, g, c, 0))
            .map_err(RedDBError::Query)
    }
    pub(crate) async fn redwire_queue_subscribe_check(
        &self,
        q: &str,
        g: &str,
        c: &str,
        caller: QueueCaller,
    ) -> RedDBResult<()> {
        let (rt, q, g, c) = (self.clone(), q.to_string(), g.to_string(), c.to_string());
        tokio::task::spawn_blocking(move || {
            caller.check_login(&rt)?;
            caller.with_context(|| rt.check_live_read(&q, Some(&g), &c))
        })
        .await
        .map_err(|e| crate::err!(Internal, "queue access check failed: {e}"))?
    }
    pub(super) fn group_read_arbitrated(
        &self,
        q: &str,
        g: &str,
        c: &str,
        n: usize,
        live: bool,
    ) -> RedDBResult<Vec<DeliveredMessage>> {
        if live {
            self.check_live_read(q, Some(g), c)?;
        }
        if n == 0 {
            return Ok(Vec::new());
        }
        let _row_policies = self.prepare_entity_policies(q, &[PolicyAction::Select])?;
        vcs_queue::with_operation(self, &[q], Access::Deliver, || {
            let _snap = live
                .then(impl_core::capture_current_snapshot)
                .flatten()
                .map(|mut ctx| {
                    ctx.snapshot = ctx.manager.fresh_read_snapshot();
                    CurrentSnapshotGuard::install(ctx)
                });
            let ps = PrimaryQueueStore::new(self.clone());
            if let Some(d) = ps.try_group_read_batched(q, g, c, n).map_err(map_qse)? {
                return Ok(d);
            }
            let read_lock = self.inner.rmw_locks.lock_for(q, "__queue_group_read__");
            let _rg = read_lock.lock();
            let st = self.store();
            let _pub = st.vault_publication_lock.lock();
            let (lc, _, txn) = runtime_lifecycle(self, q);
            lc.group_read(&txn, q, g, c, n).map_err(map_qse)
        })
    }
    fn record_wait_outcome(&self, scope: &str, q: &str, out: WaitOutcomeLabel, t0: Instant) -> u64 {
        let ms = t0.elapsed().as_millis().min(u128::from(u64::MAX)) as u64;
        self.queue_telemetry()
            .record_wait_outcome(scope, q, out, ms);
        ms
    }
    pub(super) fn group_read_with_optional_wait(
        &self,
        q: &str,
        g: &str,
        c: &str,
        n: usize,
        wait_ms: Option<u64>,
    ) -> RedDBResult<Vec<DeliveredMessage>> {
        let acct = wait_ms.and_then(|_| {
            let st = self.inner.auth_store.read().clone()?;
            st.follow_account(&execution_context::current_auth_principal()?, None)
        });
        let do_read = |rt: &RedDBRuntime| {
            check_waiting_account(&acct)?;
            rt.group_read_arbitrated(q, g, c, n, wait_ms.is_some())
        };
        let delivered = do_read(self)?;
        let Some(wait_ms) = wait_ms else {
            return Ok(delivered);
        };
        if !delivered.is_empty() {
            return Ok(delivered);
        }
        let (reg, scope, start) = (
            self.queue_wait_registry(),
            queue_wait_scope(),
            Instant::now(),
        );
        let deadline = start + Duration::from_millis(wait_ms);
        self.queue_telemetry().record_wait_started(&scope, q);
        let cancel = || {
            self.record_wait_outcome(&scope, q, WaitOutcomeLabel::Cancelled, start);
            Err(RedDBError::Query(QUEUE_READ_WAIT_CANCELLED.into()))
        };
        let timeout = || {
            self.record_wait_outcome(&scope, q, WaitOutcomeLabel::Timeout, start);
            Ok(Vec::new())
        };
        loop {
            let snap = reg.snapshot(&scope, q);
            let d = do_read(self)?;
            if !d.is_empty() {
                self.record_wait_outcome(&scope, q, WaitOutcomeLabel::Woken, start);
                return Ok(d);
            }
            if reg.is_cancelled() {
                return cancel();
            }
            if Instant::now() >= deadline {
                return timeout();
            }
            let park =
                clamp_park_deadline(deadline, earliest_future_available_at(&self.store(), q));
            let out = {
                let _p = crate::runtime::execution_watchdog::park_current_execution();
                reg.wait_until(&snap, park)
            };
            match out {
                WaitOutcome::Timeout if Instant::now() >= deadline => return timeout(),
                WaitOutcome::Cancelled => return cancel(),
                WaitOutcome::Woken | WaitOutcome::Timeout => {}
            }
        }
    }
    pub(crate) async fn redwire_queue_wait_json(
        &self,
        queue: &str,
        group: Option<&str>,
        consumer: &str,
        count: usize,
        wait_ms: u64,
        caller: QueueCaller,
    ) -> RedDBResult<RedwireWaitOutcome> {
        use RedwireWaitOutcome as Rwo;
        use WaitOutcomeLabel as Wol;
        let deadline = Instant::now() + Duration::from_millis(wait_ms);
        let probe = Arc::new(RedwireWaitProbe {
            queue: queue.into(),
            consumer: consumer.into(),
            count,
            caller,
        });
        let (p, g) = (Arc::clone(&probe), group.map(str::to_string));
        let resolved = self
            .redwire_wait_blocking(deadline, move |rt| p.resolve_group(rt, g.as_deref()))
            .await?;
        let Some(group_owned) = resolved.transpose()? else {
            return Ok(Rwo::TimedOut);
        };
        let group_owned: Arc<str> = Arc::from(group_owned);
        let group_ref: &str = &group_owned;
        let read = || {
            let (p, g) = (Arc::clone(&probe), Arc::clone(&group_owned));
            move |rt: &RedDBRuntime| p.read(rt, &g)
        };
        let render = |d: Vec<DeliveredMessage>| {
            Rwo::Delivered(d.into_iter().map(delivered_message_json).collect())
        };
        if let Some(probed) = self.redwire_wait_blocking(deadline, read()).await? {
            let (d, _) = probed?;
            if !d.is_empty() {
                return Ok(render(d));
            }
        }
        let (reg, scope, start) = (
            self.queue_wait_registry(),
            probe.caller.with_context(queue_wait_scope),
            Instant::now(),
        );
        self.queue_telemetry().record_wait_started(&scope, queue);
        tracing::debug!(
            target: "reddb::redwire::queue_wait",
            queue, group = group_ref, consumer, count, wait_ms, scope = scope.as_str(),
            "redwire queue wait parked"
        );
        let done = |lbl: Wol, res: Rwo| {
            let duration_ms = self.record_wait_outcome(&scope, queue, lbl, start);
            tracing::debug!(
                target: "reddb::redwire::queue_wait",
                queue, group = group_ref, consumer, count, wait_ms, scope = scope.as_str(),
                outcome = lbl.as_str(), duration_ms, "redwire queue wait resolved"
            );
            Ok(res)
        };
        let (clustered, mut empty) = (is_clustered(self), 0u32);
        loop {
            let waiter = reg.async_waiter(&scope, queue);
            let Some(probed) = self.redwire_wait_blocking(deadline, read()).await? else {
                return done(Wol::Timeout, Rwo::TimedOut);
            };
            let (d, next_at) = probed?;
            if !d.is_empty() {
                return done(Wol::Woken, render(d));
            }
            if reg.is_cancelled() {
                return done(Wol::Cancelled, Rwo::Cancelled);
            }
            if Instant::now() >= deadline {
                return done(Wol::Timeout, Rwo::TimedOut);
            }
            let max_park = if clustered {
                let tick = clustered_wait_poll_interval(empty);
                empty = empty.saturating_add(1);
                deadline.min(Instant::now() + tick)
            } else {
                deadline
            };
            let park = clamp_park_deadline(max_park, next_at);
            match reg.wait_until_async(&waiter, park).await {
                WaitOutcome::Woken => empty = 0,
                WaitOutcome::Timeout if Instant::now() >= deadline => {
                    return done(Wol::Timeout, Rwo::TimedOut)
                }
                WaitOutcome::Timeout => {}
                WaitOutcome::Cancelled => return done(Wol::Cancelled, Rwo::Cancelled),
            }
        }
    }
    async fn redwire_wait_blocking<T: Send + 'static>(
        &self,
        dl: Instant,
        probe: impl FnOnce(&Rt) -> T + Send + 'static,
    ) -> Res<Option<T>> {
        use crate::transport::execution_admission::ExecutionAdmissionError as E;
        let now = Instant::now();
        if now >= dl {
            return Ok(None);
        }
        let until = tokio::time::Instant::from_std(dl.min(now + self.execution_queue_timeout()));
        let permit = match tokio::time::timeout_at(until, self.execution_admission().acquire()).await {
            Ok(Ok(p)) => p,
            Ok(Err(E::QueueFull)) => {
                return Err(RedDBError::query("execution_queue_full: engine execution queue is full; retryable=true"))
            }
            Ok(Err(E::Closed)) => {
                return Err(RedDBError::query("execution_admission_closed: engine execution admission is unavailable"))
            }
            Err(_) if Instant::now() >= dl => return Ok(None),
            Err(_) => {
                return Err(RedDBError::query("execution_queue_timeout: deadline expired while waiting to execute; retryable=true"))
            }
        };
        let rt = self.clone();
        let task = tokio::task::spawn_blocking(move || {
            let _permit = permit;
            probe(&rt)
        });
        match tokio::time::timeout_at(tokio::time::Instant::from_std(dl), task).await {
            Ok(Ok(v)) => Ok(Some(v)),
            Ok(Err(e)) => Err(crate::err!(Internal, "queue wait probe task failed: {e}")),
            Err(_) => Ok(None),
        }
    }
    pub(crate) fn redwire_queue_wait_cap_check(&self, wait_ms: u64) -> Result<(), String> {
        let cap = self.config_u64(QUEUE_MAX_WAIT_MS_CONFIG_KEY, QUEUE_MAX_WAIT_MS_DEFAULT);
        if wait_ms > cap {
            Err(format!("queue-wait WAIT {wait_ms}ms exceeds server cap {QUEUE_MAX_WAIT_MS_CONFIG_KEY} = {cap}ms"))
        } else {
            Ok(())
        }
    }
    pub(crate) async fn redwire_queue_subscribe_resolve(
        &self,
        q: &str,
        g: &str,
        c: &str,
        max_batch: usize,
        caller: QueueCaller,
    ) -> RedDBResult<(String, String)> {
        let probe = RedwireWaitProbe {
            queue: q.into(),
            consumer: c.into(),
            count: max_batch.max(1),
            caller,
        };
        let (scope, g) = (probe.caller.with_context(queue_wait_scope), g.to_string());
        let dl = Instant::now() + self.execution_queue_timeout();
        let res = self
            .redwire_wait_blocking(dl, move |rt| probe.resolve_group(rt, Some(&g)))
            .await?;
        Ok((
            res.ok_or_else(|| {
                RedDBError::query("queue subscribe timed out while resolving group")
            })??,
            scope,
        ))
    }
    pub(crate) async fn redwire_queue_subscribe_claim(
        &self,
        q: &str,
        g: &str,
        c: &str,
        count: usize,
        caller: QueueCaller,
    ) -> RedDBResult<(Vec<DeliveredMessage>, Option<u64>)> {
        let probe = RedwireWaitProbe {
            queue: q.into(),
            consumer: c.into(),
            count: count.clamp(1, 256),
            caller,
        };
        let (g, dl) = (
            g.to_string(),
            Instant::now() + self.execution_queue_timeout(),
        );
        self.redwire_wait_blocking(dl, move |rt| probe.read(rt, &g))
            .await?
            .unwrap_or_else(|| Ok((Vec::new(), None)))
    }
    pub(crate) fn enqueue_event_payload(&self, q: &str, payload: Value) -> RedDBResult<EntityId> {
        if super::delete_publication::event_writer(self).is_none() {
            return vcs_queue::with_operation(self, &[q], Access::Write, || {
                self.enqueue_event_payload_inner(q, payload)
            });
        }
        self.enqueue_event_payload_inner(q, payload)
    }
    fn ensure_event_queue(&self, q: &str) -> Res<(Arc<Store>, Cfg)> {
        let st = self.store();
        if st.get_collection(q).is_none() {
            super::impl_ddl::ensure_event_target_queue_pub(self, q)?;
        }
        let cfg = load_queue_config(&st, q);
        Ok((st, cfg))
    }
    fn enqueue_event_payload_inner(&self, q: &str, payload: Value) -> Res<EId> {
        let _snap =
            super::delete_publication::event_context(self).map(CurrentSnapshotGuard::install);
        let (st, cfg) = self.ensure_event_queue(q)?;
        if let Some(max) = cfg.max_size {
            if self.event_queue_holds(&st, q, max.saturating_mul(8).div_ceil(10))? {
                if self.event_queue_holds(&st, q, max)? {
                    EVENTS_DRAIN_RETRIES_TOTAL.fetch_add(1, Ordering::Relaxed);
                    return self.route_event_to_outbox_dlq(q, payload, "queue_full");
                }
                tracing::warn!(queue = %q, max = max, "event target queue near capacity");
            }
        }
        let id = self.enqueue_event_payload_raw(&st, q, &cfg, payload)?;
        EVENTS_ENQUEUED_TOTAL.fetch_add(1, Ordering::Relaxed);
        Ok(id)
    }
    fn event_queue_holds(&self, st: &Store, q: &str, lim: usize) -> Res<bool> {
        match qsi::capacity_reached(self, q, lim)? {
            Some(r) => Ok(r),
            None => Ok(load_queue_message_views_with_runtime(None, st, q)?.len() >= lim),
        }
    }
    fn route_event_to_outbox_dlq(&self, q: &str, p: Value, reason: &str) -> Res<EId> {
        let dlq = format!("{q}_outbox_dlq");
        EVENTS_DLQ_TOTAL.fetch_add(1, Ordering::Relaxed);
        OperatorEvent::OutboxDlqActivated {
            queue: q.into(),
            dlq: dlq.clone(),
            reason: reason.into(),
        }
        .emit_global();
        let (st, cfg) = self.ensure_event_queue(&dlq)?;
        let id = self.enqueue_event_payload_raw(&st, &dlq, &cfg, p)?;
        EVENTS_ENQUEUED_TOTAL.fetch_add(1, Ordering::Relaxed);
        Ok(id)
    }
    pub(super) fn send_stored_messages(&self, q: &str, ids: &[EntityId]) -> RedDBResult<()> {
        let st = self.store();
        let mut sent = Ok(());
        for &id in ids {
            if !vcs_queue::record_change(&st, ChangeOperation::Insert, q, id) {
                sent = sent.and(
                    self.cdc_emit(ChangeOperation::Insert, q, id.raw(), "queue_message")
                        .map(|_| ()),
                );
            }
        }
        sent
    }
    pub(super) fn send_queue_meta(&self, op: ChangeOperation, ids: &[EntityId]) -> RedDBResult<()> {
        let st = self.store();
        if self.primary_replication().is_none() || vcs_queue::runtime(&st).is_some() {
            return Ok(());
        }
        self.cdc_emit_batch_no_cache_invalidate(op, QUEUE_META_COLLECTION, ids, "queue_meta")
            .map(|_| ())
    }
    fn enqueue_event_payload_raw(&self, st: &Store, q: &str, cfg: &Cfg, p: Value) -> Res<EId> {
        let ev_xid = super::delete_publication::event_writer(self);
        let (pos, _push) = self.reserve_queue_positions(st, q, QueueSide::Right, 1)?;
        let xid = self.write_xid(q).or(ev_xid);
        let mut e = build_msg(st, q, p, (pos[0], None, now_ns(), cfg.max_attempts, xid))?;
        if let Some(epoch) = self.vcs_writer_epoch(q)? {
            e.set_branch_origin(epoch);
        }
        let bytes = (memory_size::entity_bytes(&e) as u64).saturating_mul(3);
        let _adm =
            self.admit_non_evictable_growth(MemoryPool::SegmentArena, "enqueue event", bytes)?;
        let meta = cfg.ttl_ms.map(queue_message_ttl_metadata);
        if ev_xid.is_none() && self.queue_autocommit(st) {
            e.id = st.next_entity_id();
            let id = e.id;
            let stored = self.store_queue_rows(RowPublication {
                inserts: vec![(q.into(), e, meta)],
                ..Default::default()
            })?;
            self.queue_hot_index().invalidate_messages(q);
            stored.send()?;
            return Ok(id);
        }
        let id = insert_with_meta(st, q, e, meta)?;
        self.send_stored_messages(q, &[id])?;
        self.queue_hot_index().reload_ready(q);
        self.invalidate_result_cache_for_table(q);
        Ok(id)
    }
    pub fn execute_create_queue(
        &self,
        raw: &str,
        q: &CreateQueueQuery,
    ) -> RedDBResult<RuntimeQueryResult> {
        self.check_write(WriteKind::Ddl)?;
        let name = &q.name;
        crate::bail_if!(
            super::impl_ddl::is_system_schema_name(name),
            RedDBError::query("system schema is read-only")
        );
        crate::bail_if!(
            q.dlq.as_deref() == Some(name.as_str()),
            RedDBError::query("dead-letter queue must be different from the source queue")
        );
        let db = self.inner.db.snapshot();
        let st = db.store();
        if st.get_collection(name).is_some() {
            crate::bail_if!(!q.if_not_exists, Query, "queue '{name}' already exists");
            return ok_msg(raw, &format!("queue '{name}' already exists"), "create");
        }
        self.refuse_name_of_a_view(name)?;
        st.create_collection(name).map_err(int_err)?;
        qsi::prepare_queue(self, name)?;
        if let Some(ttl) = q.ttl_ms {
            db.set_collection_default_ttl_ms(name, ttl);
        }
        db.save_collection_contract(queue_contract(name, q.priority, q.ttl_ms))
            .map_err(int_err)?;
        let cfg = Cfg {
            mode: q.mode,
            priority: q.priority,
            max_size: q.max_size,
            ttl_ms: q.ttl_ms,
            dlq: q.dlq.clone(),
            max_attempts: q.max_attempts,
            lock_deadline_ms: q.lock_deadline_ms,
            in_flight_cap_per_group: q.in_flight_cap_per_group,
            retry_delay_ms: q.retry_delay_ms,
            dedup_window_ms: q.dedup_window_ms,
            lease_durability: q.lease_durability,
        };
        self.save_and_cache_queue_config(&st, name, cfg)?;
        if let Some(dlq) = &q.dlq {
            if st.get_collection(dlq).is_none()
                && super::ddl::polymorphic_resolver::create_if_missing(
                    &db,
                    dlq,
                    CollectionModel::Queue,
                )?
            {
                qsi::prepare_queue(self, dlq)?;
                db.save_collection_contract(queue_contract(dlq, false, None))
                    .map_err(int_err)?;
            }
        }
        self.invalidate_result_cache();
        db.persist_metadata().map_err(int_err)?;
        self.schema_vocabulary_apply(DdlEvent::CreateCollection {
            collection: name.clone(),
            columns: vec!["payload".into()],
            type_tags: q.dlq.iter().map(|d| format!("dlq:{d}")).collect(),
            description: None,
        });
        let mut msg = format!("queue '{name}' created (mode={})", q.mode.as_str());
        if q.priority {
            msg.push_str(" (priority)");
        }
        if let Some(n) = q.max_size {
            msg.push_str(&format!(" (max_size={n})"));
        }
        if let Some(n) = q.ttl_ms {
            msg.push_str(&format!(" (ttl={n}ms)"));
        }
        if let Some(dlq) = &q.dlq {
            msg.push_str(&format!(" (dlq={dlq}, max_attempts={})", q.max_attempts));
        }
        ok_msg(raw, &msg, "create")
    }
    pub fn execute_alter_queue(
        &self,
        raw: &str,
        q: &AlterQueueQuery,
    ) -> RedDBResult<RuntimeQueryResult> {
        self.check_write(WriteKind::Ddl)?;
        let db = self.inner.db.snapshot();
        let st = db.store();
        let name = &q.name;
        ensure_queue_exists(&st, name)?;
        let mut cfg = load_queue_config(&st, name);
        let mut sum = Vec::new();
        if let Some(mode) = q.mode {
            let p = load_pending_entries(&st, name, None, None).unwrap_or_default();
            if !p.is_empty() {
                tracing::warn!(
                    queue = %name, pending_count = p.len(), new_mode = %mode.as_str(),
                    "ALTER QUEUE SET MODE: {} in-flight messages will drain with old mode; new reads use {}",
                    p.len(), mode.as_str(),
                );
            }
            cfg.mode = mode;
            sum.push(format!("mode={}", mode.as_str()));
        }
        macro_rules! set_opt {
            ($f:ident) => {
                if let Some(v) = q.$f {
                    cfg.$f = v;
                    sum.push(format!("{}={v}", stringify!($f)));
                }
            };
        }
        set_opt!(max_attempts);
        set_opt!(lock_deadline_ms);
        set_opt!(in_flight_cap_per_group);
        if let Some(dlq) = &q.dlq {
            crate::bail_if!(
                dlq == name,
                RedDBError::query("dead-letter queue must be different from the source queue")
            );
            cfg.dlq = Some(dlq.clone());
            sum.push(format!("dlq={dlq}"));
        }
        if let Some(v) = q.retry_delay_ms {
            cfg.retry_delay_ms = (v != 0).then_some(v);
            sum.push(format!("retry_delay_ms={v}"));
        }
        if let Some(v) = q.dedup_window_ms {
            cfg.dedup_window_ms = Some(v);
            sum.push(format!("dedup_window_ms={v}"));
        }
        if let Some(v) = q.lease_durability {
            cfg.lease_durability = v;
            sum.push(format!("lease_durability={}", v.as_str()));
        }
        self.save_and_cache_queue_config(&st, name, cfg)?;
        self.invalidate_result_cache();
        db.persist_metadata().map_err(int_err)?;
        ok_msg(
            raw,
            &format!("queue '{name}' altered: {}", sum.join(", ")),
            "alter",
        )
    }
    pub fn execute_drop_queue(
        &self,
        raw: &str,
        q: &DropQueueQuery,
    ) -> RedDBResult<RuntimeQueryResult> {
        self.check_write(WriteKind::Drop)?;
        let name = &q.name;
        let locks = self.locks_to_change(name);
        let _held = locks.lock();
        let db = self.inner.db.snapshot();
        let st = db.store();
        self.vcs_reject_destructive_ddl(name)?;
        crate::bail_if!(
            super::impl_ddl::is_system_schema_name(name),
            RedDBError::query("system schema is read-only")
        );
        if st.get_collection(name).is_none() {
            crate::bail_if!(!q.if_exists, queue_not_found(name));
            return ok_msg(raw, &format!("queue '{name}' does not exist"), "drop");
        }
        let actual = super::ddl::polymorphic_resolver::resolve(name, &db)?;
        super::ddl::polymorphic_resolver::ensure_model_match(CollectionModel::Queue, actual)?;
        self.publish_collection_drop(name)?;
        st.drop_collection(name).map_err(int_err)?;
        db.clear_collection_default_ttl_ms(name);
        db.remove_collection_contract(name).map_err(int_err)?;
        let deleted = remove_queue_metadata(&st, name);
        self.queue_hot_index().invalidate_queue(name);
        self.invalidate_result_cache();
        db.persist_metadata().map_err(int_err)?;
        self.schema_vocabulary_apply(DdlEvent::DropCollection {
            collection: name.clone(),
        });
        drop(_held);
        if self.primary_replication().is_some() && !deleted.is_empty() {
            self.cdc_emit_batch_no_cache_invalidate(
                ChangeOperation::Delete,
                META,
                &deleted,
                "queue_meta",
            )?;
        }
        ok_msg(raw, &format!("queue '{name}' dropped"), "drop")
    }
    fn save_and_cache_queue_config(&self, st: &Store, q: &str, cfg: Cfg) -> Res {
        let old = match qsi::subject_rows_store(st, "queue_config", q, None, None)? {
            Some(rows) => rows.into_iter().map(|(id, _)| id).collect(),
            None => meta_row_ids(st, |r| row_is_kind(r, "queue_config", q)),
        };
        let saved = self.store_queue_setting(st, old, queue_config_fields(q, &cfg));
        self.queue_hot_index().invalidate_queue(q);
        saved?;
        if self.queue_hot_eligible(st, q) {
            self.queue_hot_index().set_config(q, cfg);
        }
        Ok(())
    }
    fn create_queue_group(&self, st: &Store, q: &str, g: &str) -> Res {
        let fields = meta_fields([
            ("kind", Value::text("queue_group")),
            ("queue", Value::text(q)),
            ("group", Value::text(g)),
            ("created_at_ns", u64_val(now_ns())),
        ]);
        self.store_queue_setting(st, Vec::new(), fields)
    }
    fn store_queue_setting(&self, st: &Store, old: Vec<EId>, fields: Fields) -> Res {
        if !self.queue_autocommit(st) {
            for id in old {
                let _ = vcs_queue::delete_metadata(st, id);
            }
            let id = insert_meta_row(st, fields)?;
            self.cdc_emit(ChangeOperation::Insert, META, id.raw(), "queue_meta")?;
            return Ok(());
        }
        let row = new_meta_row(st, fields)?;
        let id = row.id;
        let deletes = old.into_iter().map(|id| (META.into(), id)).collect();
        self.store_queue_rows(RowPublication {
            inserts: vec![(META.into(), row, None)],
            deletes,
            ..Default::default()
        })?
        .send()?;
        if self.primary_replication().is_none() {
            self.cdc_emit(ChangeOperation::Insert, META, id.raw(), "queue_meta")?;
        }
        Ok(())
    }
    fn queue_hot_eligible(&self, st: &Store, q: &str) -> bool {
        self.current_xid().is_none()
            && !UnifiedStore::deferred_store_wal_capture_active()
            && !self.is_rls_enabled(q)
            && impl_core::capture_current_snapshot().is_none_or(|s| s.branch.is_none())
            && vcs_queue::runtime(st).is_none()
    }
    pub(super) fn invalidate_queue_result_cache(&self, q: &str) {
        self.invalidate_result_cache_for_table(q);
        self.invalidate_result_cache_for_table(META);
    }
    fn cached_queue_config(&self, st: &Store, q: &str) -> Cfg {
        if self.queue_hot_eligible(st, q) {
            self.queue_hot_index()
                .get_or_load_config(q, || load_queue_config(st, q))
        } else {
            load_queue_config(st, q)
        }
    }
    fn cached_require_queue_group(&self, st: &Store, q: &str, g: &str) -> Res {
        let eligible = self.queue_hot_eligible(st, q);
        if eligible && self.queue_hot_index().has_known_group(q, g) {
            return Ok(());
        }
        require_queue_group(st, q, g)?;
        if eligible {
            self.queue_hot_index().record_known_group(q, g);
        }
        Ok(())
    }
    fn cached_resolve_read_group(
        &self,
        st: &Store,
        q: &str,
        g: Option<&str>,
        c: &str,
        cfg: &Cfg,
    ) -> Res<String> {
        if let Some(g) = g {
            self.cached_require_queue_group(st, q, g)?;
            return Ok(g.into());
        }
        let eligible = self.queue_hot_eligible(st, q);
        let (target, require_auto) = match cfg.mode {
            QueueMode::Work => (WORK_DEFAULT_GROUP.into(), false),
            QueueMode::Fanout => (format!("{FANOUT_GROUP_PREFIX}{c}"), true),
        };
        if eligible && self.queue_hot_index().has_known_group(q, &target) {
            return Ok(target);
        }
        if !queue_group_exists(st, q, &target)? {
            crate::bail_if!(
                require_auto && self.current_xid().is_some(),
                RedDBError::invalid_op("QUEUE READ implicit consumer-group creation is autocommit-only: create the consumer group outside an explicit BEGIN/ROLLBACK transaction")
            );
            self.create_queue_group(st, q, &target)?;
        }
        if eligible {
            self.queue_hot_index().record_known_group(q, &target);
        }
        Ok(target)
    }
    fn check_queue_capacity(&self, st: &Store, q: &str, max: usize, add: usize) -> Res {
        let lim = max.saturating_sub(add).saturating_add(1);
        if add <= max && st.get_collection(q).is_some_and(|r| r.count() < lim) {
            return Ok(());
        }
        let full = add > max
            || match qsi::capacity_reached(self, q, lim)? {
                Some(full) => full,
                None => cap_by_scan(self, st, q, lim)?,
            };
        crate::bail_if!(full, Query, "queue '{q}' is full (max_size={max})");
        Ok(())
    }
    fn refuse_queue_push(
        &self,
        q: &str,
        this: This,
        dedup: Option<&str>,
        (max, add): (Option<usize>, usize),
    ) -> impl FnOnce(&Store, &[RowPublication]) -> Res<Option<EId>> + Send + 'static {
        let checks = (dedup.is_some() || max.is_some()) && !self.is_rls_enabled(q);
        let caller = checks.then(|| (self.clone(), execution_context::snapshot_bundle()));
        let (q, dedup) = (q.to_string(), dedup.map(str::to_string));
        move |st, prev| {
            crate::bail_if!(!this.is_still(st, &q), queue_not_found(&q));
            let Some((rt, caller)) = caller else {
                return Ok(None);
            };
            execution_context::with_snapshot_bundle(&caller, || {
                let waiting = || prev.iter().flat_map(|rows| &rows.inserts);
                if let Some(dk) = &dedup {
                    let same = waiting().find_map(|(col, e, _)| {
                        let r = e.data.as_row()?;
                        (col == META
                            && row_is_kind(r, KIND_QUEUE_PUSH_DEDUP, &q)
                            && row_text(r, "dedup_key").as_deref() == Some(dk.as_str()))
                        .then(|| row_u64(r, "message_id"))?
                    });
                    if let Some(id) = same {
                        return Ok(Some(EId::new(id)));
                    }
                    if let Some(id) = find_queue_dedup(st, &q, dk, now_ns())? {
                        return Ok(Some(id));
                    }
                }
                if let Some(max) = max {
                    let w = waiting().filter(|(n, _, _)| *n == q).count();
                    rt.check_queue_capacity(st, &q, max, add + w)?;
                }
                Ok(None)
            })
        }
    }
    pub(super) fn prepare_queue_push(
        &self,
        st: &UnifiedStore,
        q: &str,
        cfg: &QueueRuntimeConfig,
        side: QueueSide,
        value: Value,
        priority: Option<i32>,
    ) -> RedDBResult<PreparedQueuePush<'_>> {
        if let Some(max) = cfg.max_size {
            self.check_queue_capacity(st, q, max, 1)?;
        }
        let (pos, guard) = self.reserve_queue_positions(st, q, side, 1)?;
        let position = pos[0];
        let xid = self.write_xid(q);
        let entity = build_msg(
            st,
            q,
            value,
            (position, priority, now_ns(), cfg.max_attempts, xid),
        )?;
        let bytes = memory_size::entity_bytes(&entity) as u64;
        self.check_memory_line(q, bytes)?;
        let admission = self.admit_non_evictable_growth(
            MemoryPool::SegmentArena,
            "queue push",
            bytes.saturating_mul(3),
        )?;
        Ok(PreparedQueuePush {
            entity,
            position,
            guard,
            admission,
        })
    }
    pub(super) fn reserve_queue_positions(
        &self,
        st: &UnifiedStore,
        q: &str,
        side: QueueSide,
        count: usize,
    ) -> RedDBResult<(Vec<u64>, Option<PushPositionGuard>)> {
        if count == 0 {
            return Ok((Vec::new(), None));
        }
        let mut side = side;
        let _pub = (side == QueueSide::Left
            && self.cached_queue_config(st, q).mode == QueueMode::Fanout)
            .then(|| -> RedDBResult<_> {
                let p = st.vault_publication_lock.lock();
                if !primary_queue_store::group_progress(st, q)?.is_empty() {
                    side = QueueSide::Right;
                }
                Ok(p)
            })
            .transpose()?;
        let branched = vcs_queue::runtime(st).is_some()
            || impl_core::capture_current_snapshot().is_some_and(|s| s.branch.is_some());
        if !branched {
            let unseen = self.current_xid().is_some()
                || super::delete_publication::event_writer(self).is_some();
            return self.queue_hot_index().reserve_positions(
                st,
                q,
                ast_side_to_lc(side),
                count,
                unseen.then(current_connection_id),
                |read_progress| {
                    let finished = read_progress
                        .then(|| primary_queue_store::finished_position(st, q))
                        .transpose()?
                        .flatten();
                    Ok(super::queue_hot_index::StoredPositions {
                        messages: seed_queue_position_bounds(st, q)?,
                        finished,
                    })
                },
            );
        }
        let first = next_queue_position(st, q, side)?;
        let out = (0..count as u64)
            .map(|o| match side {
                QueueSide::Right => first.saturating_add(o),
                QueueSide::Left => first.saturating_sub(o),
            })
            .collect();
        Ok((out, None))
    }
    pub fn execute_queue_command(
        &self,
        raw: &str,
        cmd: &QueueCommand,
    ) -> RedDBResult<RuntimeQueryResult> {
        use QueueCommand as Qc;
        let answer = self.run_queue_command(raw, cmd);
        let wait = match (&answer, cmd) {
            (Err(_), _) | (_, Qc::Purge { .. } | Qc::Move { .. } | Qc::GroupCreate { .. }) => true,
            (Ok(r), Qc::Pop { .. } | Qc::GroupRead { .. } | Qc::Claim { .. }) => {
                r.result.records.is_empty()
            }
            _ => false,
        };
        if wait {
            self.wait_for_queued_log()?;
        }
        answer
    }
    fn wait_for_queued_log(&self) -> Res {
        self.db().store().wait_for_queued_log().map_err(int_err)
    }
    fn run_queue_command(&self, raw: &str, cmd: &QueueCommand) -> QRes {
        use QueueCommand as Qc;
        let queues = match cmd {
            Qc::Move {
                source,
                destination,
                ..
            } => vec![source.as_str(), destination.as_str()],
            Qc::Push { queue, .. }
            | Qc::PushBatch { queue, .. }
            | Qc::Pop { queue, .. }
            | Qc::Peek { queue, .. }
            | Qc::Len { queue }
            | Qc::Purge { queue }
            | Qc::GroupCreate { queue, .. }
            | Qc::GroupSeek { queue, .. }
            | Qc::GroupRead { queue, .. }
            | Qc::Pending { queue, .. }
            | Qc::Claim { queue, .. }
            | Qc::Ack { queue, .. }
            | Qc::AckBatch { queue, .. }
            | Qc::Extend { queue, .. }
            | Qc::Nack { queue, .. } => vec![queue.as_str()],
        };
        let ro = matches!(cmd, Qc::Peek { .. } | Qc::Len { .. } | Qc::Pending { .. });
        if self.current_xid().is_some() && !ro {
            let cid = current_connection_id();
            for q in &queues {
                self.queue_hot_index().mark_txn_dirty(cid, q);
            }
        }
        if matches!(cmd, Qc::GroupRead { .. }) {
            return self.execute_queue_command_inner(raw, cmd);
        }
        let _row_policies = self.prepare_queue_policies(cmd)?;
        let filled = self.fill_message_tenant(cmd);
        let cmd = filled.as_ref().unwrap_or(cmd);
        let access = match cmd {
            _ if ro => Access::Read,
            Qc::Pop { .. } | Qc::Claim { .. } => Access::Deliver,
            _ => Access::Write,
        };
        vcs_queue::with_operation(self, &queues, access, || {
            self.execute_queue_command_inner(raw, cmd)
        })
    }
    fn execute_queue_command_inner(&self, q: &str, cmd: &QueueCommand) -> QRes {
        use QueueCommand as Qc;
        if !matches!(cmd, Qc::Peek { .. } | Qc::Len { .. } | Qc::Pending { .. }) {
            let dml = matches!(
                cmd,
                Qc::Push { .. } | Qc::PushBatch { .. } | Qc::GroupCreate { .. } | Qc::Move { .. }
            );
            self.check_write(if dml {
                WriteKind::Dml
            } else {
                WriteKind::Delete
            })?;
        }
        let pushed = match cmd {
            Qc::Push { value, .. } => std::slice::from_ref(value),
            Qc::PushBatch { values, .. } => values.as_slice(),
            _ => &[],
        };
        let mut resolved;
        let cmd = if pushed
            .iter()
            .any(crate::storage::unified::store::secret_guard::has_plaintext_marker)
        {
            resolved = cmd.clone();
            self.resolve_crypto_sentinels(match &mut resolved {
                Qc::Push { value, .. } => std::slice::from_mut(value),
                Qc::PushBatch { values, .. } => values.as_mut_slice(),
                _ => &mut [],
            })?;
            &resolved
        } else {
            cmd
        };
        match cmd {
            Qc::Push { .. } | Qc::PushBatch { .. } => self.exec_queue_push(q, cmd),
            Qc::Pop { queue, side, count } => {
                self.open_queue(queue)?;
                let (lc, _, txn) = runtime_lifecycle(self, queue);
                let pop = lc
                    .pop(queue, ast_side_to_lc(*side), *count, &txn)
                    .map_err(map_qse)?;
                let n = pop.len() as u64;
                if n > 0 {
                    self.invalidate_queue_result_cache(queue);
                }
                Ok(q_res(
                    q,
                    "queue_pop",
                    id_payload_result(pop),
                    Some((n, "delete")),
                ))
            }
            Qc::Peek { queue, count } => {
                self.open_queue(queue)?;
                let (lc, _, txn) = runtime_lifecycle(self, queue);
                let rows = lc
                    .peek(queue, *count, &txn)
                    .into_iter()
                    .map(|m| (m.message_id, m.payload));
                Ok(q_res(q, "queue_peek", id_payload_result(rows), None))
            }
            Qc::Len { queue } => {
                let (st, _) = self.open_queue(queue)?;
                let n = load_queue_message_views_with_runtime(Some(self), &st, queue)?.len() as u64;
                let r = q_rows(&["len"], [q_rec([("len", u64_val(n))])]);
                Ok(q_res(q, "queue_len", r, None))
            }
            Qc::Purge { queue } => {
                self.open_queue(queue)?;
                let (lc, _, txn) = runtime_lifecycle(self, queue);
                let n = lc.purge(queue, &txn).map_err(map_qse)?;
                if n > 0 {
                    self.invalidate_result_cache();
                }
                ok_msg(
                    q,
                    &format!("{n} messages purged from queue '{queue}'"),
                    "delete",
                )
            }
            Qc::GroupCreate { queue, group } => {
                let (st, _) = self.open_queue(queue)?;
                crate::bail_if!(self.current_xid().is_some(), RedDBError::invalid_op("QUEUE GROUP CREATE is autocommit-only: explicit BEGIN/ROLLBACK transactions are not supported for consumer-group metadata"));
                if queue_group_exists(&st, queue, group)? {
                    return ok_msg(
                        q,
                        &format!("consumer group '{group}' already exists on queue '{queue}'"),
                        "create",
                    );
                }
                self.create_queue_group(&st, queue, group)?;
                if self.queue_hot_eligible(&st, queue) {
                    self.queue_hot_index().record_known_group(queue, group);
                }
                self.invalidate_queue_result_cache(queue);
                ok_msg(
                    q,
                    &format!("consumer group '{group}' created on queue '{queue}'"),
                    "create",
                )
            }
            Qc::GroupSeek {
                queue,
                group,
                target,
            } => {
                let (st, _) = self.open_queue(queue)?;
                let cfg = self.cached_queue_config(&st, queue);
                crate::bail_if!(
                    cfg.mode != QueueMode::Fanout,
                    Query,
                    "QUEUE GROUP SEEK is only supported on FANOUT queues (queue '{queue}' has mode '{}')",
                    cfg.mode.as_str()
                );
                crate::bail_if!(
                    self.is_rls_enabled(queue) && !self.caller_is_platform_admin(),
                    InvalidOperation,
                    "queue '{queue}' has row policies or tenancy: QUEUE GROUP SEEK needs an administrator without a tenant"
                );
                crate::bail_if!(self.current_xid().is_some(), RedDBError::invalid_op("QUEUE GROUP SEEK is autocommit-only: explicit BEGIN/ROLLBACK transactions are not supported for FANOUT consumer-group progress"));
                self.cached_require_queue_group(&st, queue, group)?;
                let o = Pqs::new(self.clone())
                    .seek_group_offset(queue, group, *target)
                    .map_err(map_qse)?;
                if o.lag > 0 {
                    self.record_queue_wake(&queue_wait_scope(), queue);
                }
                self.invalidate_queue_result_cache(queue);
                let cols = &[
                    "queue",
                    "group",
                    "committed_position",
                    "committed_offset",
                    "lag",
                ];
                let r = q_rows(
                    cols,
                    [q_rec([
                        ("queue", Value::text(queue.as_str())),
                        ("group", Value::text(group.as_str())),
                        ("committed_position", u64_val(o.committed_position)),
                        ("committed_offset", u64_val(o.committed_offset)),
                        ("lag", u64_val(o.lag)),
                    ])],
                );
                Ok(q_res(q, "queue_group_seek", r, Some((1, "update"))))
            }
            Qc::GroupRead { .. } => self.exec_queue_group_read(q, cmd),
            Qc::Pending { queue, group } => self.exec_queue_pending(q, queue, group),
            Qc::Claim {
                queue,
                group,
                consumer,
                min_idle_ms,
            } => {
                let (st, _) = self.open_queue(queue)?;
                require_queue_group(&st, queue, group)?;
                let (lc, _, txn) = runtime_lifecycle(self, queue);
                let d = lc
                    .claim_delivering(queue, consumer, *min_idle_ms, &txn)
                    .map_err(map_qse)?;
                let r = delivered_result(d, false);
                let n = r.records.len() as u64;
                if n > 0 {
                    self.invalidate_result_cache();
                }
                Ok(q_res(q, "queue_claim", r, Some((n, "update"))))
            }
            Qc::Ack { .. } => self.exec_queue_ack(q, cmd),
            Qc::AckBatch {
                queue,
                group,
                message_ids,
            } => self.exec_queue_ack_batch(q, queue, group, message_ids),
            Qc::Extend { queue, delivery_id } => self.exec_queue_extend(q, queue, delivery_id),
            Qc::Nack { .. } => self.exec_queue_nack(q, cmd),
            Qc::Move {
                source,
                destination,
                filter,
                limit,
            } => self.exec_move(q, source, destination, filter.as_ref(), *limit),
        }
    }
    fn exec_queue_push(&self, raw: &str, cmd: &QueueCommand) -> QRes {
        use QueueCommand as Qc;
        let (q, vals, side, prio, key, avail, dedup, batch) = match cmd {
            Qc::Push {
                queue: q,
                value: v,
                side: s,
                priority: p,
                key: k,
                available: a,
                dedup_key: d,
            } => (
                q.as_str(),
                std::slice::from_ref(v),
                *s,
                *p,
                k.as_deref(),
                *a,
                d.as_deref(),
                false,
            ),
            Qc::PushBatch {
                queue: q,
                values: v,
                side: s,
                priority: p,
                key: k,
                available: a,
            } => (
                q.as_str(),
                v.as_slice(),
                *s,
                *p,
                k.as_deref(),
                *a,
                None,
                true,
            ),
            _ => unreachable!(),
        };
        if batch {
            crate::bail_if!(
                vals.is_empty() || vals.len() > 256,
                RedDBError::query("QUEUE PUSH BATCH requires 1 to 256 messages")
            );
        }
        let (stmt, op) = if batch {
            ("queue_push_batch", "queue push batch")
        } else {
            ("queue_push", "queue push")
        };
        let (st, this) = self.open_queue(q)?;
        let cfg = self.cached_queue_config(&st, q);
        crate::bail_if!(
            key.is_some() && cfg.priority,
            Query,
            "ordering key is not supported on priority queue '{q}'"
        );
        crate::bail_if!(
            prio.is_some() && !cfg.priority,
            Query,
            "queue '{q}' is not a priority queue"
        );
        self.check_queue_push(q, vals.iter().map(|v| (v, prio)), cfg.max_attempts)?;
        if let Some(dk) = dedup {
            let now = now_ns();
            let expired = reclaim_expired_queue_dedup(&st, q, now)?;
            let _ = self.send_queue_meta(ChangeOperation::Delete, &expired);
            if let Some(existing) = self.find_queue_duplicate(&st, q, dk, now)? {
                self.wait_for_queued_log()?;
                return Ok(push_res(raw, q, side, &[existing], stmt));
            }
        }
        if let Some(max) = cfg.max_size {
            self.check_queue_capacity(&st, q, max, vals.len())?;
        }
        let (positions, push_guard) = self.reserve_queue_positions(&st, q, side, vals.len())?;
        let enq_ns = now_ns();
        let avail_ns = avail.map(|a| match a {
            QueueAvailability::DelayMs(ms) => enq_ns.saturating_add(ms.saturating_mul(1_000_000)),
            QueueAvailability::AtUnixMs(ms) => ms.saturating_mul(1_000_000),
        });
        let shared_md = opt_msg_meta(cfg.ttl_ms, avail_ns, key);
        let xid = self.write_xid(q);
        let (mut entities, mut bytes) = (Vec::with_capacity(vals.len()), 0u64);
        let msg_prio = cfg.priority.then_some(prio).flatten();
        for (v, &pos) in vals.iter().zip(&positions) {
            let e = build_msg(
                &st,
                q,
                v.clone(),
                (pos, msg_prio, enq_ns, cfg.max_attempts, xid),
            )?;
            bytes = bytes.saturating_add(memory_size::entity_bytes(&e) as u64);
            entities.push(e);
        }
        self.check_memory_line(q, bytes)?;
        let _adm =
            self.admit_non_evictable_growth(MemoryPool::SegmentArena, op, bytes.saturating_mul(3))?;
        let win_ms = cfg
            .dedup_window_ms
            .unwrap_or(reddb_rql::ast::DEFAULT_QUEUE_DEDUP_WINDOW_MS);
        let exp_at = now_ns().saturating_add(win_ms.saturating_mul(1_000_000));
        let tenant = dedup.and_then(|_| self.queue_dedup_tenant(q));
        let (mut ids, mut pairs) = (
            Vec::with_capacity(entities.len()),
            Vec::with_capacity(entities.len()),
        );
        let (mut stored, mut remembered) = (None, None);
        if self.queue_autocommit(&st) {
            let mut inserts = Vec::with_capacity(entities.len() + usize::from(dedup.is_some()));
            for (mut e, &pos) in entities.into_iter().zip(&positions) {
                e.id = st.next_entity_id();
                ids.push(e.id);
                pairs.push((pos, e.id.raw()));
                inserts.push((q.into(), e, shared_md.clone()));
            }
            if let Some(dk) = dedup {
                let f = dedup_fields(q, dk, ids[0], exp_at, tenant.as_deref());
                inserts.push((META.into(), new_meta_row(&st, f)?, None));
            }
            let refuse = self.refuse_queue_push(q, this, dedup, (cfg.max_size, vals.len()));
            let pushed = dedup.map(|k| {
                (
                    self.snapshot_manager(),
                    q.to_string(),
                    tenant.clone(),
                    k.to_string(),
                )
            });
            let refuse = move |s: &Store, prev: &[RowPublication]| {
                let refused = refuse(s, prev)?;
                if let (None, Some((mgr, q, t, k))) = (&refused, &pushed) {
                    let x = mgr.allocate_committed_xid();
                    mgr.note_committed_keys(x, META, [(q.as_str(), t.as_deref(), k.as_str())]);
                }
                Ok(refused)
            };
            let rows = RowPublication {
                inserts,
                ..Default::default()
            };
            match self.store_queue_rows_unless(rows, dedup.is_some(), refuse)? {
                Ok(rows) => stored = Some(rows),
                Err(ex) => return Ok(push_res(raw, q, side, &[ex], stmt)),
            }
        } else {
            for (e, &pos) in entities.into_iter().zip(&positions) {
                let _pub = hold_queue(&st, q, &this)?;
                let id = st.insert_auto(q, e).map_err(int_err)?;
                if let Some(dk) = dedup {
                    let mid = record_queue_dedup(&st, q, dk, id, exp_at, tenant.as_deref())?;
                    remembered = Some(mid);
                    self.stamp_xmin_if_in_txn(META, mid);
                    if self.current_xid().is_some() {
                        self.record_pending_queue_dedup(
                            current_connection_id(),
                            q,
                            tenant.as_deref(),
                            dk,
                            mid,
                        );
                    } else {
                        let mgr = self.snapshot_manager();
                        let w = self
                            .graph_insert_xid()
                            .unwrap_or_else(|| mgr.allocate_committed_xid());
                        mgr.note_committed_keys(w, META, [(q, tenant.as_deref(), dk)]);
                    }
                }
                if let Some(md) = &shared_md {
                    st.set_metadata(q, id, md.clone()).map_err(int_err)?;
                }
                ids.push(id);
                pairs.push((pos, id.raw()));
            }
        }
        if self.queue_hot_eligible(&st, q) {
            self.queue_hot_index()
                .record_pushed(q, &pairs, avail_ns.is_some(), key.is_some());
        }
        drop(push_guard);
        let sent = match stored {
            Some(rows) => rows.send(),
            None if batch => self.send_stored_messages(q, &ids),
            None => self
                .send_stored_messages(q, &ids)
                .and(self.send_queue_meta(ChangeOperation::Insert, remembered.as_slice())),
        };
        self.record_queue_wake(&queue_wait_scope(), q);
        self.invalidate_queue_result_cache(q);
        sent?;
        Ok(push_res(raw, q, side, &ids, stmt))
    }
    fn exec_queue_group_read(&self, raw: &str, cmd: &QueueCommand) -> QRes {
        let QueueCommand::GroupRead {
            queue: q,
            group,
            consumer: c,
            count,
            wait_ms,
        } = cmd
        else {
            unreachable!()
        };
        let (st, _) = self.open_queue(q)?;
        if let Some(ms) = *wait_ms {
            crate::bail_if!(self.current_xid().is_some(), RedDBError::query("QUEUE READ … WAIT is autocommit-only: refusing to park inside an explicit transaction (BEGIN/COMMIT)"));
            let cap = self.config_u64(QUEUE_MAX_WAIT_MS_CONFIG_KEY, QUEUE_MAX_WAIT_MS_DEFAULT);
            crate::bail_if!(ms > cap, Query, "QUEUE READ … WAIT {ms}ms exceeds server cap {QUEUE_MAX_WAIT_MS_CONFIG_KEY} = {cap}ms");
        }
        let cfg = self.cached_queue_config(&st, q);
        crate::bail_if!(self.current_xid().is_some() && cfg.mode == QueueMode::Fanout, RedDBError::invalid_op("QUEUE READ on a FANOUT queue is autocommit-only: explicit BEGIN/COMMIT/ROLLBACK transactions are not supported for FANOUT consumer-group delivery"));
        let grp = self.cached_resolve_read_group(&st, q, group.as_deref(), c, &cfg)?;
        let d = self.group_read_with_optional_wait(q, &grp, c, *count, *wait_ms)?;
        let n = u32::try_from(d.len()).unwrap_or(u32::MAX);
        self.queue_presence().heartbeat(q, &grp, c, n, now_ns());
        let r = delivered_result(d, true);
        if !r.records.is_empty() {
            self.invalidate_queue_result_cache(q);
        }
        Ok(q_res(raw, "queue_group_read", r, None))
    }
    fn exec_queue_pending(&self, raw: &str, q: &str, g: &str) -> QRes {
        let (st, _) = self.open_queue(q)?;
        require_queue_group(&st, q, g)?;
        let mut pending = load_pending_entries(&st, q, Some(g), None)?;
        let mut listed = HashSet::new();
        pending.retain(|e| listed.insert(e.message_id));
        let (now, vol) = (now_ns(), self.queue_hot_index().volatile());
        let v_entries = vol
            .pending_entries(q, Some(g), now)
            .into_iter()
            .chain(vol.fanout_pending_entries(q, g, now));
        for v in v_entries {
            let eid = EId::new(v.message_id);
            if listed.insert(eid) {
                pending.push(QueuePendingEntry {
                    entity_id: EId::new(0),
                    group: v.group,
                    message_id: eid,
                    consumer: v.consumer,
                    delivered_at_ns: v.delivered_at_ns,
                    delivery_count: v.attempts,
                });
            }
        }
        pending.retain(|e| self.queue_message_admitted(q, e.message_id, &[PolicyAction::Select]));
        pending.sort_by_key(|e| e.delivered_at_ns);
        let cols = &[
            "message_id",
            "consumer",
            "delivered_at_ns",
            "delivery_count",
            "idle_ms",
        ];
        let r = q_rows(
            cols,
            pending.into_iter().map(|e| {
                q_rec([
                    ("message_id", msg_id_val(e.message_id.raw())),
                    ("consumer", Value::text(e.consumer)),
                    ("delivered_at_ns", u64_val(e.delivered_at_ns)),
                    ("delivery_count", u64_val(e.delivery_count.into())),
                    (
                        "idle_ms",
                        u64_val(now.saturating_sub(e.delivered_at_ns) / 1_000_000),
                    ),
                ])
            }),
        );
        Ok(q_res(raw, "queue_pending", r, None))
    }
    fn exec_queue_ack(&self, raw: &str, cmd: &QueueCommand) -> QRes {
        let QueueCommand::Ack {
            queue: q,
            group: g,
            message_id: mid,
            delivery_id,
        } = cmd
        else {
            unreachable!()
        };
        let did = delivery_id.as_deref();
        let (st, _) = self.open_queue(q)?;
        let cfg = self.cached_queue_config(&st, q);
        crate::bail_if!(cfg.mode == QueueMode::Fanout && self.current_xid().is_some(), RedDBError::invalid_op("QUEUE ACK on FANOUT queues is autocommit-only: explicit BEGIN/ROLLBACK transactions are not supported for FANOUT consumer-group progress"));
        let eligible = self.queue_hot_eligible(&st, q);
        if eligible {
            if let Some(res) = self.try_ack_vol(raw, &st, q, &cfg, (g, mid, did))? {
                return Ok(res);
            }
        }
        let cached = did.filter(|_| eligible).and_then(|d| {
            self.queue_hot_index()
                .resolve_ack_by_delivery(&st, d)
                .filter(|h| h.entry.queue == *q)
                .map(|h| (h.entry.group, EId::new(h.entry.message_id)))
        });
        let (grp, msg) = match cached {
            Some(hit) => hit,
            None => resolve_ack_nack_handle(&st, q, g, mid, did)?,
        };
        self.cached_require_queue_group(&st, q, &grp)?;
        self.check_queue_delivery(q, &grp, msg, did)?;
        self.check_queue_ack(q, msg)?;
        let (lc, ps, txn) = runtime_lifecycle(self, q);
        let did = resolve_pending_did(&ps, q, &grp, msg, did)?;
        let acked = lc.ack(&txn, &did);
        self.invalidate_queue_result_cache(q);
        acked.map_err(map_qse)?;
        ok_msg(raw, "message acknowledged", "update")
    }
    fn try_ack_vol(
        &self,
        raw: &str,
        st: &Store,
        q: &str,
        cfg: &Cfg,
        (g, mid, did): (&str, &str, Option<&str>),
    ) -> OptQRes {
        let ps = Pqs::new(self.clone());
        let ok = |grp: &str, mode: QueueMode| {
            self.queue_telemetry().record_acked(q, grp, mode.as_str());
            self.invalidate_queue_result_cache(q);
            ok_msg(raw, "message acknowledged", "update").map(Some)
        };
        if let Some(did) = did {
            let Some(mode) = volatile_delivery_mode(did) else {
                return Ok(None);
            };
            let lease = match mode {
                QueueMode::Work => ps.ack_volatile_delivery(q, did),
                QueueMode::Fanout => ps.ack_volatile_fanout_delivery(q, did),
            }
            .map_err(map_qse)?;
            if let Some(lease) = lease {
                return ok(&lease.group, mode);
            }
        } else if !g.is_empty()
            && !mid.is_empty()
            && cfg.lease_durability == QueueLeaseDurability::Volatile
        {
            self.cached_require_queue_group(st, q, g)?;
            let id = parse_message_id(mid)?;
            let acked = ack_vol_batch(&ps, cfg.mode, q, g, &[id.raw()]);
            if let Err(err @ Qse::NotRecorded) = acked {
                self.invalidate_queue_result_cache(q);
                return Err(map_qse(err));
            }
            if acked.is_ok() {
                return ok(g, cfg.mode);
            }
        }
        Ok(None)
    }
    fn exec_queue_ack_batch(&self, raw: &str, q: &str, g: &str, ids: &[String]) -> QRes {
        crate::bail_if!(
            ids.is_empty() || ids.len() > 256,
            RedDBError::query("QUEUE ACK BATCH requires 1 to 256 messages")
        );
        let (st, _) = self.open_queue(q)?;
        let cfg = self.cached_queue_config(&st, q);
        let fanout = cfg.mode == QueueMode::Fanout;
        crate::bail_if!(fanout && self.current_xid().is_some(), RedDBError::invalid_op("QUEUE ACK BATCH on FANOUT queues is autocommit-only: explicit BEGIN/ROLLBACK transactions are not supported for FANOUT consumer-group progress"));
        self.cached_require_queue_group(&st, q, g)?;
        let vol = cfg.lease_durability == QueueLeaseDurability::Volatile
            && self.queue_hot_eligible(&st, q);
        let mut parsed = Vec::with_capacity(ids.len());
        for mid in ids {
            if vol && mid.starts_with('v') {
                let (v, now) = (self.queue_hot_index().volatile(), now_ns());
                let lease = if fanout {
                    v.fanout_resolve_delivery(q, mid, now)
                } else {
                    v.resolve_delivery(q, mid, now)
                }
                .filter(|l| l.group == g)
                .ok_or_else(|| RedDBError::not_found("no matching live delivery for batch ACK"))?;
                parsed.push(lease.message_id);
            } else {
                parsed.push(resolve_ack_nack_handle(&st, q, g, mid, None)?.1.raw());
            }
        }
        for &id in &parsed {
            self.check_queue_ack(q, EId::new(id))?;
        }
        let ps = Pqs::new(self.clone());
        if vol {
            match ack_vol_batch(&ps, cfg.mode, q, g, &parsed) {
                Ok(()) => {
                    self.queue_telemetry().record_acked_many(
                        q,
                        g,
                        cfg.mode.as_str(),
                        parsed.len() as u64,
                    );
                    self.invalidate_queue_result_cache(q);
                    return ok_msg(raw, "messages acknowledged", "update");
                }
                Err(Qse::UnknownDelivery(_)) => {}
                Err(err) => return Err(map_qse(err)),
            }
        }
        let txn = ps.new_txn();
        let acked = ps.ack_batch_by_message_ids(&txn, q, g, &parsed, fanout);
        self.invalidate_queue_result_cache(q);
        acked.map_err(map_qse)?;
        ok_msg(raw, "messages acknowledged", "update")
    }
    fn exec_queue_extend(&self, raw: &str, q: &str, did: &str) -> QRes {
        let (st, _) = self.open_queue(q)?;
        let cfg = self.cached_queue_config(&st, q);
        if self.queue_hot_eligible(&st, q) {
            if let Some(mode) = volatile_delivery_mode(did) {
                let now = now_ns();
                let dl = now.saturating_add(cfg.lock_deadline_ms.saturating_mul(1_000_000));
                let v = self.queue_hot_index().volatile();
                let ok = match mode {
                    QueueMode::Work => v.extend_delivery(q, did, dl, now),
                    QueueMode::Fanout => v.fanout_extend_delivery(q, did, dl, now),
                };
                crate::bail_if!(
                    ok.is_none(),
                    NotFound,
                    "delivery_id '{did}' does not belong to queue '{q}'"
                );
                return ok_msg(raw, "delivery lease extended", "update");
            }
        }
        let (lc, ps, txn) = runtime_lifecycle(self, q);
        let p = ps.read_pending_attempt(did).map_err(map_qse)?;
        crate::bail_if!(
            p.queue != q,
            NotFound,
            "delivery_id does not belong to queue '{q}'"
        );
        crate::bail_if!(
            !self.queue_message_admitted(q, EId::new(p.message_id), &[PolicyAction::Select]),
            map_qse(Qse::UnknownDelivery(did.into()))
        );
        let dl = Instant::now() + Duration::from_millis(cfg.lock_deadline_ms);
        lc.extend(&txn, did, dl).map_err(map_qse)?;
        ok_msg(raw, "delivery lease extended", "update")
    }
    fn exec_queue_nack(&self, raw: &str, cmd: &QueueCommand) -> QRes {
        let QueueCommand::Nack {
            queue: q,
            group: g,
            message_id: mid,
            delivery_id,
            delay_ms,
        } = cmd
        else {
            unreachable!()
        };
        let (did, delay_ms) = (delivery_id.as_deref(), *delay_ms);
        let (st, _) = self.open_queue(q)?;
        let cfg = load_queue_config(&st, q);
        if delay_ms.is_some() {
            if let Some((_, role)) = current_auth_identity() {
                crate::bail_if!(
                    !role.can_write(),
                    InvalidOperation,
                    "role '{role}' is not authorized to override NACK retry delay on queue '{q}'"
                );
            }
        }
        if self.queue_hot_eligible(&st, q) {
            if let Some(d) = did {
                if let Some(res) = self.nack_vol(raw, &st, q, d, delay_ms, &cfg)? {
                    return Ok(res);
                }
            }
        }
        let (grp, msg) = resolve_ack_nack_handle(&st, q, g, mid, did)?;
        require_queue_group(&st, q, &grp)?;
        self.check_queue_delivery(q, &grp, msg, did)?;
        let (lc, ps, txn) = runtime_lifecycle(self, q);
        let did = resolve_pending_did(&ps, q, &grp, msg, did)?;
        let eff = delay_ms.or(cfg.retry_delay_ms).unwrap_or(0);
        let att = ps.read_pending_attempt(&did).map_err(map_qse)?;
        let nack_att = lc.deliveries(&att);
        let retry_at = (eff > 0).then(|| now_ns().saturating_add(eff.saturating_mul(1_000_000)));
        let retry_dl = (eff > 0).then(|| Instant::now() + Duration::from_millis(eff));
        let out = lc
            .nack_with_retry_deadline(&txn, &did, retry_dl)
            .map_err(map_qse)?;
        if matches!(out, Ro::Requeued) && eff > 0 {
            set_message_available_at_ns(&st, q, msg, retry_at, cfg.ttl_ms)?;
            self.queue_hot_index().invalidate_messages(q);
        }
        Ok(self.finish_nack(
            raw,
            q,
            &cfg,
            out,
            (&grp, &did, att.message_id, nack_att, delay_ms),
        ))
    }
    fn nack_vol(&self, r: &str, st: &Store, q: &str, d: &str, ms: Option<u64>, c: &Cfg) -> OptQRes {
        use VolatileNackResult as Vnr;
        let Some(mode) = volatile_delivery_mode(d) else {
            return Ok(None);
        };
        let (fanout, now, eff) = (
            mode == QueueMode::Fanout,
            now_ns(),
            ms.or(c.retry_delay_ms).unwrap_or(0),
        );
        let v = self.queue_hot_index().volatile();
        let lease = if fanout {
            v.fanout_resolve_delivery(q, d, now)
        } else {
            v.resolve_delivery(q, d, now)
        };
        let Some(lease) = lease else { return Ok(None) };
        let ps = Pqs::new(self.clone());
        let max_att = ps.read_max_attempts(q, lease.message_id);
        let v_out = if fanout {
            v.fanout_nack_delivery(q, d, max_att, now, eff.saturating_mul(1_000_000))
        } else {
            v.nack_delivery(q, d, max_att, now, eff > 0)
        };
        let Some(v_out) = v_out else { return Ok(None) };
        let (out, att, grp, mid) = match v_out {
            Vnr::Requeued {
                message_id: m,
                group: g,
                attempts: a,
            } => {
                if !fanout && eff > 0 {
                    let at = Some(now.saturating_add(eff.saturating_mul(1_000_000)));
                    set_message_available_at_ns(st, q, EId::new(m), at, c.ttl_ms)?;
                }
                (Ro::Requeued, a, g, m)
            }
            Vnr::Exhausted {
                message_id: m,
                group: g,
                attempts: a,
            } => {
                ps.retire_exhausted(q, &g, m, d, true, fanout, c.dlq.as_deref())
                    .map_err(map_qse)?;
                (c.dlq.clone().map_or(Ro::Dropped, Ro::MovedToDlq), a, g, m)
            }
        };
        Ok(Some(self.finish_nack(
            r,
            q,
            c,
            out,
            (&grp, d, mid, att, ms),
        )))
    }
    fn finish_nack(&self, r: &str, q: &str, c: &Cfg, o: Ro, n: NackInfo<'_>) -> Rqr {
        const SIGNIFICANT_DELAY_MS: u64 = 60_000;
        let (grp, did, mid, att, delay_ms) = n;
        let (audit_label, tel_label) = match &o {
            Ro::Requeued => ("requeued", NackOutcomeLabel::Retry),
            Ro::MovedToDlq(_) => ("dlq", NackOutcomeLabel::Dlq),
            Ro::Dropped => ("dropped", NackOutcomeLabel::Drop),
        };
        if let Some(ov) = delay_ms {
            if ov >= SIGNIFICANT_DELAY_MS || !matches!(o, Ro::Requeued) {
                let def = c.retry_delay_ms.unwrap_or(0);
                self.audit_log().record_event(
                    AuditEvent::builder("queue/nack/override")
                        .source(AuditAuthSource::System)
                        .outcome(Outcome::Success)
                        .resource(format!("queue:{q}"))
                        .fields([
                            Afe::field("queue", q),
                            Afe::field("group", grp),
                            Afe::field("delivery_id", did),
                            Afe::field("override_delay_ms", ov),
                            Afe::field("default_delay_ms", def),
                            Afe::field("outcome", audit_label),
                        ])
                        .build(),
                );
            }
        }
        self.queue_telemetry()
            .record_nacked(q, grp, c.mode.as_str(), tel_label);
        if let Ro::MovedToDlq(dlq) = &o {
            OperatorEvent::QueueDlqPromoted {
                queue: q.into(),
                group: grp.into(),
                dlq: dlq.clone(),
                message_id: mid,
                attempts: att,
                reason: format!("lifecycle_nack:{did}"),
            }
            .emit(self.audit_log());
        }
        let eff = delay_ms.or(c.retry_delay_ms).unwrap_or(0);
        let msg = match o {
            Ro::Requeued if eff > 0 => format!("message requeued (delay={eff}ms)"),
            Ro::Requeued => "message requeued".into(),
            Ro::MovedToDlq(dlq) => format!("message moved to dead-letter queue '{dlq}'"),
            Ro::Dropped => "message dropped after max attempts".into(),
        };
        self.invalidate_queue_result_cache(q);
        Rqr::ok_message(r.into(), &msg, "update")
    }
    pub fn execute_queue_select(
        &self,
        raw: &str,
        query: &QueueSelectQuery,
    ) -> RedDBResult<RuntimeQueryResult> {
        vcs_queue::with_operation(self, &[&query.queue], Access::Read, || {
            self.execute_queue_select_inner(raw, query)
        })
    }
    fn execute_queue_select_inner(&self, raw: &str, q: &QueueSelectQuery) -> QRes {
        const DEF: &str =
            "id,payload,priority,attempts,last_error,enqueued_at,available_at,key,dlq,tenant";
        let (st, _) = self.open_queue(&q.queue)?;
        let cfg = load_queue_config(&st, &q.queue);
        let dlq = queue_is_dead_letter_target(&st, &q.queue);
        let cols: Vec<String> = if q.columns.is_empty() {
            DEF.split(',').map(Into::into).collect()
        } else {
            q.columns.clone()
        };
        let mut msgs = load_queue_message_views_with_runtime(Some(self), &st, &q.queue)?;
        sort_queue_messages(&mut msgs, &cfg, QueueSide::Left);
        let mut res = UnifiedResult::with_columns(cols.clone());
        for m in msgs {
            if q.filter
                .as_ref()
                .is_some_and(|f| !queue_message_matches_filter(&m, dlq, f))
            {
                continue;
            }
            res.push(proj_rec(&cols, &m, dlq)?);
            if q.limit.is_some_and(|lim| res.records.len() >= lim as usize) {
                break;
            }
        }
        Ok(q_res(raw, "queue_select", res, None))
    }
    fn exec_move(&self, r: &str, src: &str, dst: &str, f: Option<&Filter>, lim: usize) -> QRes {
        crate::bail_if!(
            src == dst,
            RedDBError::query("QUEUE MOVE source and destination must be different")
        );
        let (st, _) = self.open_queue(src)?;
        let this = ensure_queue_exists(&st, dst)?;
        let (src_cfg, dst_cfg) = (load_queue_config(&st, src), load_queue_config(&st, dst));
        let src_dlq = queue_is_dead_letter_target(&st, src);
        let mut msgs = load_queue_message_views_with_runtime(Some(self), &st, src)?;
        sort_queue_messages(&mut msgs, &src_cfg, QueueSide::Left);
        let mut sel = Vec::new();
        for m in msgs {
            if sel.len() >= lim {
                break;
            }
            if f.is_none_or(|f| queue_message_matches_filter(&m, src_dlq, f))
                && self.queue_message_admitted(src, m.id, super::queue_policies::TAKE_MESSAGE)
                && queue_message_is_free(self, &st, src, m.id)?
            {
                sel.push(m);
            }
        }
        let check = sel
            .iter()
            .map(|m| (&m.payload, dst_cfg.priority.then_some(m.priority)));
        self.check_queue_push(dst, check, dst_cfg.max_attempts)?;
        if let Some(max) = dst_cfg.max_size {
            let cur = load_queue_message_views_with_runtime(Some(self), &st, dst)?.len();
            crate::bail_if!(
                cur + sel.len() > max,
                Query,
                "queue '{dst}' is full (max_size={max})"
            );
        }
        let locks: Vec<_> = sel
            .iter()
            .map(|m| queue_message_lock_handle(self, src, m.id))
            .collect();
        let mut guards = Vec::with_capacity(locks.len());
        for (m, lock) in sel.iter().zip(&locks) {
            let Some(g) = lock.try_lock() else {
                crate::bail!(Query, "message '{}' is locked on queue '{src}'", m.id.raw());
            };
            guards.push(g);
            crate::bail_if!(
                !queue_message_is_free(self, &st, src, m.id)?,
                Query,
                "message '{}' is no longer available on queue '{src}'",
                m.id.raw()
            );
        }
        let moved = if self.queue_autocommit(&st) {
            self.move_msgs(&st, src, (dst, &this), &dst_cfg, &sel)
        } else {
            self.move_msgs_tx(&st, src, (dst, &this), &dst_cfg, &sel)
        };
        if !sel.is_empty() {
            for q in [src, dst] {
                self.queue_hot_index().invalidate_queue(q);
                self.invalidate_queue_result_cache(q);
            }
        }
        moved?;
        let n = sel.len() as u64;
        self.audit_log().record_event(
            AuditEvent::builder("queue/move")
                .source(AuditAuthSource::System)
                .outcome(Outcome::Success)
                .resource(format!("queue:{src}->{dst}"))
                .fields([
                    Afe::field("source", src),
                    Afe::field("destination", dst),
                    Afe::field("selected", n),
                    Afe::field("committed", n),
                ])
                .build(),
        );
        let res = q_rows(
            &["source", "destination", "selected", "committed"],
            [q_rec([
                ("source", Value::text(src)),
                ("destination", Value::text(dst)),
                ("selected", u64_val(n)),
                ("committed", u64_val(n)),
            ])],
        );
        Ok(q_res(r, "queue_move", res, Some((n, "update"))))
    }
    fn move_msgs(&self, st: &Store, src: &str, d: (&str, &This), cfg: &Cfg, msgs: &[Qmv]) -> Res {
        const MESSAGES: usize = 1_024;
        const BYTES: usize = 512 * 1024;
        let (dst, this) = d;
        let mut rest = msgs;
        while !rest.is_empty() {
            let mut bytes = 0;
            let count = rest
                .iter()
                .take(MESSAGES)
                .take_while(|m| {
                    let fits = bytes < BYTES;
                    bytes += memory_size::value_heap_bytes(&m.payload);
                    fits
                })
                .count();
            let (now, later) = rest.split_at(count);
            rest = later;
            let (positions, pos_guard) =
                self.reserve_queue_positions(st, dst, QueueSide::Right, count)?;
            let mut rows = RowPublication::default();
            for (m, pos) in now.iter().zip(positions) {
                let (mut e, meta) = moved_msg(st, dst, cfg, m, pos, None)?;
                e.id = st.next_entity_id();
                rows.inserts.push((dst.into(), e, meta));
                rows.deletes.push((src.into(), m.id));
                let state = primary_queue_store::message_state_rows(st, src, m.id.raw());
                rows.deletes
                    .extend(state.into_iter().map(|id| (META.into(), id)));
            }
            let too_many = self.refuse_queue_push(dst, this.clone(), None, (cfg.max_size, count));
            let taken: Vec<_> = now.iter().map(|m| m.id).collect();
            let from = src.to_string();
            let stored = self.store_queue_rows_unless(rows, true, move |s, prev| {
                for id in taken {
                    crate::bail_if!(
                        super::queue_records::taken_before(prev, &from, id)
                            || s.try_get(&from, id, usize::MAX)?.is_none(),
                        Query,
                        "message '{}' is no longer available on queue '{from}'",
                        id.raw()
                    );
                }
                too_many(s, prev)
            })?;
            drop(pos_guard);
            for m in now {
                forget_queue_message_lock(self, src, m.id);
            }
            if let Ok(s) = stored {
                s.send()?;
            }
        }
        Ok(())
    }
    fn move_msgs_tx(
        &self,
        st: &Store,
        src: &str,
        d: (&str, &This),
        cfg: &Cfg,
        msgs: &[Qmv],
    ) -> Res {
        let (dst, this) = d;
        let xid = self.write_xid(dst);
        let (positions, _push) =
            self.reserve_queue_positions(st, dst, QueueSide::Right, msgs.len())?;
        let mut inserted = Vec::new();
        for (m, &pos) in msgs.iter().zip(&positions) {
            let stored = hold_queue(st, dst, this).and_then(|_| {
                let (e, meta) = moved_msg(st, dst, cfg, m, pos, xid)?;
                insert_with_meta(st, dst, e, meta)
            });
            match stored {
                Ok(id) => inserted.push(id),
                Err(err) => {
                    for id in inserted {
                        let _ = st.delete(dst, id);
                    }
                    return Err(err);
                }
            }
        }
        self.send_stored_messages(dst, &inserted)?;
        let (lc, _, txn) = runtime_lifecycle(self, src);
        for m in msgs {
            lc.delete_with_state(src, m.id.raw(), &txn)
                .map_err(map_qse)?;
        }
        Ok(())
    }
    pub(super) fn is_queue_collection(&self, col: &str) -> bool {
        self.db()
            .collection_contract_arc(col)
            .is_some_and(|c| c.declared_model == CollectionModel::Queue)
    }
    pub(super) fn execute_queue_shaped_claim(
        &self,
        raw: &str,
        query: &UpdateQuery,
    ) -> RedDBResult<RuntimeQueryResult> {
        let q = query.table.as_str();
        crate::bail_if!(
            query.order_by.iter().any(|c| !c.ascending),
            InvalidOperation,
            "CLAIM on queue '{q}' cannot be expressed: a descending ORDER BY conflicts with FIFO queue delivery order"
        );
        crate::bail_if!(
            query.claim_exact,
            InvalidOperation,
            "CLAIM EXACT on queue '{q}' cannot be expressed: queue delivery acquires up to N available messages, not an exact-or-nothing batch"
        );
        let _row_policies = self.prepare_entity_policies(q, &[PolicyAction::Select])?;
        let (st, _) = self.open_queue(q)?;
        let cfg = load_queue_config(&st, q);
        crate::bail_if!(
            cfg.mode != QueueMode::Work,
            InvalidOperation,
            "CLAIM on queue '{q}' cannot be expressed: FANOUT delivery must be consumed through GROUP READ, not a queue-shaped CLAIM"
        );
        let grp = self.cached_resolve_read_group(&st, q, None, "", &cfg)?;
        let (lc, _, txn) = runtime_lifecycle(self, q);
        let delivered = lc
            .deliver(&txn, q, &grp, query.claim_limit.unwrap_or(0) as usize)
            .map_err(map_qse)?;
        let n = delivered.len() as u64;
        if n > 0 {
            self.invalidate_result_cache();
        } else {
            self.wait_for_queued_log()?;
        }
        let rows = delivered.into_iter().map(|m| {
            q_rec([
                ("delivery_id", Value::text(m.delivery_id)),
                ("payload", m.payload),
            ])
        });
        let r = q_rows(&["delivery_id", "payload"], rows);
        Ok(q_res(raw, "queue_claim", r, Some((n, "update"))))
    }
    pub(crate) fn sync_replicated_queue_meta(&self, entity_id: u64) {
        let st = self.store();
        let _ = qsi::prepare_meta(self);
        let Some(e) = st.get(META, EId::new(entity_id)) else {
            self.queue_hot_index().invalidate_all();
            return;
        };
        let EntityData::Row(row) = &e.data else {
            return;
        };
        let queue = row_text(row, "queue");
        match &queue {
            Some(q) => {
                self.queue_hot_index().invalidate_queue(q);
                self.queue_hot_index().invalidate_pending(q);
            }
            None => self.queue_hot_index().invalidate_all(),
        }
        let (Some("queue_config"), Some(q)) = (row_text(row, "kind").as_deref(), queue) else {
            return;
        };
        if let Some(meta) = st.get_collection(META) {
            for r in meta.query_all(|o| {
                o.id != e.id
                    && o.data
                        .as_row()
                        .is_some_and(|r| row_is_kind(r, "queue_config", &q))
            }) {
                let _ = st.delete(META, r.id);
            }
        }
        let (prio, ttl) = (
            row_bool(row, "priority").unwrap_or(false),
            row_u64(row, "ttl_ms"),
        );
        let _ = st.get_or_create_collection(&q);
        let _ = qsi::prepare_queue(self, &q);
        if let Some(ttl) = ttl {
            self.inner
                .db
                .snapshot()
                .set_collection_default_ttl_ms(&q, ttl);
        }
        if self.db().collection_contract(&q).is_none() {
            let _ = self
                .db()
                .save_received_contract(queue_contract(&q, prio, ttl));
        }
    }
    pub(crate) fn ensure_replicated_queue_contract(&self, q: &str) {
        if self.inner.db.snapshot().collection_contract(q).is_some() {
            return;
        }
        let cfg = load_queue_config(&self.store(), q);
        let _ = qsi::prepare_queue(self, q);
        let _ = self
            .db()
            .save_received_contract(queue_contract(q, cfg.priority, cfg.ttl_ms));
    }
    pub(super) fn queue_message_is_leaving(&self, xmax: u64) -> bool {
        xmax != 0 && !self.snapshot_manager().is_aborted(xmax)
    }
}

fn ok_msg(raw: &str, msg: &str, ty: &'static str) -> QRes {
    Ok(Rqr::ok_message(raw.into(), msg, ty))
}

fn u64_val(v: u64) -> Value {
    Value::UnsignedInteger(v)
}

fn opt_u64(v: Option<u64>) -> Value {
    v.map_or(Value::Null, Value::UnsignedInteger)
}

fn msg_id_val(id: u64) -> Value {
    Value::text(id.to_string())
}

fn id_payload_result(rows: impl IntoIterator<Item = (u64, Value)>) -> UnifiedResult {
    q_rows(
        &["message_id", "payload"],
        rows.into_iter()
            .map(|(id, p)| q_rec([("message_id", msg_id_val(id)), ("payload", p)])),
    )
}

fn delivered_result(delivered: Vec<DeliveredMessage>, with_attempts: bool) -> UnifiedResult {
    const COLS: &str = "message_id,delivery_id,payload,consumer,delivery_count,attempts";
    let cols: Vec<_> = COLS
        .split(',')
        .take(5 + usize::from(with_attempts))
        .collect();
    let rows = delivered.into_iter().map(|m| {
        let c = u64_val(m.delivery_count.into());
        let mut rec = q_rec([
            ("message_id", msg_id_val(m.message_id)),
            ("delivery_id", Value::text(m.delivery_id)),
            ("payload", m.payload),
            ("consumer", Value::text(m.consumer)),
            ("delivery_count", c.clone()),
        ]);
        if with_attempts {
            rec.set("attempts", c);
        }
        rec
    });
    q_rows(&cols, rows)
}

fn volatile_delivery_mode(did: &str) -> Option<QueueMode> {
    if QueueVolatileRegistry::parse_delivery_id(did).is_some() {
        Some(QueueMode::Work)
    } else if QueueVolatileRegistry::is_fanout_delivery_id(did) {
        Some(QueueMode::Fanout)
    } else {
        None
    }
}

fn ack_vol_batch(ps: &Pqs, m: QueueMode, q: &str, g: &str, ids: &[u64]) -> Result<(), Qse> {
    match m {
        QueueMode::Work => ps.ack_volatile_batch(q, g, ids),
        QueueMode::Fanout => ps.ack_volatile_fanout_batch(q, g, ids),
    }
}

fn row_is_kind(row: &RowData, kind: &str, queue: &str) -> bool {
    row_text(row, "kind").as_deref() == Some(kind)
        && row_text(row, "queue").as_deref() == Some(queue)
}

fn q_rec<const N: usize>(fields: [(&str, Value); N]) -> UnifiedRecord {
    let mut rec = UnifiedRecord::new();
    for (k, v) in fields {
        rec.set(k, v);
    }
    rec
}

fn q_rows(columns: &[&str], rows: impl IntoIterator<Item = UnifiedRecord>) -> UnifiedResult {
    let mut res = UnifiedResult::with_columns(columns.iter().map(|c| (*c).into()).collect());
    res.records.extend(rows);
    res
}

fn q_res(raw: &str, st: &'static str, r: UnifiedResult, aff: Option<(u64, &'static str)>) -> Rqr {
    let (rows, ty) = aff.unwrap_or((0, "select"));
    Rqr::new(raw.into(), QueryMode::Sql, st, "runtime-queue", r, rows, ty)
}

fn push_res(raw: &str, q: &str, side: QueueSide, ids: &[EId], stmt: &'static str) -> Rqr {
    let s = match side {
        QueueSide::Left => "left",
        QueueSide::Right => "right",
    };
    let rows = ids.iter().map(|&id| {
        q_rec([
            ("message_id", msg_id_val(id.raw())),
            ("side", Value::text(s)),
            ("queue", Value::text(q)),
        ])
    });
    let r = q_rows(&["message_id", "side", "queue"], rows);
    q_res(raw, stmt, r, Some((ids.len() as u64, "insert")))
}

fn opt_msg_meta(ttl: Option<u64>, avail: Option<u64>, key: Option<&str>) -> OptMd {
    (ttl.is_some() || avail.is_some() || key.is_some())
        .then(|| queue_message_metadata(ttl, avail, key))
}

fn build_msg(st: &Store, q: &str, payload: Value, s: MsgSpec) -> Res<Ue> {
    let (position, priority, enqueued_at_ns, max_attempts, xid) = s;
    let mut entity = Ue::new(
        EId::new(0),
        EntityKind::QueueMessage {
            queue: q.into(),
            position,
        },
        EntityData::QueueMessage(Box::new(QueueMessageData {
            payload,
            priority,
            enqueued_at_ns,
            attempts: 0,
            max_attempts,
            acked: false,
        })),
    );
    if let Some(xid) = xid {
        entity.set_xmin(xid);
    }
    vcs_queue::stamp_entity(st, q, &mut entity)?;
    Ok(entity)
}

fn insert_with_meta(st: &Store, q: &str, e: Ue, md: OptMd) -> Res<EId> {
    let id = st.insert_auto(q, e).map_err(int_err)?;
    if let Some(md) = md {
        st.set_metadata(q, id, md).map_err(int_err)?;
    }
    Ok(id)
}

fn resolve_pending_did(ps: &Pqs, q: &str, g: &str, msg: EId, d: Option<&str>) -> Res<String> {
    match d {
        Some(d) => Ok(d.into()),
        None => ps.find_pending_by_key(q, msg.raw(), g).ok_or_else(|| {
            crate::err!(
                NotFound,
                "no pending delivery for message '{}' on queue '{q}' (group '{g}')",
                msg.raw()
            )
        }),
    }
}

fn meta_fields<const N: usize>(pairs: [(&str, Value); N]) -> Fields {
    pairs.into_iter().map(|(k, v)| (k.to_string(), v)).collect()
}

fn ensure_queue_exists(st: &Store, q: &str) -> Res<This> {
    This::named(st, q).ok_or_else(|| queue_not_found(q))
}

fn queue_not_found(q: &str) -> RedDBError {
    crate::err!(NotFound, "queue '{q}' not found")
}

fn hold_queue<'a>(st: &'a Store, q: &str, this: &This) -> Res<PublicationFenceGuard<'a>> {
    #[cfg(test)]
    super::lock_order::before_storing();
    let pub_guard = st.vault_publication_lock.lock();
    this.is_still(st, q)
        .then_some(pub_guard)
        .ok_or_else(|| queue_not_found(q))
}

pub(super) fn load_queue_config(st: &UnifiedStore, q: &str) -> QueueRuntimeConfig {
    let d = Cfg::default();
    let Some(mgr) = st.get_collection(META) else {
        return d;
    };
    let rows = match qsi::subject_rows_store(st, "queue_config", q, None, None) {
        Ok(Some(rows)) => rows,
        Ok(None) | Err(_) => mgr
            .query_all(|e| {
                e.data
                    .as_row()
                    .is_some_and(|r| row_is_kind(r, "queue_config", q))
            })
            .into_iter()
            .filter_map(|e| match e.data {
                EntityData::Row(r) => Some((e.id, r)),
                _ => None,
            })
            .collect(),
    };
    rows.into_iter()
        .next()
        .map(|(_, r)| Cfg {
            mode: row_text(&r, "mode")
                .as_deref()
                .and_then(QueueMode::parse)
                .unwrap_or_default(),
            priority: row_bool(&r, "priority").unwrap_or(false),
            max_size: row_u64(&r, "max_size").map(|v| v as usize),
            ttl_ms: row_u64(&r, "ttl_ms"),
            dlq: row_text(&r, "dlq"),
            max_attempts: row_u64(&r, "max_attempts").map_or(d.max_attempts, |v| v as u32),
            lock_deadline_ms: row_u64(&r, "lock_deadline_ms").unwrap_or(d.lock_deadline_ms),
            in_flight_cap_per_group: row_u64(&r, "in_flight_cap_per_group")
                .map_or(d.in_flight_cap_per_group, |v| v as u32),
            retry_delay_ms: row_u64(&r, "retry_delay_ms").filter(|v| *v > 0),
            dedup_window_ms: row_u64(&r, "dedup_window_ms"),
            lease_durability: row_text(&r, "lease_durability")
                .as_deref()
                .and_then(QueueLeaseDurability::parse)
                .unwrap_or_default(),
        })
        .unwrap_or(d)
}

pub(super) fn queue_mode_str(store: &UnifiedStore, queue: &str) -> &'static str {
    load_queue_config(store, queue).mode.as_str()
}

fn queue_config_fields(q: &str, cfg: &Cfg) -> Fields {
    meta_fields([
        ("kind", Value::text("queue_config")),
        ("queue", Value::text(q)),
        ("mode", Value::text(cfg.mode.as_str())),
        ("priority", Value::Boolean(cfg.priority)),
        ("max_size", opt_u64(cfg.max_size.map(|v| v as u64))),
        ("ttl_ms", opt_u64(cfg.ttl_ms)),
        ("dlq", cfg.dlq.as_deref().map_or(Value::Null, Value::text)),
        ("max_attempts", u64_val(cfg.max_attempts.into())),
        ("lock_deadline_ms", u64_val(cfg.lock_deadline_ms)),
        (
            "in_flight_cap_per_group",
            u64_val(cfg.in_flight_cap_per_group.into()),
        ),
        ("retry_delay_ms", opt_u64(cfg.retry_delay_ms)),
        ("dedup_window_ms", opt_u64(cfg.dedup_window_ms)),
        (
            "lease_durability",
            Value::text(cfg.lease_durability.as_str()),
        ),
    ])
}

pub(super) fn remove_queue_metadata(store: &UnifiedStore, queue: &str) -> Vec<EntityId> {
    remove_meta_rows(store, |r| row_text(r, "queue").as_deref() == Some(queue))
}

fn queue_group_exists(st: &Store, q: &str, g: &str) -> Res<bool> {
    let Some(mgr) = st.get_collection(META) else {
        return Ok(false);
    };
    if let Some(rows) = qsi::subject_rows_store(st, "queue_group", q, None, None)? {
        return Ok(rows
            .iter()
            .any(|(_, r)| row_text(r, "group").as_deref() == Some(g)));
    }
    let _pub = mgr.has_backing().then(|| st.vault_publication_lock.lock());
    let mut found = false;
    super::function_budget::try_scan(
        |visit| mgr.try_for_each_entity(usize::MAX, visit),
        |e| {
            let hit = e.data.as_row().is_some_and(|r| {
                row_is_kind(r, "queue_group", q) && row_text(r, "group").as_deref() == Some(g)
            });
            found |= hit;
            !hit
        },
    )?;
    Ok(found)
}

pub(super) fn require_queue_group(st: &UnifiedStore, q: &str, g: &str) -> RedDBResult<()> {
    crate::bail_if!(
        !queue_group_exists(st, q, g)?,
        NotFound,
        "consumer group '{g}' not found on queue '{q}'"
    );
    Ok(())
}

fn subj_rows(st: &Store, k: &str, q: &str, g: Option<&str>, m: Option<EId>, fb: bool) -> Res<Rows> {
    if let Some(rows) = qsi::subject_rows_store(st, k, q, g, m.map(|id| id.raw()))? {
        return Ok(rows);
    }
    vcs_queue::metadata_rows(st, |r| {
        row_is_kind(r, k, q)
            && (!fb
                || (g.is_none_or(|g| row_text(r, "group").as_deref() == Some(g))
                    && m.is_none_or(|id| row_u64(r, "message_id") == Some(id.raw()))))
    })
}

pub(super) fn load_pending_entries(
    st: &UnifiedStore,
    q: &str,
    g: Option<&str>,
    msg_id: Option<EntityId>,
) -> RedDBResult<Vec<QueuePendingEntry>> {
    if st.get_collection(META).is_none() {
        return Ok(Vec::new());
    }
    let lock_ns = load_queue_config(st, q)
        .lock_deadline_ms
        .saturating_mul(1_000_000);
    let mut attempts = subj_rows(st, "queue_attempts_lc", q, g, msg_id, false)?;
    attempts.sort_unstable_by_key(|(id, _)| id.raw());
    let att_map: HashMap<_, _> = attempts
        .into_iter()
        .rev()
        .filter_map(|(_, r)| {
            let k = (
                row_text(&r, "queue")?,
                row_text(&r, "group")?,
                row_u64(&r, "message_id")?,
            );
            Some((k, row_u64(&r, "attempts").unwrap_or(1)))
        })
        .collect();
    let mut pending = Vec::new();
    for kind in ["queue_pending", "queue_pending_lc"] {
        pending.extend(subj_rows(st, kind, q, g, msg_id, true)?);
    }
    pending.sort_unstable_by_key(|(id, _)| id.raw());
    let snap = execution_context::capture_current_snapshot();
    if snap.as_ref().is_some_and(|s| s.branch.is_some()) {
        let mut vis = HashSet::new();
        for (id, row) in &pending {
            if let Some(msg) = row_u64(row, "message_id") {
                if st.try_get(q, EId::new(msg), usize::MAX)?.is_some_and(|e| {
                    execution_context::entity_visible_with_context(snap.as_ref(), &e)
                }) {
                    vis.insert(*id);
                }
            }
        }
        pending.retain(|(id, _)| vis.contains(id));
    }
    Ok(pending
        .into_iter()
        .filter_map(|(entity_id, r)| {
            let (grp, mid) = (row_text(&r, "group")?, row_u64(&r, "message_id")?);
            let (delivered_at_ns, delivery_count) = if row_text(&r, "kind")? == "queue_pending_lc" {
                (
                    row_u64(&r, "lock_deadline_ns")
                        .unwrap_or(0)
                        .saturating_sub(lock_ns),
                    att_map
                        .get(&(q.into(), grp.clone(), mid))
                        .copied()
                        .unwrap_or(1),
                )
            } else {
                (
                    row_u64(&r, "delivered_at_ns")?,
                    row_u64(&r, "delivery_count").unwrap_or(1),
                )
            };
            Some(QueuePendingEntry {
                entity_id,
                group: grp,
                message_id: EId::new(mid),
                consumer: row_text(&r, "consumer").unwrap_or_default(),
                delivered_at_ns,
                delivery_count: delivery_count as u32,
            })
        })
        .collect())
}

fn scan_visible(rt: Option<&Rt>, st: &Store, q: &str, mut f: impl FnMut(&Ue) -> bool) -> Res {
    let mgr = st.get_collection(q).ok_or_else(|| queue_not_found(q))?;
    let snap = impl_core::capture_current_snapshot();
    let policy = rt
        .map(|rt| {
            impl_core::rls_policy_filter_for_kind(
                rt,
                q,
                PolicyAction::Select,
                PolicyTargetKind::Messages,
            )
        })
        .transpose()?
        .flatten();
    if rt.is_some_and(|rt| rt.is_rls_enabled(q)) && policy.is_none() {
        return Ok(());
    }
    let lim = mgr.backing_read_bytes_max().unwrap_or(usize::MAX);
    mgr.try_scan_for_each(snap.as_ref(), lim, |e| {
        if !matches!(
            (&e.kind, &e.data),
            (EntityKind::QueueMessage { .. }, EntityData::QueueMessage(_))
        ) {
            return true;
        }
        if let (Some(pf), Some(rt)) = (policy.as_ref(), rt) {
            if !super::query_exec::evaluate_entity_filter_with_db(
                Some(&rt.inner.db.snapshot()),
                e,
                pf,
                q,
                q,
            ) {
                return true;
            }
        }
        f(e)
    })?;
    Ok(())
}

fn cap_by_scan(rt: &Rt, st: &Store, q: &str, lim: usize) -> Res<bool> {
    let mut n = 0usize;
    scan_visible(Some(rt), st, q, |_| {
        n += 1;
        n < lim
    })?;
    Ok(n >= lim)
}

pub(super) fn load_queue_message_views_with_runtime(
    rt: Option<&RedDBRuntime>,
    st: &UnifiedStore,
    q: &str,
) -> RedDBResult<Vec<QueueMessageView>> {
    let mut views = Vec::new();
    scan_visible(rt, st, q, |e| {
        views.extend(queue_message_view_from_entity(e.clone()));
        true
    })?;
    let attempts = rt
        .filter(|_| !views.is_empty())
        .map_or_else(HashMap::new, |rt| Pqs::new(rt.clone()).recorded_attempts(q));
    for v in &mut views {
        v.available_at_ns = read_message_available_at_ns(st, q, v.id);
        v.ordering_key = read_message_ordering_key(st, q, v.id);
        if let Some(&a) = attempts.get(&v.id.raw()) {
            v.attempts = v.attempts.max(a as u32);
        }
    }
    Ok(views)
}

fn queue_message_view_from_entity(entity: Ue) -> Option<Qmv> {
    let (EntityKind::QueueMessage { position, .. }, EntityData::QueueMessage(data)) =
        (entity.kind, entity.data)
    else {
        return None;
    };
    Some(Qmv {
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

pub(super) fn insert_moved_queue_message_payload(
    st: &UnifiedStore,
    q: &str,
    pos: u64,
    payload: &Value,
    xid: Option<u64>,
) -> RedDBResult<EntityId> {
    let cfg = load_queue_config(st, q);
    let e = build_msg(
        st,
        q,
        payload.clone(),
        (pos, None, now_ns(), cfg.max_attempts, xid),
    )?;
    insert_with_meta(st, q, e, cfg.ttl_ms.map(queue_message_ttl_metadata))
}

fn moved_msg(st: &Store, q: &str, c: &Cfg, m: &Qmv, pos: u64, x: Option<u64>) -> Res<(Ue, OptMd)> {
    let prio = c.priority.then_some(m.priority);
    let e = build_msg(
        st,
        q,
        m.payload.clone(),
        (pos, prio, m.enqueued_at_ns, c.max_attempts, x),
    )?;
    Ok((e, opt_msg_meta(c.ttl_ms, None, m.ordering_key.as_deref())))
}

fn proj_rec(cols: &[String], m: &Qmv, dlq: bool) -> Res<UnifiedRecord> {
    let mut rec = UnifiedRecord::new();
    for col in cols {
        let v = queue_projection_value(m, dlq, col)
            .ok_or_else(|| crate::err!(Query, "unknown queue projection column '{col}'"))?;
        rec.set(col, v);
    }
    Ok(rec)
}

fn queue_projection_value(m: &QueueMessageView, dlq: bool, col: &str) -> Option<Value> {
    Some(match col {
        "id" => msg_id_val(m.id.raw()),
        "payload" => m.payload.clone(),
        "priority" => Value::Integer(i64::from(m.priority)),
        "attempts" => u64_val(u64::from(m.attempts)),
        "last_error" => Value::Null,
        "enqueued_at" => u64_val(m.enqueued_at_ns),
        "available_at" => u64_val(m.available_at_ns.unwrap_or(m.enqueued_at_ns)),
        "key" => m.ordering_key.as_deref().map_or(Value::Null, Value::text),
        "dlq" => Value::Boolean(dlq),
        "tenant" => match queue_payload_field_value(&m.payload, "tenant") {
            Some(v @ Value::Text(_)) => v,
            _ => Value::Null,
        },
        _ => return None,
    })
}

fn queue_is_dead_letter_target(store: &UnifiedStore, queue: &str) -> bool {
    store
        .get_collection(QUEUE_META_COLLECTION)
        .is_some_and(|mgr| {
            !mgr.query_all(|e| {
                e.data.as_row().is_some_and(|r| {
                    row_text(r, "kind").as_deref() == Some("queue_config")
                        && row_text(r, "dlq").as_deref() == Some(queue)
                })
            })
            .is_empty()
        })
}

fn queue_message_matches_filter(m: &QueueMessageView, dlq: bool, filter: &Filter) -> bool {
    let fval = |f| queue_filter_field_value(m, dlq, f);
    let ftxt = |f| queue_filter_text(m, dlq, f);
    match filter {
        Filter::Compare { field, op, value } => {
            fval(field).is_some_and(|c| queue_compare_values(&c, value, *op))
        }
        Filter::CompareFields { left, op, right } => fval(left)
            .zip(fval(right))
            .is_some_and(|(l, r)| queue_compare_values(&l, &r, *op)),
        Filter::And(l, r) => {
            queue_message_matches_filter(m, dlq, l) && queue_message_matches_filter(m, dlq, r)
        }
        Filter::Or(l, r) => {
            queue_message_matches_filter(m, dlq, l) || queue_message_matches_filter(m, dlq, r)
        }
        Filter::Not(i) => !queue_message_matches_filter(m, dlq, i),
        Filter::IsNull(f) => fval(f).is_none_or(|v| matches!(v, Value::Null)),
        Filter::IsNotNull(f) => fval(f).is_some_and(|v| !matches!(v, Value::Null)),
        Filter::In { field, values } => {
            fval(field).is_some_and(|c| values.iter().any(|v| queue_values_equal(&c, v)))
        }
        Filter::Between { field, low, high } => fval(field).is_some_and(|c| {
            queue_compare_values(&c, low, CompareOp::Ge)
                && queue_compare_values(&c, high, CompareOp::Le)
        }),
        Filter::Like { field, pattern } => ftxt(field).is_some_and(|v| like_matches(&v, pattern)),
        Filter::StartsWith { field, prefix } => ftxt(field).is_some_and(|v| v.starts_with(prefix)),
        Filter::EndsWith { field, suffix } => ftxt(field).is_some_and(|v| v.ends_with(suffix)),
        Filter::Contains { field, substring } => ftxt(field).is_some_and(|v| v.contains(substring)),
        Filter::CompareExpr { .. } => false,
    }
}

fn queue_filter_field_value(m: &QueueMessageView, dlq: bool, field: &FieldRef) -> Option<Value> {
    let FieldRef::TableColumn { column, .. } = field else {
        return None;
    };
    queue_projection_value(m, dlq, column).or_else(|| queue_payload_field_value(&m.payload, column))
}

fn queue_payload_field_value(payload: &Value, field: &str) -> Option<Value> {
    let Value::Json(bytes) = payload else {
        return None;
    };
    let json: crate::json::Value = crate::json::from_slice(bytes).ok()?;
    let v = json.get(field)?;
    Some(match v {
        crate::json::Value::Null => Value::Null,
        _ if v.as_bool().is_some() => Value::Boolean(v.as_bool().unwrap()),
        _ if v.as_i64().is_some() => Value::Integer(v.as_i64().unwrap()),
        _ if v.as_u64().is_some() => u64_val(v.as_u64().unwrap()),
        _ if v.as_f64().is_some() => Value::Float(v.as_f64().unwrap()),
        _ if v.as_str().is_some() => Value::text(v.as_str().unwrap()),
        _ => Value::Json(v.to_string_compact().into_bytes()),
    })
}

fn queue_filter_text(m: &QueueMessageView, dlq: bool, field: &FieldRef) -> Option<String> {
    queue_filter_field_value(m, dlq, field).and_then(|v| match v {
        Value::Text(s) => Some(s.to_string()),
        Value::NodeRef(s) | Value::EdgeRef(s) | Value::TableRef(s) => Some(s),
        Value::Integer(n) => Some(n.to_string()),
        Value::UnsignedInteger(n) => Some(n.to_string()),
        Value::Float(n) => Some(n.to_string()),
        Value::Boolean(b) => Some(b.to_string()),
        _ => None,
    })
}

fn queue_compare_values(l: &Value, r: &Value, op: CompareOp) -> bool {
    match op {
        CompareOp::Eq => queue_values_equal(l, r),
        CompareOp::Ne => !queue_values_equal(l, r),
        CompareOp::Lt => queue_partial_cmp(l, r).is_some_and(|o| o.is_lt()),
        CompareOp::Le => queue_partial_cmp(l, r).is_some_and(|o| !o.is_gt()),
        CompareOp::Gt => queue_partial_cmp(l, r).is_some_and(|o| o.is_gt()),
        CompareOp::Ge => queue_partial_cmp(l, r).is_some_and(|o| !o.is_lt()),
    }
}

fn queue_values_equal(l: &Value, r: &Value) -> bool {
    if let (Some(a), Some(b)) = (queue_value_number(l), queue_value_number(r)) {
        return (a - b).abs() < f64::EPSILON;
    }
    l == r
}

fn queue_partial_cmp(l: &Value, r: &Value) -> Option<std::cmp::Ordering> {
    if let (Some(a), Some(b)) = (queue_value_number(l), queue_value_number(r)) {
        return a.partial_cmp(&b);
    }
    match (l, r) {
        (Value::Text(a), Value::Text(b)) => Some(a.cmp(b)),
        _ => None,
    }
}

fn queue_value_number(value: &Value) -> Option<f64> {
    match value {
        Value::Integer(v) => Some(*v as f64),
        Value::UnsignedInteger(v) => Some(*v as f64),
        Value::Float(v) => Some(*v),
        Value::Text(v) => v.parse().ok(),
        _ => None,
    }
}

pub(super) fn queue_message_is_free(
    rt: &RedDBRuntime,
    store: &UnifiedStore,
    queue: &str,
    message_id: EntityId,
) -> RedDBResult<bool> {
    let msg = store.try_get(queue, message_id, usize::MAX)?;
    let ver = vcs_queue::runtime(store).is_some();
    Ok(msg.is_some_and(|m| ver || !rt.queue_message_is_leaving(m.xmax)))
}

pub(super) fn sort_queue_messages(
    msgs: &mut [QueueMessageView],
    cfg: &QueueRuntimeConfig,
    side: QueueSide,
) {
    let by_side = |l: &QueueMessageView, r: &QueueMessageView| match side {
        QueueSide::Left => l.position.cmp(&r.position),
        QueueSide::Right => r.position.cmp(&l.position),
    };
    msgs.sort_unstable_by(|l, r| {
        let ord = if cfg.priority {
            r.priority.cmp(&l.priority).then_with(|| by_side(l, r))
        } else {
            by_side(l, r)
        };
        ord.then_with(|| l.id.raw().cmp(&r.id.raw()))
    });
}

fn seed_queue_position_bounds(st: &UnifiedStore, q: &str) -> RedDBResult<Option<(u64, u64)>> {
    if let (Some(lo), Some(hi)) = (
        qsi::position_boundary(st, q, false)?,
        qsi::position_boundary(st, q, true)?,
    ) {
        return Ok(lo.zip(hi));
    }
    let mgr = st.get_collection(q).ok_or_else(|| queue_not_found(q))?;
    let snap = impl_core::capture_current_snapshot();
    let mut bounds: Option<(u64, u64)> = None;
    mgr.try_scan_for_each(snap.as_ref(), usize::MAX, |e| {
        if let (EntityKind::QueueMessage { position: p, .. }, EntityData::QueueMessage(_)) =
            (&e.kind, &e.data)
        {
            bounds = Some(bounds.map_or((*p, *p), |(lo, hi)| (lo.min(*p), hi.max(*p))));
        }
        true
    })?;
    Ok(bounds)
}

fn next_queue_position(st: &UnifiedStore, q: &str, side: QueueSide) -> RedDBResult<u64> {
    let finished = primary_queue_store::finished_position(st, q)?;
    let Some((first, last)) = seed_queue_position_bounds(st, q)? else {
        return Ok(finished.map_or(QUEUE_POSITION_CENTER, |f| {
            QUEUE_POSITION_CENTER.max(f.saturating_add(1))
        }));
    };
    Ok(match side {
        QueueSide::Left => first.saturating_sub(1),
        QueueSide::Right => last.max(finished.unwrap_or(0)).saturating_add(1),
    })
}

pub(super) fn insert_meta_row(
    st: &UnifiedStore,
    fields: HashMap<String, Value>,
) -> RedDBResult<EntityId> {
    let mut e = new_meta_row(st, fields)?;
    super::queue_transactions::stamp(st, &mut e);
    vcs_queue::stamp_entity(st, QUEUE_META_COLLECTION, &mut e)?;
    let op = e.data.as_row().is_some_and(vcs_queue::operational);
    let id = st.insert_auto(QUEUE_META_COLLECTION, e)?;
    super::queue_transactions::added(st, id);
    if op {
        vcs_queue::record_change(st, ChangeOperation::Insert, QUEUE_META_COLLECTION, id);
    }
    Ok(id)
}

pub(super) fn new_meta_row(
    st: &UnifiedStore,
    fields: HashMap<String, Value>,
) -> RedDBResult<UnifiedEntity> {
    let created = st.get_collection(QUEUE_META_COLLECTION).is_none();
    let _ = st.get_or_create_collection(QUEUE_META_COLLECTION);
    if created {
        qsi::prepare_meta_store(st)?;
    }
    Ok(UnifiedEntity::new(
        st.next_entity_id(),
        EntityKind::TableRow {
            table: Arc::from(QUEUE_META_COLLECTION),
            row_id: 0,
        },
        EntityData::Row(RowData {
            named: Some(Box::new(fields)),
            ..Default::default()
        }),
    ))
}

pub(super) fn remove_meta_rows(
    st: &UnifiedStore,
    pred: impl Fn(&RowData) -> bool + Sync,
) -> Vec<EntityId> {
    let mut rows = meta_row_ids(st, pred);
    rows.retain(|&id| vcs_queue::delete_metadata(st, id).is_ok());
    rows
}

pub(super) fn meta_row_ids(
    st: &UnifiedStore,
    pred: impl Fn(&RowData) -> bool + Sync,
) -> Vec<EntityId> {
    match vcs_queue::metadata_rows(st, pred) {
        Ok(rows) => rows.into_iter().map(|(id, _)| id).collect(),
        Err(err) => {
            vcs_queue::record_error(err);
            Vec::new()
        }
    }
}

pub(super) fn reclaim_expired_queue_dedup(
    st: &UnifiedStore,
    q: &str,
    now: u64,
) -> RedDBResult<Vec<EntityId>> {
    let rows = qsi::dedup_rows(st, q, None, now, 64)?;
    let mut removed = Vec::with_capacity(rows.len());
    for (id, _) in rows {
        vcs_queue::delete_metadata(st, id)?;
        removed.push(id);
    }
    Ok(removed)
}

pub(super) fn find_queue_dedup(
    st: &UnifiedStore,
    q: &str,
    key: &str,
    now: u64,
) -> RedDBResult<Option<EntityId>> {
    let rows = qsi::dedup_rows(st, q, Some(key), now, 1)?;
    Ok(rows
        .into_iter()
        .next()
        .and_then(|(_, msg)| msg)
        .map(EntityId::new))
}

pub(super) fn record_queue_dedup(
    st: &UnifiedStore,
    q: &str,
    dk: &str,
    mid: EntityId,
    exp: u64,
    tenant: Option<&str>,
) -> RedDBResult<EntityId> {
    insert_meta_row(st, dedup_fields(q, dk, mid, exp, tenant))
}

fn dedup_fields(q: &str, dk: &str, mid: EId, exp: u64, t: Option<&str>) -> Fields {
    let mut f = meta_fields([
        ("kind", Value::text(KIND_QUEUE_PUSH_DEDUP)),
        ("queue", Value::text(q)),
        ("dedup_key", Value::text(dk)),
        ("message_id", u64_val(mid.raw())),
        ("expires_at_ns", u64_val(exp)),
    ]);
    if let Some(t) = t {
        f.insert("tenant".into(), Value::text(t));
    }
    f
}

pub(super) fn queue_message_lock_handle(
    rt: &RedDBRuntime,
    q: &str,
    id: EntityId,
) -> Arc<parking_lot::Mutex<()>> {
    let key = format!("{q}:{}", id.raw());
    if let Some(lock) = rt.inner.queue_message_locks.read().get(&key).cloned() {
        return lock;
    }
    rt.inner
        .queue_message_locks
        .write()
        .entry(key)
        .or_insert_with(|| Arc::new(parking_lot::Mutex::new(())))
        .clone()
}

pub(super) fn forget_queue_message_lock(rt: &RedDBRuntime, q: &str, id: EntityId) {
    rt.inner
        .queue_message_locks
        .write()
        .remove(&format!("{q}:{}", id.raw()));
}

fn parse_message_id(v: &str) -> RedDBResult<EntityId> {
    v.strip_prefix('e')
        .unwrap_or(v)
        .parse::<u64>()
        .map(EntityId::new)
        .map_err(|_| crate::err!(Query, "invalid message id '{v}'"))
}

pub(super) fn resolve_ack_nack_handle(
    st: &UnifiedStore,
    q: &str,
    g_hint: &str,
    m_hint: &str,
    did: Option<&str>,
) -> RedDBResult<(String, EntityId)> {
    if let Some(did) = did {
        return resolve_delivery_id(st, q, did);
    }
    crate::bail_if!(
        g_hint.is_empty() || m_hint.is_empty(),
        RedDBError::query(
            "ACK/NACK requires either GROUP <group> '<message_id>' or WITH delivery_id = '<id>'"
        )
    );
    log_tuple_deprecation(q);
    Ok((g_hint.into(), parse_message_id(m_hint)?))
}

fn resolve_delivery_id(st: &UnifiedStore, q: &str, did: &str) -> RedDBResult<(String, EntityId)> {
    let missing = || {
        crate::err!(
            Query,
            "delivery_id '{did}' does not resolve to a live pending delivery"
        )
    };
    crate::bail_if!(
        st.get_collection(QUEUE_META_COLLECTION).is_none(),
        missing()
    );
    let rows = match qsi::delivery_rows_store(st, did)? {
        Some(rows) => rows,
        None => vcs_queue::metadata_rows(st, |r| {
            row_text(r, "kind").as_deref() == Some("queue_pending_lc")
                && row_text(r, "delivery_id").as_deref() == Some(did)
        })?,
    };
    for (_, r) in rows {
        if row_text(&r, "kind").as_deref() == Some("queue_pending_lc") {
            let rq = row_text(&r, "queue").unwrap_or_default();
            crate::bail_if!(
                rq != q,
                Query,
                "delivery_id '{did}' belongs to queue '{rq}', not '{q}'"
            );
            return Ok((
                row_text(&r, "group").unwrap_or_default(),
                EntityId::new(row_u64(&r, "message_id").unwrap_or(0)),
            ));
        }
    }
    Err(missing())
}

fn log_tuple_deprecation(queue: &str) {
    use std::sync::{Mutex, OnceLock};
    static LAST_EMIT: OnceLock<Mutex<HashMap<(u64, String), Instant>>> = OnceLock::new();
    let map = LAST_EMIT.get_or_init(|| Mutex::new(HashMap::new()));
    let key = (
        super::request_connection::lasting_connection_id(),
        queue.to_string(),
    );
    let now = Instant::now();
    let Ok(mut g) = map.lock() else { return };
    if g.get(&key)
        .is_some_and(|p| now.duration_since(*p) < Duration::from_secs(60))
    {
        return;
    }
    g.insert(key.clone(), now);
    drop(g);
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

pub static TUPLE_DEPRECATION_EMITS: AtomicU64 = AtomicU64::new(0);

fn delivered_message_json(m: DeliveredMessage) -> crate::serde_json::Value {
    use crate::serde_json::Value as Jv;
    Jv::Object(
        [
            ("message_id", Jv::String(m.message_id.to_string())),
            ("delivery_id", Jv::String(m.delivery_id)),
            ("payload", m.payload.to_json()),
            ("consumer", Jv::String(m.consumer)),
            ("delivery_count", Jv::Number(m.delivery_count as f64)),
        ]
        .into_iter()
        .map(|(k, v)| (k.into(), v))
        .collect(),
    )
}

pub(crate) fn pending_counts_by_group(store: &UnifiedStore) -> BTreeMap<(String, String), u64> {
    let Some(mgr) = store.get_collection(QUEUE_META_COLLECTION) else {
        return BTreeMap::new();
    };
    let run = |paged: bool| {
        let (mut counts, mut seen) = (BTreeMap::new(), HashSet::new());
        let mut rec = |e: &UnifiedEntity| {
            if let Some(r) = SegmentManager::scan_entity_visible(None, e)
                .then(|| e.data.as_row())
                .flatten()
            {
                if matches!(
                    row_text(r, "kind").as_deref(),
                    Some("queue_pending" | "queue_pending_lc")
                ) {
                    if let (Some(q), Some(g)) = (row_text(r, "queue"), row_text(r, "group")) {
                        if row_u64(r, "message_id")
                            .is_none_or(|m| seen.insert((q.clone(), g.clone(), m)))
                        {
                            *counts.entry((q, g)).or_insert(0) += 1;
                        }
                    }
                }
            }
            true
        };
        if paged {
            mgr.try_for_each_entity(usize::MAX, &mut rec).ok()?;
        } else {
            mgr.for_each_entity(&mut rec);
        }
        Some(counts)
    };
    run(true).unwrap_or_else(|| run(false).unwrap())
}

pub(super) fn row_text(row: &RowData, field: &str) -> Option<String> {
    match row.get_field(field)? {
        Value::Text(v) => Some(v.to_string()),
        Value::NodeRef(v) | Value::EdgeRef(v) | Value::TableRef(v) => Some(v.clone()),
        _ => None,
    }
}

pub(super) fn row_u64(row: &RowData, field: &str) -> Option<u64> {
    match row.get_field(field)? {
        Value::UnsignedInteger(v) => Some(*v),
        Value::Integer(v) if *v >= 0 => Some(*v as u64),
        Value::Float(v) if *v >= 0.0 => Some(*v as u64),
        Value::Text(v) => v.parse().ok(),
        _ => None,
    }
}

fn row_bool(row: &RowData, field: &str) -> Option<bool> {
    match row.get_field(field)? {
        Value::Boolean(v) => Some(*v),
        Value::Text(v) => match v.to_ascii_lowercase().as_str() {
            "true" => Some(true),
            "false" => Some(false),
            _ => None,
        },
        _ => None,
    }
}

fn queue_contract(name: &str, prio: bool, ttl: Option<u64>) -> CollectionContract {
    let now = current_unix_ms();
    CollectionContract {
        name: name.into(),
        declared_model: CollectionModel::Queue,
        schema_mode: crate::catalog::SchemaMode::Dynamic,
        origin: crate::physical::ContractOrigin::Explicit,
        version: 1,
        created_at_unix_ms: now,
        updated_at_unix_ms: now,
        default_ttl_ms: ttl,
        vector_index_strategy: crate::catalog::VectorIndexStrategy::Standard,
        context_index_fields: prio.then(|| "priority".into()).into_iter().collect(),
        append_only: true,
        ..Default::default()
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

pub(super) fn queue_message_metadata(
    ttl_ms: Option<u64>,
    available_at_ns: Option<u64>,
    ordering_key: Option<&str>,
) -> Metadata {
    let mut fields = HashMap::new();
    if let Some(ttl) = ttl_ms {
        let v = if ttl <= i64::MAX as u64 {
            MetadataValue::Int(ttl as i64)
        } else {
            MetadataValue::Timestamp(ttl)
        };
        fields.insert("_ttl_ms".into(), v);
    }
    if let Some(at) = available_at_ns {
        fields.insert("_available_at_ns".into(), MetadataValue::Timestamp(at));
    }
    if let Some(k) = ordering_key {
        fields.insert("_ordering_key".into(), MetadataValue::String(k.into()));
    }
    Metadata::with_fields(fields)
}

pub(super) fn earliest_future_available_at(store: &UnifiedStore, queue: &str) -> Option<u64> {
    let now = now_ns();
    load_queue_message_views_with_runtime(None, store, queue)
        .ok()?
        .iter()
        .filter_map(|v| v.available_at_ns)
        .filter(|&at| at > now)
        .min()
}

fn meta_u64(md: &Metadata, key: &str) -> Option<u64> {
    match md.get(key)? {
        MetadataValue::Timestamp(t) => Some(*t),
        MetadataValue::Int(i) if *i >= 0 => Some(*i as u64),
        _ => None,
    }
}

fn retry_rows(st: &Store, q: &str, id: EId) -> Res<Rows> {
    vcs_queue::metadata_rows(st, |r| {
        row_is_kind(r, "queue_retry", q) && row_u64(r, "message_id") == Some(id.raw())
    })
}

pub(super) fn set_message_available_at_ns(
    store: &UnifiedStore,
    queue: &str,
    message_id: EntityId,
    available_at_ns: Option<u64>,
    fallback_ttl_ms: Option<u64>,
) -> RedDBResult<()> {
    if vcs_queue::runtime(store)
        .map(|rt| rt.vcs_is_versioned(queue))
        .transpose()?
        .unwrap_or(false)
    {
        for (id, _) in retry_rows(store, queue, message_id)? {
            vcs_queue::delete_metadata(store, id)?;
        }
        insert_meta_row(
            store,
            meta_fields([
                ("kind", Value::text("queue_retry")),
                ("queue", Value::text(queue)),
                ("message_id", u64_val(message_id.raw())),
                ("available_at_ns", u64_val(available_at_ns.unwrap_or(0))),
            ]),
        )?;
        return Ok(());
    }
    super::queue_transactions::before_delay(store, queue, message_id);
    let existing_ttl = store
        .get_metadata(queue, message_id)
        .and_then(|md| meta_u64(&md, "_ttl_ms"))
        .or(fallback_ttl_ms);
    let existing_key = read_message_ordering_key(store, queue, message_id);
    let md = queue_message_metadata(existing_ttl, available_at_ns, existing_key.as_deref());
    match store.set_metadata(queue, message_id, md) {
        Ok(()) | Err(crate::storage::StoreError::CollectionNotFound(_)) => Ok(()),
        Err(err) => Err(int_err(err)),
    }
}

pub(super) fn read_message_ordering_key(s: &UnifiedStore, q: &str, id: EntityId) -> Option<String> {
    match s.get_metadata(q, id)?.get("_ordering_key")? {
        MetadataValue::String(v) => Some(v.clone()),
        _ => None,
    }
}

pub(super) fn read_message_available_at_ns(s: &UnifiedStore, q: &str, id: EntityId) -> Option<u64> {
    if execution_context::capture_current_snapshot().is_some_and(|s| s.branch.is_some()) {
        match retry_rows(s, q, id) {
            Ok(rows) => {
                if let Some((_, row)) = rows.last() {
                    return row_u64(row, "available_at_ns");
                }
            }
            Err(err) => {
                vcs_queue::record_error(err);
                return None;
            }
        }
    }
    meta_u64(&s.get_metadata(q, id)?, "_available_at_ns")
}

#[cfg(test)]
macro_rules! qsql {
    ($rt:expr, $($a:tt)*) => {
        $rt.exec(&format!($($a)*))
    };
}

#[cfg(test)]
mod presence_integration_tests {
    use super::*;
    use crate::storage::queue::presence::{PresenceState, DEFAULT_PRESENCE_TTL_MS};
    use crate::{RedDBOptions, RedDBRuntime};
    fn queue_len(rt: &RedDBRuntime, q: &str) -> u64 {
        match rt.rows(&format!("QUEUE LEN {q}"))[0].get("len") {
            Some(Value::UnsignedInteger(len)) => *len,
            other => panic!("{q} {other:?}"),
        }
    }
    fn event_table_rt(max_size: Option<usize>) -> RedDBRuntime {
        let rt = RedDBRuntime::mem();
        let create = max_size.map_or_else(
            || "CREATE QUEUE t_events".into(),
            |n| format!("CREATE QUEUE t_events MAX_SIZE {n}"),
        );
        rt.exec(&create);
        rt.exec("CREATE TABLE t (id INT, v TEXT) WITH EVENTS TO t_events");
        rt
    }
    fn server_modes(dir: &tempfile::TempDir) -> [(&'static str, RedDBOptions); 3] {
        let p = |f: &str| RedDBOptions::persistent(dir.path().join(f));
        let prim =
            p("primary.rdb").with_replication(crate::replication::ReplicationConfig::primary());
        [
            ("in memory", RedDBOptions::in_memory()),
            ("on disk", p("single.rdb")),
            ("primary", prim),
        ]
    }
    #[test]
    fn consumed_events_do_not_count_against_later_ones() {
        let rt = event_table_rt(None);
        let v = "x".repeat(1024);
        for id in 0..8 {
            qsql!(rt, "INSERT INTO t (id, v) VALUES ({id}, '{v}')");
            assert_eq!(rt.rows("QUEUE POP t_events").len(), 1);
        }
        assert!(rt
            .db()
            .store()
            .get_collection("t_events_outbox_dlq")
            .is_none());
    }
    #[test]
    fn reading_a_queue_does_not_block_writers_forever() {
        let dir = tempfile::tempdir().unwrap();
        let qs = [
            "SELECT id, attempts FROM QUEUE jobs",
            "QUEUE LEN jobs",
            "QUEUE PUSH jobs 'more'",
            "QUEUE PUSH jobs 'even more'",
        ];
        for (_, options) in server_modes(&dir) {
            let rt = RedDBRuntime::with_options(options).unwrap();
            rt.exec("CREATE QUEUE jobs");
            (0..200).for_each(|m| {
                qsql!(rt, "QUEUE PUSH jobs 'm{m}'");
            });
            let (tx, rx) = std::sync::mpsc::channel();
            for q in qs {
                let (rt, tx) = (rt.clone(), tx.clone());
                std::thread::spawn(move || {
                    (0..150).for_each(|_| {
                        rt.exec(q);
                    });
                    tx.send(q).unwrap();
                });
            }
            (0..4).for_each(|_| {
                rx.recv_timeout(Duration::from_secs(60)).unwrap();
            });
            assert_eq!(queue_len(&rt, "jobs"), 500);
        }
    }
    #[test]
    fn a_queue_reader_lets_a_write_in_progress_finish() {
        let dir = tempfile::tempdir().unwrap();
        let mut wrong = Vec::new();
        let tpls = [
            "SELECT id, attempts FROM QUEUE jobs",
            "QUEUE LEN jobs",
            "QUEUE MOVE FROM jobs TO others LIMIT 1",
        ];
        for (server, options) in server_modes(&dir) {
            let rt = RedDBRuntime::with_options(options).unwrap();
            for (at, tpl) in tpls.into_iter().enumerate() {
                let read = tpl
                    .replace("jobs", &format!("jobs{at}"))
                    .replace("others", &format!("others{at}"));
                qsql!(rt, "CREATE QUEUE jobs{at}");
                qsql!(rt, "CREATE QUEUE others{at}");
                qsql!(rt, "QUEUE PUSH jobs{at} 'first'");
                let ((tx, rx), (begun, wait_begin)) =
                    (std::sync::mpsc::channel(), std::sync::mpsc::channel());
                let (writer, wtx) = (rt.clone(), tx.clone());
                std::thread::spawn(move || {
                    let store = writer.db().store();
                    let _write = store.vault_publication_lock.lock();
                    begun.send(()).unwrap();
                    std::thread::sleep(Duration::from_millis(500));
                    qsql!(writer, "QUEUE PUSH jobs{at} 'second'");
                    wtx.send(()).unwrap();
                });
                wait_begin.recv().unwrap();
                let (reader, cmd) = (rt.clone(), read.clone());
                std::thread::spawn(move || {
                    reader.exec(&cmd);
                    tx.send(()).unwrap();
                });
                if (0..2).any(|_| rx.recv_timeout(Duration::from_secs(10)).is_err()) {
                    wrong.push(format!("{server}: {read}"));
                    break;
                }
            }
        }
        assert!(wrong.is_empty());
    }
    #[test]
    fn a_reader_sees_the_attempts_of_every_message() {
        let rt = RedDBRuntime::mem();
        for sql in [
            "CREATE QUEUE jobs MAX_ATTEMPTS 5",
            "QUEUE GROUP CREATE jobs workers",
            "QUEUE PUSH jobs 'one'",
            "QUEUE PUSH jobs 'two'",
            "QUEUE READ jobs GROUP workers CONSUMER w COUNT 1",
        ] {
            rt.exec(sql);
        }
        let rows = rt.rows("SELECT attempts FROM QUEUE jobs");
        let attempts: Vec<_> = rows
            .iter()
            .map(|r| r.get("attempts").unwrap().display_string())
            .collect();
        assert_eq!(attempts, ["1", "0"]);
    }
    #[test]
    fn events_stop_exactly_at_max_size_with_one_writer() {
        for hidden in [false, true] {
            let rt = event_table_rt(Some(5));
            if hidden {
                rt.exec("ALTER TABLE t_events ENABLE ROW LEVEL SECURITY");
            }
            (0..8).for_each(|id| {
                qsql!(rt, "INSERT INTO t (id) VALUES ({id})");
            });
            if hidden {
                rt.exec("ALTER TABLE t_events DISABLE ROW LEVEL SECURITY");
            }
            assert_eq!(queue_len(&rt, "t_events"), 5);
            assert_eq!(queue_len(&rt, "t_events_outbox_dlq"), 3);
        }
    }
    #[test]
    fn events_of_several_writers_stay_near_max_size() {
        const WRITERS: u64 = 4;
        const EACH: u64 = 10;
        let rt = event_table_rt(Some(5));
        std::thread::scope(|s| {
            for w in 0..WRITERS {
                let rt = &rt;
                s.spawn(move || {
                    for n in 0..EACH {
                        let id = w * EACH + n;
                        qsql!(rt, "INSERT INTO t (id) VALUES ({id})");
                    }
                });
            }
        });
        let kept = queue_len(&rt, "t_events");
        assert!((5..5 + WRITERS).contains(&kept));
        assert_eq!(kept + queue_len(&rt, "t_events_outbox_dlq"), WRITERS * EACH);
    }
    #[test]
    fn an_event_queue_created_by_another_writer_is_used() {
        let rt = RedDBRuntime::mem();
        let store = rt.db().store();
        std::thread::scope(|s| {
            let guard = store.vault_publication_lock.lock();
            let ws: Vec<_> = (0..4)
                .map(|_| {
                    s.spawn(|| {
                        super::super::impl_ddl::ensure_event_target_queue_pub(&rt, "events")
                            .map_err(|e| e.to_string())
                    })
                })
                .collect();
            std::thread::sleep(Duration::from_millis(300));
            drop(guard);
            ws.into_iter()
                .for_each(|w| assert_eq!(w.join().unwrap(), Ok(())));
        });
    }
    #[test]
    fn a_collection_of_another_kind_is_not_used_instead() {
        use crate::runtime::ddl::polymorphic_resolver::create_if_missing;
        let rt = RedDBRuntime::mem();
        rt.exec("CREATE TABLE plain (id INT)");
        let create = |n: &str, m| create_if_missing(&rt.db(), n, m).map_err(|e| e.to_string());
        for m in [
            CollectionModel::Queue,
            CollectionModel::KV,
            CollectionModel::CONFIG,
        ] {
            assert!(create("plain", m).unwrap_err().contains("model mismatch"));
        }
        assert!(rt.execute_query("KV PUT plain.a = 1").is_err());
        assert!(rt.rows("SELECT * FROM plain").is_empty());
        assert_eq!(create("plain", CollectionModel::TABLE), Ok(false));
        assert_eq!(create("fresh", CollectionModel::KV), Ok(true));
        assert_eq!(create("fresh", CollectionModel::KV), Ok(false));
    }
    #[test]
    fn first_writes_of_several_clients_all_succeed() {
        const WRITERS: usize = 8;
        let rt = RedDBRuntime::mem();
        let mut errors = Vec::new();
        for n in 0..40 {
            let start = std::sync::Barrier::new(WRITERS);
            std::thread::scope(|s| {
                let ws: Vec<_> = (0..WRITERS)
                    .map(|id| {
                        let (rt, start) = (&rt, &start);
                        s.spawn(move || {
                            start.wait();
                            rt.execute_query(&format!("KV PUT first{n}.k{id} = {id}"))
                                .map(|_| ())
                        })
                    })
                    .collect();
                for w in ws {
                    errors.extend(w.join().unwrap().err().map(|e| e.to_string()));
                }
            });
        }
        assert!(errors.is_empty());
    }
    #[test]
    fn writers_that_fill_an_event_queue_together_all_succeed() {
        const WRITERS: u64 = 8;
        let rt = RedDBRuntime::mem();
        for n in 0..40usize {
            qsql!(rt, "CREATE QUEUE q{n} MAX_SIZE 1");
            qsql!(rt, "CREATE TABLE t{n} (id INT) WITH EVENTS TO q{n}");
            qsql!(rt, "INSERT INTO t{n} (id) VALUES (0)");
            let start = std::sync::Barrier::new(WRITERS as usize);
            std::thread::scope(|s| {
                for id in 1..=WRITERS {
                    let (rt, start) = (&rt, &start);
                    s.spawn(move || {
                        start.wait();
                        qsql!(rt, "INSERT INTO t{n} (id) VALUES ({id})");
                    });
                }
            });
            assert_eq!(queue_len(&rt, &format!("q{n}")), 1);
            assert_eq!(queue_len(&rt, &format!("q{n}_outbox_dlq")), WRITERS);
        }
    }
    #[test]
    fn queue_read_emits_consumer_presence_heartbeat() {
        let rt = RedDBRuntime::mem();
        for sql in [
            "CREATE QUEUE tasks",
            "QUEUE GROUP CREATE tasks workers",
            "QUEUE PUSH tasks {'job':'a'}",
            "QUEUE READ tasks GROUP workers CONSUMER w1",
        ] {
            rt.exec(sql);
        }
        let snap = rt.queue_consumer_presence_snapshot(DEFAULT_PRESENCE_TTL_MS);
        assert_eq!(snap.len(), 1);
        assert_eq!(
            (&*snap[0].queue, &*snap[0].group, &*snap[0].consumer),
            ("tasks", "workers", "w1")
        );
        assert_eq!(snap[0].state, PresenceState::Active);
        assert_eq!(
            rt.queue_active_consumer_counts(DEFAULT_PRESENCE_TTL_MS)
                [&("tasks".into(), "workers".into())],
            1
        );
    }
    #[test]
    fn queue_read_returns_opaque_delivery_id() {
        let rt = RedDBRuntime::mem();
        rt.exec("CREATE QUEUE tasks");
        rt.exec("QUEUE PUSH tasks 'job'");
        let rows = rt.rows("QUEUE READ tasks CONSUMER w1 COUNT 1 WAIT 1ms");
        assert!(matches!(rows[0].get("delivery_id"), Some(Value::Text(id)) if !id.is_empty()));
    }
    #[test]
    fn redwire_queue_wait_push_returns_opaque_delivery_id() {
        let json = delivered_message_json(DeliveredMessage {
            delivery_id: "opaque-delivery".into(),
            message_id: 7,
            payload: Value::text("job"),
            consumer: "w1".into(),
            delivery_count: 1,
        });
        assert_eq!(
            json.get("delivery_id")
                .and_then(crate::serde_json::Value::as_str),
            Some("opaque-delivery")
        );
    }
    #[test]
    fn empty_queue_read_still_heartbeats() {
        let rt = RedDBRuntime::mem();
        rt.exec("CREATE QUEUE empty_q");
        rt.exec("QUEUE GROUP CREATE empty_q workers");
        rt.exec("QUEUE READ empty_q GROUP workers CONSUMER w1");
        let snap = rt.queue_consumer_presence_snapshot(DEFAULT_PRESENCE_TTL_MS);
        assert_eq!(snap.len(), 1);
        assert_eq!(snap[0].state, PresenceState::Active);
        assert_eq!(snap[0].lease_count, 0);
    }
}

#[cfg(test)]
mod redwire_wait_async_tests {
    use super::*;
    use crate::{RedDBOptions, RedDBRuntime};
    struct ProbeStall(String);
    impl ProbeStall {
        fn install(q: &str, dur: Duration) -> Self {
            REDWIRE_WAIT_PROBE_STALLS
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .push((q.into(), Instant::now() + dur));
            Self(q.into())
        }
    }
    impl Drop for ProbeStall {
        fn drop(&mut self) {
            REDWIRE_WAIT_PROBE_STALLS
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .retain(|(q, _)| q != &self.0);
        }
    }
    fn runtime_with_queue(q: &str) -> RedDBRuntime {
        let rt = RedDBRuntime::mem();
        qsql!(rt, "CREATE QUEUE {q}");
        rt
    }
    async fn wait_one(rt: &Rt, q: &str, c: &str, ms: u64) -> Res<RedwireWaitOutcome> {
        rt.redwire_queue_wait_json(q, None, c, 1, ms, QueueCaller::default())
            .await
    }
    fn read_msg_id(rt: &RedDBRuntime, q: &str, c: &str) -> u64 {
        let sql = format!("QUEUE READ {q} GROUP workers CONSUMER {c} COUNT 1");
        match rt.rows(&sql)[0].get("message_id") {
            Some(Value::UnsignedInteger(id)) => *id,
            Some(Value::Text(id)) => id.parse().unwrap(),
            other => panic!("{other:?}"),
        }
    }
    fn pending_of(st: &UnifiedStore, q: &str) -> Option<u64> {
        pending_counts_by_group(st)
            .get(&(q.into(), "workers".into()))
            .copied()
    }
    fn insert_legacy_pending(st: &UnifiedStore, q: &str, mid: u64, full: bool) -> EntityId {
        let mut f = meta_fields([
            ("kind", Value::text("queue_pending")),
            ("queue", Value::text(q)),
            ("group", Value::text("workers")),
            ("message_id", u64_val(mid)),
        ]);
        if full {
            f.insert("consumer".into(), Value::text("legacy-c"));
            f.insert("delivered_at_ns".into(), u64_val(1));
            f.insert("delivery_count".into(), u64_val(1));
        }
        insert_meta_row(st, f).unwrap()
    }
    #[tokio::test(flavor = "current_thread")]
    async fn live_wait_times_out_on_schedule_while_its_storage_probe_is_stalled() {
        const WAIT_MS: u64 = 300;
        let rt = runtime_with_queue("stalled_probe_q");
        let _stall = ProbeStall::install("stalled_probe_q", Duration::from_millis(1_500));
        let ticker = tokio::spawn(async {
            let t0 = Instant::now();
            tokio::time::sleep(Duration::from_millis(50)).await;
            t0.elapsed()
        });
        let started = Instant::now();
        let outcome = wait_one(&rt, "stalled_probe_q", "w1", WAIT_MS)
            .await
            .unwrap();
        let elapsed = started.elapsed();
        assert!(matches!(outcome, RedwireWaitOutcome::TimedOut));
        assert!(
            elapsed >= Duration::from_millis(WAIT_MS)
                && elapsed < Duration::from_millis(WAIT_MS + 500)
        );
        assert!(ticker.await.unwrap() < Duration::from_millis(250));
    }
    #[tokio::test(flavor = "current_thread")]
    async fn live_wait_delivers_through_the_blocking_probe() {
        let rt = runtime_with_queue("probe_delivery_q");
        rt.exec("QUEUE PUSH probe_delivery_q 'job'");
        match wait_one(&rt, "probe_delivery_q", "w1", 1_000)
            .await
            .unwrap()
        {
            RedwireWaitOutcome::Delivered(msgs) => assert_eq!(msgs.len(), 1),
            other => panic!("{other:?}"),
        }
    }
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn graceful_shutdown_cancels_parked_queue_waits() {
        let rt = runtime_with_queue("shutdown_q");
        let live_rt = rt.clone();
        let live =
            tokio::spawn(async move { wait_one(&live_rt, "shutdown_q", "live", 30_000).await });
        let sql_rt = rt.clone();
        let sql = std::thread::spawn(move || {
            sql_rt
                .execute_query("QUEUE READ shutdown_q CONSUMER sql WAIT 30000ms")
                .map(|_| ())
        });
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert!(!live.is_finished());
        let (shut_rt, started) = (rt.clone(), Instant::now());
        tokio::task::spawn_blocking(move || shut_rt.graceful_shutdown(false))
            .await
            .unwrap()
            .unwrap();
        let live = tokio::time::timeout(Duration::from_secs(2), live)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert!(matches!(live, RedwireWaitOutcome::Cancelled));
        assert!(sql
            .join()
            .unwrap()
            .unwrap_err()
            .to_string()
            .contains(QUEUE_READ_WAIT_CANCELLED));
        assert!(started.elapsed() < Duration::from_secs(5));
    }
    #[test]
    fn pending_counts_by_group_tracks_live_read_and_ack_lifecycle() {
        let rt = runtime_with_queue("metrics_live_q");
        rt.exec("QUEUE GROUP CREATE metrics_live_q workers");
        rt.exec("QUEUE PUSH metrics_live_q 'm1'");
        rt.exec("QUEUE PUSH metrics_live_q 'm2'");
        let st = rt.db().store();
        assert!(pending_counts_by_group(&st).is_empty());
        let id1 = read_msg_id(&rt, "metrics_live_q", "c1");
        assert_eq!(pending_of(&st, "metrics_live_q"), Some(1));
        let id2 = read_msg_id(&rt, "metrics_live_q", "c2");
        assert_eq!(pending_of(&st, "metrics_live_q"), Some(2));
        qsql!(rt, "QUEUE ACK metrics_live_q GROUP workers '{id1}'");
        assert_eq!(pending_of(&st, "metrics_live_q"), Some(1));
        qsql!(rt, "QUEUE ACK metrics_live_q GROUP workers '{id2}'");
        assert!(pending_counts_by_group(&st).is_empty());
    }
    #[test]
    fn pending_counts_by_group_survives_checkpoint_and_cold_reopen_on_paged_store() {
        let dir = tempfile::tempdir().unwrap();
        let opts = RedDBOptions::persistent(dir.path().join("queue_pending_paged.rdb"));
        let id1 = {
            let rt = RedDBRuntime::with_options(opts.clone()).unwrap();
            rt.exec("CREATE QUEUE metrics_paged_q");
            rt.exec("QUEUE GROUP CREATE metrics_paged_q workers");
            rt.exec("QUEUE PUSH metrics_paged_q 'paged-job'");
            let id = read_msg_id(&rt, "metrics_paged_q", "c1");
            assert_eq!(pending_of(&rt.db().store(), "metrics_paged_q"), Some(1));
            rt.checkpoint().unwrap();
            id
        };
        let rt = RedDBRuntime::with_options(opts).unwrap();
        let st = rt.db().store();
        assert_eq!(pending_of(&st, "metrics_paged_q"), Some(1));
        qsql!(rt, "QUEUE ACK metrics_paged_q GROUP workers '{id1}'");
        assert!(pending_counts_by_group(&st).is_empty());
    }
    #[test]
    fn pending_counts_by_group_counts_legacy_rows_dedups_and_skips_tombstones() {
        let rt = runtime_with_queue("metrics_legacy_q");
        rt.exec("QUEUE GROUP CREATE metrics_legacy_q workers");
        rt.exec("QUEUE PUSH metrics_legacy_q 'live-job'");
        let live_id = read_msg_id(&rt, "metrics_legacy_q", "c1");
        let st = rt.db().store();
        let legacy_id = insert_legacy_pending(&st, "metrics_legacy_q", live_id + 100, true);
        let dup_id = insert_legacy_pending(&st, "metrics_legacy_q", live_id, true);
        let dead_id = insert_legacy_pending(&st, "metrics_legacy_q", live_id + 200, false);
        let mgr = st.get_collection(QUEUE_META_COLLECTION).unwrap();
        let mut dead = st
            .try_get(QUEUE_META_COLLECTION, dead_id, usize::MAX)
            .unwrap()
            .unwrap();
        dead.set_xmax(99);
        mgr.update(dead).unwrap();
        assert_eq!(pending_of(&st, "metrics_legacy_q"), Some(2));
        st.delete(QUEUE_META_COLLECTION, legacy_id).unwrap();
        st.delete(QUEUE_META_COLLECTION, dup_id).unwrap();
        qsql!(rt, "QUEUE ACK metrics_legacy_q GROUP workers '{live_id}'");
        assert!(pending_counts_by_group(&st).is_empty());
    }
    #[test]
    fn b86d_queue_group_create_and_fanout_read_fail_closed_in_explicit_tx() {
        use crate::runtime::mvcc::{clear_current_connection_id, set_current_connection_id};
        let dir = tempfile::tempdir().unwrap();
        let opts = RedDBOptions::persistent(dir.path().join("b86d_queue_tx.rdb"))
            .with_replication(crate::replication::ReplicationConfig::primary());
        {
            let rt = RedDBRuntime::with_options(opts.clone()).unwrap();
            for sql in [
                "CREATE QUEUE q_dur_fan FANOUT",
                "QUEUE GROUP CREATE q_dur_fan existing_dur",
                "QUEUE PUSH q_dur_fan 'f1'",
                "CREATE QUEUE q_vol_fan FANOUT LEASE_DURABILITY VOLATILE",
                "QUEUE GROUP CREATE q_vol_fan existing_vol",
                "QUEUE PUSH q_vol_fan 'vf1'",
                "CREATE QUEUE q_work",
                "QUEUE PUSH q_work 'w1'",
            ] {
                rt.exec(sql);
            }
            let mut cases: Vec<(String, bool)> = ["q_dur_fan", "q_vol_fan", "q_work"]
                .into_iter()
                .map(|q| (format!("QUEUE GROUP CREATE {q} third"), false))
                .collect();
            for (q, eg, ac) in [
                ("q_dur_fan", "existing_dur", "auto_dur"),
                ("q_vol_fan", "existing_vol", "auto_vol"),
            ] {
                for commit in [false, true] {
                    cases.push((
                        format!("QUEUE READ {q} GROUP {eg} CONSUMER c1 COUNT 1"),
                        commit,
                    ));
                }
                cases.push((format!("QUEUE READ {q} CONSUMER {ac} COUNT 1"), false));
            }
            for (i, (sql, commit)) in cases.into_iter().enumerate() {
                let head = rt.primary_logical_head_lsn();
                set_current_connection_id(86_401 + i as u64);
                rt.exec("BEGIN");
                let out = rt.execute_query(&sql);
                let during = rt.primary_logical_head_lsn();
                let _ = rt.execute_query(commit.then_some("COMMIT").unwrap_or("ROLLBACK"));
                clear_current_connection_id();
                assert!(matches!(out, Err(RedDBError::InvalidOperation(_))));
                assert_eq!(during, head);
                assert_eq!(rt.primary_logical_head_lsn(), head);
            }
            set_current_connection_id(86_410);
            rt.exec("BEGIN");
            assert_eq!(rt.rows("QUEUE PEEK q_dur_fan COUNT 1").len(), 1);
            rt.exec("QUEUE LEN q_dur_fan");
            rt.exec("QUEUE PENDING q_dur_fan GROUP existing_dur");
            assert_eq!(rt.rows("QUEUE READ q_work CONSUMER wc1 COUNT 1").len(), 1);
            rt.exec("ROLLBACK");
            clear_current_connection_id();
            rt.checkpoint().unwrap();
        }
        let rt = RedDBRuntime::with_options(opts).unwrap();
        let st = rt.db().store();
        for (q, grp) in [
            ("q_dur_fan", "third".into()),
            ("q_vol_fan", "third".into()),
            ("q_work", "third".into()),
            ("q_dur_fan", format!("{FANOUT_GROUP_PREFIX}auto_dur")),
            ("q_vol_fan", format!("{FANOUT_GROUP_PREFIX}auto_vol")),
        ] {
            assert!(!queue_group_exists(&st, q, &grp).unwrap());
        }
        assert!(pending_counts_by_group(&st)
            .keys()
            .all(|(q, _)| q != "q_dur_fan" && q != "q_vol_fan"));
        rt.exec("QUEUE GROUP CREATE q_dur_fan third");
        assert!(queue_group_exists(&st, "q_dur_fan", "third").unwrap());
        for sql in [
            "QUEUE READ q_dur_fan GROUP existing_dur CONSUMER c1 COUNT 1",
            "QUEUE READ q_dur_fan CONSUMER auto_dur COUNT 1",
            "QUEUE READ q_vol_fan GROUP existing_vol CONSUMER c1 COUNT 1",
        ] {
            assert_eq!(rt.rows(sql).len(), 1);
        }
    }
}
