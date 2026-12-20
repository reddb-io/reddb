//! Bounded admission for synchronous engine work reached from async transports.
//!
//! Connections remain cheap Tokio tasks. Requests that need the synchronous
//! engine acquire one execution permit, while excess admitted requests wait in
//! a bounded FIFO queue. The embedded API does not use this component: it is a
//! server-transport boundary, not an engine primitive.

use std::collections::VecDeque;
use std::sync::Arc;
use std::time::{Duration, Instant};

use parking_lot::Mutex;
use tokio::runtime::Handle;
use tokio::sync::oneshot;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExecutionAdmissionError {
    QueueFull,
    Closed,
}

/// Point-in-time telemetry snapshot for [`TransactionAdmissionGate`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct TransactionAdmissionSnapshot {
    pub active: usize,
    pub active_max: usize,
    pub queued: usize,
    pub queued_max: usize,
    pub admin_active: usize,
    pub admin_reserve: usize,
    pub admitted_total: u64,
    pub rejected_total: u64,
}

/// Point-in-time telemetry snapshot for [`PreAuthAdmission`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PreAuthAdmissionSnapshot {
    pub active: usize,
    pub active_max: usize,
    pub queued: usize,
    pub queued_max: usize,
    pub admitted_total: u64,
    pub shed_total: u64,
}

/// Combined Wave 5F-C admission shield snapshot exported to `/metrics`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct AdmissionShieldSnapshot {
    pub transaction: TransactionAdmissionSnapshot,
    pub pre_auth: PreAuthAdmissionSnapshot,
}

struct TxnGateInner {
    active_max: usize,
    queued_max: usize,
    admin_reserve: usize,
    state: Mutex<TxnGateState>,
}

#[derive(Default)]
struct TxnGateState {
    active: usize,
    admin_active: usize,
    next_id: u64,
    waiting: VecDeque<TxnWaiter>,
    admitted_total: u64,
    rejected_total: u64,
}

struct TxnWaiter {
    id: u64,
    started: Instant,
    tx: oneshot::Sender<TransactionPermit>,
}

/// FIFO transaction-grain admission gate (`Wave 5F-C`).
///
/// Acquires one permit at transaction start (*before* MVCC snapshot or row/table
/// lock acquisition) and holds it until commit/rollback/disconnect so active
/// transactions can never deadlock behind newly arriving transactions waiting
/// on their locks. Dedicated `admin_reserve` slots guarantee health probes,
/// supervisors, and emergency operator queries bypass saturated tenant queues.
#[derive(Clone)]
pub struct TransactionAdmissionGate {
    inner: Arc<TxnGateInner>,
}

impl std::fmt::Debug for TransactionAdmissionGate {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let snap = self.snapshot();
        f.debug_struct("TransactionAdmissionGate")
            .field("active", &snap.active)
            .field("active_max", &snap.active_max)
            .field("queued", &snap.queued)
            .field("queued_max", &snap.queued_max)
            .field("admin_active", &snap.admin_active)
            .field("admin_reserve", &snap.admin_reserve)
            .finish()
    }
}

/// Held for the full lifetime of an admitted transaction (from `BEGIN` before
/// snapshot/locks until `COMMIT`/`ROLLBACK`/disconnect).
#[derive(Debug)]
pub struct TransactionPermit {
    gate: TransactionAdmissionGate,
    admin_bypass: bool,
    wait: Duration,
}

impl TransactionPermit {
    /// Time spent waiting in the FIFO admission queue before admission.
    #[inline]
    pub fn wait(&self) -> Duration {
        self.wait
    }

    /// Whether this permit was granted from the reserved admin/health bypass pool.
    #[inline]
    pub fn is_admin_bypass(&self) -> bool {
        self.admin_bypass
    }
}

impl Drop for TransactionPermit {
    fn drop(&mut self) {
        let mut state = self.gate.inner.state.lock();
        if self.admin_bypass {
            state.admin_active = state.admin_active.saturating_sub(1);
            return;
        }
        state.active = state.active.saturating_sub(1);
        self.gate.wake_next_fifo(state);
    }
}

struct TxnWaiterGuard {
    gate: TransactionAdmissionGate,
    id: Option<u64>,
}

impl TxnWaiterGuard {
    fn disarm(&mut self) {
        self.id = None;
    }
}

impl Drop for TxnWaiterGuard {
    fn drop(&mut self) {
        let Some(id) = self.id.take() else {
            return;
        };
        let mut state = self.gate.inner.state.lock();
        if let Some(pos) = state.waiting.iter().position(|w| w.id == id) {
            let removed = state.waiting.remove(pos);
            drop(state);
            drop(removed);
        }
    }
}

impl TransactionAdmissionGate {
    /// Construct a transaction-grain gate with explicit tenant active/queue
    /// bounds and a dedicated admin/health bypass reserve.
    pub fn new(active_max: usize, queued_max: usize, admin_reserve: usize) -> Self {
        Self {
            inner: Arc::new(TxnGateInner {
                active_max: active_max.max(1),
                queued_max,
                admin_reserve: admin_reserve.max(1),
                state: Mutex::default(),
            }),
        }
    }

    /// Auto-size transaction-grain concurrency & admin bypass from
    /// [`crate::utils::AutoTuningPlan`] (`HardwareEnvelope`).
    pub(crate) fn from_tuning_plan(plan: &crate::utils::AutoTuningPlan) -> Self {
        let active_max = plan.io_execution_workers.clamp(8, 128);
        let queued_max = plan.http_max_handlers.saturating_mul(2).clamp(32, 1024);
        let admin_reserve = (plan.tokio_workers / 2).clamp(2, 8);
        Self::new(active_max, queued_max, admin_reserve)
    }

    /// Non-blocking attempt to acquire a tenant transaction permit.
    pub fn try_acquire(&self) -> Option<TransactionPermit> {
        let mut state = self.inner.state.lock();
        if state.active >= self.inner.active_max || !state.waiting.is_empty() {
            return None;
        }
        state.active += 1;
        state.admitted_total = state.admitted_total.saturating_add(1);
        Some(TransactionPermit {
            gate: self.clone(),
            admin_bypass: false,
            wait: Duration::ZERO,
        })
    }

    /// Acquire a tenant transaction permit in strict FIFO order. Rejects
    /// immediately with [`ExecutionAdmissionError::QueueFull`] when the bounded
    /// queue is saturated.
    pub async fn acquire(&self) -> Result<TransactionPermit, ExecutionAdmissionError> {
        let (rx, mut guard) = {
            let mut state = self.inner.state.lock();
            if state.active < self.inner.active_max && state.waiting.is_empty() {
                state.active += 1;
                state.admitted_total = state.admitted_total.saturating_add(1);
                return Ok(TransactionPermit {
                    gate: self.clone(),
                    admin_bypass: false,
                    wait: Duration::ZERO,
                });
            }
            if state.waiting.len() >= self.inner.queued_max {
                state.rejected_total = state.rejected_total.saturating_add(1);
                return Err(ExecutionAdmissionError::QueueFull);
            }
            let id = state.next_id;
            state.next_id = state.next_id.wrapping_add(1);
            let (tx, rx) = oneshot::channel();
            state.waiting.push_back(TxnWaiter {
                id,
                started: Instant::now(),
                tx,
            });
            (
                rx,
                TxnWaiterGuard {
                    gate: self.clone(),
                    id: Some(id),
                },
            )
        };
        let res = rx.await;
        guard.disarm();
        res.map_err(|_| ExecutionAdmissionError::Closed)
    }

    /// Acquire a reserved admin/health bypass permit immediately without
    /// waiting behind saturated tenant transactions.
    pub fn try_acquire_admin_bypass(&self) -> Option<TransactionPermit> {
        let mut state = self.inner.state.lock();
        if state.admin_active >= self.inner.admin_reserve {
            state.rejected_total = state.rejected_total.saturating_add(1);
            return None;
        }
        state.admin_active += 1;
        state.admitted_total = state.admitted_total.saturating_add(1);
        Some(TransactionPermit {
            gate: self.clone(),
            admin_bypass: true,
            wait: Duration::ZERO,
        })
    }

    /// Point-in-time snapshot of transaction-grain admission pressure.
    pub fn snapshot(&self) -> TransactionAdmissionSnapshot {
        let state = self.inner.state.lock();
        TransactionAdmissionSnapshot {
            active: state.active,
            active_max: self.inner.active_max,
            queued: state.waiting.len(),
            queued_max: self.inner.queued_max,
            admin_active: state.admin_active,
            admin_reserve: self.inner.admin_reserve,
            admitted_total: state.admitted_total,
            rejected_total: state.rejected_total,
        }
    }

    fn wake_next_fifo<'a>(&'a self, mut state: parking_lot::MutexGuard<'a, TxnGateState>) {
        while state.active < self.inner.active_max {
            let Some(waiter) = state.waiting.pop_front() else {
                return;
            };
            state.active += 1;
            state.admitted_total = state.admitted_total.saturating_add(1);
            let permit = TransactionPermit {
                gate: self.clone(),
                admin_bypass: false,
                wait: waiter.started.elapsed(),
            };
            drop(state);
            // If the waiter cancelled right as we popped it, `send` returns
            // `Err(permit)` whose `Drop` re-runs `wake_next_fifo` cleanly.
            if waiter.tx.send(permit).is_ok() {
                return;
            }
            state = self.inner.state.lock();
        }
    }
}

struct PreAuthInner {
    active_max: usize,
    queued_max: usize,
    state: Mutex<PreAuthState>,
}

#[derive(Default)]
struct PreAuthState {
    active: usize,
    next_id: u64,
    waiting: VecDeque<PreAuthWaiter>,
    admitted_total: u64,
    shed_total: u64,
}

struct PreAuthWaiter {
    id: u64,
    started: Instant,
    tx: oneshot::Sender<PreAuthPermit>,
}

/// Bounded FIFO pre-auth handshake admission shield (`Wave 5F-C`).
///
/// Caps concurrent TLS/SCRAM/PBKDF2 handshakes and bounds the waiting queue so
/// 1,000-connection reconnect storms shed cleanly before burning CPU and
/// starving already-authenticated query sessions.
#[derive(Clone)]
pub struct PreAuthAdmission {
    inner: Arc<PreAuthInner>,
}

impl std::fmt::Debug for PreAuthAdmission {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let snap = self.snapshot();
        f.debug_struct("PreAuthAdmission")
            .field("active", &snap.active)
            .field("active_max", &snap.active_max)
            .field("queued", &snap.queued)
            .field("queued_max", &snap.queued_max)
            .field("shed_total", &snap.shed_total)
            .finish()
    }
}

/// Held during one in-flight pre-auth handshake; dropped once authentication
/// succeeds or fails.
#[derive(Debug)]
pub struct PreAuthPermit {
    admission: PreAuthAdmission,
    wait: Duration,
}

impl PreAuthPermit {
    /// Time spent waiting in the bounded pre-auth handshake queue.
    #[inline]
    pub fn wait(&self) -> Duration {
        self.wait
    }
}

impl Drop for PreAuthPermit {
    fn drop(&mut self) {
        let mut state = self.admission.inner.state.lock();
        state.active = state.active.saturating_sub(1);
        self.admission.wake_next_fifo(state);
    }
}

struct PreAuthWaiterGuard {
    admission: PreAuthAdmission,
    id: Option<u64>,
}

impl PreAuthWaiterGuard {
    fn disarm(&mut self) {
        self.id = None;
    }
}

impl Drop for PreAuthWaiterGuard {
    fn drop(&mut self) {
        let Some(id) = self.id.take() else {
            return;
        };
        let mut state = self.admission.inner.state.lock();
        if let Some(pos) = state.waiting.iter().position(|w| w.id == id) {
            let removed = state.waiting.remove(pos);
            drop(state);
            drop(removed);
        }
    }
}

impl PreAuthAdmission {
    /// Create a bounded pre-auth handshake gate.
    pub fn new(active_max: usize, queued_max: usize) -> Self {
        Self {
            inner: Arc::new(PreAuthInner {
                active_max: active_max.max(1),
                queued_max,
                state: Mutex::default(),
            }),
        }
    }

    /// Auto-size pre-auth handshake limits from [`crate::utils::AutoTuningPlan`].
    pub(crate) fn from_tuning_plan(plan: &crate::utils::AutoTuningPlan) -> Self {
        let active_max = plan.io_execution_workers.clamp(8, 64);
        let queued_max = plan.io_execution_workers.saturating_mul(4).clamp(32, 256);
        Self::new(active_max, queued_max)
    }

    /// Non-blocking attempt to acquire a pre-auth handshake slot.
    pub fn try_acquire(&self) -> Option<PreAuthPermit> {
        let mut state = self.inner.state.lock();
        if state.active >= self.inner.active_max || !state.waiting.is_empty() {
            return None;
        }
        state.active += 1;
        state.admitted_total = state.admitted_total.saturating_add(1);
        Some(PreAuthPermit {
            admission: self.clone(),
            wait: Duration::ZERO,
        })
    }

    /// Acquire a pre-auth handshake slot in FIFO order, immediately shedding
    /// excess storm arrivals with [`ExecutionAdmissionError::QueueFull`].
    pub async fn acquire(&self) -> Result<PreAuthPermit, ExecutionAdmissionError> {
        let (rx, mut guard) = {
            let mut state = self.inner.state.lock();
            if state.active < self.inner.active_max && state.waiting.is_empty() {
                state.active += 1;
                state.admitted_total = state.admitted_total.saturating_add(1);
                return Ok(PreAuthPermit {
                    admission: self.clone(),
                    wait: Duration::ZERO,
                });
            }
            if state.waiting.len() >= self.inner.queued_max {
                state.shed_total = state.shed_total.saturating_add(1);
                return Err(ExecutionAdmissionError::QueueFull);
            }
            let id = state.next_id;
            state.next_id = state.next_id.wrapping_add(1);
            let (tx, rx) = oneshot::channel();
            state.waiting.push_back(PreAuthWaiter {
                id,
                started: Instant::now(),
                tx,
            });
            (
                rx,
                PreAuthWaiterGuard {
                    admission: self.clone(),
                    id: Some(id),
                },
            )
        };
        let res = rx.await;
        guard.disarm();
        res.map_err(|_| ExecutionAdmissionError::Closed)
    }

    /// Point-in-time snapshot of pre-auth storm shielding.
    pub fn snapshot(&self) -> PreAuthAdmissionSnapshot {
        let state = self.inner.state.lock();
        PreAuthAdmissionSnapshot {
            active: state.active,
            active_max: self.inner.active_max,
            queued: state.waiting.len(),
            queued_max: self.inner.queued_max,
            admitted_total: state.admitted_total,
            shed_total: state.shed_total,
        }
    }

    fn wake_next_fifo<'a>(&'a self, mut state: parking_lot::MutexGuard<'a, PreAuthState>) {
        while state.active < self.inner.active_max {
            let Some(waiter) = state.waiting.pop_front() else {
                return;
            };
            state.active += 1;
            state.admitted_total = state.admitted_total.saturating_add(1);
            let permit = PreAuthPermit {
                admission: self.clone(),
                wait: waiter.started.elapsed(),
            };
            drop(state);
            if waiter.tx.send(permit).is_ok() {
                return;
            }
            state = self.inner.state.lock();
        }
    }
}

struct Inner {
    active_max: usize,
    queued_max: usize,
    txn_gate: TransactionAdmissionGate,
    pre_auth: PreAuthAdmission,
    state: Mutex<State>,
}

#[derive(Default)]
struct State {
    active: usize,
    bulk_active: usize,
    bulk_waiting: usize,
    next_id: u64,
    waiting: VecDeque<Waiter>,
    // Workers starting or returning for another job. They hold no execution permit.
    picking: usize,
}

struct Waiter {
    id: u64,
    latency: bool,
    started: Instant,
    target: Target,
}

enum Target {
    Async(oneshot::Sender<ExecutionPermit>),
    Blocking(Handle, Box<dyn FnOnce(ExecutionPermit) + Send>),
}

/// One active synchronous-engine slot. The permit follows the work until return.
#[derive(Debug)]
pub(crate) struct ExecutionPermit {
    admission: ExecutionAdmission,
    latency: bool,
    blocking: bool,
    wait: Duration,
}

impl ExecutionPermit {
    pub(crate) fn wait(&self) -> Duration {
        self.wait
    }
}

impl Drop for ExecutionPermit {
    fn drop(&mut self) {
        let mut state = self.admission.inner.state.lock();
        state.active -= 1;
        if !self.latency {
            state.bulk_active -= 1;
        }
        if self.blocking {
            state.picking += 1;
        }
        self.admission.progress(state);
    }
}

/// Removes a waiter synchronously on timeout or disconnect. Once a worker
/// has taken it, only dropping the execution permit can release the slot.
pub(crate) struct Registration {
    admission: ExecutionAdmission,
    id: Option<u64>,
}

impl Registration {
    pub(crate) fn cancel(&mut self) -> bool {
        let Some(id) = self.id.take() else {
            return false;
        };
        let mut state = self.admission.inner.state.lock();
        let Some(index) = state.waiting.iter().position(|w| w.id == id) else {
            return false;
        };
        let removed = state.remove(index);
        self.admission.progress(state);
        // Captures can own a server and its executor. Never drop them under the lock.
        drop(removed);
        true
    }

    pub(crate) fn disarm(&mut self) {
        self.id = None;
    }
}

impl Drop for Registration {
    fn drop(&mut self) {
        self.cancel();
    }
}

impl State {
    fn remove(&mut self, index: usize) -> Waiter {
        let waiter = self.waiting.remove(index).expect("registered waiter");
        if !waiter.latency {
            self.bulk_waiting -= 1;
        }
        waiter
    }
}

#[derive(Clone)]
pub(crate) struct ExecutionAdmission {
    inner: Arc<Inner>,
}

impl std::fmt::Debug for ExecutionAdmission {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ExecutionAdmission")
            .field("active_max", &self.active_max())
            .field("queued_max", &self.queued_max())
            .finish_non_exhaustive()
    }
}

impl ExecutionAdmission {
    /// Host-sized default shared by every server transport attached to one
    /// runtime. Embedded calls do not acquire it.
    pub(crate) fn for_host() -> Self {
        let cores = std::thread::available_parallelism()
            .map(|parallelism| parallelism.get())
            .unwrap_or(1);
        let total = (2 * cores).clamp(8, 256);
        Self::new(cores.min(total), total.saturating_sub(cores))
    }

    /// Size execution admission directly from the boot-time [`AutoTuningPlan`]
    /// so containerized nodes scale concurrency to their real cgroup vCPU quota.
    pub(crate) fn from_tuning_plan(plan: &crate::utils::AutoTuningPlan) -> Self {
        let active = plan.io_execution_workers.max(1);
        let queued = plan.http_max_handlers.saturating_sub(active);
        Self {
            inner: Arc::new(Inner {
                active_max: active,
                queued_max: queued,
                txn_gate: TransactionAdmissionGate::from_tuning_plan(plan),
                pre_auth: PreAuthAdmission::from_tuning_plan(plan),
                state: Mutex::default(),
            }),
        }
    }

    pub(crate) fn new(active_max: usize, queued_max: usize) -> Self {
        assert!(
            active_max > 0,
            "execution admission active_max must be positive"
        );
        let txn_active = active_max.max(8);
        let txn_queued = queued_max.max(txn_active.saturating_mul(2));
        let pre_auth_active = active_max.clamp(4, 64);
        let pre_auth_queued = queued_max.max(pre_auth_active.saturating_mul(2));
        Self {
            inner: Arc::new(Inner {
                active_max,
                queued_max,
                txn_gate: TransactionAdmissionGate::new(txn_active, txn_queued, 2),
                pre_auth: PreAuthAdmission::new(pre_auth_active, pre_auth_queued),
                state: Mutex::default(),
            }),
        }
    }

    /// FIFO transaction-grain admission gate (with reserved admin/health bypass).
    pub(crate) fn transaction_gate(&self) -> &TransactionAdmissionGate {
        &self.inner.txn_gate
    }

    /// Bounded pre-auth handshake queue shielding live queries from reconnect storms.
    pub(crate) fn pre_auth(&self) -> &PreAuthAdmission {
        &self.inner.pre_auth
    }

    /// Snapshot of both transaction-grain and pre-auth admission shields.
    pub(crate) fn shield_snapshot(&self) -> AdmissionShieldSnapshot {
        AdmissionShieldSnapshot {
            transaction: self.transaction_gate().snapshot(),
            pre_auth: self.pre_auth().snapshot(),
        }
    }

    pub(crate) fn active_max(&self) -> usize {
        self.inner.active_max
    }

    pub(crate) fn active(&self) -> usize {
        self.inner.state.lock().active
    }

    pub(crate) fn queued_max(&self) -> usize {
        self.inner.queued_max
    }

    pub(crate) fn queued(&self) -> usize {
        self.inner.state.lock().waiting.len().min(self.queued_max())
    }

    fn bulk_limit(&self) -> usize {
        (self.active_max() - 1).max(1)
    }

    // The only exception to FIFO is the existing last-slot reserve. A
    // single-worker host has one queue and no reserve.
    fn next(&self, state: &State) -> Option<usize> {
        if state.active == self.active_max() || state.waiting.is_empty() {
            return None;
        }
        // Keep the reserved query eligible when a bulk worker returns before
        // the extra thread wakes. Within either class, never skip an older job.
        if self.active_max() > 1
            && state.bulk_active == state.active
            && state.bulk_active + state.bulk_waiting >= self.bulk_limit()
            && state.bulk_waiting < state.waiting.len()
        {
            return state.waiting.iter().position(|w| w.latency);
        }
        (state.bulk_active < self.bulk_limit()).then_some(0)
    }

    fn take(
        &self,
        state: &mut State,
        latency: bool,
        blocking: bool,
        wait: Duration,
    ) -> ExecutionPermit {
        state.active += 1;
        if !latency {
            state.bulk_active += 1;
        }
        ExecutionPermit {
            admission: self.clone(),
            latency,
            blocking,
            wait,
        }
    }

    pub(crate) fn try_acquire_classified(&self, latency: bool) -> Option<ExecutionPermit> {
        let mut state = self.inner.state.lock();
        if state.active == self.active_max()
            || (!latency && state.bulk_active == self.bulk_limit())
            || self.next(&state).is_some()
        {
            return None;
        }
        Some(self.take(&mut state, latency, false, Duration::ZERO))
    }

    pub(crate) async fn acquire(&self) -> Result<ExecutionPermit, ExecutionAdmissionError> {
        self.acquire_classified(false).await
    }

    pub(crate) async fn acquire_latency(&self) -> Result<ExecutionPermit, ExecutionAdmissionError> {
        self.acquire_classified(true).await
    }

    pub(crate) async fn acquire_classified(
        &self,
        latency: bool,
    ) -> Result<ExecutionPermit, ExecutionAdmissionError> {
        if let Some(permit) = self.try_acquire_classified(latency) {
            return Ok(permit);
        }
        let (tx, mut rx) = oneshot::channel();
        let mut registration = self.enqueue(latency, Target::Async(tx))?;
        let result = (&mut rx).await;
        registration.disarm();
        result.map_err(|_| ExecutionAdmissionError::Closed)
    }

    /// Register before dispatch, exactly where other transports queue.
    pub(crate) fn submit(
        &self,
        latency: bool,
        pool: &Handle,
        run: impl FnOnce(ExecutionPermit) + Send + 'static,
    ) -> Result<Registration, ExecutionAdmissionError> {
        self.enqueue(latency, Target::Blocking(pool.clone(), Box::new(run)))
    }

    fn enqueue(
        &self,
        latency: bool,
        target: Target,
    ) -> Result<Registration, ExecutionAdmissionError> {
        let started = Instant::now();
        let mut state = self.inner.state.lock();
        // Include jobs whose thread has not started, even when the operator
        // has configured zero overflow slots. They are not active calls.
        if state.active + state.waiting.len() >= self.active_max().saturating_add(self.queued_max())
            || (!latency
                && state.bulk_active + state.bulk_waiting
                    >= self.bulk_limit().saturating_add(self.queued_max()))
        {
            return Err(ExecutionAdmissionError::QueueFull);
        }
        let id = state.next_id;
        state.next_id = state.next_id.wrapping_add(1);
        state.waiting.push_back(Waiter {
            id,
            latency,
            started,
            target,
        });
        if !latency {
            state.bulk_waiting += 1;
        }
        self.progress(state);
        Ok(Registration {
            admission: self.clone(),
            id: Some(id),
        })
    }

    // Move only async permits here. A blocking head stays visible to every
    // transport until a worker is actually running and takes it under the lock.
    fn progress<'a>(&'a self, mut state: parking_lot::MutexGuard<'a, State>) {
        while let Some(index) = self.next(&state) {
            if let Target::Blocking(pool, ..) = &state.waiting[index].target {
                if state.picking == 0 {
                    let pool = pool.clone();
                    state.picking += 1;
                    drop(state);
                    let admission = self.clone();
                    pool.spawn_blocking(move || admission.drain());
                }
                return;
            }
            let waiter = state.remove(index);
            let Target::Async(tx) = waiter.target else {
                unreachable!()
            };
            let permit = self.take(&mut state, waiter.latency, false, waiter.started.elapsed());
            drop(state);
            let _ = tx.send(permit);
            state = self.inner.state.lock();
        }
    }

    fn drain(&self) {
        loop {
            let mut state = self.inner.state.lock();
            state.picking -= 1;
            let Some(index) = self.next(&state) else {
                return;
            };
            if !matches!(state.waiting[index].target, Target::Blocking(..)) {
                self.progress(state);
                return;
            }
            let waiter = state.remove(index);
            let Target::Blocking(_, run) = waiter.target else {
                unreachable!()
            };
            let permit = self.take(&mut state, waiter.latency, true, waiter.started.elapsed());
            self.progress(state);
            // Isolate unwinding jobs as spawn_blocking does. The permit's
            // destructor makes this worker available for the next iteration.
            let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| run(permit)));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::future::Future;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::task::{Context, Waker};
    use tokio::sync::Barrier;

    #[test]
    fn returning_bulk_worker_keeps_the_probe_reserve_and_fifo_per_class() {
        let pool = tokio::runtime::Builder::new_current_thread()
            .max_blocking_threads(1)
            .build()
            .unwrap();
        let gate = ExecutionAdmission::new(3, 4);
        let busy = gate.try_acquire_classified(false).unwrap();
        let returning = gate.try_acquire_classified(false).unwrap();
        let (release, blocked) = oneshot::channel();
        let (ready, started) = oneshot::channel();
        pool.spawn_blocking(move || {
            ready.send(()).unwrap();
            let _ = blocked.blocking_recv();
        });
        started.blocking_recv().unwrap();

        let (send, recv) = std::sync::mpsc::channel();
        let mut requests = Vec::new();
        for (id, latency) in [(1, false), (2, false), (3, true)] {
            let tx = send.clone();
            requests.push(
                gate.submit(latency, pool.handle(), move |slot| {
                    tx.send(id).unwrap();
                    drop(slot);
                })
                .unwrap(),
            );
        }
        // A bulk call finishes after the probe became eligible, but before
        // its worker started. The returning thread can serve the probe now.
        drop(returning);
        assert_eq!((gate.active(), gate.queued()), (1, 3));
        release.send(()).unwrap();
        drop(send);
        assert_eq!(recv.into_iter().collect::<Vec<_>>(), [3, 1, 2]);
        drop(busy);
        assert_eq!((gate.active(), gate.queued()), (0, 0));
    }

    #[tokio::test]
    async fn direct_pull_alternates_with_async_waiters_in_registration_order() {
        let gate = ExecutionAdmission::new(1, 3);
        let handle = Handle::current();
        let busy = gate.acquire().await.unwrap();
        let (first, mut first_rx) = oneshot::channel();
        let _first = gate
            .submit(false, &handle, move |slot| {
                drop(slot);
                first.send(()).unwrap();
            })
            .unwrap();
        let peer = gate.clone();
        let mut middle = std::pin::pin!(peer.acquire_latency());
        let mut cx = Context::from_waker(Waker::noop());
        assert!(middle.as_mut().poll(&mut cx).is_pending());
        let (last, mut last_rx) = oneshot::channel();
        let _last = gate
            .submit(false, &handle, move |slot| {
                drop(slot);
                last.send(()).unwrap();
            })
            .unwrap();
        assert_eq!(gate.queued(), 3);
        assert!(matches!(
            gate.acquire().await,
            Err(ExecutionAdmissionError::QueueFull)
        ));
        assert!(first_rx.try_recv().is_err());
        drop(busy);
        first_rx.await.unwrap();
        let middle = middle.await.unwrap();
        assert_eq!((gate.active(), gate.queued()), (1, 1));
        assert!(last_rx.try_recv().is_err());
        drop(middle);
        last_rx.await.unwrap();
        assert_eq!((gate.active(), gate.queued()), (0, 0));
    }

    #[tokio::test]
    async fn cancelling_a_queued_job_drops_captures_and_preserves_the_next_waiter() {
        let gate = ExecutionAdmission::new(1, 2);
        let busy = gate.acquire().await.unwrap();
        let (called, rx) = oneshot::channel();
        let mut job = gate
            .submit(false, &Handle::current(), move |_| {
                called.send(()).unwrap();
            })
            .unwrap();
        let mut next = std::pin::pin!(gate.acquire());
        assert!(next
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_pending());
        assert!(job.cancel());
        assert!(!job.cancel());
        assert!(rx.await.is_err());
        assert_eq!(gate.queued(), 1);
        drop(busy);
        drop(next.await.unwrap());
        assert_eq!((gate.active(), gate.queued()), (0, 0));
    }

    #[tokio::test]
    async fn direct_pull_reuses_the_worker_and_recovers_from_unwind() {
        let gate = ExecutionAdmission::new(1, 3);
        let busy = gate.acquire().await.unwrap();
        let (first, rx) = oneshot::channel();
        let _first = gate
            .submit(false, &Handle::current(), move |_slot| {
                first.send(std::thread::current().id()).unwrap();
                panic!("test job unwind");
            })
            .unwrap();
        let (second, ry) = oneshot::channel();
        let _second = gate
            .submit(false, &Handle::current(), move |slot| {
                drop(slot);
                second.send(std::thread::current().id()).unwrap();
            })
            .unwrap();
        drop(busy);
        assert_eq!(rx.await.unwrap(), ry.await.unwrap());
        assert_eq!((gate.active(), gate.queued()), (0, 0));
    }

    #[tokio::test]
    async fn bulk_queue_cannot_consume_the_reserved_latency_slot() {
        let gate = ExecutionAdmission::new(2, 1);
        let busy = gate.acquire().await.unwrap();
        let (tx, rx) = oneshot::channel();
        let _bulk = gate
            .submit(false, &Handle::current(), move |slot| {
                drop(slot);
                tx.send(()).unwrap();
            })
            .unwrap();
        assert!(matches!(
            gate.submit(false, &Handle::current(), |_| {}),
            Err(ExecutionAdmissionError::QueueFull)
        ));
        let fast = gate.try_acquire_classified(true).expect("probe reserve");
        assert_eq!((gate.active(), gate.queued()), (2, 1));
        drop(busy);
        rx.await.unwrap();
        drop(fast);
        assert_eq!((gate.active(), gate.queued()), (0, 0));
    }

    #[tokio::test]
    async fn zero_overflow_still_accepts_a_direct_call_when_idle() {
        let gate = ExecutionAdmission::new(1, 0);
        let (started, rx) = oneshot::channel();
        let (release, wait) = oneshot::channel();
        let (done, finished) = oneshot::channel();
        let mut guard = gate
            .submit(false, &Handle::current(), move |slot| {
                started.send(()).unwrap();
                wait.blocking_recv().unwrap();
                drop(slot);
                done.send(()).unwrap();
            })
            .unwrap();
        rx.await.unwrap();
        assert!(!guard.cancel());
        assert_eq!((gate.active(), gate.queued()), (1, 0));
        assert!(matches!(
            gate.acquire().await,
            Err(ExecutionAdmissionError::QueueFull)
        ));
        release.send(()).unwrap();
        finished.await.unwrap();
        assert_eq!(gate.active(), 0);
    }

    #[tokio::test]
    async fn waiter_acquires_after_active_permit_releases() {
        let admission = ExecutionAdmission::new(1, 2);
        let first = admission.acquire().await.expect("first execution slot");
        assert_eq!(admission.active(), 1);

        let mut waiter = std::pin::pin!(admission.acquire());
        assert!(waiter
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_pending());
        assert_eq!(admission.queued(), 1);

        drop(first);
        let second = waiter.await.expect("queued execution slot");
        assert_eq!(admission.queued(), 0);
        assert_eq!(admission.active(), 1);
        drop(second);
        assert_eq!(admission.active(), 0);
    }

    #[tokio::test]
    async fn queue_capacity_is_hard_bounded() {
        let admission = ExecutionAdmission::new(1, 1);
        let active = admission.acquire().await.expect("active slot");

        let mut waiter = Box::pin(admission.acquire());
        assert!(waiter
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_pending());
        assert_eq!(admission.queued(), 1);
        assert!(matches!(
            admission.acquire().await,
            Err(ExecutionAdmissionError::QueueFull)
        ));

        drop(waiter);
        assert_eq!(admission.queued(), 0);
        drop(active);
    }

    #[tokio::test]
    async fn cancellation_releases_queue_accounting() {
        let admission = ExecutionAdmission::new(1, 1);
        let active = admission.acquire().await.expect("active slot");
        let waiter_admission = admission.clone();
        let (registered, ready) = oneshot::channel();
        let waiter = tokio::spawn(async move {
            let mut pending = std::pin::pin!(waiter_admission.acquire());
            assert!(pending
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending());
            registered.send(()).unwrap();
            pending.await
        });
        ready.await.unwrap();
        assert_eq!(admission.queued(), 1);

        waiter.abort();
        let _ = waiter.await;
        assert_eq!(admission.queued(), 0);
        drop(active);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn active_work_never_exceeds_configured_workers() {
        let admission = ExecutionAdmission::new(2, 6);
        let barrier = Arc::new(Barrier::new(9));
        let pair = Arc::new(Barrier::new(2));
        let active = Arc::new(AtomicUsize::new(0));
        let active_high_water = Arc::new(AtomicUsize::new(0));
        let mut tasks = Vec::new();

        for _ in 0..8 {
            let admission = admission.clone();
            let barrier = Arc::clone(&barrier);
            let pair = Arc::clone(&pair);
            let active = Arc::clone(&active);
            let active_high_water = Arc::clone(&active_high_water);
            tasks.push(tokio::spawn(async move {
                barrier.wait().await;
                let _permit = admission.acquire_latency().await.expect("execution slot");
                let now = active.fetch_add(1, Ordering::AcqRel) + 1;
                active_high_water.fetch_max(now, Ordering::Relaxed);
                pair.wait().await;
                active.fetch_sub(1, Ordering::Release);
            }));
        }

        barrier.wait().await;
        for task in tasks {
            task.await.expect("worker task");
        }
        assert_eq!(active_high_water.load(Ordering::Relaxed), 2);
        assert_eq!(admission.active(), 0);
        assert_eq!(admission.queued(), 0);
    }

    #[tokio::test]
    async fn bulk_waiters_share_fifo_order_without_occupying_latency_reserve() {
        let admission = ExecutionAdmission::new(3, 3);
        let first = admission.acquire().await.expect("first bulk slot");
        let second = admission.acquire().await.expect("second bulk slot");
        assert_eq!(admission.active(), 2);

        // Register both waiters in a known order, independently of task scheduling.
        let peer = admission.clone();
        let mut earlier = std::pin::pin!(peer.acquire());
        let mut later = std::pin::pin!(admission.acquire());
        let mut cx = Context::from_waker(Waker::noop());
        assert!(earlier.as_mut().poll(&mut cx).is_pending());
        assert!(later.as_mut().poll(&mut cx).is_pending());
        assert_eq!(admission.queued(), 2);

        let latency = admission
            .acquire_latency()
            .await
            .expect("reserved latency slot");
        assert_eq!(admission.active(), 3);
        drop(latency);
        assert_eq!(admission.active(), 2);
        assert!(earlier.as_mut().poll(&mut cx).is_pending());

        drop(first);
        // Poll the later waiter first. It cannot steal the earlier waiter's slot.
        assert!(later.as_mut().poll(&mut cx).is_pending());
        let third = earlier.await.expect("third bulk slot");
        assert_eq!(peer.queued(), 1);
        drop(second);
        let fourth = later.await.expect("fourth bulk slot");
        assert_eq!(admission.queued(), 0);
        drop(third);
        drop(fourth);
        assert_eq!(admission.active(), 0);
    }

    #[tokio::test]
    async fn transaction_gate_enforces_fifo_and_reserves_admin_bypass_under_saturation() {
        let gate = TransactionAdmissionGate::new(2, 2, 2);

        // Saturate both tenant active slots + both tenant FIFO queue slots.
        let t1 = gate.acquire().await.expect("txn 1");
        let t2 = gate.acquire().await.expect("txn 2");
        assert!(!t1.is_admin_bypass());

        let g3 = gate.clone();
        let mut t3_fut = std::pin::pin!(g3.acquire());
        let g4 = gate.clone();
        let mut t4_fut = std::pin::pin!(g4.acquire());
        let mut cx = Context::from_waker(Waker::noop());
        assert!(t3_fut.as_mut().poll(&mut cx).is_pending());
        assert!(t4_fut.as_mut().poll(&mut cx).is_pending());

        // 5th tenant transaction is rejected immediately (QueueFull).
        assert_eq!(
            gate.acquire().await.unwrap_err(),
            ExecutionAdmissionError::QueueFull
        );
        assert_eq!(gate.snapshot().rejected_total, 1);

        // Admin/health bypass STILL succeeds immediately despite 100% tenant saturation!
        let admin1 = gate
            .try_acquire_admin_bypass()
            .expect("admin bypass slot 1 must succeed under tenant saturation");
        let admin2 = gate
            .try_acquire_admin_bypass()
            .expect("admin bypass slot 2 must succeed");
        assert!(admin1.is_admin_bypass());
        assert!(gate.try_acquire_admin_bypass().is_none());
        assert_eq!(gate.snapshot().admin_active, 2);
        drop(admin1);
        drop(admin2);
        assert_eq!(gate.snapshot().admin_active, 0);

        // Strict FIFO release: t3 must wake before t4.
        drop(t1);
        assert!(t4_fut.as_mut().poll(&mut cx).is_pending());
        let t3 = t3_fut.await.expect("txn 3 wakes first");
        assert!(t3.wait() >= Duration::ZERO);
        drop(t2);
        let t4 = t4_fut.await.expect("txn 4 wakes second");
        drop(t3);
        drop(t4);

        let snap = gate.snapshot();
        assert_eq!((snap.active, snap.queued, snap.admin_active), (0, 0, 0));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn transaction_gate_eliminates_deadlock_under_64_concurrent_multistatement_txns() {
        // Holding the transaction permit across multiple statements inside a
        // transaction prevents admission-vs-lock-inversion deadlocks.
        let gate = TransactionAdmissionGate::new(4, 128, 2);
        let shared_row_lock = Arc::new(tokio::sync::Mutex::new(0u64));
        let mut tasks = Vec::new();
        for _ in 0..64 {
            let g = gate.clone();
            let row = Arc::clone(&shared_row_lock);
            tasks.push(tokio::spawn(async move {
                // Acquire transaction-grain permit BEFORE acquiring row lock.
                let _txn_permit = g.acquire().await.expect("admitted txn");
                let mut guard = row.lock().await;
                *guard += 1;
                tokio::task::yield_now().await;
                *guard += 1;
                drop(guard);
            }));
        }
        for t in tasks {
            t.await.expect("txn task");
        }
        assert_eq!(*shared_row_lock.lock().await, 128);
        let snap = gate.snapshot();
        assert_eq!((snap.active, snap.queued), (0, 0));
        assert_eq!(snap.admitted_total, 64);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn pre_auth_admission_caps_reconnect_storm_and_sheds_excess_cleanly() {
        let pre_auth = PreAuthAdmission::new(4, 8);
        let active_now = Arc::new(AtomicUsize::new(0));
        let peak_active = Arc::new(AtomicUsize::new(0));
        let barrier = Arc::new(Barrier::new(64));

        let mut tasks = Vec::new();
        for _ in 0..64 {
            let pa = pre_auth.clone();
            let cur = Arc::clone(&active_now);
            let peak = Arc::clone(&peak_active);
            let bar = Arc::clone(&barrier);
            tasks.push(tokio::spawn(async move {
                bar.wait().await;
                match pa.acquire().await {
                    Ok(permit) => {
                        let _ = permit.wait();
                        let now = cur.fetch_add(1, Ordering::SeqCst) + 1;
                        peak.fetch_max(now, Ordering::SeqCst);
                        tokio::time::sleep(Duration::from_millis(8)).await;
                        cur.fetch_sub(1, Ordering::SeqCst);
                        drop(permit);
                        true
                    }
                    Err(ExecutionAdmissionError::QueueFull) => false,
                    Err(other) => panic!("unexpected pre-auth error: {other:?}"),
                }
            }));
        }

        let mut admitted = 0usize;
        let mut shed = 0usize;
        for t in tasks {
            if t.await.expect("pre-auth task") {
                admitted += 1;
            } else {
                shed += 1;
            }
        }
        assert!(peak_active.load(Ordering::SeqCst) <= 4);
        assert!(admitted >= 4);
        assert!(
            shed > 0,
            "64-way storm over 4+8 gate must shed excess arrivals"
        );
        let snap = pre_auth.snapshot();
        assert_eq!((snap.active, snap.queued), (0, 0));
        assert_eq!(snap.shed_total as usize, shed);
        assert_eq!(snap.admitted_total as usize, admitted);
    }
}
