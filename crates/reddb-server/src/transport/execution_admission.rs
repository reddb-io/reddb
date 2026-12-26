//! Bounded admission for synchronous engine work reached from async transports.
//!
//! Connections remain cheap Tokio tasks. Requests that need the synchronous
//! engine acquire one execution permit, while excess admitted requests wait in
//! a bounded FIFO queue. The embedded API does not use this component: it is a
//! server-transport boundary, not an engine primitive.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use parking_lot::Mutex;
use tokio::runtime::Handle;
use tokio::sync::oneshot;

/// Independent rollback switch (`v1.62.12`) for the transport-wired
/// transaction-grain and pre-auth admission gates. Defaults to enabled (`false`);
/// setting `REDDB_DISABLE_EXECUTION_ADMISSION_GATE=1|true|yes|on` bypasses both
/// gates cleanly with a single relaxed atomic load on the hot path.
pub const DISABLE_EXECUTION_ADMISSION_GATE_ENV: &str = "REDDB_DISABLE_EXECUTION_ADMISSION_GATE";

#[inline]
pub(crate) fn parse_gate_disabled_flag(value: &str) -> bool {
    matches!(
        value.trim().to_ascii_lowercase().as_str(),
        "1" | "true" | "yes" | "on"
    )
}

/// Returns `true` when `REDDB_DISABLE_EXECUTION_ADMISSION_GATE` is explicitly
/// set to a truthy value (`1`, `true`, `yes`, `on`).
pub fn execution_admission_gate_disabled() -> bool {
    std::env::var(DISABLE_EXECUTION_ADMISSION_GATE_ENV)
        .map(|raw| parse_gate_disabled_flag(&raw))
        .unwrap_or(false)
}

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

/// Config key controlling the opt-in cap on concurrent analytics/bulk
/// executions (`0` = disabled / legacy `(active_max - 1).max(1)`).
pub const ANALYTICS_MAX_CONCURRENCY_CONFIG_KEY: &str =
    "runtime.execution_admission.analytics_max_concurrency";

/// Config key controlling the opt-in minimum number of execution slots reserved
/// for latency-sensitive OLTP requests (`0` = disabled / legacy 1-slot reserve).
pub const OLTP_RESERVED_SLOTS_CONFIG_KEY: &str = "runtime.execution_admission.oltp_reserved_slots";

/// Opt-in concurrency reserve policy for [`ExecutionAdmission`] (`B-84b`).
///
/// Strictly **default-OFF** (`0, 0`): when both fields are `0`, `ExecutionAdmission`
/// keeps its historical `(active_max - 1).max(1)` bulk limit with zero behavior change.
/// When enabled, analytics/bulk (`latency == false`) concurrency is bounded so OLTP
/// writes and point reads (`latency == true`) keep dedicated immediate capacity.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct AnalyticsReservePolicy {
    /// Explicit cap on concurrent non-latency (analytics/bulk) executions.
    /// `0` disables this cap.
    pub analytics_max_concurrency: usize,
    /// Explicit minimum slots reserved for latency-sensitive (OLTP) executions.
    /// `0` disables this explicit reserve (retaining the legacy 1-slot reserve
    /// when `active_max > 1`).
    pub oltp_reserved_slots: usize,
}

impl AnalyticsReservePolicy {
    pub const fn disabled() -> Self {
        Self {
            analytics_max_concurrency: 0,
            oltp_reserved_slots: 0,
        }
    }

    #[inline]
    pub const fn is_enabled(self) -> bool {
        self.analytics_max_concurrency > 0 || self.oltp_reserved_slots > 0
    }

    /// Validate that this policy is coherent for an admission gate of width `active_max`.
    pub fn validate_for_active_max(self, active_max: usize) -> Result<(), String> {
        if self.analytics_max_concurrency > active_max {
            return Err(format!(
                "{ANALYTICS_MAX_CONCURRENCY_CONFIG_KEY} ({}) exceeds execution admission active_max ({active_max})",
                self.analytics_max_concurrency
            ));
        }
        if self.oltp_reserved_slots > 0 && self.oltp_reserved_slots >= active_max {
            return Err(format!(
                "{OLTP_RESERVED_SLOTS_CONFIG_KEY} ({}) must be strictly less than execution admission active_max ({active_max}) so analytics retains at least 1 slot",
                self.oltp_reserved_slots
            ));
        }
        Ok(())
    }

    /// Clamp an active policy so it remains valid after resizing an admission
    /// gate down to a narrower `active_max` while preserving the opt-in posture.
    pub fn clamped_for_active_max(self, active_max: usize) -> Self {
        let analytics_max_concurrency = if self.analytics_max_concurrency > active_max {
            active_max
        } else {
            self.analytics_max_concurrency
        };
        let oltp_reserved_slots =
            if self.oltp_reserved_slots > 0 && self.oltp_reserved_slots >= active_max {
                active_max.saturating_sub(1)
            } else {
                self.oltp_reserved_slots
            };
        Self {
            analytics_max_concurrency,
            oltp_reserved_slots,
        }
    }

    /// Compute the effective upper bound on concurrent analytics/bulk executions.
    #[inline]
    pub fn effective_bulk_limit(self, active_max: usize) -> usize {
        let legacy = active_max.saturating_sub(1).max(1);
        if !self.is_enabled() {
            return legacy;
        }
        let mut cap = legacy;
        if self.oltp_reserved_slots > 0 {
            cap = cap.min(active_max.saturating_sub(self.oltp_reserved_slots).max(1));
        }
        if self.analytics_max_concurrency > 0 {
            cap = cap.min(self.analytics_max_concurrency).max(1);
        }
        cap
    }

    /// Parse a non-negative integer config value for admission reserve settings.
    pub fn parse_config_value(key: &str, value: &reddb_types::Value) -> Result<usize, String> {
        match value {
            reddb_types::Value::Integer(n) | reddb_types::Value::BigInt(n) => usize::try_from(*n)
                .map_err(|_| {
                    format!(
                        "invalid {key} '{n}': expected a non-negative integer within usize range"
                    )
                }),
            reddb_types::Value::UnsignedInteger(n) => usize::try_from(*n)
                .map_err(|_| format!("invalid {key} '{n}': value exceeds usize range")),
            reddb_types::Value::Text(raw) => {
                let trimmed = raw.trim();
                trimmed.parse::<usize>().map_err(|_| {
                    format!("invalid {key} '{trimmed}': expected a non-negative integer")
                })
            }
            other => Err(format!(
                "invalid {key} '{other}': expected a non-negative integer"
            )),
        }
    }
}

/// Phase-local per-class counters for [`ExecutionAdmission`] (`B-84b`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct AdmissionClassMetrics {
    pub active: usize,
    pub queued: usize,
    pub admitted_total: u64,
    pub queued_total: u64,
    pub rejected_total: u64,
    pub cancelled_total: u64,
    pub wait_us_total: u64,
    pub wait_us_max: u64,
}

/// Point-in-time snapshot of [`ExecutionAdmission`] class-level telemetry (`B-84b`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ExecutionAdmissionMetricsSnapshot {
    pub active_max: usize,
    pub queued_max: usize,
    pub effective_analytics_max: usize,
    pub policy: AnalyticsReservePolicy,
    pub oltp: AdmissionClassMetrics,
    pub analytics: AdmissionClassMetrics,
}

const WAITER_BIT: u64 = 1u64 << 32;
const ACTIVE_MASK: u64 = 0xFFFF_FFFF;

struct TxnGateInner {
    active_max: AtomicUsize,
    queued_max: AtomicUsize,
    admin_reserve: AtomicUsize,
    disabled: AtomicBool,
    /// Packed `(waiters: u32 << 32) | (active: u32)` for lock-free uncontended
    /// fast-path acquire & drop (zero mutex contention on happy path).
    fast_state: AtomicU64,
    admin_active: AtomicUsize,
    admitted_total: AtomicU64,
    rejected_total: AtomicU64,
    state: Mutex<TxnGateState>,
}

#[derive(Default)]
struct TxnGateState {
    next_id: u64,
    waiting: VecDeque<TxnWaiter>,
}

struct TxnWaiter {
    id: u64,
    started: Instant,
    tx: oneshot::Sender<TransactionPermit>,
}

/// FIFO transaction-grain admission gate (`Wave 5F-C` / `v1.62.12` wired).
///
/// Acquires one permit at transaction start (*before* MVCC snapshot or row/table
/// lock acquisition) and holds it until commit/rollback/disconnect so active
/// transactions can never deadlock behind newly arriving transactions waiting
/// on their locks. Dedicated `admin_reserve` slots guarantee health probes,
/// supervisors, and emergency operator queries bypass saturated tenant queues.
///
/// The uncontended fast path (`queued == 0 && active < active_max`) is 100%
/// lock-free via a packed `AtomicU64`, touching the mutex only when queueing or
/// waking FIFO waiters.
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
            .field("enabled", &self.is_enabled())
            .finish()
    }
}

/// Held for the full lifetime of an admitted transaction (from `BEGIN` before
/// snapshot/locks until `COMMIT`/`ROLLBACK`/disconnect).
#[derive(Debug)]
pub struct TransactionPermit {
    gate: TransactionAdmissionGate,
    admin_bypass: bool,
    armed: bool,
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

    #[inline]
    fn disarm_drop(&mut self) {
        self.armed = false;
    }
}

impl Drop for TransactionPermit {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        if self.admin_bypass {
            self.gate.inner.admin_active.fetch_sub(1, Ordering::Release);
            return;
        }
        loop {
            let cur = self.gate.inner.fast_state.load(Ordering::Acquire);
            let waiters = cur >> 32;
            if waiters > 0 {
                break;
            }
            debug_assert!((cur & ACTIVE_MASK) > 0);
            if self
                .gate
                .inner
                .fast_state
                .compare_exchange_weak(cur, cur - 1, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                return;
            }
        }
        let state = self.gate.inner.state.lock();
        self.gate.inner.fast_state.fetch_sub(1, Ordering::AcqRel);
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
            self.gate
                .inner
                .fast_state
                .fetch_sub(WAITER_BIT, Ordering::AcqRel);
            drop(state);
            drop(removed);
        }
    }
}

impl TransactionAdmissionGate {
    /// Construct a transaction-grain gate with explicit tenant active/queue
    /// bounds and a dedicated admin/health bypass reserve.
    pub fn new(active_max: usize, queued_max: usize, admin_reserve: usize) -> Self {
        Self::with_disabled(
            active_max,
            queued_max,
            admin_reserve,
            execution_admission_gate_disabled(),
        )
    }

    pub(crate) fn with_disabled(
        active_max: usize,
        queued_max: usize,
        admin_reserve: usize,
        disabled: bool,
    ) -> Self {
        Self {
            inner: Arc::new(TxnGateInner {
                active_max: AtomicUsize::new(active_max.max(1)),
                queued_max: AtomicUsize::new(queued_max),
                admin_reserve: AtomicUsize::new(admin_reserve.max(1)),
                disabled: AtomicBool::new(disabled),
                fast_state: AtomicU64::new(0),
                admin_active: AtomicUsize::new(0),
                admitted_total: AtomicU64::new(0),
                rejected_total: AtomicU64::new(0),
                state: Mutex::default(),
            }),
        }
    }

    /// Auto-size transaction-grain concurrency & admin bypass from
    /// [`crate::utils::AutoTuningPlan`] (`HardwareEnvelope`).
    pub(crate) fn from_tuning_plan(plan: &crate::utils::AutoTuningPlan) -> Self {
        let extra = plan.write_execution_workers.min(
            plan.http_max_handlers
                .saturating_sub(plan.io_execution_workers.max(1)),
        );
        let active_max = plan.io_execution_workers.clamp(8, 128) + extra;
        let queued_max = plan.http_max_handlers.saturating_mul(2).clamp(32, 1024);
        let admin_reserve = (plan.tokio_workers / 2).clamp(4, 8);
        Self::new(active_max, queued_max, admin_reserve)
    }

    /// Returns `true` when the gate is active (not bypassed via rollback env).
    #[inline]
    pub fn is_enabled(&self) -> bool {
        !self.inner.disabled.load(Ordering::Relaxed)
    }

    /// Enable or disable gate enforcement live (used by tests verifying the
    /// `REDDB_DISABLE_EXECUTION_ADMISSION_GATE` rollback path without mutating
    /// process-global environment variables).
    pub(crate) fn set_disabled(&self, disabled: bool) {
        self.inner.disabled.store(disabled, Ordering::Release);
    }

    /// Reconfigure tenant/queue/admin bounds live (waking FIFO waiters if
    /// capacity increased).
    pub(crate) fn reconfigure(&self, active_max: usize, queued_max: usize, admin_reserve: usize) {
        let state = self.inner.state.lock();
        self.inner
            .active_max
            .store(active_max.max(1), Ordering::Release);
        self.inner.queued_max.store(queued_max, Ordering::Release);
        self.inner
            .admin_reserve
            .store(admin_reserve.max(1), Ordering::Release);
        self.wake_next_fifo(state);
    }

    /// Record a rejection caused by a caller-side admission wait timeout.
    pub(crate) fn record_timeout_rejection(&self) {
        self.inner.rejected_total.fetch_add(1, Ordering::Relaxed);
    }

    /// Non-blocking attempt to acquire a tenant transaction permit (lock-free).
    pub fn try_acquire(&self) -> Option<TransactionPermit> {
        let active_max = self.inner.active_max.load(Ordering::Acquire);
        loop {
            let cur = self.inner.fast_state.load(Ordering::Acquire);
            let active = (cur & ACTIVE_MASK) as usize;
            let waiters = cur >> 32;
            if waiters != 0 || active >= active_max {
                return None;
            }
            if self
                .inner
                .fast_state
                .compare_exchange_weak(cur, cur + 1, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                self.inner.admitted_total.fetch_add(1, Ordering::Relaxed);
                return Some(TransactionPermit {
                    gate: self.clone(),
                    admin_bypass: false,
                    armed: true,
                    wait: Duration::ZERO,
                });
            }
        }
    }

    /// Acquire a tenant transaction permit when enabled, or return `Ok(None)`
    /// immediately with zero contention when bypassed via
    /// `REDDB_DISABLE_EXECUTION_ADMISSION_GATE=1`.
    pub async fn acquire_if_enabled(
        &self,
    ) -> Result<Option<TransactionPermit>, ExecutionAdmissionError> {
        if !self.is_enabled() {
            return Ok(None);
        }
        self.acquire().await.map(Some)
    }

    /// Acquire a tenant transaction permit in strict FIFO order. Rejects
    /// immediately with [`ExecutionAdmissionError::QueueFull`] when the bounded
    /// queue is saturated.
    pub async fn acquire(&self) -> Result<TransactionPermit, ExecutionAdmissionError> {
        if let Some(permit) = self.try_acquire() {
            return Ok(permit);
        }
        let (rx, mut guard) = {
            let mut state = self.inner.state.lock();
            let active_max = self.inner.active_max.load(Ordering::Acquire);
            if state.waiting.is_empty() {
                loop {
                    let cur = self.inner.fast_state.load(Ordering::Acquire);
                    let active = (cur & ACTIVE_MASK) as usize;
                    if active >= active_max {
                        break;
                    }
                    if self
                        .inner
                        .fast_state
                        .compare_exchange_weak(cur, cur + 1, Ordering::AcqRel, Ordering::Acquire)
                        .is_ok()
                    {
                        self.inner.admitted_total.fetch_add(1, Ordering::Relaxed);
                        return Ok(TransactionPermit {
                            gate: self.clone(),
                            admin_bypass: false,
                            armed: true,
                            wait: Duration::ZERO,
                        });
                    }
                }
            }
            let queued_max = self.inner.queued_max.load(Ordering::Acquire);
            if state.waiting.len() >= queued_max {
                self.inner.rejected_total.fetch_add(1, Ordering::Relaxed);
                return Err(ExecutionAdmissionError::QueueFull);
            }
            // Publish our waiter increment before checking whether an active
            // slot freed concurrently. Any concurrent Drop that observes
            // `waiters > 0` must acquire `state.lock()` before deciding.
            let prev = self
                .inner
                .fast_state
                .fetch_add(WAITER_BIT, Ordering::AcqRel);
            let prev_active = (prev & ACTIVE_MASK) as usize;
            if state.waiting.is_empty() && prev_active < active_max {
                // Convert our +1 waiter directly into +1 active: net -(1<<32)+1.
                self.inner
                    .fast_state
                    .fetch_sub(WAITER_BIT - 1, Ordering::AcqRel);
                self.inner.admitted_total.fetch_add(1, Ordering::Relaxed);
                return Ok(TransactionPermit {
                    gate: self.clone(),
                    admin_bypass: false,
                    armed: true,
                    wait: Duration::ZERO,
                });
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
    /// waiting behind saturated tenant transactions (lock-free).
    pub fn try_acquire_admin_bypass(&self) -> Option<TransactionPermit> {
        let reserve = self.inner.admin_reserve.load(Ordering::Acquire);
        loop {
            let cur = self.inner.admin_active.load(Ordering::Acquire);
            if cur >= reserve {
                self.inner.rejected_total.fetch_add(1, Ordering::Relaxed);
                return None;
            }
            if self
                .inner
                .admin_active
                .compare_exchange_weak(cur, cur + 1, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                self.inner.admitted_total.fetch_add(1, Ordering::Relaxed);
                return Some(TransactionPermit {
                    gate: self.clone(),
                    admin_bypass: true,
                    armed: true,
                    wait: Duration::ZERO,
                });
            }
        }
    }

    /// Acquire a reserved admin/health bypass permit when the gate is enabled,
    /// or return `Ok(None)` when bypassed via rollback switch.
    pub fn try_acquire_admin_bypass_if_enabled(
        &self,
    ) -> Result<Option<TransactionPermit>, ExecutionAdmissionError> {
        if !self.is_enabled() {
            return Ok(None);
        }
        self.try_acquire_admin_bypass()
            .map(Some)
            .ok_or(ExecutionAdmissionError::QueueFull)
    }

    /// Lock-free point-in-time snapshot of transaction-grain admission pressure.
    pub fn snapshot(&self) -> TransactionAdmissionSnapshot {
        let cur = self.inner.fast_state.load(Ordering::Acquire);
        TransactionAdmissionSnapshot {
            active: (cur & ACTIVE_MASK) as usize,
            active_max: self.inner.active_max.load(Ordering::Acquire),
            queued: (cur >> 32) as usize,
            queued_max: self.inner.queued_max.load(Ordering::Acquire),
            admin_active: self.inner.admin_active.load(Ordering::Acquire),
            admin_reserve: self.inner.admin_reserve.load(Ordering::Acquire),
            admitted_total: self.inner.admitted_total.load(Ordering::Relaxed),
            rejected_total: self.inner.rejected_total.load(Ordering::Relaxed),
        }
    }

    fn wake_next_fifo<'a>(&'a self, mut state: parking_lot::MutexGuard<'a, TxnGateState>) {
        loop {
            let active_max = self.inner.active_max.load(Ordering::Acquire);
            let cur = self.inner.fast_state.load(Ordering::Acquire);
            let active = (cur & ACTIVE_MASK) as usize;
            if active >= active_max {
                return;
            }
            let Some(waiter) = state.waiting.pop_front() else {
                return;
            };
            if waiter.tx.is_closed() {
                self.inner
                    .fast_state
                    .fetch_sub(WAITER_BIT, Ordering::AcqRel);
                continue;
            }
            // Atomically transfer 1 waiter -> 1 active: net -(1<<32)+1.
            self.inner
                .fast_state
                .fetch_sub(WAITER_BIT - 1, Ordering::AcqRel);
            let permit = TransactionPermit {
                gate: self.clone(),
                admin_bypass: false,
                armed: true,
                wait: waiter.started.elapsed(),
            };
            drop(state);
            match waiter.tx.send(permit) {
                Ok(()) => {
                    self.inner.admitted_total.fetch_add(1, Ordering::Relaxed);
                    state = self.inner.state.lock();
                    if state.waiting.is_empty() {
                        return;
                    }
                }
                Err(mut unsent) => {
                    unsent.disarm_drop();
                    self.inner.fast_state.fetch_sub(1, Ordering::AcqRel);
                    state = self.inner.state.lock();
                }
            }
        }
    }
}

struct PreAuthInner {
    active_max: AtomicUsize,
    queued_max: AtomicUsize,
    disabled: AtomicBool,
    fast_state: AtomicU64,
    admitted_total: AtomicU64,
    shed_total: AtomicU64,
    state: Mutex<PreAuthState>,
}

#[derive(Default)]
struct PreAuthState {
    next_id: u64,
    waiting: VecDeque<PreAuthWaiter>,
}

struct PreAuthWaiter {
    id: u64,
    started: Instant,
    tx: oneshot::Sender<PreAuthPermit>,
}

/// Bounded FIFO pre-auth handshake admission shield (`Wave 5F-C` / `v1.62.12` wired).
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
            .field("enabled", &self.is_enabled())
            .finish()
    }
}

/// Held during one in-flight pre-auth handshake; dropped once authentication
/// succeeds or fails.
#[derive(Debug)]
pub struct PreAuthPermit {
    admission: PreAuthAdmission,
    armed: bool,
    wait: Duration,
}

impl PreAuthPermit {
    /// Time spent waiting in the bounded pre-auth handshake queue.
    #[inline]
    pub fn wait(&self) -> Duration {
        self.wait
    }

    #[inline]
    fn disarm_drop(&mut self) {
        self.armed = false;
    }
}

impl Drop for PreAuthPermit {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        loop {
            let cur = self.admission.inner.fast_state.load(Ordering::Acquire);
            let waiters = cur >> 32;
            if waiters > 0 {
                break;
            }
            debug_assert!((cur & ACTIVE_MASK) > 0);
            if self
                .admission
                .inner
                .fast_state
                .compare_exchange_weak(cur, cur - 1, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                return;
            }
        }
        let state = self.admission.inner.state.lock();
        self.admission
            .inner
            .fast_state
            .fetch_sub(1, Ordering::AcqRel);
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
            self.admission
                .inner
                .fast_state
                .fetch_sub(WAITER_BIT, Ordering::AcqRel);
            drop(state);
            drop(removed);
        }
    }
}

impl PreAuthAdmission {
    /// Create a bounded pre-auth handshake gate.
    pub fn new(active_max: usize, queued_max: usize) -> Self {
        Self::with_disabled(active_max, queued_max, execution_admission_gate_disabled())
    }

    pub(crate) fn with_disabled(active_max: usize, queued_max: usize, disabled: bool) -> Self {
        Self {
            inner: Arc::new(PreAuthInner {
                active_max: AtomicUsize::new(active_max.max(1)),
                queued_max: AtomicUsize::new(queued_max),
                disabled: AtomicBool::new(disabled),
                fast_state: AtomicU64::new(0),
                admitted_total: AtomicU64::new(0),
                shed_total: AtomicU64::new(0),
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

    /// Returns `true` when pre-auth storm shielding is active.
    #[inline]
    pub fn is_enabled(&self) -> bool {
        !self.inner.disabled.load(Ordering::Relaxed)
    }

    /// Toggle bypass mode live (used for deterministic rollback testing).
    pub(crate) fn set_disabled(&self, disabled: bool) {
        self.inner.disabled.store(disabled, Ordering::Release);
    }

    /// Reconfigure pre-auth bounds live.
    pub(crate) fn reconfigure(&self, active_max: usize, queued_max: usize) {
        let state = self.inner.state.lock();
        self.inner
            .active_max
            .store(active_max.max(1), Ordering::Release);
        self.inner.queued_max.store(queued_max, Ordering::Release);
        self.wake_next_fifo(state);
    }

    /// Record a shed handshake caused by a caller-side admission timeout.
    pub(crate) fn record_timeout_shed(&self) {
        self.inner.shed_total.fetch_add(1, Ordering::Relaxed);
    }

    /// Non-blocking attempt to acquire a pre-auth handshake slot (lock-free).
    pub fn try_acquire(&self) -> Option<PreAuthPermit> {
        let active_max = self.inner.active_max.load(Ordering::Acquire);
        loop {
            let cur = self.inner.fast_state.load(Ordering::Acquire);
            let active = (cur & ACTIVE_MASK) as usize;
            let waiters = cur >> 32;
            if waiters != 0 || active >= active_max {
                return None;
            }
            if self
                .inner
                .fast_state
                .compare_exchange_weak(cur, cur + 1, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                self.inner.admitted_total.fetch_add(1, Ordering::Relaxed);
                return Some(PreAuthPermit {
                    admission: self.clone(),
                    armed: true,
                    wait: Duration::ZERO,
                });
            }
        }
    }

    /// Acquire a pre-auth handshake slot when enabled, or return `Ok(None)`
    /// immediately when bypassed via `REDDB_DISABLE_EXECUTION_ADMISSION_GATE=1`.
    pub async fn acquire_if_enabled(
        &self,
    ) -> Result<Option<PreAuthPermit>, ExecutionAdmissionError> {
        if !self.is_enabled() {
            return Ok(None);
        }
        self.acquire().await.map(Some)
    }

    /// Acquire a pre-auth handshake slot in FIFO order, immediately shedding
    /// excess storm arrivals with [`ExecutionAdmissionError::QueueFull`].
    pub async fn acquire(&self) -> Result<PreAuthPermit, ExecutionAdmissionError> {
        if let Some(permit) = self.try_acquire() {
            return Ok(permit);
        }
        let (rx, mut guard) = {
            let mut state = self.inner.state.lock();
            let active_max = self.inner.active_max.load(Ordering::Acquire);
            if state.waiting.is_empty() {
                loop {
                    let cur = self.inner.fast_state.load(Ordering::Acquire);
                    let active = (cur & ACTIVE_MASK) as usize;
                    if active >= active_max {
                        break;
                    }
                    if self
                        .inner
                        .fast_state
                        .compare_exchange_weak(cur, cur + 1, Ordering::AcqRel, Ordering::Acquire)
                        .is_ok()
                    {
                        self.inner.admitted_total.fetch_add(1, Ordering::Relaxed);
                        return Ok(PreAuthPermit {
                            admission: self.clone(),
                            armed: true,
                            wait: Duration::ZERO,
                        });
                    }
                }
            }
            let queued_max = self.inner.queued_max.load(Ordering::Acquire);
            if state.waiting.len() >= queued_max {
                self.inner.shed_total.fetch_add(1, Ordering::Relaxed);
                return Err(ExecutionAdmissionError::QueueFull);
            }
            let prev = self
                .inner
                .fast_state
                .fetch_add(WAITER_BIT, Ordering::AcqRel);
            let prev_active = (prev & ACTIVE_MASK) as usize;
            if state.waiting.is_empty() && prev_active < active_max {
                self.inner
                    .fast_state
                    .fetch_sub(WAITER_BIT - 1, Ordering::AcqRel);
                self.inner.admitted_total.fetch_add(1, Ordering::Relaxed);
                return Ok(PreAuthPermit {
                    admission: self.clone(),
                    armed: true,
                    wait: Duration::ZERO,
                });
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

    /// Lock-free point-in-time snapshot of pre-auth storm shielding.
    pub fn snapshot(&self) -> PreAuthAdmissionSnapshot {
        let cur = self.inner.fast_state.load(Ordering::Acquire);
        PreAuthAdmissionSnapshot {
            active: (cur & ACTIVE_MASK) as usize,
            active_max: self.inner.active_max.load(Ordering::Acquire),
            queued: (cur >> 32) as usize,
            queued_max: self.inner.queued_max.load(Ordering::Acquire),
            admitted_total: self.inner.admitted_total.load(Ordering::Relaxed),
            shed_total: self.inner.shed_total.load(Ordering::Relaxed),
        }
    }

    fn wake_next_fifo<'a>(&'a self, mut state: parking_lot::MutexGuard<'a, PreAuthState>) {
        loop {
            let active_max = self.inner.active_max.load(Ordering::Acquire);
            let cur = self.inner.fast_state.load(Ordering::Acquire);
            let active = (cur & ACTIVE_MASK) as usize;
            if active >= active_max {
                return;
            }
            let Some(waiter) = state.waiting.pop_front() else {
                return;
            };
            if waiter.tx.is_closed() {
                self.inner
                    .fast_state
                    .fetch_sub(WAITER_BIT, Ordering::AcqRel);
                continue;
            }
            self.inner
                .fast_state
                .fetch_sub(WAITER_BIT - 1, Ordering::AcqRel);
            let permit = PreAuthPermit {
                admission: self.clone(),
                armed: true,
                wait: waiter.started.elapsed(),
            };
            drop(state);
            match waiter.tx.send(permit) {
                Ok(()) => {
                    self.inner.admitted_total.fetch_add(1, Ordering::Relaxed);
                    state = self.inner.state.lock();
                    if state.waiting.is_empty() {
                        return;
                    }
                }
                Err(mut unsent) => {
                    unsent.disarm_drop();
                    self.inner.fast_state.fetch_sub(1, Ordering::AcqRel);
                    state = self.inner.state.lock();
                }
            }
        }
    }
}

const EXEC_ACTIVE_MASK: u64 = 0x000F_FFFF;
const EXEC_BULK_SHIFT: u32 = 20;
const EXEC_BULK_MASK: u64 = 0x000F_FFFF;
const EXEC_WAITING_SHIFT: u32 = 40;
const EXEC_WAITING_ONE: u64 = 1u64 << EXEC_WAITING_SHIFT;

#[cfg(target_pointer_width = "64")]
const ADMISSION_STAT_STRIPES: usize = 64;
#[cfg(not(target_pointer_width = "64"))]
const ADMISSION_STAT_STRIPES: usize = 1;

static NEXT_ADMISSION_STAT_STRIPE: AtomicUsize = AtomicUsize::new(0);

#[inline]
fn current_admission_stat_stripe() -> usize {
    if ADMISSION_STAT_STRIPES == 1 {
        0
    } else {
        thread_local! {
            static STRIPE: usize = NEXT_ADMISSION_STAT_STRIPE
                .fetch_add(1, Ordering::Relaxed)
                & (ADMISSION_STAT_STRIPES - 1);
        }
        STRIPE.with(|&idx| idx)
    }
}

#[repr(align(128))]
struct PaddedAtomicU64(AtomicU64);

impl PaddedAtomicU64 {
    const fn new(v: u64) -> Self {
        Self(AtomicU64::new(v))
    }
}

#[repr(align(128))]
struct PaddedAtomicUsize(AtomicUsize);

impl PaddedAtomicUsize {
    const fn new(v: usize) -> Self {
        Self(AtomicUsize::new(v))
    }
}

#[repr(align(128))]
struct AdmitStatStripe {
    oltp_admitted: AtomicU64,
    analytics_admitted: AtomicU64,
}

impl AdmitStatStripe {
    const fn new() -> Self {
        Self {
            oltp_admitted: AtomicU64::new(0),
            analytics_admitted: AtomicU64::new(0),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Work {
    Bulk,
    Short,
    Write,
}

struct Inner {
    active_max: usize,
    write_max: usize,
    write_state: PaddedAtomicU64,
    queued_max: usize,
    /// Packed `(waiting: u24 << 40) | (bulk_active: u20 << 20) | (active: u20)`
    /// on a dedicated 128-byte cache line for lock-free uncontended
    /// `try_acquire_classified` and `ExecutionPermit::drop` (`B-105`).
    fast_state: PaddedAtomicU64,
    /// Lock-free mirror of `state.reserve_policy.effective_bulk_limit(active_max)`,
    /// updated under `state.lock()` on every policy change (`B-84b` / `B-105`).
    effective_bulk_limit: PaddedAtomicUsize,
    /// Slots of statements that wait for another client ([`LentSlot`]). Both
    /// limits are higher by as many.
    lent: PaddedAtomicUsize,
    /// Thread-striped immediate-admission counters eliminating cross-core MESI
    /// bouncing on uncontended point-read bursts (`B-105`). Heap-boxed so
    /// `ExecutionAdmission::new` keeps a tiny debug stack frame.
    admit_stripes: Box<[AdmitStatStripe]>,
    txn_gate: TransactionAdmissionGate,
    pre_auth: PreAuthAdmission,
    state: Mutex<State>,
    dashboard_dedupe: parking_lot::RwLock<
        Option<Arc<crate::runtime::query_exec::dashboard_dedupe::DashboardDedupeCoordinator>>,
    >,
}

#[derive(Default)]
struct ClassCounters {
    admitted_total: u64,
    queued_total: u64,
    rejected_total: u64,
    cancelled_total: u64,
    wait_us_total: u64,
    wait_us_max: u64,
}

impl ClassCounters {
    #[inline]
    fn record_admitted(&mut self, wait: Duration) {
        self.admitted_total = self.admitted_total.saturating_add(1);
        let wait_us = u64::try_from(wait.as_micros()).unwrap_or(u64::MAX);
        self.wait_us_total = self.wait_us_total.saturating_add(wait_us);
        if wait_us > self.wait_us_max {
            self.wait_us_max = wait_us;
        }
    }

    fn reset(&mut self) {
        *self = Self::default();
    }
}

#[derive(Default)]
struct State {
    bulk_waiting: usize,
    writes_waiting: usize,
    next_id: u64,
    waiting: VecDeque<Waiter>,
    // Workers starting or returning for another job. They hold no execution permit.
    picking: usize,
    reserve_policy: AnalyticsReservePolicy,
    oltp_counters: ClassCounters,
    analytics_counters: ClassCounters,
}

struct Waiter {
    id: u64,
    latency: bool,
    write: bool,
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
    write_slot: bool,
    #[cfg(test)]
    scheduled_at: Instant,
    wait: Duration,
}

impl ExecutionPermit {
    pub(crate) fn wait(&self) -> Duration {
        self.wait
    }

    /// Original arrival/scheduling timestamp preserved across queue wait and wakeup.
    #[cfg(test)]
    #[inline]
    pub(crate) fn scheduled_at(&self) -> Instant {
        self.scheduled_at
    }

    /// Returns `true` for latency-sensitive (OLTP) permits and `false` for analytics/bulk.
    #[cfg(test)]
    #[inline]
    pub(crate) fn is_latency(&self) -> bool {
        self.latency
    }
}

impl Drop for ExecutionPermit {
    fn drop(&mut self) {
        if self.write_slot {
            let inner = &self.admission.inner;
            let before = inner.write_state.0.fetch_sub(1, Ordering::AcqRel);
            debug_assert!(before & ACTIVE_MASK > 0);
            if before >= WAITER_BIT {
                self.admission.progress(inner.state.lock());
            }
            return;
        }
        let delta = ExecutionAdmission::permit_delta(self.latency);
        if !self.blocking {
            loop {
                let cur = self.admission.inner.fast_state.0.load(Ordering::Acquire);
                if (cur >> EXEC_WAITING_SHIFT) != 0 {
                    break;
                }
                debug_assert!((cur & EXEC_ACTIVE_MASK) > 0);
                debug_assert!(self.latency || ((cur >> EXEC_BULK_SHIFT) & EXEC_BULK_MASK) > 0);
                if self
                    .admission
                    .inner
                    .fast_state
                    .0
                    .compare_exchange_weak(cur, cur - delta, Ordering::AcqRel, Ordering::Acquire)
                    .is_ok()
                {
                    return;
                }
            }
        }
        let mut state = self.admission.inner.state.lock();
        let prev = self
            .admission
            .inner
            .fast_state
            .0
            .fetch_sub(delta, Ordering::AcqRel);
        debug_assert!((prev & EXEC_ACTIVE_MASK) > 0);
        debug_assert!(self.latency || ((prev >> EXEC_BULK_SHIFT) & EXEC_BULK_MASK) > 0);
        if self.blocking {
            state.picking += 1;
        }
        self.admission.progress(state);
    }
}

/// While it exists, one more statement can run. For a statement that waits
/// until another client ends its transaction: with all slots taken by such
/// waits, that client could not run the statement that ends them (B-1022).
pub(crate) struct LentSlot(ExecutionAdmission);

impl Drop for LentSlot {
    fn drop(&mut self) {
        self.0.inner.lent.0.fetch_sub(1, Ordering::AcqRel);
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
        let removed = self.admission.remove(&mut state, index);
        self.admission
            .inner
            .fast_state
            .0
            .fetch_sub(EXEC_WAITING_ONE, Ordering::AcqRel);
        if removed.latency {
            state.oltp_counters.cancelled_total =
                state.oltp_counters.cancelled_total.saturating_add(1);
        } else {
            state.analytics_counters.cancelled_total =
                state.analytics_counters.cancelled_total.saturating_add(1);
        }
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

#[derive(Clone)]
pub(crate) struct ExecutionAdmission {
    inner: Arc<Inner>,
}

impl std::fmt::Debug for ExecutionAdmission {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ExecutionAdmission")
            .field("active_max", &self.active_max_with_writes())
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
        assert!(
            active <= EXEC_ACTIVE_MASK as usize,
            "execution admission active_max exceeds packed fast-state width"
        );
        let initial_bulk_limit = AnalyticsReservePolicy::disabled().effective_bulk_limit(active);
        Self {
            inner: Arc::new(Inner {
                active_max: active,
                write_max: plan.write_execution_workers.min(queued),
                write_state: PaddedAtomicU64::new(0),
                queued_max: queued,
                fast_state: PaddedAtomicU64::new(0),
                effective_bulk_limit: PaddedAtomicUsize::new(initial_bulk_limit),
                lent: PaddedAtomicUsize::new(0),
                admit_stripes: (0..ADMISSION_STAT_STRIPES)
                    .map(|_| AdmitStatStripe::new())
                    .collect::<Vec<_>>()
                    .into_boxed_slice(),
                txn_gate: TransactionAdmissionGate::from_tuning_plan(plan),
                pre_auth: PreAuthAdmission::from_tuning_plan(plan),
                state: Mutex::default(),
                dashboard_dedupe: parking_lot::RwLock::new(None),
            }),
        }
    }

    pub(crate) fn new(active_max: usize, queued_max: usize) -> Self {
        Self::with_write_slots(active_max, queued_max, 0)
    }

    pub(crate) fn with_write_slots(active_max: usize, queued_max: usize, write_max: usize) -> Self {
        let write_max = write_max.min(queued_max);
        assert!(
            active_max > 0,
            "execution admission active_max must be positive"
        );
        assert!(
            active_max <= EXEC_ACTIVE_MASK as usize,
            "execution admission active_max exceeds packed fast-state width"
        );
        let txn_active = active_max.saturating_add(write_max).max(8);
        let txn_queued = queued_max.max(active_max.max(8).saturating_mul(2));
        let pre_auth_active = active_max.clamp(4, 64);
        let pre_auth_queued = queued_max.max(pre_auth_active.saturating_mul(2));
        let initial_bulk_limit =
            AnalyticsReservePolicy::disabled().effective_bulk_limit(active_max);
        Self {
            inner: Arc::new(Inner {
                active_max,
                write_max,
                write_state: PaddedAtomicU64::new(0),
                queued_max,
                fast_state: PaddedAtomicU64::new(0),
                effective_bulk_limit: PaddedAtomicUsize::new(initial_bulk_limit),
                lent: PaddedAtomicUsize::new(0),
                admit_stripes: (0..ADMISSION_STAT_STRIPES)
                    .map(|_| AdmitStatStripe::new())
                    .collect::<Vec<_>>()
                    .into_boxed_slice(),
                txn_gate: TransactionAdmissionGate::new(txn_active, txn_queued, 4),
                pre_auth: PreAuthAdmission::new(pre_auth_active, pre_auth_queued),
                state: Mutex::default(),
                dashboard_dedupe: parking_lot::RwLock::new(None),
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

    /// Toggle the `REDDB_DISABLE_EXECUTION_ADMISSION_GATE` rollback bypass live
    /// on both the transaction-grain and pre-auth gates.
    pub(crate) fn set_gate_disabled(&self, disabled: bool) {
        self.inner.txn_gate.set_disabled(disabled);
        self.inner.pre_auth.set_disabled(disabled);
    }

    /// Attach this runtime's opt-in `B-84a` same-cut dashboard aggregate dedupe
    /// coordinator so `/metrics` reflects its live mode and counters.
    pub(crate) fn attach_dashboard_dedupe(
        &self,
        coordinator: Arc<crate::runtime::query_exec::dashboard_dedupe::DashboardDedupeCoordinator>,
    ) {
        *self.inner.dashboard_dedupe.write() = Some(coordinator);
    }

    /// Return the currently attached `B-84a` dashboard dedupe coordinator, if any.
    pub(crate) fn dashboard_dedupe(
        &self,
    ) -> Option<Arc<crate::runtime::query_exec::dashboard_dedupe::DashboardDedupeCoordinator>> {
        self.inner.dashboard_dedupe.read().clone()
    }

    /// Snapshot of both transaction-grain and pre-auth admission shields.
    pub(crate) fn shield_snapshot(&self) -> AdmissionShieldSnapshot {
        AdmissionShieldSnapshot {
            transaction: self.transaction_gate().snapshot(),
            pre_auth: self.pre_auth().snapshot(),
        }
    }

    /// Render live transport admission gate metrics (`v1.62.12`) for `/metrics`
    /// without duplicating the `reddb_admission_txn_{active,limit,queued,
    /// admin_active,rejected_total}` and `reddb_admission_pre_auth_{active,
    /// queued,shed_total}` series already emitted by `resource_metrics.rs`.
    pub(crate) fn render_gate_metrics(&self, body: &mut String) {
        use std::fmt::Write as _;
        let txn = self.transaction_gate().snapshot();
        let pre_auth = self.pre_auth().snapshot();
        let enabled = usize::from(self.transaction_gate().is_enabled());
        let inflight = txn.active.saturating_add(txn.admin_active);

        let _ = writeln!(
            body,
            "# HELP reddb_execution_admission_gate_enabled 1 when the transport transaction/pre-auth admission gate is active, 0 when bypassed via REDDB_DISABLE_EXECUTION_ADMISSION_GATE."
        );
        let _ = writeln!(body, "# TYPE reddb_execution_admission_gate_enabled gauge");
        let _ = writeln!(body, "reddb_execution_admission_gate_enabled {enabled}");

        let _ = writeln!(
            body,
            "# HELP reddb_execution_admission_inflight Live client queries and transactions currently holding a transport admission gate permit (tenant + admin bypass)."
        );
        let _ = writeln!(body, "# TYPE reddb_execution_admission_inflight gauge");
        let _ = writeln!(body, "reddb_execution_admission_inflight {inflight}");

        let _ = writeln!(
            body,
            "# HELP reddb_execution_admission_admitted_total Cumulative client queries and transactions admitted through the transport admission gate."
        );
        let _ = writeln!(
            body,
            "# TYPE reddb_execution_admission_admitted_total counter"
        );
        let _ = writeln!(
            body,
            "reddb_execution_admission_admitted_total {}",
            txn.admitted_total
        );

        let _ = writeln!(
            body,
            "# HELP reddb_execution_admission_rejected_total Cumulative client queries and transactions rejected by the transport admission gate due to saturation."
        );
        let _ = writeln!(
            body,
            "# TYPE reddb_execution_admission_rejected_total counter"
        );
        let _ = writeln!(
            body,
            "reddb_execution_admission_rejected_total {}",
            txn.rejected_total
        );

        let _ = writeln!(
            body,
            "# HELP reddb_admission_txn_admitted_total Cumulative tenant and admin transactions admitted through TransactionAdmissionGate."
        );
        let _ = writeln!(body, "# TYPE reddb_admission_txn_admitted_total counter");
        let _ = writeln!(
            body,
            "reddb_admission_txn_admitted_total {}",
            txn.admitted_total
        );

        let _ = writeln!(
            body,
            "# HELP reddb_admission_pre_auth_admitted_total Cumulative pre-auth handshakes admitted through PreAuthAdmission."
        );
        let _ = writeln!(
            body,
            "# TYPE reddb_admission_pre_auth_admitted_total counter"
        );
        let _ = writeln!(
            body,
            "reddb_admission_pre_auth_admitted_total {}",
            pre_auth.admitted_total
        );

        let snap = self.metrics_snapshot();
        let reserve_enabled = usize::from(snap.policy.is_enabled());
        let _ = writeln!(
            body,
            "# HELP reddb_execution_admission_analytics_reserve_enabled 1 when opt-in analytics concurrency reserve is enabled, 0 when off (legacy default)."
        );
        let _ = writeln!(
            body,
            "# TYPE reddb_execution_admission_analytics_reserve_enabled gauge"
        );
        let _ = writeln!(
            body,
            "reddb_execution_admission_analytics_reserve_enabled {reserve_enabled}"
        );

        let _ = writeln!(
            body,
            "# HELP reddb_execution_admission_analytics_max_concurrency_effective Effective concurrent slot cap for analytics/bulk executions."
        );
        let _ = writeln!(
            body,
            "# TYPE reddb_execution_admission_analytics_max_concurrency_effective gauge"
        );
        let _ = writeln!(
            body,
            "reddb_execution_admission_analytics_max_concurrency_effective {}",
            snap.effective_analytics_max
        );

        let _ = writeln!(
            body,
            "# HELP reddb_execution_admission_analytics_max_concurrency_config Configured opt-in analytics max concurrency (0 = off)."
        );
        let _ = writeln!(
            body,
            "# TYPE reddb_execution_admission_analytics_max_concurrency_config gauge"
        );
        let _ = writeln!(
            body,
            "reddb_execution_admission_analytics_max_concurrency_config {}",
            snap.policy.analytics_max_concurrency
        );

        let _ = writeln!(
            body,
            "# HELP reddb_execution_admission_oltp_reserved_slots_config Configured opt-in OLTP reserved slots (0 = off)."
        );
        let _ = writeln!(
            body,
            "# TYPE reddb_execution_admission_oltp_reserved_slots_config gauge"
        );
        let _ = writeln!(
            body,
            "reddb_execution_admission_oltp_reserved_slots_config {}",
            snap.policy.oltp_reserved_slots
        );

        let _ = writeln!(
            body,
            "# HELP reddb_execution_admission_class_active Active execution permits by workload class."
        );
        let _ = writeln!(body, "# TYPE reddb_execution_admission_class_active gauge");
        let _ = writeln!(
            body,
            "reddb_execution_admission_class_active{{class=\"oltp\"}} {}",
            snap.oltp.active
        );
        let _ = writeln!(
            body,
            "reddb_execution_admission_class_active{{class=\"analytics\"}} {}",
            snap.analytics.active
        );

        let _ = writeln!(
            body,
            "# HELP reddb_execution_admission_class_queued Queued execution waiters by workload class."
        );
        let _ = writeln!(body, "# TYPE reddb_execution_admission_class_queued gauge");
        let _ = writeln!(
            body,
            "reddb_execution_admission_class_queued{{class=\"oltp\"}} {}",
            snap.oltp.queued
        );
        let _ = writeln!(
            body,
            "reddb_execution_admission_class_queued{{class=\"analytics\"}} {}",
            snap.analytics.queued
        );

        let _ = writeln!(
            body,
            "# HELP reddb_execution_admission_class_admitted_total Cumulative admitted executions by workload class."
        );
        let _ = writeln!(
            body,
            "# TYPE reddb_execution_admission_class_admitted_total counter"
        );
        let _ = writeln!(
            body,
            "reddb_execution_admission_class_admitted_total{{class=\"oltp\"}} {}",
            snap.oltp.admitted_total
        );
        let _ = writeln!(
            body,
            "reddb_execution_admission_class_admitted_total{{class=\"analytics\"}} {}",
            snap.analytics.admitted_total
        );

        let _ = writeln!(
            body,
            "# HELP reddb_execution_admission_class_queued_total Cumulative enqueued execution waiters by workload class."
        );
        let _ = writeln!(
            body,
            "# TYPE reddb_execution_admission_class_queued_total counter"
        );
        let _ = writeln!(
            body,
            "reddb_execution_admission_class_queued_total{{class=\"oltp\"}} {}",
            snap.oltp.queued_total
        );
        let _ = writeln!(
            body,
            "reddb_execution_admission_class_queued_total{{class=\"analytics\"}} {}",
            snap.analytics.queued_total
        );

        let _ = writeln!(
            body,
            "# HELP reddb_execution_admission_class_rejected_total Cumulative QueueFull rejections by workload class."
        );
        let _ = writeln!(
            body,
            "# TYPE reddb_execution_admission_class_rejected_total counter"
        );
        let _ = writeln!(
            body,
            "reddb_execution_admission_class_rejected_total{{class=\"oltp\"}} {}",
            snap.oltp.rejected_total
        );
        let _ = writeln!(
            body,
            "reddb_execution_admission_class_rejected_total{{class=\"analytics\"}} {}",
            snap.analytics.rejected_total
        );

        let _ = writeln!(
            body,
            "# HELP reddb_execution_admission_class_cancelled_total Cumulative cancelled queued waiters by workload class."
        );
        let _ = writeln!(
            body,
            "# TYPE reddb_execution_admission_class_cancelled_total counter"
        );
        let _ = writeln!(
            body,
            "reddb_execution_admission_class_cancelled_total{{class=\"oltp\"}} {}",
            snap.oltp.cancelled_total
        );
        let _ = writeln!(
            body,
            "reddb_execution_admission_class_cancelled_total{{class=\"analytics\"}} {}",
            snap.analytics.cancelled_total
        );

        let _ = writeln!(
            body,
            "# HELP reddb_execution_admission_class_wait_us_total Cumulative admission queue wait microseconds by workload class."
        );
        let _ = writeln!(
            body,
            "# TYPE reddb_execution_admission_class_wait_us_total counter"
        );
        let _ = writeln!(
            body,
            "reddb_execution_admission_class_wait_us_total{{class=\"oltp\"}} {}",
            snap.oltp.wait_us_total
        );
        let _ = writeln!(
            body,
            "reddb_execution_admission_class_wait_us_total{{class=\"analytics\"}} {}",
            snap.analytics.wait_us_total
        );

        let _ = writeln!(
            body,
            "# HELP reddb_execution_admission_class_wait_us_max Maximum observed admission queue wait microseconds by workload class."
        );
        let _ = writeln!(
            body,
            "# TYPE reddb_execution_admission_class_wait_us_max gauge"
        );
        let _ = writeln!(
            body,
            "reddb_execution_admission_class_wait_us_max{{class=\"oltp\"}} {}",
            snap.oltp.wait_us_max
        );
        let _ = writeln!(
            body,
            "reddb_execution_admission_class_wait_us_max{{class=\"analytics\"}} {}",
            snap.analytics.wait_us_max
        );

        let dedupe_coord = self.inner.dashboard_dedupe.read().clone();
        match dedupe_coord {
            Some(coord) => coord.render_metrics(body),
            None => crate::runtime::query_exec::dashboard_dedupe::render_metrics_snapshot(
                crate::runtime::query_exec::dashboard_dedupe::DashboardDedupeMetricsSnapshot::default(
                ),
                body,
            ),
        }
    }

    #[inline]
    const fn permit_delta(latency: bool) -> u64 {
        1u64 + if latency { 0 } else { 1u64 << EXEC_BULK_SHIFT }
    }

    #[inline]
    fn load_counts(&self) -> (usize, usize) {
        let cur = self.inner.fast_state.0.load(Ordering::Acquire);
        let active = (cur & EXEC_ACTIVE_MASK) as usize;
        let bulk_active = ((cur >> EXEC_BULK_SHIFT) & EXEC_BULK_MASK) as usize;
        (active, bulk_active)
    }

    #[inline]
    fn record_fast_admitted(&self, latency: bool) {
        let stripe = &self.inner.admit_stripes[current_admission_stat_stripe()];
        if latency {
            stripe.oltp_admitted.fetch_add(1, Ordering::Relaxed);
        } else {
            stripe.analytics_admitted.fetch_add(1, Ordering::Relaxed);
        }
    }

    fn sum_fast_admitted(&self) -> (u64, u64) {
        let mut oltp = 0u64;
        let mut analytics = 0u64;
        for stripe in &self.inner.admit_stripes {
            oltp = oltp.saturating_add(stripe.oltp_admitted.load(Ordering::Relaxed));
            analytics = analytics.saturating_add(stripe.analytics_admitted.load(Ordering::Relaxed));
        }
        (oltp, analytics)
    }

    pub(crate) fn active_max(&self) -> usize {
        self.inner.active_max
    }

    /// Lets another statement run while the caller waits.
    pub(crate) fn lend_slot(&self) -> LentSlot {
        let state = self.inner.state.lock();
        self.inner.lent.0.fetch_add(1, Ordering::AcqRel);
        self.progress(state);
        LentSlot(self.clone())
    }

    #[inline]
    fn lent(&self) -> usize {
        self.inner.lent.0.load(Ordering::Acquire)
    }

    pub(crate) fn active(&self) -> usize {
        (self.inner.fast_state.0.load(Ordering::Acquire) & EXEC_ACTIVE_MASK) as usize
            + self.write_active()
    }

    fn write_active(&self) -> usize {
        if self.inner.write_max == 0 {
            return 0;
        }
        (self.inner.write_state.0.load(Ordering::Acquire) & ACTIVE_MASK) as usize
    }

    fn at_handler_limit(&self, active: usize, state: &State) -> bool {
        active + self.write_active() + state.waiting.len() >= self.handler_limit()
    }

    pub(crate) fn handler_limit(&self) -> usize {
        self.active_max().saturating_add(self.queued_max())
    }

    pub(crate) fn active_max_with_writes(&self) -> usize {
        self.inner.active_max + self.inner.write_max
    }

    pub(crate) fn queued_max(&self) -> usize {
        self.inner.queued_max
    }

    pub(crate) fn queued(&self) -> usize {
        ((self.inner.fast_state.0.load(Ordering::Acquire) >> EXEC_WAITING_SHIFT) as usize)
            .min(self.queued_max())
    }

    /// Return the current opt-in analytics concurrency reserve policy.
    pub(crate) fn analytics_reserve_policy(&self) -> AnalyticsReservePolicy {
        self.inner.state.lock().reserve_policy
    }

    /// Return the current effective upper bound on concurrent analytics/bulk executions.
    #[cfg(test)]
    pub(crate) fn effective_analytics_max(&self) -> usize {
        self.inner.effective_bulk_limit.0.load(Ordering::Acquire)
    }

    /// Reconfigure the opt-in analytics reserve policy live, waking queued
    /// waiters immediately when capacity expands (`B-84b`).
    pub(crate) fn set_analytics_reserve_policy(
        &self,
        policy: AnalyticsReservePolicy,
    ) -> Result<(), String> {
        policy.validate_for_active_max(self.active_max())?;
        let mut state = self.inner.state.lock();
        state.reserve_policy = policy;
        self.inner.effective_bulk_limit.0.store(
            policy.effective_bulk_limit(self.active_max()),
            Ordering::Release,
        );
        self.progress(state);
        Ok(())
    }

    /// Update only `analytics_max_concurrency` (`0` = disable cap).
    pub(crate) fn set_analytics_max_concurrency(&self, max: usize) -> Result<(), String> {
        let mut state = self.inner.state.lock();
        let next = AnalyticsReservePolicy {
            analytics_max_concurrency: max,
            ..state.reserve_policy
        };
        next.validate_for_active_max(self.active_max())?;
        state.reserve_policy = next;
        self.inner.effective_bulk_limit.0.store(
            next.effective_bulk_limit(self.active_max()),
            Ordering::Release,
        );
        self.progress(state);
        Ok(())
    }

    /// Update only `oltp_reserved_slots` (`0` = disable explicit reserve).
    pub(crate) fn set_oltp_reserved_slots(&self, reserved: usize) -> Result<(), String> {
        let mut state = self.inner.state.lock();
        let next = AnalyticsReservePolicy {
            oltp_reserved_slots: reserved,
            ..state.reserve_policy
        };
        next.validate_for_active_max(self.active_max())?;
        state.reserve_policy = next;
        self.inner.effective_bulk_limit.0.store(
            next.effective_bulk_limit(self.active_max()),
            Ordering::Release,
        );
        self.progress(state);
        Ok(())
    }

    /// Snapshot per-class (`oltp` vs `analytics`) active, queued, and cumulative
    /// admission telemetry (`B-84b`).
    pub(crate) fn metrics_snapshot(&self) -> ExecutionAdmissionMetricsSnapshot {
        let state = self.inner.state.lock();
        let (active, bulk_active) = self.load_counts();
        let (fast_oltp, fast_analytics) = self.sum_fast_admitted();
        let oltp_active = active.saturating_sub(bulk_active) + self.write_active();
        let oltp_queued = state.waiting.len().saturating_sub(state.bulk_waiting);
        ExecutionAdmissionMetricsSnapshot {
            active_max: self.active_max_with_writes(),
            queued_max: self.queued_max(),
            effective_analytics_max: state.reserve_policy.effective_bulk_limit(self.active_max()),
            policy: state.reserve_policy,
            oltp: AdmissionClassMetrics {
                active: oltp_active,
                queued: oltp_queued,
                admitted_total: state.oltp_counters.admitted_total.saturating_add(fast_oltp),
                queued_total: state.oltp_counters.queued_total,
                rejected_total: state.oltp_counters.rejected_total,
                cancelled_total: state.oltp_counters.cancelled_total,
                wait_us_total: state.oltp_counters.wait_us_total,
                wait_us_max: state.oltp_counters.wait_us_max,
            },
            analytics: AdmissionClassMetrics {
                active: bulk_active,
                queued: state.bulk_waiting,
                admitted_total: state
                    .analytics_counters
                    .admitted_total
                    .saturating_add(fast_analytics),
                queued_total: state.analytics_counters.queued_total,
                rejected_total: state.analytics_counters.rejected_total,
                cancelled_total: state.analytics_counters.cancelled_total,
                wait_us_total: state.analytics_counters.wait_us_total,
                wait_us_max: state.analytics_counters.wait_us_max,
            },
        }
    }

    /// Reset cumulative per-class phase counters while leaving live active/queued
    /// gauges and reserve policy untouched.
    #[cfg(test)]
    pub(crate) fn reset_phase_metrics(&self) {
        let mut state = self.inner.state.lock();
        state.oltp_counters.reset();
        state.analytics_counters.reset();
        for stripe in &self.inner.admit_stripes {
            stripe.oltp_admitted.store(0, Ordering::Relaxed);
            stripe.analytics_admitted.store(0, Ordering::Relaxed);
        }
    }

    fn remove(&self, state: &mut State, index: usize) -> Waiter {
        let waiter = state.waiting.remove(index).expect("registered waiter");
        if !waiter.latency {
            state.bulk_waiting -= 1;
        }
        if waiter.write {
            state.writes_waiting -= 1;
        }
        self.remove_waiter_from_write_state();
        waiter
    }

    #[inline]
    fn bulk_limit_locked(&self, state: &State) -> usize {
        state.reserve_policy.effective_bulk_limit(self.active_max()) + self.lent()
    }

    // The only exception to FIFO is the OLTP slot reserve (legacy last-slot
    // reserve when default-OFF, or the configured opt-in analytics cap / OLTP
    // reserve). Within either class, never skip an older job.
    fn next(
        &self,
        state: &State,
        active: usize,
        bulk_active: usize,
        bulk_limit: usize,
    ) -> Option<usize> {
        if active >= self.active_max() + self.lent() || state.waiting.is_empty() {
            return None;
        }
        // When analytics/bulk is at or above its cap while total active slots
        // remain open for OLTP, admit the oldest waiting OLTP request directly.
        if bulk_active >= bulk_limit {
            return state.waiting.iter().position(|w| w.latency);
        }
        // Keep the reserved query eligible when a bulk worker returns before
        // the extra thread wakes. Within either class, never skip an older job.
        if self.active_max() > 1
            && bulk_active == active
            && bulk_active + state.bulk_waiting >= bulk_limit
            && state.bulk_waiting < state.waiting.len()
        {
            return state.waiting.iter().position(|w| w.latency);
        }
        Some(0)
    }

    fn take_from_waiter(
        &self,
        state: &mut State,
        latency: bool,
        blocking: bool,
        #[cfg_attr(not(test), allow(unused_variables))] scheduled_at: Instant,
        wait: Duration,
    ) -> ExecutionPermit {
        // Atomically transition one waiter slot into one active permit in a
        // single instruction so lock-free `try_acquire_classified` can never
        // observe `waiting == 0` before `active` reflects the woken permit.
        let delta = Self::permit_delta(latency);
        self.inner
            .fast_state
            .0
            .fetch_sub(EXEC_WAITING_ONE - delta, Ordering::AcqRel);
        if latency {
            state.oltp_counters.record_admitted(wait);
        } else {
            state.analytics_counters.record_admitted(wait);
        }
        ExecutionPermit {
            admission: self.clone(),
            latency,
            blocking,
            write_slot: false,
            #[cfg(test)]
            scheduled_at,
            wait,
        }
    }

    pub(crate) fn try_acquire_classified(&self, latency: bool) -> Option<ExecutionPermit> {
        let lent = self.lent();
        let active_max = self.active_max() + lent;
        let delta = Self::permit_delta(latency);
        let bulk_limit = self.inner.effective_bulk_limit.0.load(Ordering::Acquire) + lent;
        loop {
            let cur = self.inner.fast_state.0.load(Ordering::Acquire);
            let waiting = (cur >> EXEC_WAITING_SHIFT) as usize;
            let active = (cur & EXEC_ACTIVE_MASK) as usize;
            let bulk_active = ((cur >> EXEC_BULK_SHIFT) & EXEC_BULK_MASK) as usize;
            if waiting != 0 {
                // Waiters are present: fall through to the mutex slow path so
                // OLTP requests can still bypass analytics-only queues when
                // reserved slots are open, preserving exact `B-84b` parity.
                break;
            }
            if active >= active_max || (!latency && bulk_active >= bulk_limit) {
                return None;
            }
            if self
                .inner
                .fast_state
                .0
                .compare_exchange_weak(cur, cur + delta, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                self.record_fast_admitted(latency);
                return Some(ExecutionPermit {
                    admission: self.clone(),
                    latency,
                    blocking: false,
                    write_slot: false,
                    #[cfg(test)]
                    scheduled_at: Instant::now(),
                    wait: Duration::ZERO,
                });
            }
        }

        let mut state = self.inner.state.lock();
        let bulk_limit = self.bulk_limit_locked(&state);
        loop {
            let cur = self.inner.fast_state.0.load(Ordering::Acquire);
            let active = (cur & EXEC_ACTIVE_MASK) as usize;
            let bulk_active = ((cur >> EXEC_BULK_SHIFT) & EXEC_BULK_MASK) as usize;
            if active >= active_max
                || (!latency && bulk_active >= bulk_limit)
                || (self.inner.write_max != 0 && self.at_handler_limit(active, &state))
                || self.next(&state, active, bulk_active, bulk_limit).is_some()
            {
                return None;
            }
            if self
                .inner
                .fast_state
                .0
                .compare_exchange_weak(cur, cur + delta, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                if latency {
                    state.oltp_counters.record_admitted(Duration::ZERO);
                } else {
                    state.analytics_counters.record_admitted(Duration::ZERO);
                }
                return Some(ExecutionPermit {
                    admission: self.clone(),
                    latency,
                    blocking: false,
                    write_slot: false,
                    #[cfg(test)]
                    scheduled_at: Instant::now(),
                    wait: Duration::ZERO,
                });
            }
        }
    }

    pub(crate) fn try_acquire_for(&self, work: Work) -> Option<ExecutionPermit> {
        match self.try_acquire_classified(work != Work::Bulk) {
            None if work == Work::Write && self.inner.write_max != 0 => {
                self.try_acquire_write_slot()
            }
            permit => permit,
        }
    }

    fn try_acquire_write_slot(&self) -> Option<ExecutionPermit> {
        if let Err(current) =
            self.inner
                .write_state
                .0
                .fetch_update(Ordering::AcqRel, Ordering::Acquire, |value| {
                    (value < self.inner.write_max as u64).then_some(value + 1)
                })
        {
            if current & ACTIVE_MASK >= self.inner.write_max as u64 {
                return None;
            }
            let state = self.inner.state.lock();
            if state.writes_waiting != 0
                || self.at_handler_limit(self.load_counts().0, &state)
                || !self.take_write_slot()
            {
                return None;
            }
        }
        self.record_fast_admitted(true);
        Some(self.write_permit(Instant::now(), Duration::ZERO))
    }

    fn take_write_slot(&self) -> bool {
        self.inner
            .write_state
            .0
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |value| {
                (value & ACTIVE_MASK < self.inner.write_max as u64).then_some(value + 1)
            })
            .is_ok()
    }

    fn remove_waiter_from_write_state(&self) {
        if self.inner.write_max != 0 {
            self.inner
                .write_state
                .0
                .fetch_sub(WAITER_BIT, Ordering::AcqRel);
        }
    }

    fn write_permit(
        &self,
        #[cfg_attr(not(test), allow(unused_variables))] scheduled_at: Instant,
        wait: Duration,
    ) -> ExecutionPermit {
        ExecutionPermit {
            admission: self.clone(),
            latency: true,
            blocking: false,
            write_slot: true,
            #[cfg(test)]
            scheduled_at,
            wait,
        }
    }

    fn write_slot_for_waiter(
        &self,
        state: &mut State,
    ) -> Option<(oneshot::Sender<ExecutionPermit>, ExecutionPermit)> {
        if state.writes_waiting == 0 || !self.take_write_slot() {
            return None;
        }
        let index = state.waiting.iter().position(|waiter| waiter.write);
        let waiter = self.remove(state, index.expect("a write waits"));
        let Target::Async(tx) = waiter.target else {
            unreachable!()
        };
        self.inner
            .fast_state
            .0
            .fetch_sub(EXEC_WAITING_ONE, Ordering::AcqRel);
        let wait = waiter.started.elapsed();
        state.oltp_counters.record_admitted(wait);
        Some((tx, self.write_permit(waiter.started, wait)))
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
        self.acquire_for(if latency { Work::Short } else { Work::Bulk })
            .await
    }

    pub(crate) async fn acquire_for(
        &self,
        work: Work,
    ) -> Result<ExecutionPermit, ExecutionAdmissionError> {
        if let Some(permit) = self.try_acquire_for(work) {
            return Ok(permit);
        }
        let (tx, mut rx) = oneshot::channel();
        let mut registration = self.enqueue(work, Target::Async(tx))?;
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
        let work = if latency { Work::Short } else { Work::Bulk };
        self.enqueue(work, Target::Blocking(pool.clone(), Box::new(run)))
    }

    fn enqueue(&self, work: Work, target: Target) -> Result<Registration, ExecutionAdmissionError> {
        let latency = work != Work::Bulk;
        let write = work == Work::Write && self.inner.write_max != 0;
        let started = Instant::now();
        let mut state = self.inner.state.lock();
        // Publish our waiter bit BEFORE checking `active` / `bulk_active` so
        // concurrent lock-free drops observe `waiting > 0` and serialize on
        // `state.lock()`, eliminating lost wakeups, and concurrent lock-free
        // acquires cannot sneak past our capacity check.
        self.inner
            .fast_state
            .0
            .fetch_add(EXEC_WAITING_ONE, Ordering::AcqRel);
        if self.inner.write_max != 0 {
            self.inner
                .write_state
                .0
                .fetch_add(WAITER_BIT, Ordering::AcqRel);
        }
        let (active, bulk_active) = self.load_counts();
        let bulk_limit = self.bulk_limit_locked(&state);
        // Include jobs whose thread has not started, even when the operator
        // has configured zero overflow slots. They are not active calls.
        if self.at_handler_limit(active, &state)
            || (!latency
                && bulk_active + state.bulk_waiting >= bulk_limit.saturating_add(self.queued_max()))
        {
            self.remove_waiter_from_write_state();
            self.inner
                .fast_state
                .0
                .fetch_sub(EXEC_WAITING_ONE, Ordering::AcqRel);
            if latency {
                state.oltp_counters.rejected_total =
                    state.oltp_counters.rejected_total.saturating_add(1);
            } else {
                state.analytics_counters.rejected_total =
                    state.analytics_counters.rejected_total.saturating_add(1);
            }
            return Err(ExecutionAdmissionError::QueueFull);
        }
        let id = state.next_id;
        state.next_id = state.next_id.wrapping_add(1);
        if write {
            state.writes_waiting += 1;
        }
        state.waiting.push_back(Waiter {
            id,
            latency,
            write,
            started,
            target,
        });
        if latency {
            state.oltp_counters.queued_total = state.oltp_counters.queued_total.saturating_add(1);
        } else {
            state.bulk_waiting += 1;
            state.analytics_counters.queued_total =
                state.analytics_counters.queued_total.saturating_add(1);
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
        loop {
            if let Some((tx, permit)) = self.write_slot_for_waiter(&mut state) {
                drop(state);
                let _ = tx.send(permit);
                state = self.inner.state.lock();
                continue;
            }
            let bulk_limit = self.bulk_limit_locked(&state);
            let (active, bulk_active) = self.load_counts();
            let Some(index) = self.next(&state, active, bulk_active, bulk_limit) else {
                return;
            };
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
            let waiter = self.remove(&mut state, index);
            let Target::Async(tx) = waiter.target else {
                unreachable!()
            };
            let wait = waiter.started.elapsed();
            let permit =
                self.take_from_waiter(&mut state, waiter.latency, false, waiter.started, wait);
            drop(state);
            let _ = tx.send(permit);
            state = self.inner.state.lock();
        }
    }

    fn drain(&self) {
        loop {
            let mut state = self.inner.state.lock();
            state.picking -= 1;
            let bulk_limit = self.bulk_limit_locked(&state);
            let (active, bulk_active) = self.load_counts();
            let Some(index) = self.next(&state, active, bulk_active, bulk_limit) else {
                return;
            };
            if !matches!(state.waiting[index].target, Target::Blocking(..)) {
                self.progress(state);
                return;
            }
            let waiter = self.remove(&mut state, index);
            let Target::Blocking(_, run) = waiter.target else {
                unreachable!()
            };
            let wait = waiter.started.elapsed();
            let permit =
                self.take_from_waiter(&mut state, waiter.latency, true, waiter.started, wait);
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

    #[test]
    fn writes_share_the_handler_limit_with_reads_and_waiters() {
        let mut plan = crate::RedDBRuntime::in_memory().unwrap().auto_tuning_plan();
        plan.io_execution_workers = 16;
        plan.http_max_handlers = 20;
        plan.write_execution_workers = 4;
        for gate in [
            ExecutionAdmission::from_tuning_plan(&plan),
            ExecutionAdmission::with_write_slots(16, 4, 4),
        ] {
            let reads: Vec<_> = (0..16)
                .map(|_| gate.try_acquire_for(Work::Short).unwrap())
                .collect();
            let mut waiting = Vec::new();
            for _ in 0..4 {
                let mut read = Box::pin(gate.acquire_latency());
                assert!(poll_once(read.as_mut()).is_none());
                waiting.push(read);
            }
            let full = |work| {
                let mut request = std::pin::pin!(gate.acquire_for(work));
                assert!(
                    matches!(
                        poll_once(request.as_mut()),
                        Some(Err(ExecutionAdmissionError::QueueFull))
                    ),
                    "{work:?}"
                );
            };
            full(Work::Short);
            full(Work::Write);
            assert_eq!(
                (gate.active(), gate.queued(), gate.queued_max()),
                (16, 4, 4)
            );
            let mut writers = Vec::new();
            for n in 1..=4 {
                drop(waiting.pop().unwrap());
                writers.push(gate.try_acquire_for(Work::Write).unwrap());
                full(Work::Bulk);
                full(Work::Short);
                full(Work::Write);
                let snap = gate.metrics_snapshot();
                assert_eq!((snap.active_max, snap.queued_max), (20, 4));
                assert_eq!((snap.oltp.active, snap.oltp.queued), (16 + n, 4 - n));
                assert_eq!(snap.oltp.cancelled_total, n as u64);
                assert_eq!(snap.effective_analytics_max, 15);
            }
            drop((writers, reads));
            assert_eq!((gate.active(), gate.queued()), (0, 0));
        }
    }

    #[test]
    fn cancelling_a_waiting_write_returns_one_place_and_keeps_the_next_wakeup() {
        let gate = ExecutionAdmission::with_write_slots(1, 2, 1);
        let read = gate.try_acquire_for(Work::Short).unwrap();
        let running = gate.try_acquire_for(Work::Write).unwrap();
        let mut next = Box::pin(gate.acquire_for(Work::Write));
        assert!(poll_once(next.as_mut()).is_none());
        let mut excess = std::pin::pin!(gate.acquire_latency());
        assert!(matches!(
            poll_once(excess.as_mut()),
            Some(Err(ExecutionAdmissionError::QueueFull))
        ));
        drop(next);
        let mut replacement = std::pin::pin!(gate.acquire_for(Work::Write));
        assert!(poll_once(replacement.as_mut()).is_none());
        drop(running);
        let slot = poll_once(replacement.as_mut()).unwrap().unwrap();
        let snap = gate.metrics_snapshot();
        assert_eq!((snap.oltp.active, snap.oltp.queued), (2, 0));
        assert_eq!(
            (snap.oltp.cancelled_total, snap.oltp.rejected_total),
            (1, 1)
        );
        drop((slot, read));
        assert_eq!((gate.active(), gate.queued()), (0, 0));
    }

    #[test]
    fn extra_write_slots_do_not_extend_the_analytics_queue() {
        let gate = ExecutionAdmission::with_write_slots(2, 1, 1);
        let bulk = gate.try_acquire_for(Work::Bulk).unwrap();
        let mut waiting = std::pin::pin!(gate.acquire());
        assert!(poll_once(waiting.as_mut()).is_none());
        let mut more = std::pin::pin!(gate.acquire());
        assert!(matches!(
            poll_once(more.as_mut()),
            Some(Err(ExecutionAdmissionError::QueueFull))
        ));
        let reserved = gate.try_acquire_for(Work::Short).unwrap();
        assert!(gate.try_acquire_for(Work::Write).is_none());
        drop(bulk);
        drop(poll_once(waiting.as_mut()).unwrap().unwrap());
        drop(reserved);
        assert_eq!((gate.active(), gate.queued()), (0, 0));
    }

    #[test]
    fn only_writes_take_the_slots_beside_the_others() {
        let gate = ExecutionAdmission::with_write_slots(2, 4, 3);
        assert_eq!((gate.active_max(), gate.active_max_with_writes()), (2, 5));
        let first = gate.try_acquire_for(Work::Write).unwrap();
        let read = gate.try_acquire_for(Work::Short).unwrap();
        assert_eq!(gate.write_active(), 0);

        let mut writes: Vec<_> = (0..3)
            .map(|_| gate.try_acquire_for(Work::Write).unwrap())
            .collect();
        assert_eq!((gate.active(), gate.write_active()), (5, 3));
        for work in [Work::Bulk, Work::Short, Work::Write] {
            assert!(gate.try_acquire_for(work).is_none(), "{work:?}");
        }
        writes.pop();
        for work in [Work::Bulk, Work::Short] {
            assert!(gate.try_acquire_for(work).is_none(), "{work:?}");
        }
        writes.push(gate.try_acquire_for(Work::Write).unwrap());
        drop(first);
        drop(gate.try_acquire_for(Work::Bulk).unwrap());
        drop(gate.try_acquire_for(Work::Short).unwrap());
        assert_eq!(gate.metrics_snapshot().oltp.active, 4);
        drop((read, writes));
        assert_eq!((gate.active(), gate.write_active()), (0, 0));

        let gate = ExecutionAdmission::new(1, 0);
        let _held = gate.try_acquire_for(Work::Write).unwrap();
        assert!(gate.try_acquire_for(Work::Write).is_none());
    }

    #[test]
    fn a_reserved_read_cannot_pass_the_shared_handler_limit() {
        let gate = ExecutionAdmission::with_write_slots(2, 2, 1);
        let _bulk = gate.try_acquire_for(Work::Bulk).unwrap();
        let read = gate.try_acquire_for(Work::Short).unwrap();
        let _write = gate.try_acquire_for(Work::Write).unwrap();
        drop(read);
        let mut first = Box::pin(gate.acquire());
        let mut last = Box::pin(gate.acquire());
        assert!(poll_once(first.as_mut()).is_none());
        assert!(poll_once(last.as_mut()).is_none());
        assert!(gate.try_acquire_for(Work::Short).is_none());
        drop(last);
        let _reserved = gate.try_acquire_for(Work::Short).unwrap();
        assert_eq!((gate.active(), gate.queued()), (3, 1));
    }

    #[test]
    fn without_extra_slots_a_write_uses_only_the_general_queue() {
        let no_queue = ExecutionAdmission::with_write_slots(1, 0, 1);
        let _read = no_queue.try_acquire_for(Work::Short).unwrap();
        assert!(no_queue.try_acquire_for(Work::Write).is_none());
        let baseline = ExecutionAdmission::new(16, 4).shield_snapshot();
        let writes = ExecutionAdmission::with_write_slots(16, 4, 4).shield_snapshot();
        assert_eq!(
            baseline.transaction.queued_max,
            writes.transaction.queued_max
        );
        assert_eq!(baseline.pre_auth.queued_max, writes.pre_auth.queued_max);
        let gate = ExecutionAdmission::with_write_slots(1, 1, 0);
        let read = gate.try_acquire_for(Work::Short).unwrap();
        let mut write = std::pin::pin!(gate.acquire_for(Work::Write));
        assert!(poll_once(write.as_mut()).is_none());
        assert_eq!(gate.inner.write_state.0.load(Ordering::Acquire), 0);
        assert_eq!(gate.inner.state.lock().writes_waiting, 0);
        assert_eq!((gate.active(), gate.queued()), (1, 1));
        drop(read);
        drop(poll_once(write.as_mut()).unwrap().unwrap());
        assert_eq!((gate.active(), gate.queued()), (0, 0));
    }

    #[test]
    fn a_write_that_finds_no_slot_waits_for_the_others() {
        let gate = ExecutionAdmission::with_write_slots(1, 2, 1);
        let read = gate.try_acquire_for(Work::Short).unwrap();
        let write = gate.try_acquire_for(Work::Write).unwrap();
        let mut waiting = std::pin::pin!(gate.acquire_for(Work::Write));
        assert!(poll_once(waiting.as_mut()).is_none());
        drop(read);
        let next = poll_once(waiting.as_mut()).unwrap().unwrap();
        assert_eq!((gate.active(), gate.write_active()), (2, 1));
        drop((next, write));
        assert_eq!(gate.active(), 0);
    }

    #[test]
    fn a_free_slot_for_writes_goes_to_the_oldest_write_that_waits() {
        let gate = ExecutionAdmission::with_write_slots(1, 5, 1);
        let read = gate.try_acquire_for(Work::Short).unwrap();
        let running = gate.try_acquire_for(Work::Write).unwrap();
        let queue = |work| {
            let mut waiting = Box::pin(gate.acquire_for(work));
            assert!(poll_once(waiting.as_mut()).is_none());
            waiting
        };
        let mut reader = queue(Work::Short);
        let mut first = queue(Work::Write);
        let second = queue(Work::Write);
        let mut last = queue(Work::Write);
        drop(running);
        assert!(gate.try_acquire_for(Work::Write).is_none());
        let slot = poll_once(first.as_mut()).unwrap().unwrap();
        assert_eq!((gate.queued(), gate.write_active()), (3, 1));
        drop(second);
        assert_eq!(gate.queued(), 2);
        drop(slot);
        let slot = poll_once(last.as_mut()).unwrap().unwrap();
        assert_eq!((gate.queued(), gate.write_active()), (1, 1));
        drop(slot);
        drop(gate.try_acquire_for(Work::Write).expect("slot"));
        drop(read);
        drop(poll_once(reader.as_mut()).unwrap().unwrap());
        assert_eq!((gate.active(), gate.queued()), (0, 0));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn no_write_is_left_in_the_queue() {
        let gate = ExecutionAdmission::with_write_slots(2, 32, 3);
        let read = gate.try_acquire_for(Work::Short).unwrap();
        let tasks: Vec<_> = (0..24)
            .map(|task| {
                let gate = gate.clone();
                tokio::spawn(async move {
                    for turn in 0..300 {
                        let slot = gate.acquire_for(Work::Write);
                        if (task + turn) % 7 == 0 {
                            let _ = tokio::time::timeout(Duration::ZERO, slot).await;
                        } else {
                            let _slot = slot.await.unwrap();
                            tokio::task::yield_now().await;
                        }
                    }
                })
            })
            .collect();
        for task in tasks {
            tokio::time::timeout(Duration::from_secs(60), task)
                .await
                .expect("a write waits for a slot that is free")
                .unwrap();
        }
        assert_eq!((gate.active(), gate.queued()), (1, 0));
        assert_eq!(gate.inner.write_state.0.load(Ordering::Acquire), 0);
        assert_eq!(gate.inner.state.lock().writes_waiting, 0);
        drop(read);
    }

    /// Two statements wait for a client that has locked a row. The statement
    /// that lets them go on gets a slot, also when it queued before the wait.
    #[tokio::test]
    async fn a_waiting_statement_lends_its_slot() {
        let gate = ExecutionAdmission::new(2, 4);
        let first = gate.try_acquire_classified(false).expect("slot");
        assert!(gate.try_acquire_classified(false).is_none());
        let peer = gate.clone();
        let mut queued = std::pin::pin!(peer.acquire());
        assert!(poll_once(queued.as_mut()).is_none());
        let lent = gate.lend_slot();
        let second = poll_once(queued.as_mut()).expect("lent").expect("slot");
        let lent_too = gate.lend_slot();
        let third = gate.try_acquire_classified(false).expect("lent again");
        assert!(gate.try_acquire_classified(false).is_none());
        assert_eq!(gate.effective_analytics_max(), 1);
        drop((lent, lent_too, second, third));
        assert!(gate.try_acquire_classified(false).is_none());
        drop(first);
        assert_eq!((gate.active(), gate.queued()), (0, 0));
        assert!(gate.try_acquire_classified(false).is_some());
    }

    fn poll_once<T>(future: std::pin::Pin<&mut impl Future<Output = T>>) -> Option<T> {
        match future.poll(&mut Context::from_waker(Waker::noop())) {
            std::task::Poll::Ready(value) => Some(value),
            std::task::Poll::Pending => None,
        }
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

    #[tokio::test]
    async fn gate_rollback_switch_parser_and_live_bypass() {
        for truthy in ["1", "true", "TRUE", "yes", "On", "  1 "] {
            assert!(
                parse_gate_disabled_flag(truthy),
                "{truthy:?} must parse as disabled"
            );
        }
        for falsy in ["", "0", "false", "no", "off", "random"] {
            assert!(
                !parse_gate_disabled_flag(falsy),
                "{falsy:?} must keep gate enabled"
            );
        }

        let admission = ExecutionAdmission::new(2, 2);
        admission.transaction_gate().reconfigure(1, 0, 1);
        admission.pre_auth().reconfigure(1, 0);

        let held_txn = admission
            .transaction_gate()
            .acquire_if_enabled()
            .await
            .expect("first txn")
            .expect("enabled permit");
        let held_pre = admission
            .pre_auth()
            .acquire_if_enabled()
            .await
            .expect("first pre-auth")
            .expect("enabled pre-auth permit");

        // Saturated while enabled -> immediate QueueFull & nonzero rejection counters.
        assert_eq!(
            admission
                .transaction_gate()
                .acquire_if_enabled()
                .await
                .unwrap_err(),
            ExecutionAdmissionError::QueueFull
        );
        assert_eq!(
            admission.pre_auth().acquire_if_enabled().await.unwrap_err(),
            ExecutionAdmissionError::QueueFull
        );

        let mut enabled_metrics = String::new();
        admission.render_gate_metrics(&mut enabled_metrics);
        assert!(enabled_metrics.contains("reddb_execution_admission_gate_enabled 1\n"));
        assert!(enabled_metrics.contains("reddb_execution_admission_inflight 1\n"));
        assert!(enabled_metrics.contains("reddb_execution_admission_admitted_total 1\n"));
        assert!(enabled_metrics.contains("reddb_execution_admission_rejected_total 1\n"));
        assert!(enabled_metrics.contains("reddb_admission_txn_admitted_total 1\n"));
        assert!(enabled_metrics.contains("reddb_admission_pre_auth_admitted_total 1\n"));

        // Engage rollback switch: bypasses BOTH gates even while permits are held.
        admission.set_gate_disabled(true);
        assert!(admission
            .transaction_gate()
            .acquire_if_enabled()
            .await
            .expect("bypassed txn")
            .is_none());
        assert!(admission
            .pre_auth()
            .acquire_if_enabled()
            .await
            .expect("bypassed pre-auth")
            .is_none());

        let mut bypassed_metrics = String::new();
        admission.render_gate_metrics(&mut bypassed_metrics);
        assert!(bypassed_metrics.contains("reddb_execution_admission_gate_enabled 0\n"));
        // Bypass did not touch admitted or rejected totals.
        assert!(bypassed_metrics.contains("reddb_execution_admission_admitted_total 1\n"));
        assert!(bypassed_metrics.contains("reddb_execution_admission_rejected_total 1\n"));

        drop(held_txn);
        drop(held_pre);
        let snap = admission.shield_snapshot();
        assert_eq!((snap.transaction.active, snap.pre_auth.active), (0, 0));
    }

    #[tokio::test]
    async fn lock_free_waiter_cancellation_never_leaks_slots() {
        let txn = TransactionAdmissionGate::with_disabled(1, 4, 1, false);
        let pre = PreAuthAdmission::with_disabled(1, 4, false);

        let t1 = txn.acquire().await.expect("t1");
        let p1 = pre.acquire().await.expect("p1");

        let mut cx = Context::from_waker(Waker::noop());
        {
            let g = txn.clone();
            let mut cancelled_txn = std::pin::pin!(g.acquire());
            assert!(cancelled_txn.as_mut().poll(&mut cx).is_pending());
            assert_eq!(txn.snapshot().queued, 1);
        }
        {
            let p = pre.clone();
            let mut cancelled_pre = std::pin::pin!(p.acquire());
            assert!(cancelled_pre.as_mut().poll(&mut cx).is_pending());
            assert_eq!(pre.snapshot().queued, 1);
        }

        // Dropped futures must immediately decrement queued counters and wake cleanly.
        assert_eq!(txn.snapshot().queued, 0);
        assert_eq!(pre.snapshot().queued, 0);
        drop(t1);
        drop(p1);

        let t2 = txn.try_acquire().expect("re-acquire txn after cancel");
        let p2 = pre.try_acquire().expect("re-acquire pre-auth after cancel");
        drop(t2);
        drop(p2);
        assert_eq!((txn.snapshot().active, txn.snapshot().queued), (0, 0));
        assert_eq!((pre.snapshot().active, pre.snapshot().queued), (0, 0));
    }

    #[test]
    fn b84b_default_off_matches_legacy_reserve_and_metrics() {
        let gate = ExecutionAdmission::new(4, 8);
        assert_eq!(
            gate.analytics_reserve_policy(),
            AnalyticsReservePolicy::disabled()
        );
        assert!(!gate.analytics_reserve_policy().is_enabled());
        assert_eq!(gate.effective_analytics_max(), 3);

        // Legacy default allows (active_max - 1) = 3 analytics permits and keeps 1 OLTP slot.
        let a1 = gate.try_acquire_classified(false).expect("a1");
        let a2 = gate.try_acquire_classified(false).expect("a2");
        let a3 = gate.try_acquire_classified(false).expect("a3");
        assert!(gate.try_acquire_classified(false).is_none());
        let o1 = gate.try_acquire_classified(true).expect("o1 reserved slot");
        assert!(o1.is_latency());
        assert!(!a1.is_latency());
        assert!(gate.try_acquire_classified(true).is_none());

        let snap = gate.metrics_snapshot();
        assert_eq!(snap.active_max, 4);
        assert_eq!(snap.effective_analytics_max, 3);
        assert_eq!(
            (snap.analytics.active, snap.analytics.admitted_total),
            (3, 3)
        );
        assert_eq!((snap.oltp.active, snap.oltp.admitted_total), (1, 1));

        let mut metrics = String::new();
        gate.render_gate_metrics(&mut metrics);
        assert!(metrics.contains("reddb_execution_admission_analytics_reserve_enabled 0\n"));
        assert!(
            metrics.contains("reddb_execution_admission_analytics_max_concurrency_effective 3\n")
        );
        assert!(metrics.contains("reddb_execution_admission_class_active{class=\"oltp\"} 1\n"));
        assert!(metrics.contains("reddb_execution_admission_class_active{class=\"analytics\"} 3\n"));

        drop((a1, a2, a3, o1));
        assert_eq!(gate.active(), 0);
        gate.reset_phase_metrics();
        let after_reset = gate.metrics_snapshot();
        assert_eq!(after_reset.analytics.admitted_total, 0);
        assert_eq!(after_reset.oltp.admitted_total, 0);
    }

    #[tokio::test]
    async fn b84b_opt_in_analytics_cap_protects_oltp_under_8_heavy_scans() {
        for (label, policy) in [
            (
                "analytics_max_concurrency=2",
                AnalyticsReservePolicy {
                    analytics_max_concurrency: 2,
                    oltp_reserved_slots: 0,
                },
            ),
            (
                "oltp_reserved_slots=2",
                AnalyticsReservePolicy {
                    analytics_max_concurrency: 0,
                    oltp_reserved_slots: 2,
                },
            ),
        ] {
            let gate = ExecutionAdmission::new(4, 16);
            gate.set_analytics_reserve_policy(policy)
                .expect("valid policy");
            assert_eq!(gate.effective_analytics_max(), 2, "{label}");

            let analytics_active = Arc::new(AtomicUsize::new(0));
            let analytics_peak = Arc::new(AtomicUsize::new(0));
            let first_two_ready = Arc::new(Barrier::new(3));
            let release_scans = Arc::new(tokio::sync::Notify::new());

            // Launch 8 concurrent heavy analytics scans; only 2 may run concurrently,
            // leaving 2 dedicated slots immediately open for OLTP requests!
            let mut scan_handles = Vec::with_capacity(8);
            for i in 0..8usize {
                let g = gate.clone();
                let cur = Arc::clone(&analytics_active);
                let peak = Arc::clone(&analytics_peak);
                let barrier = Arc::clone(&first_two_ready);
                let notify = Arc::clone(&release_scans);
                scan_handles.push(tokio::spawn(async move {
                    let before = Instant::now();
                    let permit = g.acquire_classified(false).await.expect("analytics permit");
                    assert!(!permit.is_latency());
                    assert!(permit.scheduled_at() >= before);
                    let now_active = cur.fetch_add(1, Ordering::AcqRel) + 1;
                    peak.fetch_max(now_active, Ordering::AcqRel);
                    assert!(
                        now_active <= 2,
                        "{label}: analytics cap exceeded ({now_active})"
                    );
                    if i < 2 {
                        barrier.wait().await;
                        notify.notified().await;
                    } else {
                        tokio::time::sleep(Duration::from_millis(2)).await;
                    }
                    cur.fetch_sub(1, Ordering::AcqRel);
                    drop(permit);
                }));
            }

            // Wait until 2 analytics scans are active and the other 6 are queued.
            first_two_ready.wait().await;
            tokio::task::yield_now().await;
            for _ in 0..50 {
                if gate.metrics_snapshot().analytics.queued == 6 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            let mid = gate.metrics_snapshot();
            assert_eq!(mid.analytics.active, 2, "{label}");
            assert_eq!(mid.analytics.queued, 6, "{label}");

            // While all 8 heavy scans are active/queued, OLTP must acquire BOTH reserved
            // slots immediately without waiting behind the 6 queued analytics scans!
            let o1 = gate
                .try_acquire_classified(true)
                .expect("OLTP slot 1 must be immediately available");
            let o2 = gate
                .try_acquire_classified(true)
                .expect("OLTP slot 2 must be immediately available");
            assert_eq!(gate.metrics_snapshot().oltp.active, 2, "{label}");
            // 3rd OLTP queues and wakes as soon as o1 drops — BEFORE any queued analytics!
            let g_oltp3 = gate.clone();
            let oltp3_task = tokio::spawn(async move {
                let t0 = Instant::now();
                let p = g_oltp3.acquire_latency().await.expect("oltp3");
                assert!(p.scheduled_at() >= t0);
                p
            });
            tokio::task::yield_now().await;
            for _ in 0..50 {
                if gate.metrics_snapshot().oltp.queued == 1 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            drop(o1);
            let o3 = tokio::time::timeout(Duration::from_millis(200), oltp3_task)
                .await
                .expect("oltp3 must not starve behind queued analytics")
                .expect("oltp3 join");
            drop((o2, o3));

            // Release the held analytics scans and confirm all 8 complete cleanly.
            release_scans.notify_waiters();
            for h in scan_handles {
                h.await.expect("scan join");
            }
            assert_eq!(analytics_peak.load(Ordering::Acquire), 2, "{label}");

            let end = gate.metrics_snapshot();
            assert_eq!((end.analytics.active, end.analytics.queued), (0, 0));
            assert_eq!((end.oltp.active, end.oltp.queued), (0, 0));
            assert_eq!(end.analytics.admitted_total, 8, "{label}");
            assert_eq!(end.analytics.queued_total, 6, "{label}");
            assert_eq!(end.oltp.admitted_total, 3, "{label}");
            assert!(end.analytics.wait_us_max > 0, "{label}");

            let mut metrics = String::new();
            gate.render_gate_metrics(&mut metrics);
            assert!(metrics.contains("reddb_execution_admission_analytics_reserve_enabled 1\n"));
            assert!(metrics
                .contains("reddb_execution_admission_analytics_max_concurrency_effective 2\n"));
        }
    }

    #[tokio::test]
    async fn b84b_cancellation_drop_and_live_reconfigure_never_leak_permits() {
        let gate = ExecutionAdmission::new(4, 4);
        // Start with legacy cap (3 analytics active), then tighten live to 1!
        let a1 = gate.try_acquire_classified(false).expect("a1");
        let a2 = gate.try_acquire_classified(false).expect("a2");
        let a3 = gate.try_acquire_classified(false).expect("a3");
        gate.set_analytics_max_concurrency(1)
            .expect("live tighten while 3 active must succeed gracefully");
        assert_eq!(gate.effective_analytics_max(), 1);
        assert!(gate.try_acquire_classified(false).is_none());

        // Dropping 1 of 3 active still leaves 2 >= 1, so new analytics must remain blocked
        // while OLTP still has 2 free slots!
        drop(a3);
        assert!(gate.try_acquire_classified(false).is_none());
        let o1 = gate.try_acquire_classified(true).expect("o1");
        let o2 = gate.try_acquire_classified(true).expect("o2");
        drop((o1, o2));

        // Queue an analytics waiter and drop/cancel its future before wakeup -> RAII release.
        let mut cx = Context::from_waker(Waker::noop());
        {
            let g = gate.clone();
            let mut cancelled_scan = std::pin::pin!(g.acquire_classified(false));
            assert!(cancelled_scan.as_mut().poll(&mut cx).is_pending());
            assert_eq!(gate.metrics_snapshot().analytics.queued, 1);
        }
        assert_eq!(gate.metrics_snapshot().analytics.queued, 0);
        assert_eq!(gate.metrics_snapshot().analytics.cancelled_total, 1);

        // Queue another analytics waiter, then loosen cap live from 1 -> 3: waiter wakes immediately!
        let g2 = gate.clone();
        let wake_task = tokio::spawn(async move { g2.acquire_classified(false).await });
        for _ in 0..50 {
            if gate.metrics_snapshot().analytics.queued == 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        gate.set_analytics_max_concurrency(3)
            .expect("live loosen wakes waiter");
        let a4 = tokio::time::timeout(Duration::from_millis(200), wake_task)
            .await
            .expect("waiter must wake immediately on live loosen")
            .expect("join")
            .expect("permit");
        drop((a1, a2, a4));

        // Saturation QueueFull increments rejected_total cleanly without leaking permits.
        let tiny = ExecutionAdmission::new(2, 0);
        tiny.set_analytics_max_concurrency(1).expect("cap=1");
        let hold = tiny.try_acquire_classified(false).expect("hold");
        let err = tiny
            .acquire_classified(false)
            .await
            .expect_err("queued_max=0 rejects 2nd analytics");
        assert_eq!(err, ExecutionAdmissionError::QueueFull);
        assert_eq!(tiny.metrics_snapshot().analytics.rejected_total, 1);
        drop(hold);
        assert_eq!(tiny.active(), 0);
    }

    #[test]
    fn b84b_config_validation_rejects_invalid_and_overflow_bounds() {
        let gate = ExecutionAdmission::new(4, 8);
        // Valid boundaries.
        assert!(gate.set_analytics_max_concurrency(4).is_ok());
        assert!(gate.set_analytics_max_concurrency(0).is_ok());
        assert!(gate.set_oltp_reserved_slots(3).is_ok());
        assert_eq!(gate.effective_analytics_max(), 1);
        assert!(gate.set_oltp_reserved_slots(0).is_ok());
        assert_eq!(gate.effective_analytics_max(), 3);

        // Invalid bounds must fail without mutating current policy.
        assert!(gate.set_analytics_max_concurrency(5).is_err());
        assert!(gate.set_oltp_reserved_slots(4).is_err());
        assert!(gate.set_oltp_reserved_slots(99).is_err());
        assert_eq!(
            gate.analytics_reserve_policy(),
            AnalyticsReservePolicy::disabled()
        );

        // Single-worker host rejects any positive oltp_reserved_slots.
        let single = ExecutionAdmission::new(1, 4);
        assert!(single.set_oltp_reserved_slots(1).is_err());
        assert!(single.set_analytics_max_concurrency(2).is_err());
        assert!(single.set_analytics_max_concurrency(1).is_ok());

        // Value parser checks.
        assert_eq!(
            AnalyticsReservePolicy::parse_config_value(
                ANALYTICS_MAX_CONCURRENCY_CONFIG_KEY,
                &reddb_types::Value::Integer(2)
            ),
            Ok(2)
        );
        assert_eq!(
            AnalyticsReservePolicy::parse_config_value(
                OLTP_RESERVED_SLOTS_CONFIG_KEY,
                &reddb_types::Value::text(" 3 ")
            ),
            Ok(3)
        );
        assert!(AnalyticsReservePolicy::parse_config_value(
            ANALYTICS_MAX_CONCURRENCY_CONFIG_KEY,
            &reddb_types::Value::Integer(-1)
        )
        .is_err());
        assert!(AnalyticsReservePolicy::parse_config_value(
            OLTP_RESERVED_SLOTS_CONFIG_KEY,
            &reddb_types::Value::Boolean(true)
        )
        .is_err());
        assert!(AnalyticsReservePolicy::parse_config_value(
            OLTP_RESERVED_SLOTS_CONFIG_KEY,
            &reddb_types::Value::text("abc")
        )
        .is_err());
    }

    #[test]
    fn b84b_set_config_persists_and_reloads_analytics_reserve_on_reopen() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("b84b-admission-config.rdb");
        let opts = crate::RedDBOptions::persistent(path.clone());

        {
            let rt = crate::RedDBRuntime::with_options(opts.clone()).expect("open 1");
            let admission = rt.execution_admission();
            assert_eq!(
                admission.analytics_reserve_policy(),
                AnalyticsReservePolicy::disabled(),
                "B-84b reserve must be strictly OFF by default"
            );
            let active_max = admission.active_max();

            // Enable opt-in analytics cap via live SET CONFIG.
            rt.execute_query(&format!(
                "SET CONFIG {ANALYTICS_MAX_CONCURRENCY_CONFIG_KEY} = 1"
            ))
            .expect("set analytics_max_concurrency=1");
            assert_eq!(
                rt.execution_admission().analytics_reserve_policy(),
                AnalyticsReservePolicy {
                    analytics_max_concurrency: 1,
                    oltp_reserved_slots: 0,
                }
            );
            assert_eq!(rt.execution_admission().effective_analytics_max(), 1);

            // Out-of-range / negative values must fail cleanly and leave live policy intact.
            assert!(rt
                .execute_query(&format!(
                    "SET CONFIG {ANALYTICS_MAX_CONCURRENCY_CONFIG_KEY} = {}",
                    active_max + 10
                ))
                .is_err());
            assert!(rt
                .execute_query(&format!(
                    "SET CONFIG {OLTP_RESERVED_SLOTS_CONFIG_KEY} = {active_max}"
                ))
                .is_err());
            assert!(rt
                .execute_query(&format!(
                    "SET CONFIG {ANALYTICS_MAX_CONCURRENCY_CONFIG_KEY} = -1"
                ))
                .is_err());
            assert_eq!(
                rt.execution_admission()
                    .analytics_reserve_policy()
                    .analytics_max_concurrency,
                1
            );

            rt.flush().expect("flush");
        }

        // Reopen must restore the persisted opt-in policy cleanly, and setting 0 disables it.
        {
            let rt2 = crate::RedDBRuntime::with_options(opts).expect("open 2");
            assert_eq!(
                rt2.execution_admission().analytics_reserve_policy(),
                AnalyticsReservePolicy {
                    analytics_max_concurrency: 1,
                    oltp_reserved_slots: 0,
                }
            );
            assert_eq!(rt2.execution_admission().effective_analytics_max(), 1);

            rt2.execute_query(&format!(
                "SET CONFIG {ANALYTICS_MAX_CONCURRENCY_CONFIG_KEY} = 0"
            ))
            .expect("disable back to 0");
            assert_eq!(
                rt2.execution_admission().analytics_reserve_policy(),
                AnalyticsReservePolicy::disabled()
            );
        }
    }

    #[tokio::test]
    async fn b105_execution_admission_lockfree_fast_path_reserve_and_reconfig_parity() {
        let gate = ExecutionAdmission::new(8, 32);
        gate.set_analytics_reserve_policy(AnalyticsReservePolicy {
            analytics_max_concurrency: 3,
            oltp_reserved_slots: 2,
        })
        .expect("set reserve policy");
        assert_eq!(gate.effective_analytics_max(), 3);

        // 1. 8-thread lock-free contention stress verifying strict active/analytics bounds
        //    and exact striped admitted_total parity.
        let live_total = Arc::new(AtomicUsize::new(0));
        let max_total = Arc::new(AtomicUsize::new(0));
        let live_analytics = Arc::new(AtomicUsize::new(0));
        let max_analytics = Arc::new(AtomicUsize::new(0));
        let oltp_ok = Arc::new(AtomicU64::new(0));
        let analytics_ok = Arc::new(AtomicU64::new(0));
        let start_barrier = Arc::new(std::sync::Barrier::new(8));

        let mut workers = Vec::with_capacity(8);
        for tid in 0..8usize {
            let g = gate.clone();
            let lt = Arc::clone(&live_total);
            let mt = Arc::clone(&max_total);
            let la = Arc::clone(&live_analytics);
            let ma = Arc::clone(&max_analytics);
            let oo = Arc::clone(&oltp_ok);
            let ao = Arc::clone(&analytics_ok);
            let bar = Arc::clone(&start_barrier);
            workers.push(std::thread::spawn(move || {
                bar.wait();
                for iter in 0..2_000usize {
                    let is_oltp = ((tid + iter) % 3) != 0;
                    if let Some(permit) = g.try_acquire_classified(is_oltp) {
                        let cur_t = lt.fetch_add(1, Ordering::AcqRel) + 1;
                        mt.fetch_max(cur_t, Ordering::Relaxed);
                        if is_oltp {
                            oo.fetch_add(1, Ordering::Relaxed);
                        } else {
                            let cur_a = la.fetch_add(1, Ordering::AcqRel) + 1;
                            ma.fetch_max(cur_a, Ordering::Relaxed);
                            ao.fetch_add(1, Ordering::Relaxed);
                            la.fetch_sub(1, Ordering::AcqRel);
                        }
                        lt.fetch_sub(1, Ordering::AcqRel);
                        drop(permit);
                    }
                }
            }));
        }
        for w in workers {
            w.join().expect("b105 admission worker");
        }

        assert!(max_total.load(Ordering::Acquire) <= 8);
        assert!(max_analytics.load(Ordering::Acquire) <= 3);
        assert_eq!(gate.active(), 0);
        assert_eq!(gate.queued(), 0);
        let snap = gate.metrics_snapshot();
        assert_eq!(snap.oltp.active, 0);
        assert_eq!(snap.analytics.active, 0);
        assert_eq!(snap.oltp.admitted_total, oltp_ok.load(Ordering::Acquire));
        assert_eq!(
            snap.analytics.admitted_total,
            analytics_ok.load(Ordering::Acquire)
        );

        // 2. Analytics cap saturation + OLTP fast-path bypass + live policy expansion wakeup.
        let a1 = gate.try_acquire_classified(false).expect("a1");
        let a2 = gate.try_acquire_classified(false).expect("a2");
        let a3 = gate.try_acquire_classified(false).expect("a3");
        assert!(
            gate.try_acquire_classified(false).is_none(),
            "analytics cap=3 must reject 4th immediate analytics acquire"
        );

        let g_wait = gate.clone();
        let queued_analytics = tokio::spawn(async move { g_wait.acquire_classified(false).await });
        for _ in 0..200 {
            if gate.queued() == 1 {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert_eq!(gate.queued(), 1);

        // Even while an analytics waiter is queued, OLTP must still admit immediately
        // into the reserved slots without blocking behind analytics.
        let o1 = gate
            .try_acquire_classified(true)
            .expect("OLTP must bypass analytics-only queue");
        assert_eq!(gate.active(), 4);
        assert_eq!(gate.queued(), 1);
        drop(o1);

        // Expanding analytics cap live from 3 -> 4 must immediately wake the queued waiter.
        gate.set_analytics_max_concurrency(4)
            .expect("expand analytics cap live");
        let a4 = tokio::time::timeout(Duration::from_secs(2), queued_analytics)
            .await
            .expect("queued analytics woke on live cap expansion")
            .expect("task join")
            .expect("permit ok");
        assert_eq!(gate.queued(), 0);
        assert_eq!(gate.active(), 4);
        drop((a1, a2, a3, a4));
        assert_eq!(gate.active(), 0);
        assert_eq!(gate.queued(), 0);
    }
}
