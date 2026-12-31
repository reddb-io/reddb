use crate::runtime::query_exec::dashboard_dedupe::DashboardDedupeCoordinator;
use crate::runtime::query_exec::dashboard_dedupe::DashboardDedupeMetricsSnapshot;
use crate::utils::AutoTuningPlan;
use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use parking_lot::Mutex;
use tokio::runtime::Handle;
use tokio::sync::oneshot;

pub const DISABLE_EXECUTION_ADMISSION_GATE_ENV: &str = "REDDB_DISABLE_EXECUTION_ADMISSION_GATE";

#[inline]
pub(crate) fn parse_gate_disabled_flag(value: &str) -> bool {
    matches!(
        value.trim().to_ascii_lowercase().as_str(),
        "1" | "true" | "yes" | "on"
    )
}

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

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PreAuthAdmissionSnapshot {
    pub active: usize,
    pub active_max: usize,
    pub queued: usize,
    pub queued_max: usize,
    pub admitted_total: u64,
    pub shed_total: u64,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct AdmissionShieldSnapshot {
    pub transaction: TransactionAdmissionSnapshot,
    pub pre_auth: PreAuthAdmissionSnapshot,
}

pub const ANALYTICS_MAX_CONCURRENCY_CONFIG_KEY: &str =
    "runtime.execution_admission.analytics_max_concurrency";

pub const OLTP_RESERVED_SLOTS_CONFIG_KEY: &str = "runtime.execution_admission.oltp_reserved_slots";

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct AnalyticsReservePolicy {
    pub analytics_max_concurrency: usize,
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
    pub fn validate_for_active_max(self, active_max: usize) -> Result<(), String> {
        crate::bail_if!(self.analytics_max_concurrency > active_max, format!(
                "{ANALYTICS_MAX_CONCURRENCY_CONFIG_KEY} ({}) exceeds execution admission active_max ({active_max})",
                self.analytics_max_concurrency
            ));
        crate::bail_if!(self.oltp_reserved_slots > 0 && self.oltp_reserved_slots >= active_max, format!(
                "{OLTP_RESERVED_SLOTS_CONFIG_KEY} ({}) must be strictly less than execution admission active_max ({active_max}) so analytics retains at least 1 slot",
                self.oltp_reserved_slots
            ));
        Ok(())
    }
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

#[derive(Debug)]
pub struct TransactionPermit {
    gate: TransactionAdmissionGate,
    admin_bypass: bool,
    armed: bool,
    wait: Duration,
}

impl TransactionPermit {
    #[inline]
    pub fn wait(&self) -> Duration {
        self.wait
    }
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
    pub(crate) fn from_tuning_plan(plan: &AutoTuningPlan) -> Self {
        let active_max = plan.io_execution_workers.clamp(8, 128);
        let queued_max = plan.http_max_handlers.saturating_mul(2).clamp(32, 1024);
        let admin_reserve = (plan.tokio_workers / 2).clamp(4, 8);
        Self::new(active_max, queued_max, admin_reserve)
    }
    #[inline]
    pub fn is_enabled(&self) -> bool {
        !self.inner.disabled.load(Ordering::Relaxed)
    }
    pub(crate) fn set_disabled(&self, disabled: bool) {
        self.inner.disabled.store(disabled, Ordering::Release);
    }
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
    pub(crate) fn record_timeout_rejection(&self) {
        self.inner.rejected_total.fetch_add(1, Ordering::Relaxed);
    }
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
    pub async fn acquire_if_enabled(
        &self,
    ) -> Result<Option<TransactionPermit>, ExecutionAdmissionError> {
        if !self.is_enabled() {
            return Ok(None);
        }
        self.acquire().await.map(Some)
    }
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

#[derive(Debug)]
pub struct PreAuthPermit {
    admission: PreAuthAdmission,
    armed: bool,
    wait: Duration,
}

impl PreAuthPermit {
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
    pub(crate) fn from_tuning_plan(plan: &AutoTuningPlan) -> Self {
        let active_max = plan.io_execution_workers.clamp(8, 64);
        let queued_max = plan.io_execution_workers.saturating_mul(4).clamp(32, 256);
        Self::new(active_max, queued_max)
    }
    #[inline]
    pub fn is_enabled(&self) -> bool {
        !self.inner.disabled.load(Ordering::Relaxed)
    }
    pub(crate) fn set_disabled(&self, disabled: bool) {
        self.inner.disabled.store(disabled, Ordering::Release);
    }
    pub(crate) fn reconfigure(&self, active_max: usize, queued_max: usize) {
        let state = self.inner.state.lock();
        self.inner
            .active_max
            .store(active_max.max(1), Ordering::Release);
        self.inner.queued_max.store(queued_max, Ordering::Release);
        self.wake_next_fifo(state);
    }
    pub(crate) fn record_timeout_shed(&self) {
        self.inner.shed_total.fetch_add(1, Ordering::Relaxed);
    }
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
    pub async fn acquire_if_enabled(
        &self,
    ) -> Result<Option<PreAuthPermit>, ExecutionAdmissionError> {
        if !self.is_enabled() {
            return Ok(None);
        }
        self.acquire().await.map(Some)
    }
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

struct Inner {
    active_max: usize,
    queued_max: usize,
    fast_state: PaddedAtomicU64,
    effective_bulk_limit: PaddedAtomicUsize,
    lent: PaddedAtomicUsize,
    admit_stripes: Box<[AdmitStatStripe]>,
    txn_gate: TransactionAdmissionGate,
    pre_auth: PreAuthAdmission,
    state: Mutex<State>,
    dashboard_dedupe: parking_lot::RwLock<Option<Arc<DashboardDedupeCoordinator>>>,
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
    scan_slots: usize,
    next_id: u64,
    waiting: VecDeque<Waiter>,
    picking: usize,
    reserve_policy: AnalyticsReservePolicy,
    oltp_counters: ClassCounters,
    analytics_counters: ClassCounters,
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

#[derive(Debug)]
pub(crate) struct ExecutionPermit {
    admission: ExecutionAdmission,
    latency: bool,
    blocking: bool,
    #[cfg(test)]
    scheduled_at: Instant,
    wait: Duration,
}

thread_local! {
    static SCAN_CALLER: std::cell::Cell<*const Inner> = const { std::cell::Cell::new(std::ptr::null()) };
}

impl ExecutionPermit {
    pub(crate) fn with_scan_caller<T>(permit: Option<&mut Self>, run: impl FnOnce() -> T) -> T {
        struct Restore(*const Inner);
        impl Drop for Restore {
            fn drop(&mut self) {
                SCAN_CALLER.set(self.0);
            }
        }
        let gate = permit.map_or(std::ptr::null(), |p| Arc::as_ptr(&p.admission.inner));
        let _restore = Restore(SCAN_CALLER.replace(gate));
        run()
    }
    pub(crate) fn wait(&self) -> Duration {
        self.wait
    }
    #[cfg(test)]
    #[inline]
    pub(crate) fn scheduled_at(&self) -> Instant {
        self.scheduled_at
    }
    #[cfg(test)]
    #[inline]
    pub(crate) fn is_latency(&self) -> bool {
        self.latency
    }
}

impl Drop for ExecutionPermit {
    fn drop(&mut self) {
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

pub(crate) struct LentSlot(ExecutionAdmission);

pub(crate) struct ScanWorkers {
    admission: ExecutionAdmission,
    slots: usize,
    pub(crate) workers: usize,
}

impl Drop for ScanWorkers {
    fn drop(&mut self) {
        let mut state = self.admission.inner.state.lock();
        state.scan_slots -= self.slots;
        self.admission.inner.fast_state.0.fetch_sub(
            ExecutionAdmission::permit_delta(false) * self.slots as u64,
            Ordering::AcqRel,
        );
        self.admission.progress(state);
    }
}

impl Drop for LentSlot {
    fn drop(&mut self) {
        self.0.inner.lent.0.fetch_sub(1, Ordering::AcqRel);
    }
}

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
    pub(crate) fn is_exclusive(&mut self) -> bool {
        let Some(inner) = Arc::get_mut(&mut self.inner) else {
            return false;
        };
        Arc::get_mut(&mut inner.txn_gate.inner).is_some()
            && Arc::get_mut(&mut inner.pre_auth.inner).is_some()
    }
    pub(crate) fn for_host() -> Self {
        let cores = std::thread::available_parallelism()
            .map(|parallelism| parallelism.get())
            .unwrap_or(1);
        let total = (2 * cores).clamp(8, 256);
        Self::new(cores.min(total), total.saturating_sub(cores))
    }
    pub(crate) fn from_tuning_plan(plan: &AutoTuningPlan) -> Self {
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
        assert!(
            active_max > 0,
            "execution admission active_max must be positive"
        );
        assert!(
            active_max <= EXEC_ACTIVE_MASK as usize,
            "execution admission active_max exceeds packed fast-state width"
        );
        let txn_active = active_max.max(8);
        let txn_queued = queued_max.max(txn_active.saturating_mul(2));
        let pre_auth_active = active_max.clamp(4, 64);
        let pre_auth_queued = queued_max.max(pre_auth_active.saturating_mul(2));
        let initial_bulk_limit =
            AnalyticsReservePolicy::disabled().effective_bulk_limit(active_max);
        Self {
            inner: Arc::new(Inner {
                active_max,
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
    pub(crate) fn transaction_gate(&self) -> &TransactionAdmissionGate {
        &self.inner.txn_gate
    }
    pub(crate) fn pre_auth(&self) -> &PreAuthAdmission {
        &self.inner.pre_auth
    }
    pub(crate) fn set_gate_disabled(&self, disabled: bool) {
        self.inner.txn_gate.set_disabled(disabled);
        self.inner.pre_auth.set_disabled(disabled);
    }
    pub(crate) fn attach_dashboard_dedupe(&self, coordinator: Arc<DashboardDedupeCoordinator>) {
        *self.inner.dashboard_dedupe.write() = Some(coordinator);
    }
    pub(crate) fn dashboard_dedupe(&self) -> Option<Arc<DashboardDedupeCoordinator>> {
        self.inner.dashboard_dedupe.read().clone()
    }
    pub(crate) fn shield_snapshot(&self) -> AdmissionShieldSnapshot {
        AdmissionShieldSnapshot {
            transaction: self.transaction_gate().snapshot(),
            pre_auth: self.pre_auth().snapshot(),
        }
    }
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
                DashboardDedupeMetricsSnapshot::default(),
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
    pub(crate) fn try_borrow_scan_workers(
        &self,
        requested: usize,
        cpu_limit: usize,
    ) -> Option<ScanWorkers> {
        if requested <= 1 || cpu_limit <= 1 {
            return None;
        }
        let mut state = self.inner.state.try_lock()?;
        let cur = self.inner.fast_state.0.load(Ordering::Acquire);
        if cur >> EXEC_WAITING_SHIFT != 0 {
            return None;
        }
        let active = (cur & EXEC_ACTIVE_MASK) as usize;
        let bulk = ((cur >> EXEC_BULK_SHIFT) & EXEC_BULK_MASK) as usize;
        let direct_caller = usize::from(SCAN_CALLER.get() != Arc::as_ptr(&self.inner));
        let bulk_limit = state.reserve_policy.effective_bulk_limit(self.active_max());
        let slots = (requested - 1 + direct_caller)
            .min(cpu_limit.min(self.active_max()).saturating_sub(active))
            .min(bulk_limit.saturating_sub(bulk));
        if slots <= direct_caller {
            return None;
        }
        let delta = Self::permit_delta(false) * slots as u64;
        self.inner
            .fast_state
            .0
            .compare_exchange(cur, cur + delta, Ordering::AcqRel, Ordering::Acquire)
            .ok()?;
        let workers = 1 + slots - direct_caller;
        state.scan_slots += slots;
        Some(ScanWorkers {
            admission: self.clone(),
            slots,
            workers,
        })
    }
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
    }
    pub(crate) fn queued_max(&self) -> usize {
        self.inner.queued_max
    }
    pub(crate) fn queued(&self) -> usize {
        ((self.inner.fast_state.0.load(Ordering::Acquire) >> EXEC_WAITING_SHIFT) as usize)
            .min(self.queued_max())
    }
    pub(crate) fn analytics_reserve_policy(&self) -> AnalyticsReservePolicy {
        self.inner.state.lock().reserve_policy
    }
    #[cfg(test)]
    pub(crate) fn effective_analytics_max(&self) -> usize {
        self.inner.effective_bulk_limit.0.load(Ordering::Acquire)
    }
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
    pub(crate) fn metrics_snapshot(&self) -> ExecutionAdmissionMetricsSnapshot {
        let state = self.inner.state.lock();
        let (active, bulk_active) = self.load_counts();
        let (fast_oltp, fast_analytics) = self.sum_fast_admitted();
        let oltp_active = active.saturating_sub(bulk_active);
        let oltp_queued = state.waiting.len().saturating_sub(state.bulk_waiting);
        ExecutionAdmissionMetricsSnapshot {
            active_max: self.active_max(),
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
                active: bulk_active - state.scan_slots,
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
    #[inline]
    fn bulk_limit_locked(&self, state: &State) -> usize {
        state.reserve_policy.effective_bulk_limit(self.active_max()) + self.lent()
    }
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
        if bulk_active >= bulk_limit {
            return state.waiting.iter().position(|w| w.latency);
        }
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
                    #[cfg(test)]
                    scheduled_at: Instant::now(),
                    wait: Duration::ZERO,
                });
            }
        }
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
        self.inner
            .fast_state
            .0
            .fetch_add(EXEC_WAITING_ONE, Ordering::AcqRel);
        let (active, bulk_active) = self.load_counts();
        let bulk_limit = self.bulk_limit_locked(&state);
        if active + state.waiting.len() >= self.active_max().saturating_add(self.queued_max())
            || (!latency
                && bulk_active + state.bulk_waiting >= bulk_limit.saturating_add(self.queued_max()))
        {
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
        state.waiting.push_back(Waiter {
            id,
            latency,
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
    fn progress<'a>(&'a self, mut state: parking_lot::MutexGuard<'a, State>) {
        loop {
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
            let waiter = state.remove(index);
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
            let waiter = state.remove(index);
            let Target::Blocking(_, run) = waiter.target else {
                unreachable!()
            };
            let wait = waiter.started.elapsed();
            let permit =
                self.take_from_waiter(&mut state, waiter.latency, true, waiter.started, wait);
            self.progress(state);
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
    fn scan_workers_share_cpu_and_preserve_bulk_and_probe_capacity() {
        for (slots, cpu, callers, expected) in [
            (1, 4, 1, 0),
            (2, 4, 1, 0),
            (4, 8, 2, 1),
            (32, 1, 1, 0),
            (32, 2, 1, 1),
            (32, 2, 2, 0),
            (32, 4, 2, 2),
        ] {
            let gate = ExecutionAdmission::new(slots, 4);
            let mut parents: Vec<_> = (0..callers)
                .map(|_| gate.try_acquire_classified(false).unwrap())
                .collect();
            let before = gate.metrics_snapshot();
            let start = std::sync::Barrier::new(callers);
            let held = std::thread::scope(|scope| {
                let (gate, start) = (&gate, &start);
                let handles: Vec<_> = parents
                    .iter_mut()
                    .map(|parent| {
                        scope.spawn(move || {
                            ExecutionPermit::with_scan_caller(Some(parent), || {
                                start.wait();
                                gate.try_borrow_scan_workers(cpu, cpu)
                            })
                        })
                    })
                    .collect();
                handles
                    .into_iter()
                    .filter_map(|h| h.join().unwrap())
                    .collect::<Vec<_>>()
            });
            assert_eq!(held.iter().map(|w| w.workers - 1).sum::<usize>(), expected);
            assert_eq!(gate.active(), callers + expected);
            assert_eq!(gate.metrics_snapshot(), before);
            assert_eq!(gate.try_acquire_classified(true).is_some(), slots > 1);
            drop(held);
            assert_eq!(gate.active(), callers);
            drop(parents);
            assert_eq!((gate.active(), gate.queued()), (0, 0));
        }
    }
    #[test]
    fn direct_scans_cannot_use_another_threads_latency_permit() {
        let gate = ExecutionAdmission::new(32, 4);
        let mut busy = gate.try_acquire_classified(true).unwrap();
        let before = gate.metrics_snapshot();
        let direct = ExecutionPermit::with_scan_caller(Some(&mut busy), || {
            std::thread::scope(|scope| {
                scope
                    .spawn(|| gate.try_borrow_scan_workers(4, 4).unwrap())
                    .join()
                    .unwrap()
            })
        });
        assert_eq!((direct.workers, gate.active()), (3, 4));
        assert_eq!(gate.metrics_snapshot(), before);
        drop((direct, busy));
        assert_eq!(gate.active(), 0);
    }
    #[test]
    fn only_the_owning_bulk_caller_can_reuse_its_slot() {
        let gate = ExecutionAdmission::new(32, 4);
        gate.set_analytics_max_concurrency(2).unwrap();
        let mut busy = gate.try_acquire_classified(false).unwrap();
        let other = ExecutionAdmission::new(32, 4);
        let mut unrelated = other.try_acquire_classified(false).unwrap();
        assert!(gate.try_borrow_scan_workers(2, 4).is_none());
        ExecutionPermit::with_scan_caller(Some(&mut busy), || {
            ExecutionPermit::with_scan_caller(Some(&mut unrelated), || {
                assert!(gate.try_borrow_scan_workers(2, 4).is_none());
            });
            let lease = gate.try_borrow_scan_workers(2, 4).unwrap();
            assert_eq!((lease.workers, gate.active()), (2, 2));
        });
        assert!(gate.try_borrow_scan_workers(2, 4).is_none());
        assert_eq!(gate.active(), 1);
    }
    #[test]
    fn scan_workers_wake_fifo_waiters_after_cancellation() {
        let gate = ExecutionAdmission::new(3, 4);
        let mut parent = gate.try_acquire_classified(false).unwrap();
        let workers = ExecutionPermit::with_scan_caller(Some(&mut parent), || {
            gate.try_borrow_scan_workers(3, 3).unwrap()
        });
        let mut first = Box::pin(gate.acquire());
        let mut cancelled = Box::pin(gate.acquire());
        let mut last = Box::pin(gate.acquire());
        assert!(poll_once(first.as_mut()).is_none());
        assert!(poll_once(cancelled.as_mut()).is_none());
        assert!(poll_once(last.as_mut()).is_none());
        drop(cancelled);
        assert_eq!((gate.active(), gate.queued()), (2, 2));
        drop(workers);
        assert!(gate.try_borrow_scan_workers(3, 3).is_none());
        assert!(poll_once(last.as_mut()).is_none());
        let first_permit = poll_once(first.as_mut()).unwrap().unwrap();
        drop(first_permit);
        let last_permit = poll_once(last.as_mut()).unwrap().unwrap();
        drop((last_permit, parent));
        assert_eq!((gate.active(), gate.queued()), (0, 0));
        let snap = gate.metrics_snapshot().analytics;
        assert_eq!(snap.admitted_total, 3);
        assert_eq!((snap.queued_total, snap.cancelled_total), (3, 1));
    }
    #[test]
    fn cancelling_a_scan_returns_all_borrowed_slots() {
        let gate = ExecutionAdmission::new(8, 4);
        let mut parent = gate.try_acquire_classified(false).unwrap();
        let mut scan = Box::pin(async {
            let _lease = ExecutionPermit::with_scan_caller(Some(&mut parent), || {
                gate.try_borrow_scan_workers(4, 4).unwrap()
            });
            std::future::pending::<()>().await;
        });
        assert!(poll_once(scan.as_mut()).is_none());
        assert_eq!(gate.active(), 4);
        drop(scan);
        assert_eq!(gate.active(), 1);
        ExecutionPermit::with_scan_caller(Some(&mut parent), || {
            assert_eq!(gate.try_borrow_scan_workers(4, 4).unwrap().workers, 4);
        });
        drop(parent);
        assert_eq!(gate.active(), 0);
    }
    #[test]
    fn scan_workers_count_direct_callers_and_respect_policy_and_contention() {
        let gate = ExecutionAdmission::new(32, 4);
        gate.set_analytics_max_concurrency(4).unwrap();
        let state = gate.inner.state.lock();
        assert!(gate.try_borrow_scan_workers(4, 8).is_none());
        drop(state);
        let first = gate.try_borrow_scan_workers(2, 8).unwrap();
        let second = gate.try_borrow_scan_workers(8, 8).unwrap();
        assert_eq!((first.workers, second.workers, gate.active()), (2, 2, 4));
        assert!(gate.try_borrow_scan_workers(8, 8).is_none());
        assert_eq!(
            gate.metrics_snapshot().analytics,
            AdmissionClassMetrics::default()
        );
        drop((first, second));
        assert_eq!(gate.active(), 0);
    }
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
        drop(returning);
        assert_eq!((gate.active(), gate.queued()), (1, 3));
        release.send(()).unwrap();
        drop(send);
        assert_eq!(recv.into_iter().collect::<Vec<_>>(), [3, 1, 2]);
        drop(busy);
        assert_eq!((gate.active(), gate.queued()), (0, 0));
    }
    #[tokio::test]
    async fn a_waiting_statement_lends_its_slot() {
        let gate = ExecutionAdmission::new(2, 4);
        let first = gate.try_acquire_classified(false).expect("");
        assert!(gate.try_acquire_classified(false).is_none());
        let peer = gate.clone();
        let mut queued = std::pin::pin!(peer.acquire());
        assert!(poll_once(queued.as_mut()).is_none());
        let lent = gate.lend_slot();
        let second = poll_once(queued.as_mut()).expect("").expect("");
        let lent_too = gate.lend_slot();
        let third = gate.try_acquire_classified(false).expect("");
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
                panic!();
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
        let fast = gate.try_acquire_classified(true).expect("");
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
        let first = admission.acquire().await.expect("");
        assert_eq!(admission.active(), 1);
        let mut waiter = std::pin::pin!(admission.acquire());
        assert!(waiter
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_pending());
        assert_eq!(admission.queued(), 1);
        drop(first);
        let second = waiter.await.expect("");
        assert_eq!(admission.queued(), 0);
        assert_eq!(admission.active(), 1);
        drop(second);
        assert_eq!(admission.active(), 0);
    }
    #[tokio::test]
    async fn queue_capacity_is_hard_bounded() {
        let admission = ExecutionAdmission::new(1, 1);
        let active = admission.acquire().await.expect("");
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
        let active = admission.acquire().await.expect("");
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
                let _permit = admission.acquire_latency().await.expect("");
                let now = active.fetch_add(1, Ordering::AcqRel) + 1;
                active_high_water.fetch_max(now, Ordering::Relaxed);
                pair.wait().await;
                active.fetch_sub(1, Ordering::Release);
            }));
        }
        barrier.wait().await;
        for task in tasks {
            task.await.expect("");
        }
        assert_eq!(active_high_water.load(Ordering::Relaxed), 2);
        assert_eq!(admission.active(), 0);
        assert_eq!(admission.queued(), 0);
    }
    #[tokio::test]
    async fn bulk_waiters_share_fifo_order_without_occupying_latency_reserve() {
        let admission = ExecutionAdmission::new(3, 3);
        let first = admission.acquire().await.expect("");
        let second = admission.acquire().await.expect("");
        assert_eq!(admission.active(), 2);
        let peer = admission.clone();
        let mut earlier = std::pin::pin!(peer.acquire());
        let mut later = std::pin::pin!(admission.acquire());
        let mut cx = Context::from_waker(Waker::noop());
        assert!(earlier.as_mut().poll(&mut cx).is_pending());
        assert!(later.as_mut().poll(&mut cx).is_pending());
        assert_eq!(admission.queued(), 2);
        let latency = admission.acquire_latency().await.expect("");
        assert_eq!(admission.active(), 3);
        drop(latency);
        assert_eq!(admission.active(), 2);
        assert!(earlier.as_mut().poll(&mut cx).is_pending());
        drop(first);
        assert!(later.as_mut().poll(&mut cx).is_pending());
        let third = earlier.await.expect("");
        assert_eq!(peer.queued(), 1);
        drop(second);
        let fourth = later.await.expect("");
        assert_eq!(admission.queued(), 0);
        drop(third);
        drop(fourth);
        assert_eq!(admission.active(), 0);
    }
    #[tokio::test]
    async fn transaction_gate_enforces_fifo_and_reserves_admin_bypass_under_saturation() {
        let gate = TransactionAdmissionGate::new(2, 2, 2);
        let t1 = gate.acquire().await.expect("");
        let t2 = gate.acquire().await.expect("");
        assert!(!t1.is_admin_bypass());
        let g3 = gate.clone();
        let mut t3_fut = std::pin::pin!(g3.acquire());
        let g4 = gate.clone();
        let mut t4_fut = std::pin::pin!(g4.acquire());
        let mut cx = Context::from_waker(Waker::noop());
        assert!(t3_fut.as_mut().poll(&mut cx).is_pending());
        assert!(t4_fut.as_mut().poll(&mut cx).is_pending());
        assert_eq!(
            gate.acquire().await.unwrap_err(),
            ExecutionAdmissionError::QueueFull
        );
        assert_eq!(gate.snapshot().rejected_total, 1);
        let admin1 = gate.try_acquire_admin_bypass().expect("");
        let admin2 = gate.try_acquire_admin_bypass().expect("");
        assert!(admin1.is_admin_bypass());
        assert!(gate.try_acquire_admin_bypass().is_none());
        assert_eq!(gate.snapshot().admin_active, 2);
        drop(admin1);
        drop(admin2);
        assert_eq!(gate.snapshot().admin_active, 0);
        drop(t1);
        assert!(t4_fut.as_mut().poll(&mut cx).is_pending());
        let t3 = t3_fut.await.expect("");
        assert!(t3.wait() >= Duration::ZERO);
        drop(t2);
        let t4 = t4_fut.await.expect("");
        drop(t3);
        drop(t4);
        let snap = gate.snapshot();
        assert_eq!((snap.active, snap.queued, snap.admin_active), (0, 0, 0));
    }
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn transaction_gate_eliminates_deadlock_under_64_concurrent_multistatement_txns() {
        let gate = TransactionAdmissionGate::new(4, 128, 2);
        let shared_row_lock = Arc::new(tokio::sync::Mutex::new(0u64));
        let mut tasks = Vec::new();
        for _ in 0..64 {
            let g = gate.clone();
            let row = Arc::clone(&shared_row_lock);
            tasks.push(tokio::spawn(async move {
                let _txn_permit = g.acquire().await.expect("");
                let mut guard = row.lock().await;
                *guard += 1;
                tokio::task::yield_now().await;
                *guard += 1;
                drop(guard);
            }));
        }
        for t in tasks {
            t.await.expect("");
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
                    Err(other) => panic!("{other:?}"),
                }
            }));
        }
        let mut admitted = 0usize;
        let mut shed = 0usize;
        for t in tasks {
            if t.await.expect("") {
                admitted += 1;
            } else {
                shed += 1;
            }
        }
        assert!(peak_active.load(Ordering::SeqCst) <= 4);
        assert!(admitted >= 4);
        assert!(shed > 0);
        let snap = pre_auth.snapshot();
        assert_eq!((snap.active, snap.queued), (0, 0));
        assert_eq!(snap.shed_total as usize, shed);
        assert_eq!(snap.admitted_total as usize, admitted);
    }
    #[tokio::test]
    async fn gate_rollback_switch_parser_and_live_bypass() {
        for truthy in ["1", "true", "TRUE", "yes", "On", "  1 "] {
            assert!(parse_gate_disabled_flag(truthy));
        }
        for falsy in ["", "0", "false", "no", "off", "random"] {
            assert!(!parse_gate_disabled_flag(falsy));
        }
        let admission = ExecutionAdmission::new(2, 2);
        admission.transaction_gate().reconfigure(1, 0, 1);
        admission.pre_auth().reconfigure(1, 0);
        let held_txn = admission
            .transaction_gate()
            .acquire_if_enabled()
            .await
            .expect("")
            .expect("");
        let held_pre = admission
            .pre_auth()
            .acquire_if_enabled()
            .await
            .expect("")
            .expect("");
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
        admission.set_gate_disabled(true);
        assert!(admission
            .transaction_gate()
            .acquire_if_enabled()
            .await
            .expect("")
            .is_none());
        assert!(admission
            .pre_auth()
            .acquire_if_enabled()
            .await
            .expect("")
            .is_none());
        let mut bypassed_metrics = String::new();
        admission.render_gate_metrics(&mut bypassed_metrics);
        assert!(bypassed_metrics.contains("reddb_execution_admission_gate_enabled 0\n"));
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
        let t1 = txn.acquire().await.expect("");
        let p1 = pre.acquire().await.expect("");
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
        assert_eq!(txn.snapshot().queued, 0);
        assert_eq!(pre.snapshot().queued, 0);
        drop(t1);
        drop(p1);
        let t2 = txn.try_acquire().expect("");
        let p2 = pre.try_acquire().expect("");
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
        let a1 = gate.try_acquire_classified(false).expect("");
        let a2 = gate.try_acquire_classified(false).expect("");
        let a3 = gate.try_acquire_classified(false).expect("");
        assert!(gate.try_acquire_classified(false).is_none());
        let o1 = gate.try_acquire_classified(true).expect("");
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
            gate.set_analytics_reserve_policy(policy).expect("");
            assert_eq!(gate.effective_analytics_max(), 2);
            let analytics_active = Arc::new(AtomicUsize::new(0));
            let analytics_peak = Arc::new(AtomicUsize::new(0));
            let first_two_ready = Arc::new(Barrier::new(3));
            let release_scans = Arc::new(tokio::sync::Notify::new());
            let mut scan_handles = Vec::with_capacity(8);
            for i in 0..8usize {
                let g = gate.clone();
                let cur = Arc::clone(&analytics_active);
                let peak = Arc::clone(&analytics_peak);
                let barrier = Arc::clone(&first_two_ready);
                let notify = Arc::clone(&release_scans);
                scan_handles.push(tokio::spawn(async move {
                    let before = Instant::now();
                    let permit = g.acquire_classified(false).await.expect("");
                    assert!(!permit.is_latency());
                    assert!(permit.scheduled_at() >= before);
                    let now_active = cur.fetch_add(1, Ordering::AcqRel) + 1;
                    peak.fetch_max(now_active, Ordering::AcqRel);
                    assert!(now_active <= 2);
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
            first_two_ready.wait().await;
            tokio::task::yield_now().await;
            for _ in 0..50 {
                if gate.metrics_snapshot().analytics.queued == 6 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            let mid = gate.metrics_snapshot();
            assert_eq!(mid.analytics.active, 2);
            assert_eq!(mid.analytics.queued, 6);
            let o1 = gate.try_acquire_classified(true).expect("");
            let o2 = gate.try_acquire_classified(true).expect("");
            assert_eq!(gate.metrics_snapshot().oltp.active, 2);
            let g_oltp3 = gate.clone();
            let oltp3_task = tokio::spawn(async move {
                let t0 = Instant::now();
                let p = g_oltp3.acquire_latency().await.expect("");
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
                .expect("")
                .expect("");
            drop((o2, o3));
            release_scans.notify_waiters();
            for h in scan_handles {
                h.await.expect("");
            }
            assert_eq!(analytics_peak.load(Ordering::Acquire), 2);
            let end = gate.metrics_snapshot();
            assert_eq!((end.analytics.active, end.analytics.queued), (0, 0));
            assert_eq!((end.oltp.active, end.oltp.queued), (0, 0));
            assert_eq!(end.analytics.admitted_total, 8);
            assert_eq!(end.analytics.queued_total, 6);
            assert_eq!(end.oltp.admitted_total, 3);
            assert!(end.analytics.wait_us_max > 0);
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
        let a1 = gate.try_acquire_classified(false).expect("");
        let a2 = gate.try_acquire_classified(false).expect("");
        let a3 = gate.try_acquire_classified(false).expect("");
        gate.set_analytics_max_concurrency(1).expect("");
        assert_eq!(gate.effective_analytics_max(), 1);
        assert!(gate.try_acquire_classified(false).is_none());
        drop(a3);
        assert!(gate.try_acquire_classified(false).is_none());
        let o1 = gate.try_acquire_classified(true).expect("");
        let o2 = gate.try_acquire_classified(true).expect("");
        drop((o1, o2));
        let mut cx = Context::from_waker(Waker::noop());
        {
            let g = gate.clone();
            let mut cancelled_scan = std::pin::pin!(g.acquire_classified(false));
            assert!(cancelled_scan.as_mut().poll(&mut cx).is_pending());
            assert_eq!(gate.metrics_snapshot().analytics.queued, 1);
        }
        assert_eq!(gate.metrics_snapshot().analytics.queued, 0);
        assert_eq!(gate.metrics_snapshot().analytics.cancelled_total, 1);
        let g2 = gate.clone();
        let wake_task = tokio::spawn(async move { g2.acquire_classified(false).await });
        for _ in 0..50 {
            if gate.metrics_snapshot().analytics.queued == 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        gate.set_analytics_max_concurrency(3).expect("");
        let a4 = tokio::time::timeout(Duration::from_millis(200), wake_task)
            .await
            .expect("")
            .expect("")
            .expect("");
        drop((a1, a2, a4));
        let tiny = ExecutionAdmission::new(2, 0);
        tiny.set_analytics_max_concurrency(1).expect("");
        let hold = tiny.try_acquire_classified(false).expect("");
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
        assert!(gate.set_analytics_max_concurrency(4).is_ok());
        assert!(gate.set_analytics_max_concurrency(0).is_ok());
        assert!(gate.set_oltp_reserved_slots(3).is_ok());
        assert_eq!(gate.effective_analytics_max(), 1);
        assert!(gate.set_oltp_reserved_slots(0).is_ok());
        assert_eq!(gate.effective_analytics_max(), 3);
        assert!(gate.set_analytics_max_concurrency(5).is_err());
        assert!(gate.set_oltp_reserved_slots(4).is_err());
        assert!(gate.set_oltp_reserved_slots(99).is_err());
        assert_eq!(
            gate.analytics_reserve_policy(),
            AnalyticsReservePolicy::disabled()
        );
        let single = ExecutionAdmission::new(1, 4);
        assert!(single.set_oltp_reserved_slots(1).is_err());
        assert!(single.set_analytics_max_concurrency(2).is_err());
        assert!(single.set_analytics_max_concurrency(1).is_ok());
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
        let dir = tempfile::tempdir().expect("");
        let path = dir.path().join("b84b-admission-config.rdb");
        let opts = crate::RedDBOptions::persistent(path.clone());
        {
            let rt = crate::RedDBRuntime::with_options(opts.clone()).expect("");
            let admission = rt.execution_admission();
            assert_eq!(
                admission.analytics_reserve_policy(),
                AnalyticsReservePolicy::disabled()
            );
            let active_max = admission.active_max();
            rt.exec(&format!(
                "SET CONFIG {ANALYTICS_MAX_CONCURRENCY_CONFIG_KEY} = 1"
            ));
            assert_eq!(
                rt.execution_admission().analytics_reserve_policy(),
                AnalyticsReservePolicy {
                    analytics_max_concurrency: 1,
                    oltp_reserved_slots: 0,
                }
            );
            assert_eq!(rt.execution_admission().effective_analytics_max(), 1);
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
            rt.flush().expect("");
        }
        {
            let rt2 = crate::RedDBRuntime::with_options(opts).expect("");
            assert_eq!(
                rt2.execution_admission().analytics_reserve_policy(),
                AnalyticsReservePolicy {
                    analytics_max_concurrency: 1,
                    oltp_reserved_slots: 0,
                }
            );
            assert_eq!(rt2.execution_admission().effective_analytics_max(), 1);
            rt2.exec(&format!(
                "SET CONFIG {ANALYTICS_MAX_CONCURRENCY_CONFIG_KEY} = 0"
            ));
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
        .expect("");
        assert_eq!(gate.effective_analytics_max(), 3);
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
            w.join().expect("");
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
        let a1 = gate.try_acquire_classified(false).expect("");
        let a2 = gate.try_acquire_classified(false).expect("");
        let a3 = gate.try_acquire_classified(false).expect("");
        assert!(gate.try_acquire_classified(false).is_none());
        let g_wait = gate.clone();
        let queued_analytics = tokio::spawn(async move { g_wait.acquire_classified(false).await });
        for _ in 0..200 {
            if gate.queued() == 1 {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert_eq!(gate.queued(), 1);
        let o1 = gate.try_acquire_classified(true).expect("");
        assert_eq!(gate.active(), 4);
        assert_eq!(gate.queued(), 1);
        drop(o1);
        gate.set_analytics_max_concurrency(4).expect("");
        let a4 = tokio::time::timeout(Duration::from_secs(2), queued_analytics)
            .await
            .expect("")
            .expect("")
            .expect("");
        assert_eq!(gate.queued(), 0);
        assert_eq!(gate.active(), 4);
        drop((a1, a2, a3, a4));
        assert_eq!(gate.active(), 0);
        assert_eq!(gate.queued(), 0);
    }
}
