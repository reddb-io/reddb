//! Linearizable double-buffered single-flight read coalescer (`B-24`, `B-66`).
//!
//! Collapses hot-key read storms on remote forwarded single-key RPCs (and
//! opt-in local coalescing when `REDDB_CLUSTER_LOCAL_READ_COALESCING=1`)
//! without sacrificing strict linearizability, while executing cheap local
//! range-owner reads directly by default (`B-66`):
//!
//! - When no wave is active for a [`SingleFlightKey`], the caller executes
//!   immediately with zero added wait and zero result cloning.
//! - Callers arriving while Wave `N` is already in flight do **not** share
//!   Wave `N`'s potentially earlier MVCC snapshot (which could predate a write
//!   committed on any node before the new caller arrived). Instead, the first
//!   waiting caller becomes the designated leader of Wave `N + 1`, and up to
//!   [`MAX_COALESCED_FOLLOWERS`] concurrent waiters attach to Wave `N + 1`.
//! - When Wave `N` completes, Wave `N + 1`'s leader seals the follower set and
//!   starts execution **strictly after** every follower in Wave `N + 1` arrived,
//!   guaranteeing strict linearizability with every write committed before any
//!   coalesced reader began.
//! - Errors and `Ok(None)` retry signals are never cached or shared across
//!   callers: followers receive [`CoalescedOutcome::Fallback`] and execute
//!   their own path cleanly so typed redirects and failover retries remain
//!   exact.

use std::collections::HashMap;
use std::hash::{Hash, Hasher};
use std::sync::atomic::{AtomicU64, AtomicU8, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use parking_lot::{Condvar, Mutex};

use crate::api::RedDBResult;
use crate::runtime::RuntimeQueryResult;

const SHARD_COUNT: usize = 64;
const MAX_COALESCED_FOLLOWERS: usize = 256;
const TELEMETRY_STRIPES: usize = 16;

/// Environment opt-in (`REDDB_CLUSTER_LOCAL_READ_COALESCING=1|true|yes|on`) to
/// re-enable single-flight coalescing on local eligible reads for A/B rollback.
/// Defaults to `false` (direct local execution, `B-66`) while preserving
/// next-wave coalescing on remote forwarded reads.
pub(super) const LOCAL_READ_COALESCING_ENV: &str = "REDDB_CLUSTER_LOCAL_READ_COALESCING";

fn parse_env_truthy(raw: &str) -> bool {
    matches!(
        raw.trim().to_ascii_lowercase().as_str(),
        "1" | "true" | "yes" | "on"
    )
}

fn env_local_coalescing_enabled() -> bool {
    static ENABLED: OnceLock<bool> = OnceLock::new();
    *ENABLED.get_or_init(|| {
        std::env::var(LOCAL_READ_COALESCING_ENV)
            .map(|raw| parse_env_truthy(&raw))
            .unwrap_or(false)
    })
}

fn telemetry_lane_index() -> usize {
    static NEXT_LANE: AtomicUsize = AtomicUsize::new(0);
    thread_local! {
        static LANE: usize = NEXT_LANE.fetch_add(1, Ordering::Relaxed) & (TELEMETRY_STRIPES - 1);
    }
    LANE.with(|&lane| lane)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ReadPath {
    Local,
    Forward,
}

/// Shadow telemetry snapshot for [`SingleFlightReadCoalescer`] (`B-66`).
///
/// Separates local vs remote-forward direct and coalesced counts, wave fanout,
/// queue-wait buckets, and service-cost buckets so cluster A/B measurements can
/// verify direct local execution gains alongside forward wave coalescing.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ReadCoalescerTelemetry {
    pub local_coalescing_enabled: bool,
    pub local_direct: u64,
    pub local_waves_executed: u64,
    pub local_reads_coalesced: u64,
    pub forward_direct: u64,
    pub forward_waves_executed: u64,
    pub forward_reads_coalesced: u64,
    pub wave_readers_total: u64,
    pub max_wave_size: u64,
    pub queue_wait_lt_100us: u64,
    pub queue_wait_100us_to_1ms: u64,
    pub queue_wait_ge_1ms: u64,
    pub local_service_lt_100us: u64,
    pub local_service_100us_to_1ms: u64,
    pub local_service_ge_1ms: u64,
    pub forward_service_lt_100us: u64,
    pub forward_service_100us_to_1ms: u64,
    pub forward_service_ge_1ms: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(super) struct SingleFlightKey {
    pub(super) collection: String,
    pub(super) range_id: u64,
    pub(super) epoch: u64,
    pub(super) sql: String,
    pub(super) params_json: Vec<u8>,
    pub(super) auth_identity: Option<(String, String)>,
    pub(super) auth_principal: Option<String>,
    pub(super) tenant: Option<String>,
}

#[expect(
    clippy::large_enum_variant,
    reason = "The wave already lives in an Arc. Keep its result inline to avoid a second allocation."
)]
enum CoalescedOutcome {
    Ready(RuntimeQueryResult),
    Fallback,
}

struct CoalescedWave {
    outcome: Mutex<Option<CoalescedOutcome>>,
    done: Condvar,
    followers: AtomicUsize,
}

impl CoalescedWave {
    fn new() -> Self {
        Self {
            outcome: Mutex::new(None),
            done: Condvar::new(),
            followers: AtomicUsize::new(0),
        }
    }

    fn complete(&self, outcome: CoalescedOutcome) {
        let mut guard = self.outcome.lock();
        if guard.is_none() {
            *guard = Some(outcome);
            self.done.notify_all();
        }
    }

    fn wait(&self) -> Option<RuntimeQueryResult> {
        let mut guard = self.outcome.lock();
        while guard.is_none() {
            self.done.wait(&mut guard);
        }
        match guard.as_ref() {
            Some(CoalescedOutcome::Ready(res)) => Some(res.clone()),
            _ => None,
        }
    }
}

struct SlotState {
    active: bool,
    next_wave: Option<Arc<CoalescedWave>>,
}

struct KeySlot {
    state: Mutex<SlotState>,
    turn_ready: Condvar,
}

impl KeySlot {
    fn new_active() -> Self {
        Self {
            state: Mutex::new(SlotState {
                active: true,
                next_wave: None,
            }),
            turn_ready: Condvar::new(),
        }
    }
}

struct ActiveLeaderGuard<'a> {
    coalescer: &'a SingleFlightReadCoalescer,
    shard_idx: usize,
    key: SingleFlightKey,
    slot: Arc<KeySlot>,
    wave: Option<Arc<CoalescedWave>>,
}

impl Drop for ActiveLeaderGuard<'_> {
    fn drop(&mut self) {
        // Panic-safe fallback: if the leader panicked before completing its
        // wave, wake all waiting followers so they can execute independently.
        if let Some(wave) = self.wave.take() {
            wave.complete(CoalescedOutcome::Fallback);
        }
        let mut map = self.coalescer.shards[self.shard_idx].0.lock();
        let mut st = self.slot.state.lock();
        st.active = false;
        if st.next_wave.is_some() {
            self.slot.turn_ready.notify_one();
        } else if map
            .get(&self.key)
            .is_some_and(|existing| Arc::ptr_eq(existing, &self.slot))
        {
            map.remove(&self.key);
        }
    }
}

/// 64-byte cache-line-aligned shard wrapper so concurrent readers hitting
/// distinct shards never bounce each other's L1 cache lines (M-08).
#[repr(align(64))]
struct CachePaddedShard(Mutex<HashMap<SingleFlightKey, Arc<KeySlot>>>);

/// 64-byte cache-line-aligned atomic counter preventing false sharing between
/// `waves_executed`, `reads_coalesced`, and adjacent shard locks.
#[repr(align(64))]
struct CachePaddedCounter(AtomicU64);

/// Per-lane cache-line-aligned counters for the hot direct local read path so
/// concurrent readers on distinct threads never bounce a shared counter line.
#[repr(align(64))]
struct LocalDirectStripe {
    local_direct: AtomicU64,
    service_lt_100us: AtomicU64,
    service_100us_to_1ms: AtomicU64,
    service_ge_1ms: AtomicU64,
}

impl LocalDirectStripe {
    fn new() -> Self {
        Self {
            local_direct: AtomicU64::new(0),
            service_lt_100us: AtomicU64::new(0),
            service_100us_to_1ms: AtomicU64::new(0),
            service_ge_1ms: AtomicU64::new(0),
        }
    }
}

struct CoalescerLatencyBuckets {
    lt_100us: CachePaddedCounter,
    from_100us_to_1ms: CachePaddedCounter,
    ge_1ms: CachePaddedCounter,
}

impl CoalescerLatencyBuckets {
    fn new() -> Self {
        Self {
            lt_100us: CachePaddedCounter(AtomicU64::new(0)),
            from_100us_to_1ms: CachePaddedCounter(AtomicU64::new(0)),
            ge_1ms: CachePaddedCounter(AtomicU64::new(0)),
        }
    }

    #[inline]
    fn record(&self, elapsed: Duration) {
        let micros = elapsed.as_micros();
        if micros < 100 {
            self.lt_100us.0.fetch_add(1, Ordering::Relaxed);
        } else if micros < 1_000 {
            self.from_100us_to_1ms.0.fetch_add(1, Ordering::Relaxed);
        } else {
            self.ge_1ms.0.fetch_add(1, Ordering::Relaxed);
        }
    }

    fn snapshot(&self) -> (u64, u64, u64) {
        (
            self.lt_100us.0.load(Ordering::Relaxed),
            self.from_100us_to_1ms.0.load(Ordering::Relaxed),
            self.ge_1ms.0.load(Ordering::Relaxed),
        )
    }
}

pub(super) struct SingleFlightReadCoalescer {
    shards: [CachePaddedShard; SHARD_COUNT],
    waves_executed: CachePaddedCounter,
    reads_coalesced: CachePaddedCounter,
    local_stripes: [LocalDirectStripe; TELEMETRY_STRIPES],
    local_waves_executed: CachePaddedCounter,
    local_reads_coalesced: CachePaddedCounter,
    forward_direct: CachePaddedCounter,
    forward_waves_executed: CachePaddedCounter,
    forward_reads_coalesced: CachePaddedCounter,
    wave_readers_total: CachePaddedCounter,
    max_wave_size: CachePaddedCounter,
    queue_wait: CoalescerLatencyBuckets,
    local_coalesced_service: CoalescerLatencyBuckets,
    forward_service: CoalescerLatencyBuckets,
    /// `0` = inherit `REDDB_CLUSTER_LOCAL_READ_COALESCING`, `1` = direct, `2` = coalesced.
    local_coalescing_override: AtomicU8,
}

impl Default for SingleFlightReadCoalescer {
    fn default() -> Self {
        Self::new()
    }
}

impl SingleFlightReadCoalescer {
    pub(super) fn new() -> Self {
        Self {
            shards: std::array::from_fn(|_| CachePaddedShard(Mutex::new(HashMap::new()))),
            waves_executed: CachePaddedCounter(AtomicU64::new(0)),
            reads_coalesced: CachePaddedCounter(AtomicU64::new(0)),
            local_stripes: std::array::from_fn(|_| LocalDirectStripe::new()),
            local_waves_executed: CachePaddedCounter(AtomicU64::new(0)),
            local_reads_coalesced: CachePaddedCounter(AtomicU64::new(0)),
            forward_direct: CachePaddedCounter(AtomicU64::new(0)),
            forward_waves_executed: CachePaddedCounter(AtomicU64::new(0)),
            forward_reads_coalesced: CachePaddedCounter(AtomicU64::new(0)),
            wave_readers_total: CachePaddedCounter(AtomicU64::new(0)),
            max_wave_size: CachePaddedCounter(AtomicU64::new(0)),
            queue_wait: CoalescerLatencyBuckets::new(),
            local_coalesced_service: CoalescerLatencyBuckets::new(),
            forward_service: CoalescerLatencyBuckets::new(),
            local_coalescing_override: AtomicU8::new(0),
        }
    }

    #[inline]
    pub(super) fn local_coalescing_enabled(&self) -> bool {
        match self.local_coalescing_override.load(Ordering::Relaxed) {
            1 => false,
            2 => true,
            _ => env_local_coalescing_enabled(),
        }
    }

    #[cfg(test)]
    pub(super) fn set_local_coalescing_override(&self, enabled: Option<bool>) {
        let code = match enabled {
            None => 0,
            Some(false) => 1,
            Some(true) => 2,
        };
        self.local_coalescing_override
            .store(code, Ordering::Release);
    }

    #[inline]
    pub(super) fn record_local_direct(&self, elapsed: Duration) {
        let stripe = &self.local_stripes[telemetry_lane_index()];
        stripe.local_direct.fetch_add(1, Ordering::Relaxed);
        let micros = elapsed.as_micros();
        if micros < 100 {
            stripe.service_lt_100us.fetch_add(1, Ordering::Relaxed);
        } else if micros < 1_000 {
            stripe.service_100us_to_1ms.fetch_add(1, Ordering::Relaxed);
        } else {
            stripe.service_ge_1ms.fetch_add(1, Ordering::Relaxed);
        }
    }

    #[inline]
    pub(super) fn record_forward_direct(&self, elapsed: Duration) {
        self.forward_direct.0.fetch_add(1, Ordering::Relaxed);
        self.forward_service.record(elapsed);
    }

    #[inline]
    fn record_service(&self, path: ReadPath, elapsed: Duration) {
        match path {
            ReadPath::Local => self.local_coalesced_service.record(elapsed),
            ReadPath::Forward => self.forward_service.record(elapsed),
        }
    }

    #[inline]
    fn record_direct(&self, path: ReadPath, elapsed: Duration) {
        match path {
            ReadPath::Local => self.record_local_direct(elapsed),
            ReadPath::Forward => self.record_forward_direct(elapsed),
        }
    }

    #[inline]
    fn record_wave_leader(&self, path: ReadPath, wave_size: u64) {
        self.waves_executed.0.fetch_add(1, Ordering::Relaxed);
        match path {
            ReadPath::Local => self.local_waves_executed.0.fetch_add(1, Ordering::Relaxed),
            ReadPath::Forward => self
                .forward_waves_executed
                .0
                .fetch_add(1, Ordering::Relaxed),
        };
        self.wave_readers_total
            .0
            .fetch_add(wave_size, Ordering::Relaxed);
        self.max_wave_size.0.fetch_max(wave_size, Ordering::Relaxed);
    }

    #[inline]
    fn record_coalesced(&self, path: ReadPath) {
        self.reads_coalesced.0.fetch_add(1, Ordering::Relaxed);
        match path {
            ReadPath::Local => self.local_reads_coalesced.0.fetch_add(1, Ordering::Relaxed),
            ReadPath::Forward => self
                .forward_reads_coalesced
                .0
                .fetch_add(1, Ordering::Relaxed),
        };
    }

    pub(super) fn metrics(&self) -> (u64, u64) {
        (
            self.waves_executed.0.load(Ordering::Relaxed),
            self.reads_coalesced.0.load(Ordering::Relaxed),
        )
    }

    pub(super) fn telemetry(&self) -> ReadCoalescerTelemetry {
        let mut local_direct = 0u64;
        let mut local_lt_100 = 0u64;
        let mut local_100_to_1ms = 0u64;
        let mut local_ge_1ms = 0u64;
        for stripe in &self.local_stripes {
            local_direct = local_direct.saturating_add(stripe.local_direct.load(Ordering::Relaxed));
            local_lt_100 =
                local_lt_100.saturating_add(stripe.service_lt_100us.load(Ordering::Relaxed));
            local_100_to_1ms = local_100_to_1ms
                .saturating_add(stripe.service_100us_to_1ms.load(Ordering::Relaxed));
            local_ge_1ms =
                local_ge_1ms.saturating_add(stripe.service_ge_1ms.load(Ordering::Relaxed));
        }
        let (lc_lt, lc_mid, lc_ge) = self.local_coalesced_service.snapshot();
        let (fw_lt, fw_mid, fw_ge) = self.forward_service.snapshot();
        let (qw_lt, qw_mid, qw_ge) = self.queue_wait.snapshot();
        ReadCoalescerTelemetry {
            local_coalescing_enabled: self.local_coalescing_enabled(),
            local_direct,
            local_waves_executed: self.local_waves_executed.0.load(Ordering::Relaxed),
            local_reads_coalesced: self.local_reads_coalesced.0.load(Ordering::Relaxed),
            forward_direct: self.forward_direct.0.load(Ordering::Relaxed),
            forward_waves_executed: self.forward_waves_executed.0.load(Ordering::Relaxed),
            forward_reads_coalesced: self.forward_reads_coalesced.0.load(Ordering::Relaxed),
            wave_readers_total: self.wave_readers_total.0.load(Ordering::Relaxed),
            max_wave_size: self.max_wave_size.0.load(Ordering::Relaxed),
            queue_wait_lt_100us: qw_lt,
            queue_wait_100us_to_1ms: qw_mid,
            queue_wait_ge_1ms: qw_ge,
            local_service_lt_100us: local_lt_100.saturating_add(lc_lt),
            local_service_100us_to_1ms: local_100_to_1ms.saturating_add(lc_mid),
            local_service_ge_1ms: local_ge_1ms.saturating_add(lc_ge),
            forward_service_lt_100us: fw_lt,
            forward_service_100us_to_1ms: fw_mid,
            forward_service_ge_1ms: fw_ge,
        }
    }

    fn shard_index(key: &SingleFlightKey) -> usize {
        let mut hasher = std::collections::hash_map::DefaultHasher::new();
        key.hash(&mut hasher);
        (hasher.finish() as usize) & (SHARD_COUNT - 1)
    }

    #[cfg(test)]
    fn wait_for_next_wave_readers(&self, key: &SingleFlightKey, expected_total_waiting: usize) {
        let shard_idx = Self::shard_index(key);
        let deadline = Instant::now() + Duration::from_secs(5);
        while Instant::now() < deadline {
            let queued = {
                let map = self.shards[shard_idx].0.lock();
                map.get(key).map(|slot| {
                    let st = slot.state.lock();
                    st.next_wave
                        .as_ref()
                        .map(|w| 1 + w.followers.load(Ordering::Acquire))
                        .unwrap_or(0)
                })
            }
            .unwrap_or(0);
            if queued >= expected_total_waiting {
                return;
            }
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    /// Execute a single-key read through the double-buffered coalescer
    /// (defaults to [`ReadPath::Forward`] telemetry).
    #[cfg(test)]
    pub(super) fn execute<F>(
        &self,
        key: SingleFlightKey,
        exec: F,
    ) -> RedDBResult<Option<RuntimeQueryResult>>
    where
        F: FnOnce() -> RedDBResult<Option<RuntimeQueryResult>>,
    {
        self.execute_path(ReadPath::Forward, key, exec)
    }

    /// Execute a single-key read through the double-buffered coalescer, tagging
    /// shadow telemetry by [`ReadPath`].
    ///
    /// Returns `Ok(Some(res))` for a completed read (either led or coalesced),
    /// `Ok(None)` when the underlying read requests a route retry, or `Err(e)`
    /// on failure.
    pub(super) fn execute_path<F>(
        &self,
        path: ReadPath,
        key: SingleFlightKey,
        exec: F,
    ) -> RedDBResult<Option<RuntimeQueryResult>>
    where
        F: FnOnce() -> RedDBResult<Option<RuntimeQueryResult>>,
    {
        let shard_idx = Self::shard_index(&key);

        enum Role {
            LeadNow(Arc<KeySlot>),
            LeadNext(Arc<KeySlot>, Arc<CoalescedWave>),
            Follow(Arc<CoalescedWave>),
            Bypass,
        }

        let role = {
            let mut map = self.shards[shard_idx].0.lock();
            if let Some(slot) = map.get(&key).cloned() {
                let mut st = slot.state.lock();
                if !st.active && st.next_wave.is_none() {
                    st.active = true;
                    drop(st);
                    Role::LeadNow(slot)
                } else if let Some(wave) = st.next_wave.as_ref() {
                    let prev = wave.followers.fetch_add(1, Ordering::AcqRel);
                    if prev < MAX_COALESCED_FOLLOWERS {
                        Role::Follow(Arc::clone(wave))
                    } else {
                        wave.followers.fetch_sub(1, Ordering::AcqRel);
                        Role::Bypass
                    }
                } else {
                    let wave = Arc::new(CoalescedWave::new());
                    st.next_wave = Some(Arc::clone(&wave));
                    drop(st);
                    Role::LeadNext(slot, wave)
                }
            } else {
                let slot = Arc::new(KeySlot::new_active());
                map.insert(key.clone(), Arc::clone(&slot));
                Role::LeadNow(slot)
            }
        };

        match role {
            Role::Bypass => {
                let started = Instant::now();
                let res = exec();
                self.record_direct(path, started.elapsed());
                res
            }
            Role::Follow(wave) => {
                let wait_started = Instant::now();
                let waited = wave.wait();
                self.queue_wait.record(wait_started.elapsed());
                if let Some(res) = waited {
                    self.record_coalesced(path);
                    Ok(Some(res))
                } else {
                    let started = Instant::now();
                    let res = exec();
                    self.record_direct(path, started.elapsed());
                    res
                }
            }
            Role::LeadNow(slot) => {
                let _guard = ActiveLeaderGuard {
                    coalescer: self,
                    shard_idx,
                    key,
                    slot,
                    wave: None,
                };
                self.record_wave_leader(path, 1);
                let started = Instant::now();
                let res = exec();
                self.record_service(path, started.elapsed());
                res
            }
            Role::LeadNext(slot, wave) => {
                // Wait for Wave N to finish, then seal Wave N+1 by detaching
                // `next_wave` before starting execution so every follower in
                // `wave` is guaranteed to have arrived prior to our MVCC read.
                let wait_started = Instant::now();
                {
                    let mut st = slot.state.lock();
                    while st.active {
                        slot.turn_ready.wait(&mut st);
                    }
                    st.active = true;
                    if st.next_wave.as_ref().is_some_and(|w| Arc::ptr_eq(w, &wave)) {
                        st.next_wave = None;
                    }
                }
                self.queue_wait.record(wait_started.elapsed());

                let mut guard = ActiveLeaderGuard {
                    coalescer: self,
                    shard_idx,
                    key,
                    slot,
                    wave: Some(Arc::clone(&wave)),
                };
                let wave_size = 1u64.saturating_add(wave.followers.load(Ordering::Acquire) as u64);
                self.record_wave_leader(path, wave_size);
                let started = Instant::now();
                let result = exec();
                self.record_service(path, started.elapsed());
                match &result {
                    Ok(Some(res)) => {
                        if let Some(w) = guard.wave.take() {
                            w.complete(CoalescedOutcome::Ready(res.clone()));
                        }
                    }
                    _ => {
                        if let Some(w) = guard.wave.take() {
                            w.complete(CoalescedOutcome::Fallback);
                        }
                    }
                }
                result
            }
        }
    }
}

/// Conservative check ensuring only deterministic, non-locking, read-only SQL
/// queries participate in single-flight coalescing.
pub(super) fn is_sql_coalesceable(sql: &str) -> bool {
    let upper = sql.to_ascii_uppercase();
    const FORBIDDEN: &[&str] = &[
        "NOW(",
        "CURRENT_TIMESTAMP",
        "CURRENT_DATE",
        "CURRENT_TIME",
        "RANDOM(",
        "RAND(",
        "UUID(",
        "GEN_RANDOM_UUID(",
        "FOR UPDATE",
        "FOR SHARE",
    ];
    !FORBIDDEN.iter().any(|needle| upper.contains(needle))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::RedDBError;
    use crate::storage::query::unified::{UnifiedRecord, UnifiedResult};
    use reddb_rql::modes::QueryMode;
    use reddb_types::Value;
    use std::sync::Barrier;
    use std::thread;
    use std::time::Duration;

    fn sample_key(sql: &str) -> SingleFlightKey {
        SingleFlightKey {
            collection: "accounts".into(),
            range_id: 1,
            epoch: 1,
            sql: sql.into(),
            params_json: b"[]".to_vec(),
            auth_identity: None,
            auth_principal: None,
            tenant: None,
        }
    }

    fn result_with_val(val: i64) -> RuntimeQueryResult {
        let mut rec = UnifiedRecord::new();
        rec.set("v", Value::Integer(val));
        RuntimeQueryResult {
            query: "SELECT v FROM accounts WHERE id = 1".into(),
            mode: QueryMode::Sql,
            statement: "select",
            engine: "test",
            result: UnifiedResult {
                records: vec![rec],
                columns: vec!["v".into()],
                pre_serialized_json: None,
                ..UnifiedResult::default()
            },
            affected_rows: 0,
            statement_type: "select",
            bookmark: None,
            notice: None,
        }
    }

    #[test]
    fn hot_key_storm_collapses_into_two_waves_and_preserves_linearizability() {
        let coalescer = Arc::new(SingleFlightReadCoalescer::new());
        let version = Arc::new(AtomicU64::new(1));
        let exec_calls = Arc::new(AtomicUsize::new(0));
        let wave1_started = Arc::new(Barrier::new(2));
        let wave1_release = Arc::new(Barrier::new(2));

        // Thread 0 starts Wave 1 while version == 1 and holds it open.
        let c0 = Arc::clone(&coalescer);
        let v0 = Arc::clone(&version);
        let e0 = Arc::clone(&exec_calls);
        let s0 = Arc::clone(&wave1_started);
        let r0 = Arc::clone(&wave1_release);
        let t0 = thread::spawn(move || {
            c0.execute(sample_key("SELECT v FROM accounts WHERE id = 1"), || {
                e0.fetch_add(1, Ordering::SeqCst);
                let snap = v0.load(Ordering::SeqCst);
                s0.wait();
                r0.wait();
                Ok(Some(result_with_val(snap as i64)))
            })
            .expect("t0 ok")
            .expect("t0 some")
        });

        // Wait until Wave 1 has snapped version == 1.
        wave1_started.wait();

        // Now a write commits version == 2 BEFORE threads 1..=32 even start!
        // Strict linearizability REQUIRES every one of threads 1..=32 to observe 2,
        // never Wave 1's stale snapshot 1.
        version.store(2, Ordering::SeqCst);

        let mut followers = Vec::new();
        for _ in 0..32 {
            let ci = Arc::clone(&coalescer);
            let vi = Arc::clone(&version);
            let ei = Arc::clone(&exec_calls);
            followers.push(thread::spawn(move || {
                ci.execute(sample_key("SELECT v FROM accounts WHERE id = 1"), || {
                    ei.fetch_add(1, Ordering::SeqCst);
                    let snap = vi.load(Ordering::SeqCst);
                    Ok(Some(result_with_val(snap as i64)))
                })
                .expect("follower ok")
                .expect("follower some")
            }));
        }

        // Wait until all 32 callers (1 Wave-2 leader + 31 followers) have
        // queued onto Wave 2 behind Wave 1 before releasing Wave 1.
        coalescer
            .wait_for_next_wave_readers(&sample_key("SELECT v FROM accounts WHERE id = 1"), 32);
        wave1_release.wait();

        let r_t0 = t0.join().expect("join t0");
        assert_eq!(r_t0.result.records[0].get("v"), Some(&Value::Integer(1)));

        for h in followers {
            let res = h.join().expect("join follower");
            assert_eq!(
                res.result.records[0].get("v"),
                Some(&Value::Integer(2)),
                "coalesced reader MUST NOT observe Wave 1's stale pre-write snapshot"
            );
        }

        let calls = exec_calls.load(Ordering::SeqCst);
        let (waves, coalesced) = coalescer.metrics();
        assert!(
            calls <= 4,
            "33 concurrent readers should collapse into ~2 waves, executed {calls}"
        );
        assert_eq!(waves as usize, calls);
        assert!(
            coalesced >= 25,
            "expected >=25 coalesced reads, got {coalesced}"
        );
    }

    #[test]
    fn error_in_leader_falls_back_cleanly_without_poisoning_followers() {
        let coalescer = Arc::new(SingleFlightReadCoalescer::new());
        let wave1_started = Arc::new(Barrier::new(2));
        let wave1_release = Arc::new(Barrier::new(2));

        let c0 = Arc::clone(&coalescer);
        let s0 = Arc::clone(&wave1_started);
        let r0 = Arc::clone(&wave1_release);
        let t0 = thread::spawn(move || {
            c0.execute(sample_key("SELECT 1"), || {
                s0.wait();
                r0.wait();
                Ok(Some(result_with_val(1)))
            })
        });
        wave1_started.wait();

        // Thread 1 becomes Wave 2 leader and returns an error; Thread 2 follows
        // Wave 2 and must fall back cleanly to its own execution returning 42.
        let key = sample_key("SELECT 1");
        let c1 = Arc::clone(&coalescer);
        let t1 = thread::spawn(move || {
            c1.execute(sample_key("SELECT 1"), || {
                Err(RedDBError::Query("transient".into()))
            })
        });
        coalescer.wait_for_next_wave_readers(&key, 1);
        let c2 = Arc::clone(&coalescer);
        let t2 = thread::spawn(move || {
            c2.execute(sample_key("SELECT 1"), || Ok(Some(result_with_val(42))))
        });
        coalescer.wait_for_next_wave_readers(&key, 2);
        wave1_release.wait();

        assert!(t0.join().expect("t0").is_ok());
        assert!(t1.join().expect("t1").is_err());
        let r2 = t2.join().expect("t2").expect("t2 ok").expect("t2 some");
        assert_eq!(r2.result.records[0].get("v"), Some(&Value::Integer(42)));
    }

    #[test]
    fn volatile_sql_is_rejected_from_coalescing() {
        assert!(is_sql_coalesceable(
            "SELECT id, balance FROM accounts WHERE id = $1"
        ));
        assert!(!is_sql_coalesceable(
            "SELECT NOW(), id FROM accounts WHERE id = 1"
        ));
        assert!(!is_sql_coalesceable(
            "SELECT random() FROM accounts WHERE id = 1"
        ));
        assert!(!is_sql_coalesceable(
            "SELECT * FROM accounts WHERE id = 1 FOR UPDATE"
        ));
    }

    #[test]
    fn cache_line_padding_prevents_false_sharing_across_shards_and_counters() {
        assert!(std::mem::align_of::<CachePaddedShard>() >= 64);
        assert!(std::mem::align_of::<CachePaddedCounter>() >= 64);
        assert!(std::mem::size_of::<CachePaddedShard>() >= 64);
        assert!(std::mem::size_of::<CachePaddedCounter>() >= 64);

        let coalescer = SingleFlightReadCoalescer::new();
        let shard0 = &coalescer.shards[0] as *const CachePaddedShard as usize;
        let shard1 = &coalescer.shards[1] as *const CachePaddedShard as usize;
        let waves = &coalescer.waves_executed as *const CachePaddedCounter as usize;
        let coalesced = &coalescer.reads_coalesced as *const CachePaddedCounter as usize;
        let stripe0 = &coalescer.local_stripes[0] as *const LocalDirectStripe as usize;
        let stripe1 = &coalescer.local_stripes[1] as *const LocalDirectStripe as usize;
        assert!(shard1 - shard0 >= 64);
        assert!(coalesced.abs_diff(waves) >= 64);
        assert!(std::mem::align_of::<LocalDirectStripe>() >= 64);
        assert!(stripe1 - stripe0 >= 64);
    }

    #[test]
    fn b66_local_direct_vs_coalesced_telemetry_and_forward_wave_coalescing() {
        let coalescer = Arc::new(SingleFlightReadCoalescer::new());
        // Default B-66 pilot: direct execution on local eligible reads.
        assert!(!coalescer.local_coalescing_enabled());
        assert!(!coalescer.telemetry().local_coalescing_enabled);

        // 1. Striped direct local telemetry across 8 threads (all 3 service buckets).
        let barrier = Arc::new(Barrier::new(8));
        let mut workers = Vec::new();
        for tid in 0..8usize {
            let c = Arc::clone(&coalescer);
            let b = Arc::clone(&barrier);
            workers.push(thread::spawn(move || {
                b.wait();
                for step in 0..90usize {
                    let dur = match (tid + step) % 3 {
                        0 => Duration::from_micros(25),
                        1 => Duration::from_micros(250),
                        _ => Duration::from_millis(2),
                    };
                    c.record_local_direct(dur);
                }
            }));
        }
        for w in workers {
            w.join().expect("worker");
        }
        let t_local = coalescer.telemetry();
        assert_eq!(t_local.local_direct, 8 * 90);
        assert_eq!(t_local.local_service_lt_100us, 240);
        assert_eq!(t_local.local_service_100us_to_1ms, 240);
        assert_eq!(t_local.local_service_ge_1ms, 240);
        assert_eq!(t_local.local_waves_executed, 0);
        assert_eq!(t_local.local_reads_coalesced, 0);
        assert_eq!(t_local.forward_waves_executed, 0);
        assert_eq!(t_local.forward_reads_coalesced, 0);

        // 2. Forward path STILL coalesces next-wave bursts and populates
        //    wave fanout, queue wait, and forward service buckets.
        let version = Arc::new(AtomicU64::new(10));
        let wave1_started = Arc::new(Barrier::new(2));
        let wave1_release = Arc::new(Barrier::new(2));
        let c0 = Arc::clone(&coalescer);
        let v0 = Arc::clone(&version);
        let s0 = Arc::clone(&wave1_started);
        let r0 = Arc::clone(&wave1_release);
        let t0 = thread::spawn(move || {
            c0.execute_path(
                ReadPath::Forward,
                sample_key("SELECT v FROM accounts WHERE id = 9"),
                || {
                    let snap = v0.load(Ordering::SeqCst);
                    s0.wait();
                    thread::sleep(Duration::from_millis(5));
                    r0.wait();
                    Ok(Some(result_with_val(snap as i64)))
                },
            )
            .expect("fwd leader ok")
            .expect("fwd leader some")
        });
        wave1_started.wait();
        version.store(11, Ordering::SeqCst);

        let mut fwd_followers = Vec::new();
        for _ in 0..16 {
            let ci = Arc::clone(&coalescer);
            let vi = Arc::clone(&version);
            fwd_followers.push(thread::spawn(move || {
                ci.execute_path(
                    ReadPath::Forward,
                    sample_key("SELECT v FROM accounts WHERE id = 9"),
                    || {
                        let snap = vi.load(Ordering::SeqCst);
                        thread::sleep(Duration::from_millis(2));
                        Ok(Some(result_with_val(snap as i64)))
                    },
                )
                .expect("fwd follower ok")
                .expect("fwd follower some")
            }));
        }
        let fwd_key = sample_key("SELECT v FROM accounts WHERE id = 9");
        coalescer.wait_for_next_wave_readers(&fwd_key, 16);
        // Hold Wave 1 briefly after followers attach so queue wait crosses 1ms deterministically.
        thread::sleep(Duration::from_millis(3));
        wave1_release.wait();

        assert_eq!(
            t0.join().expect("t0").result.records[0].get("v"),
            Some(&Value::Integer(10))
        );
        for h in fwd_followers {
            assert_eq!(
                h.join().expect("follower").result.records[0].get("v"),
                Some(&Value::Integer(11))
            );
        }

        let t_fwd = coalescer.telemetry();
        assert!(t_fwd.forward_waves_executed >= 2 && t_fwd.forward_waves_executed <= 4);
        assert!(t_fwd.forward_reads_coalesced >= 10);
        assert_eq!(
            t_fwd.forward_waves_executed + t_fwd.forward_reads_coalesced,
            17
        );
        assert!(t_fwd.max_wave_size >= 8);
        assert!(t_fwd.wave_readers_total >= 12);
        assert!(
            t_fwd.queue_wait_lt_100us + t_fwd.queue_wait_100us_to_1ms + t_fwd.queue_wait_ge_1ms
                >= 12
        );
        assert!(t_fwd.queue_wait_ge_1ms > 0);
        assert!(t_fwd.forward_service_ge_1ms >= 2);
        assert_eq!(t_fwd.local_waves_executed, 0);
        assert_eq!(t_fwd.local_reads_coalesced, 0);
        assert_eq!(
            coalescer.metrics(),
            (t_fwd.forward_waves_executed, t_fwd.forward_reads_coalesced)
        );

        // 3. Explicit rollback toggle (`set_local_coalescing_override(Some(true))`)
        //    re-enables local coalescing cleanly for A/B comparisons.
        coalescer.set_local_coalescing_override(Some(true));
        assert!(coalescer.local_coalescing_enabled());
        assert!(coalescer.telemetry().local_coalescing_enabled);
        let res = coalescer
            .execute_path(
                ReadPath::Local,
                sample_key("SELECT v FROM accounts WHERE id = 99"),
                || Ok(Some(result_with_val(99))),
            )
            .expect("local coalesced rollback")
            .expect("some");
        assert_eq!(res.result.records[0].get("v"), Some(&Value::Integer(99)));
        let t_rb = coalescer.telemetry();
        assert_eq!(t_rb.local_waves_executed, 1);
    }
}
