//! Linearizable double-buffered single-flight read coalescer (`B-24`).
//!
//! Collapses hot-key read storms (both local range-owner reads and forwarded
//! single-key RPCs) without sacrificing strict linearizability:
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
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;

use parking_lot::{Condvar, Mutex};

use crate::api::RedDBResult;
use crate::runtime::RuntimeQueryResult;

const SHARD_COUNT: usize = 64;
const MAX_COALESCED_FOLLOWERS: usize = 256;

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

pub(super) struct SingleFlightReadCoalescer {
    shards: [CachePaddedShard; SHARD_COUNT],
    waves_executed: CachePaddedCounter,
    reads_coalesced: CachePaddedCounter,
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
        }
    }

    pub(super) fn metrics(&self) -> (u64, u64) {
        (
            self.waves_executed.0.load(Ordering::Relaxed),
            self.reads_coalesced.0.load(Ordering::Relaxed),
        )
    }

    fn shard_index(key: &SingleFlightKey) -> usize {
        let mut hasher = std::collections::hash_map::DefaultHasher::new();
        key.hash(&mut hasher);
        (hasher.finish() as usize) & (SHARD_COUNT - 1)
    }

    /// Execute a single-key read through the double-buffered coalescer.
    ///
    /// Returns `Ok(Some(res))` for a completed read (either led or coalesced),
    /// `Ok(None)` when the underlying read requests a route retry, or `Err(e)`
    /// on failure.
    pub(super) fn execute<F>(
        &self,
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
            Role::Bypass => exec(),
            Role::Follow(wave) => {
                if let Some(res) = wave.wait() {
                    self.reads_coalesced.0.fetch_add(1, Ordering::Relaxed);
                    Ok(Some(res))
                } else {
                    exec()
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
                self.waves_executed.0.fetch_add(1, Ordering::Relaxed);
                exec()
            }
            Role::LeadNext(slot, wave) => {
                // Wait for Wave N to finish, then seal Wave N+1 by detaching
                // `next_wave` before starting execution so every follower in
                // `wave` is guaranteed to have arrived prior to our MVCC read.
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

                let mut guard = ActiveLeaderGuard {
                    coalescer: self,
                    shard_idx,
                    key,
                    slot,
                    wave: Some(Arc::clone(&wave)),
                };
                self.waves_executed.0.fetch_add(1, Ordering::Relaxed);
                let result = exec();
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

        // Give followers a brief moment to queue onto Wave 2 behind Wave 1.
        thread::sleep(Duration::from_millis(25));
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
        let c1 = Arc::clone(&coalescer);
        let t1 = thread::spawn(move || {
            c1.execute(sample_key("SELECT 1"), || {
                Err(RedDBError::Query("transient".into()))
            })
        });
        thread::sleep(Duration::from_millis(15));
        let c2 = Arc::clone(&coalescer);
        let t2 = thread::spawn(move || {
            c2.execute(sample_key("SELECT 1"), || Ok(Some(result_with_val(42))))
        });
        thread::sleep(Duration::from_millis(15));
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
        assert!(shard1 - shard0 >= 64);
        assert!(coalesced.abs_diff(waves) >= 64);
    }
}
