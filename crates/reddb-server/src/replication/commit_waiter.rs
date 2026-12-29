use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Condvar, Mutex, OnceLock};
use std::time::{Duration, Instant};

static COMMIT_WAITER_EPOCH: OnceLock<Instant> = OnceLock::new();

#[inline]
fn commit_waiter_monotonic_ns(now: Instant) -> u64 {
    let epoch = *COMMIT_WAITER_EPOCH.get_or_init(Instant::now);
    now.saturating_duration_since(epoch)
        .as_nanos()
        .min((u64::MAX - 1) as u128) as u64
        + 1
}

const SYNC_BURST_HOLD_NS: u64 = 15_000_000;
const MAX_SYNC_COALESCE_TARGET: usize = 8;

struct ActiveWaiterGuard<'a> {
    counter: &'a AtomicUsize,
}

impl Drop for ActiveWaiterGuard<'_> {
    fn drop(&mut self) {
        self.counter.fetch_sub(1, Ordering::AcqRel);
    }
}

#[derive(Debug, Default)]
struct State {
    durable_lsn: HashMap<String, u64>,
    cancelled: bool,
    #[cfg(test)]
    parked: Option<std::sync::mpsc::Sender<()>>,
}

#[derive(Debug, Default)]
pub struct CommitWaiterMetrics {
    pub reached_total: AtomicU64,
    pub timed_out_total: AtomicU64,
    pub not_required_total: AtomicU64,
    pub last_wait_micros: AtomicU64,
}

#[derive(Debug)]
pub struct CommitWaiter {
    state: Mutex<State>,
    cond: Condvar,
    metrics: CommitWaiterMetrics,
    active_waiters: AtomicUsize,
    recent_peak_writers: AtomicUsize,
    solitary_flushes: AtomicUsize,
    burst_until_ns: AtomicU64,
}

impl Default for CommitWaiter {
    fn default() -> Self {
        Self {
            state: Mutex::new(State::default()),
            cond: Condvar::new(),
            metrics: CommitWaiterMetrics::default(),
            active_waiters: AtomicUsize::new(0),
            recent_peak_writers: AtomicUsize::new(1),
            solitary_flushes: AtomicUsize::new(0),
            burst_until_ns: AtomicU64::new(0),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AwaitOutcome {
    Reached(u32),
    TimedOut { observed: u32, required: u32 },
    NotRequired,
}

impl CommitWaiter {
    pub fn new() -> Self {
        Self::default()
    }

    #[cfg(test)]
    pub(crate) fn next_park(&self) -> std::sync::mpsc::Receiver<()> {
        let (tx, rx) = std::sync::mpsc::channel();
        self.state.lock().expect("commit waiter mutex").parked = Some(tx);
        rx
    }

    #[inline]
    pub fn active_waiters(&self) -> usize {
        self.active_waiters.load(Ordering::Acquire)
    }

    pub(crate) fn sync_coalesce_target(&self, staged_writers: usize) -> usize {
        let active = self.active_waiters.load(Ordering::Acquire);
        let observed = active.saturating_add(staged_writers.max(1));
        let now_ns = commit_waiter_monotonic_ns(Instant::now());
        if observed >= 2 {
            let clamped = observed.min(MAX_SYNC_COALESCE_TARGET);
            let prev = self.recent_peak_writers.load(Ordering::Relaxed);
            let next = if clamped >= prev {
                clamped
            } else {
                prev.saturating_add(clamped).div_ceil(2)
            }
            .clamp(2, MAX_SYNC_COALESCE_TARGET);
            self.recent_peak_writers.store(next, Ordering::Relaxed);
            self.solitary_flushes.store(0, Ordering::Relaxed);
            self.burst_until_ns
                .store(now_ns.saturating_add(SYNC_BURST_HOLD_NS), Ordering::Relaxed);
            return next;
        }
        let until = self.burst_until_ns.load(Ordering::Relaxed);
        if until != 0 && now_ns <= until {
            let peak = self.recent_peak_writers.load(Ordering::Relaxed);
            if peak >= 2 {
                return peak.min(MAX_SYNC_COALESCE_TARGET);
            }
        } else if until != 0 {
            self.burst_until_ns.store(0, Ordering::Relaxed);
            self.recent_peak_writers.store(1, Ordering::Relaxed);
        }
        1
    }

    pub(crate) fn note_primary_wave_outcome(&self, coalesced_count: usize) {
        if coalesced_count >= 2 {
            self.solitary_flushes.store(0, Ordering::Relaxed);
            return;
        }
        if self.active_waiters.load(Ordering::Acquire) == 0
            && self.solitary_flushes.fetch_add(1, Ordering::Relaxed) + 1 >= 2
        {
            self.recent_peak_writers.store(1, Ordering::Relaxed);
            self.burst_until_ns.store(0, Ordering::Relaxed);
        }
    }

    pub fn record_replica_ack(&self, replica_id: &str, lsn: u64) {
        let active_before_wake = self.active_waiters.load(Ordering::Acquire);
        let mut state = self.state.lock().expect("commit waiter mutex");
        let entry = match state.durable_lsn.get_mut(replica_id) {
            Some(known) => known,
            None => state.durable_lsn.entry(replica_id.to_owned()).or_default(),
        };
        if lsn > *entry {
            *entry = lsn;
            if active_before_wake >= 2 {
                let clamped = active_before_wake.min(MAX_SYNC_COALESCE_TARGET);
                let prev = self.recent_peak_writers.load(Ordering::Relaxed);
                self.recent_peak_writers
                    .store(prev.max(clamped), Ordering::Relaxed);
                self.solitary_flushes.store(0, Ordering::Relaxed);
                let now_ns = commit_waiter_monotonic_ns(Instant::now());
                self.burst_until_ns
                    .store(now_ns.saturating_add(SYNC_BURST_HOLD_NS), Ordering::Relaxed);
            }
            self.cond.notify_all();
        }
    }

    pub fn drop_replica(&self, replica_id: &str) {
        let mut state = self.state.lock().expect("commit waiter mutex");
        if state.durable_lsn.remove(replica_id).is_some() {
            self.cond.notify_all();
        }
    }

    pub fn cancel_all(&self) {
        let mut state = self.state.lock().expect("commit waiter mutex");
        state.cancelled = true;
        self.cond.notify_all();
    }

    pub fn snapshot(&self) -> Vec<(String, u64)> {
        let state = self.state.lock().expect("commit waiter mutex");
        let mut v: Vec<(String, u64)> = state
            .durable_lsn
            .iter()
            .map(|(k, v)| (k.clone(), *v))
            .collect();
        v.sort_by(|a, b| a.0.cmp(&b.0));
        v
    }

    pub fn commit_watermark(&self, required: u32) -> u64 {
        let state = self.state.lock().expect("commit waiter mutex");
        commit_watermark(&state.durable_lsn, required)
    }

    pub fn await_acks(&self, target_lsn: u64, required: u32, timeout: Duration) -> AwaitOutcome {
        if required == 0 {
            self.metrics
                .not_required_total
                .fetch_add(1, Ordering::Relaxed);
            return AwaitOutcome::NotRequired;
        }
        self.active_waiters.fetch_add(1, Ordering::AcqRel);
        let _active_guard = ActiveWaiterGuard {
            counter: &self.active_waiters,
        };
        let started = Instant::now();
        let deadline = started + timeout;
        let mut state = self.state.lock().expect("commit waiter mutex");
        loop {
            let observed = count_at_or_past(&state.durable_lsn, target_lsn);
            if target_lsn == 0 || observed >= required {
                self.record_outcome_metrics(true, started);
                return AwaitOutcome::Reached(observed);
            }
            if state.cancelled {
                self.record_outcome_metrics(false, started);
                return AwaitOutcome::TimedOut { observed, required };
            }
            let now = Instant::now();
            if now >= deadline {
                self.record_outcome_metrics(false, started);
                return AwaitOutcome::TimedOut { observed, required };
            }
            let remaining = deadline - now;
            #[cfg(test)]
            if let Some(ready) = state.parked.take() {
                ready.send(()).expect("waiter observer");
            }
            let (next_state, _wait_result) = self
                .cond
                .wait_timeout(state, remaining)
                .expect("commit waiter condvar");
            state = next_state;
        }
    }

    pub fn wait_for_change_until<F>(&self, timeout: Option<Duration>, mut is_satisfied: F) -> bool
    where
        F: FnMut() -> bool,
    {
        let started = Instant::now();
        let mut state = self.state.lock().expect("commit waiter mutex");
        loop {
            if is_satisfied() {
                return true;
            }
            if state.cancelled {
                return false;
            }
            let Some(limit) = timeout else {
                state = self.cond.wait(state).expect("commit waiter condvar");
                continue;
            };
            let elapsed = started.elapsed();
            if elapsed >= limit {
                return false;
            }
            let remaining = limit - elapsed;
            let (next_state, _wait_result) = self
                .cond
                .wait_timeout(state, remaining)
                .expect("commit waiter condvar");
            state = next_state;
        }
    }

    pub fn wait_for_commit_watermark(
        &self,
        target_lsn: u64,
        required: u32,
        timeout: Option<Duration>,
    ) -> bool {
        if required == 0 {
            return true;
        }
        let started = Instant::now();
        let mut state = self.state.lock().expect("commit waiter mutex");
        loop {
            if target_lsn == 0 || count_at_or_past(&state.durable_lsn, target_lsn) >= required {
                return true;
            }
            if state.cancelled {
                return false;
            }
            let Some(limit) = timeout else {
                state = self.cond.wait(state).expect("commit waiter condvar");
                continue;
            };
            let elapsed = started.elapsed();
            if elapsed >= limit {
                return false;
            }
            let remaining = limit - elapsed;
            let (next_state, _wait_result) = self
                .cond
                .wait_timeout(state, remaining)
                .expect("commit waiter condvar");
            state = next_state;
        }
    }

    fn record_outcome_metrics(&self, reached: bool, started: Instant) {
        let elapsed = (started.elapsed().as_micros() as u64).max(1);
        self.metrics
            .last_wait_micros
            .store(elapsed, Ordering::Relaxed);
        if reached {
            self.metrics.reached_total.fetch_add(1, Ordering::Relaxed);
        } else {
            self.metrics.timed_out_total.fetch_add(1, Ordering::Relaxed);
        }
    }

    pub fn metrics_snapshot(&self) -> (u64, u64, u64, u64) {
        (
            self.metrics.reached_total.load(Ordering::Relaxed),
            self.metrics.timed_out_total.load(Ordering::Relaxed),
            self.metrics.not_required_total.load(Ordering::Relaxed),
            self.metrics.last_wait_micros.load(Ordering::Relaxed),
        )
    }
}

fn count_at_or_past(map: &HashMap<String, u64>, target_lsn: u64) -> u32 {
    map.values().filter(|lsn| **lsn >= target_lsn).count() as u32
}

fn commit_watermark(map: &HashMap<String, u64>, required: u32) -> u64 {
    if required == 0 || map.len() < required as usize {
        return 0;
    }
    let mut durable: Vec<u64> = map.values().copied().collect();
    durable.sort_unstable_by(|a, b| b.cmp(a));
    durable[(required as usize) - 1]
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::thread;

    #[test]
    fn required_zero_is_immediate_no_op() {
        let w = CommitWaiter::new();
        let r = w.await_acks(100, 0, Duration::from_secs(60));
        assert_eq!(r, AwaitOutcome::NotRequired);
    }

    #[test]
    fn reaches_threshold_with_existing_acks() {
        let w = CommitWaiter::new();
        w.record_replica_ack("a", 200);
        w.record_replica_ack("b", 200);
        let r = w.await_acks(150, 2, Duration::from_millis(10));
        assert_eq!(r, AwaitOutcome::Reached(2));
    }

    #[test]
    fn ack_thresholds_agree_with_watermark_and_report_all_durable_replicas() {
        let w = CommitWaiter::new();
        for (id, lsn) in [("a", 0), ("b", 7), ("c", 7), ("b", 4), ("a", 11)] {
            w.record_replica_ack(id, lsn);
            let snapshot = w.snapshot();
            for target in [0, 1, 6, 7, 8, 11, u64::MAX] {
                let observed = snapshot.iter().filter(|(_, lsn)| *lsn >= target).count() as u32;
                for required in 1..=4 {
                    let reached = w.commit_watermark(required) >= target;
                    let expected = if reached {
                        AwaitOutcome::Reached(observed)
                    } else {
                        AwaitOutcome::TimedOut { observed, required }
                    };
                    assert_eq!(w.await_acks(target, required, Duration::ZERO), expected);
                    assert_eq!(
                        w.wait_for_commit_watermark(target, required, Some(Duration::ZERO)),
                        reached
                    );
                }
            }
        }
    }

    #[test]
    fn commit_watermark_is_nth_highest_durable_lsn() {
        let w = CommitWaiter::new();
        w.record_replica_ack("a", 10);
        w.record_replica_ack("b", 30);
        w.record_replica_ack("c", 20);

        assert_eq!(w.commit_watermark(1), 30);
        assert_eq!(w.commit_watermark(2), 20);
        assert_eq!(w.commit_watermark(3), 10);
        assert_eq!(w.commit_watermark(4), 0);

        w.record_replica_ack("b", 15);
        assert_eq!(w.commit_watermark(2), 20);
    }

    #[test]
    fn b208_cancelled_watermark_wait_ends_without_a_timeout() {
        let waiter = Arc::new(CommitWaiter::new());
        waiter.record_replica_ack("a", 5);
        waiter.cancel_all();
        assert!(waiter.wait_for_commit_watermark(5, 1, None));
        let (done, outcome) = std::sync::mpsc::channel();
        std::thread::spawn(move || done.send(waiter.wait_for_commit_watermark(6, 1, None)));
        let reached = outcome
            .recv_timeout(Duration::from_secs(10))
            .expect("a cancelled wait must end");
        assert!(!reached);
    }

    #[test]
    fn times_out_when_no_one_has_acked() {
        let w = CommitWaiter::new();
        w.record_replica_ack("a", 100);
        let r = w.await_acks(500, 1, Duration::from_millis(20));
        match r {
            AwaitOutcome::TimedOut { observed, required } => {
                assert_eq!(observed, 0);
                assert_eq!(required, 1);
            }
            other => panic!("expected TimedOut, got {other:?}"),
        }
    }

    #[test]
    fn ack_arriving_during_wait_unblocks_caller() {
        let w = Arc::new(CommitWaiter::new());
        let waiter = Arc::clone(&w);
        let handle = thread::spawn(move || waiter.await_acks(1000, 1, Duration::from_secs(2)));
        thread::sleep(Duration::from_millis(50));
        w.record_replica_ack("late", 1000);
        let outcome = handle.join().expect("waiter thread");
        assert_eq!(outcome, AwaitOutcome::Reached(1));
    }

    #[test]
    fn ack_idempotent_does_not_double_count() {
        let w = CommitWaiter::new();
        w.record_replica_ack("a", 50);
        w.record_replica_ack("a", 50);
        w.record_replica_ack("a", 50);
        let r = w.await_acks(50, 1, Duration::from_millis(5));
        assert_eq!(r, AwaitOutcome::Reached(1));
        let r2 = w.await_acks(50, 2, Duration::from_millis(20));
        assert!(matches!(
            r2,
            AwaitOutcome::TimedOut {
                observed: 1,
                required: 2
            }
        ));
    }

    #[test]
    fn ack_only_advances_lsn_forward() {
        let w = CommitWaiter::new();
        w.record_replica_ack("a", 200);
        w.record_replica_ack("a", 100);
        let snap = w.snapshot();
        assert_eq!(snap, vec![("a".to_string(), 200)]);
    }

    #[test]
    fn drop_replica_removes_from_count() {
        let w = CommitWaiter::new();
        w.record_replica_ack("a", 100);
        w.record_replica_ack("b", 100);
        w.drop_replica("a");
        let r = w.await_acks(100, 2, Duration::from_millis(20));
        assert!(matches!(
            r,
            AwaitOutcome::TimedOut {
                observed: 1,
                required: 2
            }
        ));
    }

    #[test]
    fn metrics_count_each_outcome_kind() {
        let w = CommitWaiter::new();
        w.await_acks(100, 0, Duration::from_millis(5));
        w.await_acks(100, 1, Duration::from_millis(5));
        w.record_replica_ack("a", 100);
        w.await_acks(100, 1, Duration::from_millis(5));

        let (reached, timed_out, not_required, last_micros) = w.metrics_snapshot();
        assert_eq!(reached, 1, "one Reached call");
        assert_eq!(timed_out, 1, "one TimedOut call");
        assert_eq!(not_required, 1, "one NotRequired call");
        assert!(last_micros > 0, "last_wait_micros must be set");
    }

    #[test]
    fn b39_sync_coalesce_target_zero_overhead_for_serial_and_tracks_concurrent_waiters() {
        let w = Arc::new(CommitWaiter::new());
        assert_eq!(w.active_waiters(), 0);
        assert_eq!(w.sync_coalesce_target(1), 1);

        let mut handles = Vec::new();
        for _ in 0..4 {
            let w_clone = Arc::clone(&w);
            handles.push(thread::spawn(move || {
                w_clone.await_acks(10, 1, Duration::from_secs(5))
            }));
        }
        let deadline = Instant::now() + Duration::from_secs(2);
        while w.active_waiters() < 4 && Instant::now() < deadline {
            thread::sleep(Duration::from_millis(2));
        }
        assert_eq!(w.active_waiters(), 4);
        assert!(
            w.sync_coalesce_target(1) >= 4,
            "concurrent ack_n waiters must lift primary wave coalesce target"
        );

        w.record_replica_ack("r1", 10);
        for h in handles {
            assert_eq!(h.join().expect("waiter"), AwaitOutcome::Reached(1));
        }
        assert_eq!(w.active_waiters(), 0);
        assert!(
            w.sync_coalesce_target(1) >= 4,
            "burst hold window must bridge ACK wakeup -> next wave arrival"
        );

        w.note_primary_wave_outcome(1);
        w.note_primary_wave_outcome(1);
        assert_eq!(w.sync_coalesce_target(1), 1);
    }
}
