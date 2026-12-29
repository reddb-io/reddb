use std::cmp::{Ordering as CmpOrdering, Reverse};
use std::collections::BinaryHeap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use parking_lot::{Condvar, Mutex};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LsnWatermark {
    pub term: u64,
    pub first_lsn: u64,
    pub last_lsn: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WaitParkOutcome {
    Woken,
    TimedOut,
}

struct WaiterSlot {
    woken: Mutex<bool>,
    cvar: Condvar,
    cancelled: AtomicBool,
}

impl WaiterSlot {
    fn new() -> Self {
        Self {
            woken: Mutex::new(false),
            cvar: Condvar::new(),
            cancelled: AtomicBool::new(false),
        }
    }

    fn wake(&self) {
        let mut woken = self.woken.lock();
        if !*woken {
            *woken = true;
            self.cvar.notify_one();
        }
    }

    fn wait_for(&self, timeout: Duration) -> WaitParkOutcome {
        let mut woken = self.woken.lock();
        if *woken {
            return WaitParkOutcome::Woken;
        }
        let res = self.cvar.wait_for(&mut woken, timeout);
        if *woken {
            WaitParkOutcome::Woken
        } else if res.timed_out() {
            WaitParkOutcome::TimedOut
        } else {
            WaitParkOutcome::Woken
        }
    }
}

struct WaiterEntry {
    target_lsn: u64,
    id: u64,
    slot: Arc<WaiterSlot>,
}

impl PartialEq for WaiterEntry {
    fn eq(&self, other: &Self) -> bool {
        self.target_lsn == other.target_lsn && self.id == other.id
    }
}

impl Eq for WaiterEntry {}

impl PartialOrd for WaiterEntry {
    fn partial_cmp(&self, other: &Self) -> Option<CmpOrdering> {
        Some(self.cmp(other))
    }
}

impl Ord for WaiterEntry {
    fn cmp(&self, other: &Self) -> CmpOrdering {
        self.target_lsn
            .cmp(&other.target_lsn)
            .then_with(|| self.id.cmp(&other.id))
    }
}

#[derive(Default)]
struct WaiterHeap {
    heap: BinaryHeap<Reverse<WaiterEntry>>,
    active_waiters: usize,
}

impl WaiterHeap {
    fn prune_top_and_min(&mut self) -> u64 {
        while let Some(Reverse(top)) = self.heap.peek() {
            if top.slot.cancelled.load(Ordering::Acquire) {
                self.heap.pop();
            } else {
                return top.target_lsn;
            }
        }
        u64::MAX
    }
}

pub struct LsnWaitRegistry {
    watermark: Mutex<Option<LsnWatermark>>,
    min_waited_lsn: AtomicU64,
    next_waiter_id: AtomicU64,
    waiters: Mutex<WaiterHeap>,
    fast_path_skips: AtomicU64,
    targeted_wakeups: AtomicU64,
}

impl Default for LsnWaitRegistry {
    fn default() -> Self {
        Self::new()
    }
}

impl LsnWaitRegistry {
    pub fn new() -> Self {
        Self {
            watermark: Mutex::new(None),
            min_waited_lsn: AtomicU64::new(u64::MAX),
            next_waiter_id: AtomicU64::new(1),
            waiters: Mutex::new(WaiterHeap::default()),
            fast_path_skips: AtomicU64::new(0),
            targeted_wakeups: AtomicU64::new(0),
        }
    }

    #[inline]
    pub fn current(&self) -> Option<LsnWatermark> {
        *self.watermark.lock()
    }

    #[inline]
    pub fn min_waited_lsn(&self) -> u64 {
        self.min_waited_lsn.load(Ordering::Acquire)
    }

    pub fn active_waiters(&self) -> usize {
        self.waiters.lock().active_waiters
    }

    pub fn fast_path_skips(&self) -> u64 {
        self.fast_path_skips.load(Ordering::Relaxed)
    }

    pub fn targeted_wakeups(&self) -> u64 {
        self.targeted_wakeups.load(Ordering::Relaxed)
    }

    pub fn publish(&self, watermark: Option<LsnWatermark>) {
        let prev = {
            let mut guard = self.watermark.lock();
            let prev = *guard;
            *guard = watermark;
            prev
        };
        std::sync::atomic::fence(Ordering::SeqCst);

        let min_lsn = self.min_waited_lsn.load(Ordering::SeqCst);
        if min_lsn == u64::MAX {
            self.fast_path_skips.fetch_add(1, Ordering::Relaxed);
            return;
        }

        let transition = match (prev, watermark) {
            (_, None) => true,
            (Some(old), Some(new)) => old.term != new.term || new.first_lsn != old.first_lsn,
            (None, Some(_)) => true,
        };

        if !transition {
            let new_lsn = watermark.map_or(0, |w| w.last_lsn);
            if new_lsn < min_lsn {
                self.fast_path_skips.fetch_add(1, Ordering::Relaxed);
                return;
            }
        }

        let mut to_wake: Vec<Arc<WaiterSlot>> = Vec::new();
        {
            let mut heap = self.waiters.lock();
            if transition {
                while let Some(Reverse(entry)) = heap.heap.pop() {
                    if !entry.slot.cancelled.swap(true, Ordering::AcqRel) {
                        heap.active_waiters = heap.active_waiters.saturating_sub(1);
                        to_wake.push(entry.slot);
                    }
                }
                self.min_waited_lsn.store(u64::MAX, Ordering::SeqCst);
            } else {
                let new_lsn = watermark.map_or(0, |w| w.last_lsn);
                while let Some(Reverse(top)) = heap.heap.peek() {
                    if top.slot.cancelled.load(Ordering::Acquire) {
                        heap.heap.pop();
                        continue;
                    }
                    if top.target_lsn <= new_lsn {
                        let Reverse(entry) = heap.heap.pop().expect("peeked entry");
                        if !entry.slot.cancelled.swap(true, Ordering::AcqRel) {
                            heap.active_waiters = heap.active_waiters.saturating_sub(1);
                            to_wake.push(entry.slot);
                        }
                    } else {
                        break;
                    }
                }
                let next_min = heap.prune_top_and_min();
                self.min_waited_lsn.store(next_min, Ordering::SeqCst);
            }
        }

        if !to_wake.is_empty() {
            self.targeted_wakeups
                .fetch_add(to_wake.len() as u64, Ordering::Relaxed);
            for slot in to_wake {
                slot.wake();
            }
        }
    }

    pub fn wake_all(&self) {
        let mut to_wake = Vec::new();
        {
            let mut heap = self.waiters.lock();
            while let Some(Reverse(entry)) = heap.heap.pop() {
                if !entry.slot.cancelled.swap(true, Ordering::AcqRel) {
                    heap.active_waiters = heap.active_waiters.saturating_sub(1);
                    to_wake.push(entry.slot);
                }
            }
            self.min_waited_lsn.store(u64::MAX, Ordering::SeqCst);
        }
        if !to_wake.is_empty() {
            self.targeted_wakeups
                .fetch_add(to_wake.len() as u64, Ordering::Relaxed);
            for slot in to_wake {
                slot.wake();
            }
        }
    }

    pub fn register(&self, target_lsn: u64) -> LsnWaitRegistration<'_> {
        let id = self.next_waiter_id.fetch_add(1, Ordering::Relaxed);
        let slot = Arc::new(WaiterSlot::new());
        {
            let mut heap = self.waiters.lock();
            heap.heap.push(Reverse(WaiterEntry {
                target_lsn,
                id,
                slot: Arc::clone(&slot),
            }));
            heap.active_waiters += 1;
            let new_min = heap.prune_top_and_min();
            self.min_waited_lsn.store(new_min, Ordering::SeqCst);
        }
        LsnWaitRegistration {
            registry: self,
            slot,
        }
    }
}

pub struct LsnWaitRegistration<'a> {
    registry: &'a LsnWaitRegistry,
    slot: Arc<WaiterSlot>,
}

impl LsnWaitRegistration<'_> {
    pub fn wait_for(&self, timeout: Duration) -> WaitParkOutcome {
        self.slot.wait_for(timeout)
    }
}

impl Drop for LsnWaitRegistration<'_> {
    fn drop(&mut self) {
        if !self.slot.cancelled.swap(true, Ordering::AcqRel) {
            let mut heap = self.registry.waiters.lock();
            heap.active_waiters = heap.active_waiters.saturating_sub(1);
            let next_min = heap.prune_top_and_min();
            self.registry
                .min_waited_lsn
                .store(next_min, Ordering::SeqCst);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Barrier;

    fn wm(term: u64, lsn: u64) -> LsnWatermark {
        LsnWatermark {
            term,
            first_lsn: 1,
            last_lsn: lsn,
        }
    }

    #[test]
    fn zero_waiters_and_below_min_publish_take_lock_free_fast_path() {
        let reg = LsnWaitRegistry::new();
        assert_eq!(reg.min_waited_lsn(), u64::MAX);

        reg.publish(Some(wm(1, 10)));
        reg.publish(Some(wm(1, 20)));
        assert_eq!(reg.fast_path_skips(), 2);
        assert_eq!(reg.targeted_wakeups(), 0);

        let waiter = reg.register(100);
        assert_eq!(reg.min_waited_lsn(), 100);
        assert_eq!(reg.active_waiters(), 1);

        reg.publish(Some(wm(1, 50)));
        reg.publish(Some(wm(1, 99)));
        assert_eq!(reg.fast_path_skips(), 4);
        assert_eq!(reg.targeted_wakeups(), 0);
        assert_eq!(
            waiter.wait_for(Duration::from_millis(1)),
            WaitParkOutcome::TimedOut
        );

        reg.publish(Some(wm(1, 100)));
        assert_eq!(reg.targeted_wakeups(), 1);
        assert_eq!(reg.min_waited_lsn(), u64::MAX);
        assert_eq!(reg.active_waiters(), 0);
        assert_eq!(
            waiter.wait_for(Duration::from_secs(1)),
            WaitParkOutcome::Woken
        );
    }

    #[test]
    fn targeted_wakeup_does_not_wake_higher_lsn_waiters() {
        let reg = Arc::new(LsnWaitRegistry::new());
        reg.publish(Some(wm(1, 10)));

        let w50 = reg.register(50);
        let w100 = reg.register(100);
        let w200 = reg.register(200);
        assert_eq!(reg.min_waited_lsn(), 50);
        assert_eq!(reg.active_waiters(), 3);

        reg.publish(Some(wm(1, 75)));
        assert_eq!(reg.targeted_wakeups(), 1);
        assert_eq!(reg.min_waited_lsn(), 100);
        assert_eq!(reg.active_waiters(), 2);
        assert_eq!(
            w50.wait_for(Duration::from_millis(1)),
            WaitParkOutcome::Woken
        );
        assert_eq!(
            w100.wait_for(Duration::from_millis(1)),
            WaitParkOutcome::TimedOut
        );
        assert_eq!(
            w200.wait_for(Duration::from_millis(1)),
            WaitParkOutcome::TimedOut
        );

        drop(w100);
        assert_eq!(reg.min_waited_lsn(), 200);
        assert_eq!(reg.active_waiters(), 1);

        let skips_before = reg.fast_path_skips();
        reg.publish(Some(wm(1, 150)));
        assert_eq!(reg.fast_path_skips(), skips_before + 1);
        assert_eq!(
            w200.wait_for(Duration::from_millis(1)),
            WaitParkOutcome::TimedOut
        );

        reg.publish(Some(wm(2, 10)));
        assert_eq!(reg.min_waited_lsn(), u64::MAX);
        assert_eq!(
            w200.wait_for(Duration::from_millis(1)),
            WaitParkOutcome::Woken
        );
    }

    #[test]
    fn concurrent_16_waiters_never_lose_a_wakeup() {
        let reg = Arc::new(LsnWaitRegistry::new());
        reg.publish(Some(wm(1, 0)));
        let n_threads = 16usize;
        let barrier = Arc::new(Barrier::new(n_threads + 1));
        let mut handles = Vec::with_capacity(n_threads);
        for i in 0..n_threads {
            let reg = Arc::clone(&reg);
            let barrier = Arc::clone(&barrier);
            handles.push(std::thread::spawn(move || {
                barrier.wait();
                for step in 1..=25u64 {
                    let target = step * 10 + (i as u64);
                    loop {
                        if reg.current().is_some_and(|w| w.last_lsn >= target) {
                            break;
                        }
                        let guard = reg.register(target);
                        if reg.current().is_some_and(|w| w.last_lsn >= target) {
                            break;
                        }
                        let outcome = guard.wait_for(Duration::from_secs(5));
                        assert_eq!(
                            outcome,
                            WaitParkOutcome::Woken,
                            "waiter {i} lost wakeup for target {target}"
                        );
                    }
                }
            }));
        }

        barrier.wait();
        for lsn in 1..=300u64 {
            reg.publish(Some(wm(1, lsn)));
            if lsn % 7 == 0 {
                std::thread::yield_now();
            }
        }
        for h in handles {
            h.join().expect("waiter thread");
        }
        assert_eq!(reg.active_waiters(), 0);
        assert_eq!(reg.min_waited_lsn(), u64::MAX);
    }
}
