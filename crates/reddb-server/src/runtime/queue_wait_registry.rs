use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use parking_lot::{Condvar, Mutex};
use tokio::sync::Notify;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WaitOutcome {
    Woken,
    Timeout,
    Cancelled,
}

struct Slot {
    state: Mutex<u64>,
    cond: Condvar,
    notify: Notify,
}

impl Slot {
    fn new() -> Self {
        Self {
            state: Mutex::new(0),
            cond: Condvar::new(),
            notify: Notify::new(),
        }
    }
}

pub struct QueueWaitRegistry {
    slots: Mutex<HashMap<(String, String), Arc<Slot>>>,
    cancelled: AtomicBool,
    cancel_cond: Condvar,
    cancel_mu: Mutex<()>,
}

impl Default for QueueWaitRegistry {
    fn default() -> Self {
        Self::new()
    }
}

impl QueueWaitRegistry {
    pub fn new() -> Self {
        Self {
            slots: Mutex::new(HashMap::new()),
            cancelled: AtomicBool::new(false),
            cancel_cond: Condvar::new(),
            cancel_mu: Mutex::new(()),
        }
    }

    pub fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::Acquire)
    }

    pub fn reset_cancelled(&self) {
        self.cancelled.store(false, Ordering::Release);
    }

    pub fn live_waiters(&self, scope: &str, queue: &str) -> usize {
        let slots = self.slots.lock();
        slots
            .get(&(scope.to_string(), queue.to_string()))
            .map(|slot| Arc::strong_count(slot).saturating_sub(1))
            .unwrap_or(0)
    }

    fn slot(&self, scope: &str, queue: &str) -> Arc<Slot> {
        let mut slots = self.slots.lock();
        if let Some(existing) = slots.get(&(scope.to_string(), queue.to_string())) {
            return existing.clone();
        }
        let fresh = Arc::new(Slot::new());
        slots.insert((scope.to_string(), queue.to_string()), fresh.clone());
        fresh
    }

    pub fn snapshot(&self, scope: &str, queue: &str) -> Snapshot {
        let slot = self.slot(scope, queue);
        let gen = *slot.state.lock();
        Snapshot {
            slot,
            gen,
            #[cfg(test)]
            parked: None,
        }
    }

    pub fn wait_until(&self, snapshot: &Snapshot, deadline: Instant) -> WaitOutcome {
        if self.is_cancelled() {
            return WaitOutcome::Cancelled;
        }
        #[cfg(test)]
        let mut parked = snapshot.parked.as_ref();
        let mut guard = snapshot.slot.state.lock();
        loop {
            if self.is_cancelled() {
                return WaitOutcome::Cancelled;
            }
            if *guard != snapshot.gen {
                return WaitOutcome::Woken;
            }
            let now = Instant::now();
            if now >= deadline {
                return WaitOutcome::Timeout;
            }
            let remaining = deadline - now;
            #[cfg(test)]
            if let Some(ready) = parked.take() {
                ready.send(()).unwrap();
            }
            let result = snapshot.slot.cond.wait_for(&mut guard, remaining);
            if self.is_cancelled() {
                return WaitOutcome::Cancelled;
            }
            if *guard != snapshot.gen {
                return WaitOutcome::Woken;
            }
            if result.timed_out() && Instant::now() >= deadline {
                return WaitOutcome::Timeout;
            }
        }
    }

    pub fn notify(&self, scope: &str, queue: &str) {
        let slot = self.slot(scope, queue);
        let mut guard = slot.state.lock();
        *guard = guard.wrapping_add(1);
        drop(guard);
        slot.cond.notify_all();
        slot.notify.notify_waiters();
    }

    pub fn notify_queue_all_scopes(&self, queue: &str) {
        let matching: Vec<Arc<Slot>> = {
            let slots = self.slots.lock();
            slots
                .iter()
                .filter(|((_, q), _)| q == queue)
                .map(|(_, slot)| Arc::clone(slot))
                .collect()
        };
        for slot in matching {
            let mut guard = slot.state.lock();
            *guard = guard.wrapping_add(1);
            drop(guard);
            slot.cond.notify_all();
            slot.notify.notify_waiters();
        }
    }

    pub fn cancel_all(&self) {
        self.cancelled.store(true, Ordering::Release);
        let slots = self.slots.lock();
        for slot in slots.values() {
            let _g = slot.state.lock();
            slot.cond.notify_all();
            slot.notify.notify_waiters();
        }
        drop(slots);
        let _g = self.cancel_mu.lock();
        self.cancel_cond.notify_all();
    }
}

pub struct Snapshot {
    slot: Arc<Slot>,
    gen: u64,
    #[cfg(test)]
    parked: Option<std::sync::mpsc::Sender<()>>,
}

pub struct AsyncWaiter {
    slot: Arc<Slot>,
    gen: u64,
}

impl QueueWaitRegistry {
    pub fn async_waiter(&self, scope: &str, queue: &str) -> AsyncWaiter {
        let slot = self.slot(scope, queue);
        let gen = *slot.state.lock();
        AsyncWaiter { slot, gen }
    }

    pub async fn wait_until_async(&self, waiter: &AsyncWaiter, deadline: Instant) -> WaitOutcome {
        if self.is_cancelled() {
            return WaitOutcome::Cancelled;
        }
        loop {
            let notified = waiter.slot.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();

            if self.is_cancelled() {
                return WaitOutcome::Cancelled;
            }
            if *waiter.slot.state.lock() != waiter.gen {
                return WaitOutcome::Woken;
            }
            let now = Instant::now();
            if now >= deadline {
                return WaitOutcome::Timeout;
            }
            let sleep = tokio::time::sleep(deadline - now);
            tokio::select! {
                _ = notified => {
                    if self.is_cancelled() {
                        return WaitOutcome::Cancelled;
                    }
                    if *waiter.slot.state.lock() != waiter.gen {
                        return WaitOutcome::Woken;
                    }
                }
                _ = sleep => {
                    if self.is_cancelled() {
                        return WaitOutcome::Cancelled;
                    }
                    if *waiter.slot.state.lock() != waiter.gen {
                        return WaitOutcome::Woken;
                    }
                    return WaitOutcome::Timeout;
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::thread;

    #[test]
    fn notify_wakes_parked_waiter() {
        let reg = Arc::new(QueueWaitRegistry::new());
        let snap = reg.snapshot("default", "q");
        let reg_clone = reg.clone();
        let t = thread::spawn(move || {
            thread::sleep(Duration::from_millis(50));
            reg_clone.notify("default", "q");
        });
        let outcome = reg.wait_until(&snap, Instant::now() + Duration::from_secs(2));
        t.join().unwrap();
        assert_eq!(outcome, WaitOutcome::Woken);
    }

    #[test]
    fn timeout_returns_when_no_notify() {
        let reg = QueueWaitRegistry::new();
        let snap = reg.snapshot("default", "q");
        let start = Instant::now();
        let outcome = reg.wait_until(&snap, start + Duration::from_millis(120));
        assert_eq!(outcome, WaitOutcome::Timeout);
        let elapsed = start.elapsed();
        assert!(elapsed >= Duration::from_millis(100), "elapsed={elapsed:?}");
    }

    #[test]
    fn cancel_returns_cancelled_to_parked_waiters() {
        let reg = Arc::new(QueueWaitRegistry::new());
        let snap = reg.snapshot("default", "q");
        let reg_clone = reg.clone();
        let t = thread::spawn(move || {
            thread::sleep(Duration::from_millis(50));
            reg_clone.cancel_all();
        });
        let outcome = reg.wait_until(&snap, Instant::now() + Duration::from_secs(5));
        t.join().unwrap();
        assert_eq!(outcome, WaitOutcome::Cancelled);
    }

    #[test]
    fn notify_before_wait_is_observed_through_generation() {
        let reg = QueueWaitRegistry::new();
        let snap = reg.snapshot("default", "q");
        reg.notify("default", "q");
        let outcome = reg.wait_until(&snap, Instant::now() + Duration::from_secs(5));
        assert_eq!(outcome, WaitOutcome::Woken);
    }

    #[test]
    fn notify_on_unrelated_queue_does_not_wake() {
        let reg = QueueWaitRegistry::new();
        let snap = reg.snapshot("default", "q1");
        reg.notify("default", "q2");
        let outcome = reg.wait_until(&snap, Instant::now() + Duration::from_millis(60));
        assert_eq!(outcome, WaitOutcome::Timeout);
    }

    #[tokio::test]
    async fn notify_wakes_both_sync_and_async_waiter_for_same_key() {
        let reg = Arc::new(QueueWaitRegistry::new());

        let (tx, rx) = std::sync::mpsc::channel();
        let sync_reg = reg.clone();
        let sync_park = tokio::task::spawn_blocking(move || {
            let mut snap = sync_reg.snapshot("t", "q");
            snap.parked = Some(tx);
            sync_reg.wait_until(&snap, Instant::now() + Duration::from_secs(5))
        });
        rx.recv_timeout(Duration::from_secs(2))
            .expect("sync waiter parked");

        let waiter = reg.async_waiter("t", "q");
        let (outcome, ()) = tokio::join!(
            biased;
            reg.wait_until_async(&waiter, Instant::now() + Duration::from_secs(5)),
            async { reg.notify("t", "q") }
        );
        assert_eq!(outcome, WaitOutcome::Woken);
        assert_eq!(sync_park.await.unwrap(), WaitOutcome::Woken);
    }

    #[tokio::test]
    async fn async_waiter_times_out_without_notify() {
        let reg = QueueWaitRegistry::new();
        let waiter = reg.async_waiter("t", "q");
        let start = Instant::now();
        let outcome = reg
            .wait_until_async(&waiter, start + Duration::from_millis(120))
            .await;
        assert_eq!(outcome, WaitOutcome::Timeout);
        assert!(start.elapsed() >= Duration::from_millis(100));
    }

    #[tokio::test]
    async fn async_notify_before_wait_is_observed_through_generation() {
        let reg = QueueWaitRegistry::new();
        let waiter = reg.async_waiter("t", "q");
        reg.notify("t", "q");
        let outcome = reg
            .wait_until_async(&waiter, Instant::now() + Duration::from_secs(5))
            .await;
        assert_eq!(outcome, WaitOutcome::Woken);
    }

    #[tokio::test]
    async fn cancel_all_wakes_async_waiter_with_cancelled() {
        let reg = Arc::new(QueueWaitRegistry::new());
        let waiter = reg.async_waiter("t", "q");
        let reg_clone = reg.clone();
        let canceller = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(50)).await;
            reg_clone.cancel_all();
        });
        let outcome = reg
            .wait_until_async(&waiter, Instant::now() + Duration::from_secs(5))
            .await;
        canceller.await.unwrap();
        assert_eq!(outcome, WaitOutcome::Cancelled);
    }

    #[tokio::test]
    async fn cancelled_async_waiter_releases_its_slot_reference() {
        let reg = Arc::new(QueueWaitRegistry::new());
        let reg_task = reg.clone();
        let (ready, registered) = tokio::sync::oneshot::channel();
        let park = tokio::spawn(async move {
            let waiter = reg_task.async_waiter("t", "q");
            ready.send(()).unwrap();
            reg_task
                .wait_until_async(&waiter, Instant::now() + Duration::from_secs(30))
                .await
        });
        registered.await.expect("async waiter registered");
        assert_eq!(reg.live_waiters("t", "q"), 1, "waiter should be parked");
        park.abort();
        let result = tokio::time::timeout(Duration::from_secs(2), park)
            .await
            .expect("aborted waiter stopped");
        assert!(result.unwrap_err().is_cancelled());
        assert_eq!(
            reg.live_waiters("t", "q"),
            0,
            "aborted waiter must release its slot"
        );
    }

    #[test]
    fn wake_all_releases_every_parked_waiter() {
        let reg = Arc::new(QueueWaitRegistry::new());
        let mut handles = Vec::new();
        const WAITERS: usize = 5;
        let (tx, rx) = std::sync::mpsc::channel();
        for _ in 0..WAITERS {
            let reg = reg.clone();
            let tx = tx.clone();
            handles.push(thread::spawn(move || {
                let mut snap = reg.snapshot("default", "q");
                snap.parked = Some(tx);
                reg.wait_until(&snap, Instant::now() + Duration::from_secs(2))
            }));
        }
        for _ in 0..WAITERS {
            rx.recv_timeout(Duration::from_secs(2))
                .expect("waiter parked");
        }
        reg.notify("default", "q");
        for h in handles {
            assert_eq!(h.join().unwrap(), WaitOutcome::Woken);
        }
    }

    #[tokio::test]
    async fn notify_queue_all_scopes_wakes_matching_scopes_without_allocating_unwatched() {
        let reg = Arc::new(QueueWaitRegistry::new());
        reg.notify_queue_all_scopes("unwatched_q");
        assert!(
            reg.slots.lock().is_empty(),
            "unwatched queue notify must not allocate a slot"
        );

        let w_default = reg.async_waiter("", "orders");
        let w_tenant = reg.async_waiter("tenant-a", "orders");
        let w_other = reg.async_waiter("", "other_q");

        reg.notify_queue_all_scopes("orders");

        assert_eq!(
            reg.wait_until_async(&w_default, Instant::now() + Duration::from_secs(1))
                .await,
            WaitOutcome::Woken
        );
        assert_eq!(
            reg.wait_until_async(&w_tenant, Instant::now() + Duration::from_secs(1))
                .await,
            WaitOutcome::Woken
        );
        assert_eq!(
            reg.wait_until_async(&w_other, Instant::now() + Duration::from_millis(25))
                .await,
            WaitOutcome::Timeout
        );
    }
}
