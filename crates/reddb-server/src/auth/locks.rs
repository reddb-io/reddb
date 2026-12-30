use parking_lot::{Condvar, Mutex};
use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::OnceLock;
use std::time::Duration;

pub type ConnId = u64;

pub struct AdvisoryLocks {
    state: Mutex<HashMap<i64, ConnId>>,
    held: AtomicUsize,
    cv: Condvar,
}

impl AdvisoryLocks {
    const ASK_EVERY: Duration = Duration::from_millis(50);

    fn new() -> Self {
        Self {
            state: Mutex::new(HashMap::new()),
            held: AtomicUsize::new(0),
            cv: Condvar::new(),
        }
    }

    pub fn try_acquire(&self, key: i64, conn: ConnId) -> bool {
        let mut map = self.state.lock();
        match map.get(&key).copied() {
            Some(owner) if owner == conn => true,
            Some(_) => false,
            None => {
                map.insert(key, conn);
                self.held.store(map.len(), Ordering::Release);
                true
            }
        }
    }

    pub fn acquire(&self, key: i64, conn: ConnId, goes_on: impl Fn() -> bool) -> bool {
        let mut map = self.state.lock();
        loop {
            match map.get(&key).copied() {
                Some(owner) if owner == conn => return true,
                Some(_) if !goes_on() => return false,
                Some(_) => {
                    self.cv.wait_for(&mut map, Self::ASK_EVERY);
                }
                None => {
                    map.insert(key, conn);
                    self.held.store(map.len(), Ordering::Release);
                    return true;
                }
            }
        }
    }

    pub fn release(&self, key: i64, conn: ConnId) -> bool {
        let mut map = self.state.lock();
        match map.get(&key).copied() {
            Some(owner) if owner == conn => {
                map.remove(&key);
                self.held.store(map.len(), Ordering::Release);
                self.cv.notify_all();
                true
            }
            _ => false,
        }
    }

    pub fn release_all(&self, conn: ConnId) -> usize {
        if self.held.load(Ordering::Acquire) == 0 {
            return 0;
        }
        let mut map = self.state.lock();
        let before = map.len();
        map.retain(|_, owner| *owner != conn);
        let dropped = before - map.len();
        if dropped > 0 {
            self.held.store(map.len(), Ordering::Release);
            self.cv.notify_all();
        }
        dropped
    }

    #[cfg(test)]
    pub fn is_held(&self, key: i64) -> bool {
        self.state.lock().contains_key(&key)
    }
}

static GLOBAL: OnceLock<AdvisoryLocks> = OnceLock::new();

pub fn global() -> &'static AdvisoryLocks {
    GLOBAL.get_or_init(AdvisoryLocks::new)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn try_acquire_and_release() {
        let locks = AdvisoryLocks::new();
        assert!(locks.try_acquire(1, 100));
        assert!(!locks.try_acquire(1, 200), "other conn cannot steal");
        assert!(locks.try_acquire(1, 100), "same conn is reentrant");
        assert!(locks.release(1, 100));
        assert!(!locks.is_held(1));
    }

    #[test]
    fn release_all_drops_only_owned() {
        let locks = AdvisoryLocks::new();
        assert!(locks.try_acquire(1, 100));
        assert!(locks.try_acquire(2, 100));
        assert!(locks.try_acquire(3, 200));
        assert_eq!(locks.release_all(100), 2);
        assert!(!locks.is_held(1));
        assert!(!locks.is_held(2));
        assert!(locks.is_held(3));
    }

    #[test]
    fn a_wait_ends_with_its_statement() {
        use std::sync::atomic::AtomicBool;

        let locks = AdvisoryLocks::new();
        let goes_on = AtomicBool::new(true);
        assert!(locks.try_acquire(1, 100));
        std::thread::scope(|scope| {
            let waiting = scope.spawn(|| locks.acquire(1, 200, || goes_on.load(Ordering::Acquire)));
            std::thread::sleep(AdvisoryLocks::ASK_EVERY * 2);
            assert!(!waiting.is_finished(), "another connection has the lock");
            goes_on.store(false, Ordering::Release);
            assert!(!waiting.join().expect("waiting thread"));
        });
        assert_eq!(locks.release_all(100), 1);
        assert!(!locks.is_held(1), "nobody waits for it any more");
        assert!(locks.acquire(1, 200, || false), "a free lock needs no wait");
    }

    #[test]
    fn release_mismatch_returns_false() {
        let locks = AdvisoryLocks::new();
        assert!(locks.try_acquire(5, 100));
        assert!(!locks.release(5, 999));
        assert!(locks.is_held(5));
    }
}
