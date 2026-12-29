use std::cell::Cell;
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{
    Arc, Condvar, Mutex, MutexGuard, RwLock, RwLockReadGuard, RwLockWriteGuard, WaitTimeoutResult,
};
use std::time::{Duration, Instant};

thread_local! {
    static FAST_INTENT_DEPTH: Cell<usize> = const { Cell::new(0) };
}

#[inline]
fn is_intent_only_mode(mode: LockMode) -> bool {
    matches!(mode, LockMode::IntentShared | LockMode::IntentExclusive)
}

pub struct FastIntentGuard {
    manager: Arc<LockManager>,
    count: u64,
    _fence: parking_lot::ArcRwLockReadGuard<parking_lot::RawRwLock, ()>,
}

impl Drop for FastIntentGuard {
    fn drop(&mut self) {
        self.manager
            .fast_intent_active
            .fetch_sub(self.count, Ordering::Relaxed);
        FAST_INTENT_DEPTH.with(|d| d.set(d.get().saturating_sub(1)));
    }
}

struct PendingNonIntent<'a>(&'a AtomicUsize);

impl Drop for PendingNonIntent<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}

pub type TxnId = u64;

fn read_unpoisoned<'a, T>(lock: &'a RwLock<T>) -> RwLockReadGuard<'a, T> {
    match lock.read() {
        Ok(guard) => guard,
        Err(poisoned) => poisoned.into_inner(),
    }
}

fn write_unpoisoned<'a, T>(lock: &'a RwLock<T>) -> RwLockWriteGuard<'a, T> {
    match lock.write() {
        Ok(guard) => guard,
        Err(poisoned) => poisoned.into_inner(),
    }
}

fn mutex_unpoisoned<'a, T>(lock: &'a Mutex<T>) -> MutexGuard<'a, T> {
    match lock.lock() {
        Ok(guard) => guard,
        Err(poisoned) => poisoned.into_inner(),
    }
}

fn wait_timeout_unpoisoned<'a, T>(
    condvar: &Condvar,
    guard: MutexGuard<'a, T>,
    timeout: Duration,
) -> (MutexGuard<'a, T>, WaitTimeoutResult) {
    match condvar.wait_timeout(guard, timeout) {
        Ok(result) => result,
        Err(poisoned) => poisoned.into_inner(),
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum LockMode {
    Shared,
    Exclusive,
    IntentShared,
    IntentExclusive,
    SharedIntentExclusive,
}

impl LockMode {
    pub fn is_compatible(&self, other: &LockMode) -> bool {
        use LockMode::*;
        matches!(
            (self, other),
            (Shared, Shared)
                | (Shared, IntentShared)
                | (IntentShared, Shared)
                | (IntentShared, IntentShared)
                | (IntentShared, IntentExclusive)
                | (IntentExclusive, IntentShared)
                | (IntentExclusive, IntentExclusive)
        )
    }

    pub fn can_upgrade_to(&self, target: &LockMode) -> bool {
        use LockMode::*;
        matches!(
            (self, target),
            (Shared, Exclusive)
                | (IntentShared, IntentExclusive)
                | (IntentShared, SharedIntentExclusive)
                | (Shared, SharedIntentExclusive)
        )
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LockResult {
    Granted,
    Waiting,
    Deadlock(Vec<TxnId>),
    Timeout,
    Upgraded,
    AlreadyHeld,
    TxnNotFound,
    LockLimitExceeded,
}

const READS_HELD_BACK_FOR: Duration = Duration::from_millis(100);
const READS_HELD_BACK_EVERY: Duration = Duration::from_secs(1);

#[derive(Debug, Clone)]
pub struct LockWaiter {
    pub txn_id: TxnId,
    pub mode: LockMode,
    pub start_time: Instant,
    pub timeout: Duration,
    pub passes_queue: bool,
}

impl LockWaiter {
    pub fn new(txn_id: TxnId, mode: LockMode, timeout: Duration) -> Self {
        Self {
            txn_id,
            mode,
            start_time: Instant::now(),
            timeout,
            passes_queue: false,
        }
    }

    pub fn is_timed_out(&self) -> bool {
        self.start_time.elapsed() > self.timeout
    }

    fn holds_reads_back(&self) -> bool {
        let waited = self.start_time.elapsed().as_millis();
        waited % READS_HELD_BACK_EVERY.as_millis() < READS_HELD_BACK_FOR.as_millis()
    }
}

#[derive(Debug)]
struct Lock {
    resource: Vec<u8>,
    holders: HashMap<TxnId, LockMode>,
    waiters: VecDeque<LockWaiter>,
}

impl Lock {
    fn new(resource: Vec<u8>) -> Self {
        Self {
            resource,
            holders: HashMap::new(),
            waiters: VecDeque::new(),
        }
    }

    fn can_grant(&self, txn_id: TxnId, mode: LockMode) -> bool {
        if let Some(held_mode) = self.holders.get(&txn_id) {
            if *held_mode == mode {
                return true;
            }
            if held_mode.can_upgrade_to(&mode) {
                return self
                    .holders
                    .iter()
                    .all(|(id, m)| *id == txn_id || mode.is_compatible(m));
            }
            return false;
        }

        self.holders.values().all(|m| mode.is_compatible(m))
    }

    fn changes_ahead(
        &self,
        position: usize,
        request: &LockWaiter,
    ) -> impl Iterator<Item = &LockWaiter> + '_ {
        let mode = request.mode;
        let queues = !request.passes_queue && !self.holders.contains_key(&request.txn_id);
        self.waiters
            .iter()
            .take(if queues { position } else { 0 })
            .filter(move |waiter| !mode.is_compatible(&waiter.mode) && !waiter.is_timed_out())
    }

    fn waiters_ahead(
        &self,
        position: usize,
        request: &LockWaiter,
    ) -> impl Iterator<Item = TxnId> + '_ {
        let queues = request.mode == LockMode::IntentExclusive;
        self.changes_ahead(if queues { position } else { 0 }, request)
            .map(|waiter| waiter.txn_id)
    }

    fn read_held_back(&self, position: usize, request: &LockWaiter) -> bool {
        request.mode == LockMode::IntentShared
            && self
                .changes_ahead(position, request)
                .next()
                .is_some_and(LockWaiter::holds_reads_back)
    }

    fn is_ready(&self, position: usize, request: &LockWaiter) -> bool {
        self.can_grant(request.txn_id, request.mode)
            && self.waiters_ahead(position, request).next().is_none()
            && !self.read_held_back(position, request)
    }

    fn blockers(&self, position: usize, request: &LockWaiter) -> HashSet<TxnId> {
        self.holders
            .iter()
            .filter(|(id, held)| **id == request.txn_id || !request.mode.is_compatible(held))
            .map(|(id, _)| *id)
            .chain(self.waiters_ahead(position, request))
            .collect()
    }

    fn grant(&mut self, txn_id: TxnId, mode: LockMode) {
        self.holders.insert(txn_id, mode);
    }

    fn release(&mut self, txn_id: TxnId) -> Option<LockMode> {
        self.holders.remove(&txn_id)
    }

    fn add_waiter(&mut self, waiter: LockWaiter) {
        self.waiters.push_back(waiter);
    }

    fn process_waiters(&mut self) -> Vec<TxnId> {
        let mut granted = Vec::new();

        self.waiters.retain(|w| !w.is_timed_out());

        let mut i = 0;
        while i < self.waiters.len() {
            if self.is_ready(i, &self.waiters[i]) {
                if let Some(waiter) = self.waiters.remove(i) {
                    self.grant(waiter.txn_id, waiter.mode);
                    granted.push(waiter.txn_id);
                }
            } else {
                i += 1;
            }
        }

        granted
    }
}

#[derive(Debug, Clone)]
pub struct LockConfig {
    pub default_timeout: Duration,
    pub deadlock_detection: bool,
    pub detection_interval: Duration,
    pub max_locks_per_txn: usize,
}

impl Default for LockConfig {
    fn default() -> Self {
        Self {
            default_timeout: Duration::from_secs(30),
            deadlock_detection: true,
            detection_interval: Duration::from_millis(100),
            max_locks_per_txn: 10000,
        }
    }
}

#[derive(Debug, Clone, Default)]
pub struct LockStats {
    pub requests: u64,
    pub granted: u64,
    pub waited: u64,
    pub deadlocks: u64,
    pub timeouts: u64,
    pub active_locks: u64,
    pub waiting: u64,
}

pub struct LockManager {
    config: LockConfig,
    locks: RwLock<HashMap<Vec<u8>, Lock>>,
    txn_locks: RwLock<HashMap<TxnId, HashSet<Vec<u8>>>>,
    wait_graph: RwLock<HashMap<TxnId, HashSet<TxnId>>>,
    waiter_cv: Condvar,
    waiter_mutex: Mutex<()>,
    stats: RwLock<LockStats>,
    ddl_fence: Arc<parking_lot::RwLock<()>>,
    non_intent_pending: AtomicUsize,
    non_intent_held: AtomicUsize,
    fast_intent_requests: AtomicU64,
    fast_intent_active: AtomicU64,
}

impl LockManager {
    pub fn new(config: LockConfig) -> Self {
        Self {
            config,
            locks: RwLock::new(HashMap::new()),
            txn_locks: RwLock::new(HashMap::new()),
            wait_graph: RwLock::new(HashMap::new()),
            waiter_cv: Condvar::new(),
            waiter_mutex: Mutex::new(()),
            stats: RwLock::new(LockStats::default()),
            ddl_fence: Arc::new(parking_lot::RwLock::new(())),
            non_intent_pending: AtomicUsize::new(0),
            non_intent_held: AtomicUsize::new(0),
            fast_intent_requests: AtomicU64::new(0),
            fast_intent_active: AtomicU64::new(0),
        }
    }

    pub(crate) fn thread_holds_fast_intent() -> bool {
        FAST_INTENT_DEPTH.with(|d| d.get() > 0)
    }

    pub fn try_acquire_fast_intent(self: &Arc<Self>, count: u64) -> Option<FastIntentGuard> {
        if self.non_intent_pending.load(Ordering::Acquire) != 0
            || self.non_intent_held.load(Ordering::Acquire) != 0
        {
            return None;
        }
        let fence = self.ddl_fence.try_read_arc()?;
        if self.non_intent_pending.load(Ordering::Acquire) != 0
            || self.non_intent_held.load(Ordering::Acquire) != 0
        {
            return None;
        }
        self.fast_intent_requests
            .fetch_add(count, Ordering::Relaxed);
        self.fast_intent_active.fetch_add(count, Ordering::Relaxed);
        FAST_INTENT_DEPTH.with(|d| d.set(d.get() + 1));
        Some(FastIntentGuard {
            manager: Arc::clone(self),
            count,
            _fence: fence,
        })
    }

    pub fn with_defaults() -> Self {
        Self::new(LockConfig::default())
    }

    pub fn acquire(&self, txn_id: TxnId, resource: &[u8], mode: LockMode) -> LockResult {
        self.acquire_with_timeout(txn_id, resource, mode, self.config.default_timeout)
    }

    pub fn acquire_with_timeout(
        &self,
        txn_id: TxnId,
        resource: &[u8],
        mode: LockMode,
        timeout: Duration,
    ) -> LockResult {
        self.acquire_request(resource, LockWaiter::new(txn_id, mode, timeout))
    }

    pub(crate) fn acquire_passing_queue(
        &self,
        txn_id: TxnId,
        resource: &[u8],
        mode: LockMode,
    ) -> LockResult {
        let request = LockWaiter {
            passes_queue: true,
            ..LockWaiter::new(txn_id, mode, self.config.default_timeout)
        };
        self.acquire_request(resource, request)
    }

    fn acquire_request(&self, resource: &[u8], mut request: LockWaiter) -> LockResult {
        let (txn_id, mode, timeout) = (request.txn_id, request.mode, request.timeout);

        let is_non_intent = !is_intent_only_mode(mode);
        let _pending_non_intent = if is_non_intent {
            self.non_intent_pending.fetch_add(1, Ordering::AcqRel);
            let pending = PendingNonIntent(&self.non_intent_pending);
            let nested = Self::thread_holds_fast_intent();
            if !nested && self.ddl_fence.try_write_for(timeout).is_none() {
                let mut stats = write_unpoisoned(&self.stats);
                stats.requests += 1;
                stats.timeouts += 1;
                return LockResult::Timeout;
            }
            Some(pending)
        } else {
            None
        };

        {
            let mut stats = write_unpoisoned(&self.stats);
            stats.requests += 1;
        }

        let resource_key = resource.to_vec();

        {
            let txn_locks = read_unpoisoned(&self.txn_locks);
            if let Some(locks) = txn_locks.get(&txn_id) {
                if locks.len() >= self.config.max_locks_per_txn && !locks.contains(&resource_key) {
                    return LockResult::LockLimitExceeded;
                }
            }
        }

        {
            let mut locks = write_unpoisoned(&self.locks);
            let lock = locks
                .entry(resource_key.clone())
                .or_insert_with(|| Lock::new(resource_key.clone()));

            if lock.is_ready(lock.waiters.len(), &request) {
                let previous_mode = lock.holders.get(&txn_id).copied();
                let already_held = previous_mode.is_some();
                lock.grant(txn_id, mode);
                if is_non_intent && previous_mode.is_none_or(is_intent_only_mode) {
                    self.non_intent_held.fetch_add(1, Ordering::AcqRel);
                }

                let mut txn_locks = write_unpoisoned(&self.txn_locks);
                txn_locks.entry(txn_id).or_default().insert(resource_key);

                let mut stats = write_unpoisoned(&self.stats);
                stats.granted += 1;
                stats.active_locks = locks.values().map(|l| l.holders.len() as u64).sum();

                return if already_held {
                    LockResult::Upgraded
                } else {
                    LockResult::Granted
                };
            }

            let waiting_for = lock.blockers(lock.waiters.len(), &request);

            if self.config.deadlock_detection {
                let mut wait_graph = Self::build_wait_graph_from_locks(&locks);
                wait_graph
                    .entry(txn_id)
                    .or_default()
                    .extend(waiting_for.iter().copied());

                if self.detect_deadlock_inner(txn_id, &wait_graph) {
                    let cycle: Vec<TxnId> = waiting_for.iter().copied().collect();
                    let mut stats = write_unpoisoned(&self.stats);
                    stats.deadlocks += 1;
                    return LockResult::Deadlock(cycle);
                }

                *write_unpoisoned(&self.wait_graph) = wait_graph;
            }

            if let Some(lock) = locks.get_mut(&resource_key) {
                request.start_time = Instant::now();
                lock.add_waiter(request);
            }

            let mut stats = write_unpoisoned(&self.stats);
            stats.waited += 1;
            stats.waiting += 1;
        }

        let start = Instant::now();
        loop {
            let guard = mutex_unpoisoned(&self.waiter_mutex);
            let (_guard, _wait_result) =
                wait_timeout_unpoisoned(&self.waiter_cv, guard, Duration::from_millis(10));

            if mode == LockMode::IntentShared {
                if let Some(lock) = write_unpoisoned(&self.locks).get_mut(&resource_key) {
                    self.grant_waiters(lock);
                }
            }

            let holders: Option<HashSet<TxnId>> = {
                let locks = read_unpoisoned(&self.locks);
                if let Some(lock) = locks.get(&resource_key) {
                    if lock.holders.get(&txn_id) == Some(&mode) {
                        if self.config.deadlock_detection {
                            let mut wait_graph = write_unpoisoned(&self.wait_graph);
                            wait_graph.remove(&txn_id);
                        }

                        let mut stats = write_unpoisoned(&self.stats);
                        stats.waiting -= 1;

                        return LockResult::Granted;
                    }

                    Some(lock.holders.keys().copied().collect())
                } else {
                    None
                }
            };

            if self.config.deadlock_detection {
                let locks = read_unpoisoned(&self.locks);
                let wait_graph = Self::build_wait_graph_from_locks(&locks);
                drop(locks);

                if self.detect_deadlock_inner(txn_id, &wait_graph) {
                    let granted = self.stop_waiting(txn_id, &resource_key, mode);
                    let mut stats = write_unpoisoned(&self.stats);
                    stats.waiting -= 1;
                    if granted {
                        return LockResult::Granted;
                    }
                    stats.deadlocks += 1;
                    return LockResult::Deadlock(holders.unwrap_or_default().into_iter().collect());
                }

                *write_unpoisoned(&self.wait_graph) = wait_graph;
            }

            if start.elapsed() > timeout {
                let granted = self.stop_waiting(txn_id, &resource_key, mode);

                if self.config.deadlock_detection {
                    let mut wait_graph = write_unpoisoned(&self.wait_graph);
                    wait_graph.remove(&txn_id);
                }

                let mut stats = write_unpoisoned(&self.stats);
                stats.waiting -= 1;
                if granted {
                    return LockResult::Granted;
                }
                stats.timeouts += 1;

                return LockResult::Timeout;
            }
        }
    }

    fn stop_waiting(&self, txn_id: TxnId, resource: &[u8], mode: LockMode) -> bool {
        let mut locks = write_unpoisoned(&self.locks);
        let Some(lock) = locks.get_mut(resource) else {
            return false;
        };
        if lock.holders.get(&txn_id) == Some(&mode) {
            return true;
        }
        lock.waiters.retain(|w| w.txn_id != txn_id);
        self.grant_waiters(lock);
        false
    }

    fn grant_waiters(&self, lock: &mut Lock) {
        let non_intent_holds = |lock: &Lock| {
            lock.holders
                .values()
                .filter(|m| !is_intent_only_mode(**m))
                .count()
        };
        let before_non_intent = non_intent_holds(lock);
        let granted = lock.process_waiters();
        let after_non_intent = non_intent_holds(lock);
        if after_non_intent > before_non_intent {
            self.non_intent_held
                .fetch_add(after_non_intent - before_non_intent, Ordering::AcqRel);
        }
        if granted.is_empty() {
            return;
        }

        if self.config.deadlock_detection {
            let mut wait_graph = write_unpoisoned(&self.wait_graph);
            for txn in &granted {
                wait_graph.remove(txn);
            }
        }
        self.waiter_cv.notify_all();
    }

    pub fn release(&self, txn_id: TxnId, resource: &[u8]) -> bool {
        let resource_key = resource.to_vec();

        let granted = {
            let mut locks = write_unpoisoned(&self.locks);

            if let Some(lock) = locks.get_mut(&resource_key) {
                if let Some(released_mode) = lock.release(txn_id) {
                    if !is_intent_only_mode(released_mode) {
                        self.non_intent_held.fetch_sub(1, Ordering::AcqRel);
                    }
                    let mut txn_locks = write_unpoisoned(&self.txn_locks);
                    if let Some(resources) = txn_locks.get_mut(&txn_id) {
                        resources.remove(&resource_key);
                    }

                    self.grant_waiters(lock);

                    if lock.holders.is_empty() && lock.waiters.is_empty() {
                        locks.remove(&resource_key);
                    }

                    return true;
                }
            }

            false
        };

        granted
    }

    pub fn release_all(&self, txn_id: TxnId) -> usize {
        let resources: Vec<Vec<u8>> = {
            let txn_locks = read_unpoisoned(&self.txn_locks);
            txn_locks
                .get(&txn_id)
                .map(|r| r.iter().cloned().collect())
                .unwrap_or_default()
        };

        let count = resources.len();

        for resource in resources {
            self.release(txn_id, &resource);
        }

        {
            let mut txn_locks = write_unpoisoned(&self.txn_locks);
            txn_locks.remove(&txn_id);
        }

        if self.config.deadlock_detection {
            let mut wait_graph = write_unpoisoned(&self.wait_graph);
            wait_graph.remove(&txn_id);
        }

        count
    }

    pub fn holds_lock(&self, txn_id: TxnId, resource: &[u8]) -> Option<LockMode> {
        let locks = read_unpoisoned(&self.locks);
        locks
            .get(resource)
            .and_then(|lock| lock.holders.get(&txn_id).copied())
    }

    pub fn get_locks(&self, txn_id: TxnId) -> Vec<(Vec<u8>, LockMode)> {
        let txn_locks = read_unpoisoned(&self.txn_locks);
        let locks = read_unpoisoned(&self.locks);

        txn_locks
            .get(&txn_id)
            .map(|resources| {
                resources
                    .iter()
                    .filter_map(|r| {
                        locks
                            .get(r)
                            .and_then(|l| l.holders.get(&txn_id).map(|m| (r.clone(), *m)))
                    })
                    .collect()
            })
            .unwrap_or_default()
    }

    fn detect_deadlock_inner(
        &self,
        start: TxnId,
        wait_graph: &HashMap<TxnId, HashSet<TxnId>>,
    ) -> bool {
        let mut visited = HashSet::new();
        let mut stack = HashSet::new();

        Self::dfs_cycle(start, &mut visited, &mut stack, wait_graph)
    }

    fn build_wait_graph_from_locks(
        locks: &HashMap<Vec<u8>, Lock>,
    ) -> HashMap<TxnId, HashSet<TxnId>> {
        let mut graph: HashMap<TxnId, HashSet<TxnId>> = HashMap::new();

        for lock in locks.values() {
            for (position, waiter) in lock.waiters.iter().enumerate() {
                graph
                    .entry(waiter.txn_id)
                    .or_default()
                    .extend(lock.blockers(position, waiter));
            }
        }

        graph
    }

    fn dfs_cycle(
        node: TxnId,
        visited: &mut HashSet<TxnId>,
        stack: &mut HashSet<TxnId>,
        wait_graph: &HashMap<TxnId, HashSet<TxnId>>,
    ) -> bool {
        if stack.contains(&node) {
            return true;
        }
        if visited.contains(&node) {
            return false;
        }

        visited.insert(node);
        stack.insert(node);

        if let Some(waiting_for) = wait_graph.get(&node) {
            for &next in waiting_for {
                if Self::dfs_cycle(next, visited, stack, wait_graph) {
                    return true;
                }
            }
        }

        stack.remove(&node);
        false
    }

    pub fn stats(&self) -> LockStats {
        let mut stats = read_unpoisoned(&self.stats).clone();
        let fast_req = self.fast_intent_requests.load(Ordering::Relaxed);
        let fast_act = self.fast_intent_active.load(Ordering::Relaxed);
        stats.requests = stats.requests.saturating_add(fast_req);
        stats.granted = stats.granted.saturating_add(fast_req);
        stats.active_locks = stats.active_locks.saturating_add(fast_act);
        stats
    }

    pub fn config(&self) -> &LockConfig {
        &self.config
    }
}

impl Default for LockManager {
    fn default() -> Self {
        Self::with_defaults()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_lock_mode_compatibility() {
        assert!(LockMode::Shared.is_compatible(&LockMode::Shared));
        assert!(!LockMode::Shared.is_compatible(&LockMode::Exclusive));
        assert!(!LockMode::Exclusive.is_compatible(&LockMode::Exclusive));
        assert!(LockMode::IntentShared.is_compatible(&LockMode::IntentShared));
    }

    #[test]
    fn test_lock_acquire_release() {
        let lm = LockManager::with_defaults();

        let result = lm.acquire(1, b"resource1", LockMode::Shared);
        assert_eq!(result, LockResult::Granted);

        let result = lm.acquire(2, b"resource1", LockMode::Shared);
        assert_eq!(result, LockResult::Granted);

        assert!(lm.release(1, b"resource1"));
        assert!(lm.release(2, b"resource1"));
    }

    #[test]
    fn test_exclusive_lock() {
        let lm = LockManager::with_defaults();

        let result = lm.acquire(1, b"resource1", LockMode::Exclusive);
        assert_eq!(result, LockResult::Granted);

        assert_eq!(lm.holds_lock(1, b"resource1"), Some(LockMode::Exclusive));

        lm.release_all(1);
        assert_eq!(lm.holds_lock(1, b"resource1"), None);
    }

    #[test]
    fn test_release_all() {
        let lm = LockManager::with_defaults();

        lm.acquire(1, b"r1", LockMode::Shared);
        lm.acquire(1, b"r2", LockMode::Exclusive);
        lm.acquire(1, b"r3", LockMode::Shared);

        let count = lm.release_all(1);
        assert_eq!(count, 3);
    }

    #[test]
    fn test_lock_limit_exceeded() {
        let config = LockConfig {
            max_locks_per_txn: 1,
            ..LockConfig::default()
        };
        let lm = LockManager::new(config);

        let result = lm.acquire(1, b"r1", LockMode::Shared);
        assert_eq!(result, LockResult::Granted);

        let result = lm.acquire(1, b"r2", LockMode::Shared);
        assert_eq!(result, LockResult::LockLimitExceeded);
    }

    #[test]
    fn test_lock_limit_allows_upgrade() {
        let config = LockConfig {
            max_locks_per_txn: 1,
            ..LockConfig::default()
        };
        let lm = LockManager::new(config);

        let result = lm.acquire(1, b"r1", LockMode::Shared);
        assert_eq!(result, LockResult::Granted);

        let result = lm.acquire(1, b"r1", LockMode::Exclusive);
        assert_eq!(result, LockResult::Upgraded);
    }

    #[test]
    fn test_get_locks() {
        let lm = LockManager::with_defaults();

        lm.acquire(1, b"r1", LockMode::Shared);
        lm.acquire(1, b"r2", LockMode::Exclusive);

        let locks = lm.get_locks(1);
        assert_eq!(locks.len(), 2);
    }

    fn read_until(lm: &LockManager, threads: u64, stop: &AtomicUsize) -> (usize, Duration) {
        let (reads, longest) = (AtomicUsize::new(0), Mutex::new(Duration::ZERO));
        std::thread::scope(|scope| {
            for thread in 0..threads {
                let (reads, longest) = (&reads, &longest);
                scope.spawn(move || {
                    std::thread::sleep(Duration::from_millis(5 * thread));
                    for turn in 0.. {
                        if stop.load(Ordering::Acquire) != 0 {
                            break;
                        }
                        let (id, asked) = (1_000 * (thread + 1) + turn, Instant::now());
                        let result = lm.acquire(id, b"table", LockMode::IntentShared);
                        assert_eq!(result, LockResult::Granted);
                        let mut longest = mutex_unpoisoned(longest);
                        *longest = asked.elapsed().max(*longest);
                        drop(longest);
                        std::thread::sleep(Duration::from_millis(20));
                        lm.release(id, b"table");
                        reads.fetch_add(1, Ordering::AcqRel);
                    }
                });
            }
        });
        let longest = *mutex_unpoisoned(&longest);
        (reads.into_inner(), longest)
    }

    #[test]
    fn a_change_gets_its_turn_between_reads_that_overlap() {
        let (lm, stop) = (LockManager::with_defaults(), AtomicUsize::new(0));
        std::thread::scope(|scope| {
            let reads = scope.spawn(|| read_until(&lm, 4, &stop));
            std::thread::sleep(Duration::from_millis(200));
            let mut waits = Vec::new();
            for change in 1..=5 {
                let asked = Instant::now();
                let result = lm.acquire_with_timeout(
                    change,
                    b"table",
                    LockMode::Exclusive,
                    Duration::from_secs(5),
                );
                waits.push((result, asked.elapsed()));
                lm.release(change, b"table");
                std::thread::sleep(Duration::from_millis(50));
            }
            stop.store(1, Ordering::Release);
            let (reads, longest) = reads.join().expect("reads");
            assert!(
                waits
                    .iter()
                    .all(|(result, _)| *result == LockResult::Granted),
                "{waits:?} beside {reads} reads"
            );
            println!("waits of the changes {waits:?}, {reads} reads, longest wait {longest:?}");
        });
    }

    #[test]
    fn a_change_that_waits_for_a_long_read_does_not_stop_the_others() {
        let (lm, stop) = (LockManager::with_defaults(), AtomicUsize::new(0));
        assert_eq!(
            lm.acquire(1, b"table", LockMode::IntentShared),
            LockResult::Granted
        );
        std::thread::scope(|scope| {
            let change = scope.spawn(|| lm.acquire(2, b"table", LockMode::Exclusive));
            let reads = scope.spawn(|| read_until(&lm, 1, &stop));
            std::thread::sleep(Duration::from_secs(3));
            stop.store(1, Ordering::Release);
            let (reads, longest) = reads.join().expect("reads");
            assert!(reads > 40, "{reads} reads in 3 s, longest wait {longest:?}");
            assert_eq!(lm.holds_lock(2, b"table"), None, "the long read still runs");
            lm.release(1, b"table");
            assert_eq!(change.join().expect("change"), LockResult::Granted);
        });
    }

    #[test]
    fn test_waiter_timeout() {
        let waiter = LockWaiter::new(1, LockMode::Shared, Duration::from_millis(1));
        std::thread::sleep(Duration::from_millis(5));
        assert!(waiter.is_timed_out());
    }
}
