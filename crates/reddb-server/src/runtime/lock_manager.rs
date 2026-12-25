//! Intent lock management for runtime dispatch.
//!
//! This is the live runtime lock manager used by dispatch-time
//! collection and DDL locking. It is deliberately separate from the
//! retired transaction coordinator modules described by ADR 0065.

use std::cell::Cell;
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{
    Arc, Condvar, Mutex, MutexGuard, RwLock, RwLockReadGuard, RwLockWriteGuard, WaitTimeoutResult,
};
use std::time::{Duration, Instant};

thread_local! {
    /// Tracks nested fast-intent guard depth on the current thread so a nested
    /// statement acquiring a non-intent lock never waits for its own fence.
    static FAST_INTENT_DEPTH: Cell<usize> = const { Cell::new(0) };
}

#[cfg(test)]
thread_local! {
    /// The fences that statements of this thread enter, while a test asks.
    pub(crate) static ENTERED: std::cell::RefCell<Option<Vec<TableFences>>> =
        const { std::cell::RefCell::new(None) };
}

#[inline]
fn is_intent_only_mode(mode: LockMode) -> bool {
    matches!(mode, LockMode::IntentShared | LockMode::IntentExclusive)
}

/// Fences for the tables, by a hash of the name. Two tables with one fence only
/// wait for each other without need.
const TABLE_FENCES: usize = 1024;
/// The fence of the statements that may touch more than the tables they name.
const RESERVED_FENCE: u16 = TABLE_FENCES as u16;

/// How many statements are inside. On its own cache line, because every
/// statement counts itself in and out.
#[repr(align(64))]
#[derive(Default)]
struct Fence(AtomicUsize);

/// The fences of up to four tables.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TableFences {
    fences: [u16; Self::MOST],
    len: u8,
}

impl TableFences {
    pub const MOST: usize = 4;
    const RESERVED: Self = Self {
        fences: [RESERVED_FENCE; Self::MOST],
        len: 1,
    };

    /// `None` for more than four names, or for none.
    pub fn of<'a>(names: impl IntoIterator<Item = &'a str>) -> Option<Self> {
        let mut found = Self {
            fences: [0; Self::MOST],
            len: 0,
        };
        for name in names {
            *found.fences.get_mut(usize::from(found.len))? = Self::fence_of(name);
            found.len += 1;
        }
        (found.len > 0).then_some(found)
    }

    /// Letter case and the name of a schema don't count: one table can be
    /// written in more than one way.
    fn fence_of(name: &str) -> u16 {
        let table = name.rsplit_once('.').map_or(name, |(_, table)| table);
        let hash = table.bytes().fold(0xcbf2_9ce4_8422_2325_u64, |hash, byte| {
            (hash ^ u64::from(byte.to_ascii_lowercase())).wrapping_mul(0x0100_0000_01b3)
        });
        ((hash ^ (hash >> 32)) % TABLE_FENCES as u64) as u16
    }

    /// Whether definitions of `table` wait for a statement inside.
    #[cfg(test)]
    pub(crate) fn stop_definitions_of(&self, table: &str) -> bool {
        let fence = Self::fence_of(table);
        self.iter()
            .any(|held| held == RESERVED_FENCE || held == fence)
    }

    fn iter(&self) -> impl Iterator<Item = u16> + '_ {
        self.fences[..usize::from(self.len)].iter().copied()
    }
}

/// Zero-allocation RAII guard for mutually-compatible intent locks (`IS`/`IX`)
/// acquired while no DDL/Exclusive/Shared lock is active or waiting.
pub struct FastIntentGuard {
    manager: Arc<LockManager>,
    count: u64,
    fences: TableFences,
    /// The depth below belongs to the thread, so the guard stays on it.
    _thread: std::marker::PhantomData<*const ()>,
}

impl Drop for FastIntentGuard {
    fn drop(&mut self) {
        self.manager.leave_fences(self.fences);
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

/// Transaction ID type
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

/// Lock modes
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum LockMode {
    /// Shared lock (read)
    Shared,
    /// Exclusive lock (write)
    Exclusive,
    /// Intent shared (for hierarchical locking)
    IntentShared,
    /// Intent exclusive (for hierarchical locking)
    IntentExclusive,
    /// Shared + Intent exclusive
    SharedIntentExclusive,
}

impl LockMode {
    /// Check if this mode is compatible with another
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

    /// Check if this mode can be upgraded to another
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

/// Lock request result
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LockResult {
    /// Lock granted immediately
    Granted,
    /// Lock request is waiting
    Waiting,
    /// Deadlock detected, request denied (contains cycle of transaction IDs)
    Deadlock(Vec<TxnId>),
    /// Timeout waiting for lock
    Timeout,
    /// Lock upgrade granted
    Upgraded,
    /// Lock already held
    AlreadyHeld,
    /// Transaction not found
    TxnNotFound,
    /// Lock limit exceeded for transaction
    LockLimitExceeded,
}

/// How long a waiting change holds back new reads of its table, and how often.
const READS_HELD_BACK_FOR: Duration = Duration::from_millis(100);
const READS_HELD_BACK_EVERY: Duration = Duration::from_secs(1);

/// Lock waiter information
#[derive(Debug, Clone)]
pub struct LockWaiter {
    /// Transaction ID
    pub txn_id: TxnId,
    /// Requested lock mode
    pub mode: LockMode,
    /// When the wait started
    pub start_time: Instant,
    /// Maximum wait time
    pub timeout: Duration,
    /// Set when an earlier waiter may depend on this request
    pub passes_queue: bool,
}

impl LockWaiter {
    /// Create new waiter
    pub fn new(txn_id: TxnId, mode: LockMode, timeout: Duration) -> Self {
        Self {
            txn_id,
            mode,
            start_time: Instant::now(),
            timeout,
            passes_queue: false,
        }
    }

    /// Check if wait has timed out
    pub fn is_timed_out(&self) -> bool {
        self.start_time.elapsed() > self.timeout
    }

    /// Whether new reads wait behind this change now: for the first moment, and
    /// again for a moment in every second. Short reads that overlap end within
    /// it, so the change gets its turn. A long one does not, and then a change
    /// that waits must not stop all others.
    fn holds_reads_back(&self) -> bool {
        let waited = self.start_time.elapsed().as_millis();
        waited % READS_HELD_BACK_EVERY.as_millis() < READS_HELD_BACK_FOR.as_millis()
    }
}

/// A single lock on a resource
#[derive(Debug)]
struct Lock {
    /// Resource being locked
    resource: Vec<u8>,
    /// Current lock holders (txn_id -> mode)
    holders: HashMap<TxnId, LockMode>,
    /// Waiting requests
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

    /// Check if a mode can be granted given current holders
    fn can_grant(&self, txn_id: TxnId, mode: LockMode) -> bool {
        // If we already hold it, check upgrade
        if let Some(held_mode) = self.holders.get(&txn_id) {
            if *held_mode == mode {
                return true; // Already have it
            }
            // Check if upgrade is possible
            if held_mode.can_upgrade_to(&mode) {
                // Can only upgrade if we're the only holder or others are compatible
                return self
                    .holders
                    .iter()
                    .all(|(id, m)| *id == txn_id || mode.is_compatible(m));
            }
            return false;
        }

        // Check compatibility with all holders
        self.holders.values().all(|m| mode.is_compatible(m))
    }

    /// Earlier waiters that cannot share the lock with this request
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

    /// Earlier waiters that this request must let go first. Without this, DDL
    /// never gets its turn while writes keep overlapping. Reads wait only for
    /// a moment: see [`Self::read_held_back`].
    fn waiters_ahead(
        &self,
        position: usize,
        request: &LockWaiter,
    ) -> impl Iterator<Item = TxnId> + '_ {
        let queues = request.mode == LockMode::IntentExclusive;
        self.changes_ahead(if queues { position } else { 0 }, request)
            .map(|waiter| waiter.txn_id)
    }

    /// Whether a new read lets a waiting change go first. It ends by itself, so
    /// it is no edge of the wait graph.
    fn read_held_back(&self, position: usize, request: &LockWaiter) -> bool {
        request.mode == LockMode::IntentShared
            && self
                .changes_ahead(position, request)
                .next()
                .is_some_and(LockWaiter::holds_reads_back)
    }

    /// Whether a request at this queue position can be granted now
    fn is_ready(&self, position: usize, request: &LockWaiter) -> bool {
        self.can_grant(request.txn_id, request.mode)
            && self.waiters_ahead(position, request).next().is_none()
            && !self.read_held_back(position, request)
    }

    /// Transactions a blocked request waits for
    fn blockers(&self, position: usize, request: &LockWaiter) -> HashSet<TxnId> {
        self.holders
            .iter()
            .filter(|(id, held)| **id == request.txn_id || !request.mode.is_compatible(held))
            .map(|(id, _)| *id)
            .chain(self.waiters_ahead(position, request))
            .collect()
    }

    /// Grant lock to transaction
    fn grant(&mut self, txn_id: TxnId, mode: LockMode) {
        self.holders.insert(txn_id, mode);
    }

    /// Release lock from transaction
    fn release(&mut self, txn_id: TxnId) -> Option<LockMode> {
        self.holders.remove(&txn_id)
    }

    /// Add waiter
    fn add_waiter(&mut self, waiter: LockWaiter) {
        self.waiters.push_back(waiter);
    }

    /// Process waiters after a release
    fn process_waiters(&mut self) -> Vec<TxnId> {
        let mut granted = Vec::new();

        // Remove timed out waiters
        self.waiters.retain(|w| !w.is_timed_out());

        // Try to grant waiting requests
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

/// Lock manager configuration
#[derive(Debug, Clone)]
pub struct LockConfig {
    /// Default lock timeout
    pub default_timeout: Duration,
    /// Enable deadlock detection
    pub deadlock_detection: bool,
    /// Deadlock detection interval
    pub detection_interval: Duration,
    /// Maximum locks per transaction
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

/// Lock manager statistics
#[derive(Debug, Clone, Default)]
pub struct LockStats {
    /// Total lock requests
    pub requests: u64,
    /// Immediately granted
    pub granted: u64,
    /// Had to wait
    pub waited: u64,
    /// Deadlocks detected
    pub deadlocks: u64,
    /// Timeouts
    pub timeouts: u64,
    /// Current active locks
    pub active_locks: u64,
    /// Current waiting requests
    pub waiting: u64,
}

/// Lock manager for coordinating transaction locks
pub struct LockManager {
    /// Configuration
    config: LockConfig,
    /// Lock table: resource -> Lock
    locks: RwLock<HashMap<Vec<u8>, Lock>>,
    /// Transaction locks: txn_id -> resources held
    txn_locks: RwLock<HashMap<TxnId, HashSet<Vec<u8>>>>,
    /// Wait-for graph: txn_id -> txns it's waiting for
    wait_graph: RwLock<HashMap<TxnId, HashSet<TxnId>>>,
    /// Condition variable for waiters
    waiter_cv: Condvar,
    /// Mutex for condition variable
    waiter_mutex: Mutex<()>,
    /// Statistics
    stats: RwLock<LockStats>,
    /// Between zero-alloc intent-only statements (`IS`/`IX`, mutually compatible)
    /// and DDL / `Shared` / `Exclusive` / `SIX` acquisitions: one fence for each
    /// hash of a table name, and [`RESERVED_FENCE`]. A statement stands inside
    /// its fences until its end. A definition waits until those it needs are
    /// empty.
    fences: Box<[Fence]>,
    /// For a definition that waits for a fence.
    fence_mutex: Mutex<()>,
    fence_cv: Condvar,
    /// In-flight non-intent acquisitions. While there is one, nobody enters a
    /// fence, so no statement overtakes a definition that waits.
    non_intent_pending: AtomicUsize,
    /// Currently granted non-intent `(txn_id, resource)` lock holds.
    non_intent_held: AtomicUsize,
    /// Fast-intent request/grant counter merged into `stats()`.
    fast_intent_requests: AtomicU64,
    /// Currently active fast-intent locks merged into `stats()`.
    fast_intent_active: AtomicU64,
}

impl LockManager {
    /// Create new lock manager
    pub fn new(config: LockConfig) -> Self {
        Self {
            config,
            locks: RwLock::new(HashMap::new()),
            txn_locks: RwLock::new(HashMap::new()),
            wait_graph: RwLock::new(HashMap::new()),
            waiter_cv: Condvar::new(),
            waiter_mutex: Mutex::new(()),
            stats: RwLock::new(LockStats::default()),
            fences: (0..=TABLE_FENCES).map(|_| Fence::default()).collect(),
            fence_mutex: Mutex::new(()),
            fence_cv: Condvar::new(),
            non_intent_pending: AtomicUsize::new(0),
            non_intent_held: AtomicUsize::new(0),
            fast_intent_requests: AtomicU64::new(0),
            fast_intent_active: AtomicU64::new(0),
        }
    }

    /// Whether this thread runs inside a statement that holds fast intent locks
    pub(crate) fn thread_holds_fast_intent() -> bool {
        FAST_INTENT_DEPTH.with(|d| d.get() > 0)
    }

    /// Acquire `count` mutually-compatible intent locks (`IS`/`IX`) with zero
    /// heap allocations and zero global write locks whenever no non-intent
    /// (`Shared`/`Exclusive`/`SIX`) lock is held or pending. Returns `None`
    /// when a DDL/non-intent lock is active so the caller falls back to the
    /// full lock table, where writes queue behind waiting DDL.
    ///
    /// Every definition waits for this guard, whatever table it is about.
    pub fn try_acquire_fast_intent(self: &Arc<Self>, count: u64) -> Option<FastIntentGuard> {
        self.try_enter(count, TableFences::RESERVED)
    }

    /// The same for a statement that touches nothing but `tables`. Definitions
    /// of other tables don't wait for it.
    pub(crate) fn try_acquire_fast_intent_on(
        self: &Arc<Self>,
        count: u64,
        tables: TableFences,
    ) -> Option<FastIntentGuard> {
        self.try_enter(count, tables)
    }

    fn definition_active(&self) -> bool {
        self.non_intent_pending.load(Ordering::SeqCst) != 0
            || self.non_intent_held.load(Ordering::SeqCst) != 0
    }

    fn try_enter(self: &Arc<Self>, count: u64, fences: TableFences) -> Option<FastIntentGuard> {
        if self.definition_active() {
            return None;
        }
        // First inside, then the look for a definition. A definition does it the
        // other way round, so at least one of the two sees the other.
        for fence in fences.iter() {
            self.fences[usize::from(fence)]
                .0
                .fetch_add(1, Ordering::SeqCst);
        }
        if self.definition_active() {
            self.leave_fences(fences);
            return None;
        }
        #[cfg(test)]
        ENTERED.with_borrow_mut(|entered| {
            if let Some(entered) = entered {
                entered.push(fences);
            }
        });
        self.fast_intent_requests
            .fetch_add(count, Ordering::Relaxed);
        self.fast_intent_active.fetch_add(count, Ordering::Relaxed);
        FAST_INTENT_DEPTH.with(|d| d.set(d.get() + 1));
        Some(FastIntentGuard {
            manager: Arc::clone(self),
            count,
            fences,
            _thread: std::marker::PhantomData,
        })
    }

    fn leave_fences(&self, fences: TableFences) {
        let mut emptied = false;
        for fence in fences.iter() {
            let before = self.fences[usize::from(fence)]
                .0
                .fetch_sub(1, Ordering::SeqCst);
            emptied |= before == 1;
        }
        if emptied && self.non_intent_pending.load(Ordering::SeqCst) != 0 {
            // With the mutex, the definition either sees the empty fence or
            // already waits for this call.
            drop(mutex_unpoisoned(&self.fence_mutex));
            self.fence_cv.notify_all();
        }
    }

    /// Wait until every statement has left the fences of `tables` and the
    /// reserved one, or all fences for `None`. The caller is counted in
    /// `non_intent_pending`, so nobody enters any more. `false` after `timeout`.
    fn wait_for_fences(&self, tables: Option<TableFences>, timeout: Duration) -> bool {
        let is_empty = |fence: u16| self.fences[usize::from(fence)].0.load(Ordering::SeqCst) == 0;
        let are_empty = || match tables {
            Some(tables) => is_empty(RESERVED_FENCE) && tables.iter().all(is_empty),
            None => (0..=RESERVED_FENCE).all(is_empty),
        };
        if are_empty() {
            return true;
        }
        let began = Instant::now();
        let mut turn = mutex_unpoisoned(&self.fence_mutex);
        while !are_empty() {
            let Some(left) = timeout.checked_sub(began.elapsed()) else {
                return false;
            };
            turn = wait_timeout_unpoisoned(&self.fence_cv, turn, left).0;
        }
        true
    }

    /// Create with default config
    pub fn with_defaults() -> Self {
        Self::new(LockConfig::default())
    }

    /// Acquire a lock
    pub fn acquire(&self, txn_id: TxnId, resource: &[u8], mode: LockMode) -> LockResult {
        self.acquire_with_timeout(txn_id, resource, mode, self.config.default_timeout)
    }

    /// Acquire lock with custom timeout
    pub fn acquire_with_timeout(
        &self,
        txn_id: TxnId,
        resource: &[u8],
        mode: LockMode,
        timeout: Duration,
    ) -> LockResult {
        self.acquire_request(resource, LockWaiter::new(txn_id, mode, timeout), None)
    }

    /// Acquire a lock for a definition that changes nothing but `tables`. It
    /// doesn't wait for statements that touch only other tables.
    pub(crate) fn acquire_on(
        &self,
        txn_id: TxnId,
        resource: &[u8],
        mode: LockMode,
        tables: Option<TableFences>,
        timeout: Duration,
    ) -> LockResult {
        let request = LockWaiter::new(txn_id, mode, timeout);
        self.acquire_request(resource, request, tables)
    }

    /// Acquire a lock without waiting behind requests that are still waiting.
    /// For requests an earlier waiter may depend on: the holder it waits for can
    /// itself be waiting for this one, and both would wait until the timeout.
    pub(crate) fn acquire_passing_queue(
        &self,
        txn_id: TxnId,
        resource: &[u8],
        mode: LockMode,
        timeout: Duration,
    ) -> LockResult {
        let request = LockWaiter {
            passes_queue: true,
            ..LockWaiter::new(txn_id, mode, timeout)
        };
        self.acquire_request(resource, request, None)
    }

    fn acquire_request(
        &self,
        resource: &[u8],
        mut request: LockWaiter,
        tables: Option<TableFences>,
    ) -> LockResult {
        let (txn_id, mode, timeout) = (request.txn_id, request.mode, request.timeout);

        // When acquiring any non-intent mode (`Shared`, `Exclusive`, `SIX`),
        // keep new statements out of the fences and wait for those inside
        // before entering the lock table.
        let is_non_intent = !is_intent_only_mode(mode);
        let _pending_non_intent = if is_non_intent {
            self.non_intent_pending.fetch_add(1, Ordering::SeqCst);
            let pending = PendingNonIntent(&self.non_intent_pending);
            let nested = Self::thread_holds_fast_intent();
            if !nested && !self.wait_for_fences(tables, timeout) {
                let mut stats = write_unpoisoned(&self.stats);
                stats.requests += 1;
                stats.timeouts += 1;
                return LockResult::Timeout;
            }
            Some(pending)
        } else {
            None
        };

        // Update stats
        {
            let mut stats = write_unpoisoned(&self.stats);
            stats.requests += 1;
        }

        let resource_key = resource.to_vec();

        // Check lock limit
        {
            let txn_locks = read_unpoisoned(&self.txn_locks);
            if let Some(locks) = txn_locks.get(&txn_id) {
                if locks.len() >= self.config.max_locks_per_txn && !locks.contains(&resource_key) {
                    return LockResult::LockLimitExceeded;
                }
            }
        }

        // Try to acquire immediately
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

                // Track in txn_locks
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

            // Can't grant immediately, need to wait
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

            // Add to wait queue
            if let Some(lock) = locks.get_mut(&resource_key) {
                request.start_time = Instant::now();
                lock.add_waiter(request);
            }

            let mut stats = write_unpoisoned(&self.stats);
            stats.waited += 1;
            stats.waiting += 1;
        }

        // Wait for lock
        let start = Instant::now();
        loop {
            // Wait on condition variable
            let guard = mutex_unpoisoned(&self.waiter_mutex);
            let (_guard, _wait_result) =
                wait_timeout_unpoisoned(&self.waiter_cv, guard, Duration::from_millis(10));

            // A read that was held back goes on when the moment is over. No
            // release tells it.
            if mode == LockMode::IntentShared {
                if let Some(lock) = write_unpoisoned(&self.locks).get_mut(&resource_key) {
                    self.grant_waiters(lock);
                }
            }

            // Check if we got the lock
            let holders: Option<HashSet<TxnId>> = {
                let locks = read_unpoisoned(&self.locks);
                if let Some(lock) = locks.get(&resource_key) {
                    if lock.holders.get(&txn_id) == Some(&mode) {
                        // Remove from wait graph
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

            // Check timeout
            if start.elapsed() > timeout {
                let granted = self.stop_waiting(txn_id, &resource_key, mode);

                // Remove from wait graph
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

    /// Leave the wait queue and give the requests behind their turn. Returns
    /// `true` when the lock was granted in the meantime: the caller owns it.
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

    /// Grant the waiting requests that are ready and wake them
    fn grant_waiters(&self, lock: &mut Lock) {
        // Update the exact non-intent hold delta (handles fresh grants AND
        // Shared -> Exclusive upgrades).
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

        // Update wait graph for granted transactions
        if self.config.deadlock_detection {
            let mut wait_graph = write_unpoisoned(&self.wait_graph);
            for txn in &granted {
                wait_graph.remove(txn);
            }
        }
        self.waiter_cv.notify_all();
    }

    /// Release a lock
    pub fn release(&self, txn_id: TxnId, resource: &[u8]) -> bool {
        let resource_key = resource.to_vec();

        let granted = {
            let mut locks = write_unpoisoned(&self.locks);

            if let Some(lock) = locks.get_mut(&resource_key) {
                if let Some(released_mode) = lock.release(txn_id) {
                    if !is_intent_only_mode(released_mode) {
                        self.non_intent_held.fetch_sub(1, Ordering::AcqRel);
                    }
                    // Remove from txn_locks
                    let mut txn_locks = write_unpoisoned(&self.txn_locks);
                    if let Some(resources) = txn_locks.get_mut(&txn_id) {
                        resources.remove(&resource_key);
                    }

                    self.grant_waiters(lock);

                    // Clean up empty lock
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

    /// Release all locks for a transaction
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

        // Clean up txn_locks entry
        {
            let mut txn_locks = write_unpoisoned(&self.txn_locks);
            txn_locks.remove(&txn_id);
        }

        // Clean up wait graph
        if self.config.deadlock_detection {
            let mut wait_graph = write_unpoisoned(&self.wait_graph);
            wait_graph.remove(&txn_id);
        }

        count
    }

    /// Check if transaction holds lock on resource
    pub fn holds_lock(&self, txn_id: TxnId, resource: &[u8]) -> Option<LockMode> {
        let locks = read_unpoisoned(&self.locks);
        locks
            .get(resource)
            .and_then(|lock| lock.holders.get(&txn_id).copied())
    }

    /// Get all locks held by transaction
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

    /// Detect deadlock using DFS on wait-for graph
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
            return true; // Cycle found
        }
        if visited.contains(&node) {
            return false; // Already processed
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

    /// Get statistics
    pub fn stats(&self) -> LockStats {
        let mut stats = read_unpoisoned(&self.stats).clone();
        let fast_req = self.fast_intent_requests.load(Ordering::Relaxed);
        let fast_act = self.fast_intent_active.load(Ordering::Relaxed);
        stats.requests = stats.requests.saturating_add(fast_req);
        stats.granted = stats.granted.saturating_add(fast_req);
        stats.active_locks = stats.active_locks.saturating_add(fast_act);
        stats
    }

    /// Get configuration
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
mod fence_tests;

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

        // Acquire shared lock
        let result = lm.acquire(1, b"resource1", LockMode::Shared);
        assert_eq!(result, LockResult::Granted);

        // Another transaction can get shared lock
        let result = lm.acquire(2, b"resource1", LockMode::Shared);
        assert_eq!(result, LockResult::Granted);

        // Release locks
        assert!(lm.release(1, b"resource1"));
        assert!(lm.release(2, b"resource1"));
    }

    #[test]
    fn test_exclusive_lock() {
        let lm = LockManager::with_defaults();

        // Acquire exclusive lock
        let result = lm.acquire(1, b"resource1", LockMode::Exclusive);
        assert_eq!(result, LockResult::Granted);

        // Check held
        assert_eq!(lm.holds_lock(1, b"resource1"), Some(LockMode::Exclusive));

        // Release
        lm.release_all(1);
        assert_eq!(lm.holds_lock(1, b"resource1"), None);
    }

    #[test]
    fn test_release_all() {
        let lm = LockManager::with_defaults();

        // Acquire multiple locks
        lm.acquire(1, b"r1", LockMode::Shared);
        lm.acquire(1, b"r2", LockMode::Exclusive);
        lm.acquire(1, b"r3", LockMode::Shared);

        // Release all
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

    /// Reads one after the other on `threads` threads, always overlapping, until
    /// `stop`. Returns the number of reads and the longest wait for the lock.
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
            // Without the change there would be about 140.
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
