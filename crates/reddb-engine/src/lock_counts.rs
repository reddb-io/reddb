//! Counts how often locks are taken and how long they are waited for and held.
//!
//! Only for a measuring build, never for a release. With `RED_LOCK_COUNTS` set
//! to a file, one line per thread name and lock is appended every second:
//!
//! `unix_ms thread lock takes waited wait_ns longest_ns held_samples held_ns signals signal_ns`
//!
//! All numbers but `longest_ns` grow for ever, so a window is the last line
//! minus the first one. `longest_ns` is the longest wait of its own second.
//! `held_ns` is the sum of every 64th take only. `signals` are waits on a
//! condition with the lock given back, for example for the disk; they are
//! neither waited nor held time.

use std::io::Write;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::OnceLock;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

pub const ROWS: usize = 0;
pub const XIDS_WRITE: usize = 1;
pub const XIDS_READ: usize = 2;
pub const XID_POOL: usize = 3;
pub const XIDS_LOGGED: usize = 4;
pub const SAVE_GATE: usize = 5;
pub const LOG_QUEUE: usize = 6;
pub const LOG_LANE: usize = 7;
pub const SAVE_LIST_WRITE: usize = 8;
pub const SAVE_LIST_READ: usize = 9;
pub const CHANGE_LIST: usize = 10;
pub const BARRIER_WRITE: usize = 11;
pub const BARRIER_READ: usize = 12;
pub const TABLE_STRIPE: usize = 13;
pub const SEGMENT_WRITE: usize = 14;
pub const SEGMENT_READ: usize = 15;
pub const SEGMENTS_WRITE: usize = 16;
pub const SEGMENTS_READ: usize = 17;
pub const HINTS_WRITE: usize = 18;
pub const HINTS_READ: usize = 19;
pub const PLACES_WRITE: usize = 20;
pub const PLACES_READ: usize = 21;
/// Not a lock: writing a wave of the log and waiting for the disk.
pub const DISK: usize = 22;
const NAMES: [&str; 23] = [
    "rows",
    "xids.write",
    "xids.read",
    "xid_pool",
    "xids_logged",
    "save_gate",
    "log_queue",
    "log_lane",
    "save_list.write",
    "save_list.read",
    "change_list",
    "barrier.write",
    "barrier.read",
    "table_stripe",
    "segment.write",
    "segment.read",
    "segments.write",
    "segments.read",
    "hints.write",
    "hints.read",
    "places.write",
    "places.read",
    "disk",
];
const HELD_EVERY: u64 = 64;

#[derive(Default)]
struct Counts {
    takes: AtomicU64,
    waited: AtomicU64,
    wait_ns: AtomicU64,
    longest_ns: AtomicU64,
    held_samples: AtomicU64,
    held_ns: AtomicU64,
    signals: AtomicU64,
    signal_ns: AtomicU64,
}

/// Written by one thread only, so without a locked instruction.
#[repr(align(128))]
struct ThreadCounts {
    name: String,
    locks: [Counts; NAMES.len()],
}

static THREADS: std::sync::Mutex<Vec<&'static ThreadCounts>> = std::sync::Mutex::new(Vec::new());

thread_local! {
    static MINE: &'static ThreadCounts = register();
}

fn register() -> &'static ThreadCounts {
    start_printing();
    let name = std::thread::current().name().unwrap_or("-").to_string();
    let name = name.replace(|c: char| c.is_whitespace(), "_");
    // The number of a thread or a connection does not matter.
    let name = name.trim_end_matches(|c: char| c.is_ascii_digit() || c == '-' || c == '_');
    let counts = Box::leak(Box::new(ThreadCounts {
        name: if name.is_empty() { "-" } else { name }.to_string(),
        locks: std::array::from_fn(|_| Counts::default()),
    }));
    THREADS.lock().unwrap().push(counts);
    counts
}

#[inline]
fn add(counter: &AtomicU64, by: u64) {
    counter.store(counter.load(Relaxed) + by, Relaxed);
}

fn nanos(time: Duration) -> u64 {
    time.as_nanos() as u64
}

#[inline]
fn counts(lock: usize) -> &'static Counts {
    &MINE.with(|mine| *mine).locks[lock]
}

/// The time from taking a lock to dropping this.
pub struct Held(Option<(Instant, &'static Counts)>);

impl Drop for Held {
    #[inline]
    fn drop(&mut self) {
        if let Some((since, counts)) = self.0.take() {
            add(&counts.held_samples, 1);
            add(&counts.held_ns, nanos(since.elapsed()));
        }
    }
}

#[inline]
fn taken(counts: &'static Counts) -> Held {
    let takes = counts.takes.load(Relaxed);
    counts.takes.store(takes + 1, Relaxed);
    Held((takes % HELD_EVERY == 0).then(|| (Instant::now(), counts)))
}

fn waited(counts: &Counts, time: u64) {
    add(&counts.waited, 1);
    add(&counts.wait_ns, time);
    counts.longest_ns.fetch_max(time, Relaxed);
}

/// Take a lock: without a clock if it is free, else with the time it took.
#[inline]
pub fn take<G>(lock: usize, free: Option<G>, wait: impl FnOnce() -> G) -> (Held, G) {
    let counts = counts(lock);
    let guard = free.unwrap_or_else(|| {
        let since = Instant::now();
        let guard = wait();
        waited(counts, nanos(since.elapsed()));
        guard
    });
    (taken(counts), guard)
}

/// The same for a wait with an end. A wait that ended without the lock counts.
#[inline]
pub fn try_take<G>(
    lock: usize,
    free: Option<G>,
    wait: impl FnOnce() -> Option<G>,
) -> Option<(Held, G)> {
    let counts = counts(lock);
    let guard = free.or_else(|| {
        let since = Instant::now();
        let guard = wait();
        waited(counts, nanos(since.elapsed()));
        guard
    })?;
    Some((taken(counts), guard))
}

/// Time of something that is not a lock.
pub fn spent<T>(what: usize, work: impl FnOnce() -> T) -> T {
    let since = Instant::now();
    let result = work();
    let counts = counts(what);
    add(&counts.takes, 1);
    waited(counts, nanos(since.elapsed()));
    result
}

fn start_printing() {
    static STARTED: OnceLock<()> = OnceLock::new();
    STARTED.get_or_init(|| {
        let Some(path) = std::env::var_os("RED_LOCK_COUNTS") else {
            return;
        };
        let _ = std::thread::Builder::new()
            .name("lock-counts".to_string())
            .spawn(move || print_for_ever(path));
    });
}

fn print_for_ever(path: std::ffi::OsString) {
    loop {
        std::thread::sleep(Duration::from_secs(1));
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |time| time.as_millis());
        let mut sums = std::collections::BTreeMap::<(&str, usize), [u64; 8]>::new();
        for thread in THREADS.lock().unwrap().iter() {
            for (lock, counts) in thread.locks.iter().enumerate() {
                if counts.takes.load(Relaxed) == 0 && counts.waited.load(Relaxed) == 0 {
                    continue;
                }
                let sum = sums.entry((thread.name.as_str(), lock)).or_default();
                sum[0] += counts.takes.load(Relaxed);
                sum[1] += counts.waited.load(Relaxed);
                sum[2] += counts.wait_ns.load(Relaxed);
                sum[3] = sum[3].max(counts.longest_ns.swap(0, Relaxed));
                sum[4] += counts.held_samples.load(Relaxed);
                sum[5] += counts.held_ns.load(Relaxed);
                sum[6] += counts.signals.load(Relaxed);
                sum[7] += counts.signal_ns.load(Relaxed);
            }
        }
        let mut text = String::new();
        for ((thread, lock), sum) in sums {
            let numbers = sum.map(|number| number.to_string()).join(" ");
            text.push_str(&format!("{now} {thread} {} {numbers}\n", NAMES[lock]));
        }
        let file = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&path);
        if let Ok(mut file) = file {
            let _ = file.write_all(text.as_bytes());
        }
    }
}

/// A guard, and the time it is held. The time ends right before the release.
pub struct Counted<G> {
    held: Held,
    guard: G,
}

impl<G> Counted<G> {
    #[inline]
    fn new((held, guard): (Held, G)) -> Self {
        Self { held, guard }
    }

    /// The guard alone, for a fair release.
    pub fn into_guard(self) -> G {
        drop(self.held);
        self.guard
    }
}

impl<G: std::ops::Deref> std::ops::Deref for Counted<G> {
    type Target = G::Target;

    #[inline]
    fn deref(&self) -> &G::Target {
        &self.guard
    }
}

impl<G: std::ops::DerefMut> std::ops::DerefMut for Counted<G> {
    #[inline]
    fn deref_mut(&mut self) -> &mut G::Target {
        &mut self.guard
    }
}

pub type MutexGuard<'a, T> = Counted<parking_lot::MutexGuard<'a, T>>;
pub type ReentrantMutexGuard<'a, T> = Counted<parking_lot::ReentrantMutexGuard<'a, T>>;
pub type RwLockReadGuard<'a, T> = Counted<parking_lot::RwLockReadGuard<'a, T>>;
pub type RwLockWriteGuard<'a, T> = Counted<parking_lot::RwLockWriteGuard<'a, T>>;

#[derive(Debug, Default)]
pub struct Mutex<T, const LOCK: usize>(parking_lot::Mutex<T>);

impl<T, const LOCK: usize> Mutex<T, LOCK> {
    pub const fn new(value: T) -> Self {
        Self(parking_lot::Mutex::new(value))
    }

    #[inline]
    pub fn lock(&self) -> MutexGuard<'_, T> {
        Counted::new(take(LOCK, self.0.try_lock(), || self.0.lock()))
    }

    #[inline]
    pub fn try_lock(&self) -> Option<MutexGuard<'_, T>> {
        Some(Counted::new(try_take(LOCK, self.0.try_lock(), || None)?))
    }
}

pub struct ReentrantMutex<T, const LOCK: usize>(parking_lot::ReentrantMutex<T>);

impl<T, const LOCK: usize> ReentrantMutex<T, LOCK> {
    pub const fn new(value: T) -> Self {
        Self(parking_lot::ReentrantMutex::new(value))
    }

    #[inline]
    pub fn lock(&self) -> ReentrantMutexGuard<'_, T> {
        Counted::new(take(LOCK, self.0.try_lock(), || self.0.lock()))
    }
}

/// The time of a wait includes taking the lock again after the signal.
#[derive(Debug, Default)]
pub struct Condvar<const LOCK: usize>(parking_lot::Condvar);

impl<const LOCK: usize> Condvar<LOCK> {
    pub const fn new() -> Self {
        Self(parking_lot::Condvar::new())
    }

    pub fn notify_one(&self) -> bool {
        self.0.notify_one()
    }

    pub fn notify_all(&self) -> usize {
        self.0.notify_all()
    }

    fn signal<'a, T, R>(
        &self,
        guard: &mut MutexGuard<'a, T>,
        wait: impl FnOnce(&parking_lot::Condvar, &mut parking_lot::MutexGuard<'a, T>) -> R,
    ) -> R {
        guard.held = Held(None);
        let since = Instant::now();
        let result = wait(&self.0, &mut guard.guard);
        let counts = counts(LOCK);
        add(&counts.signals, 1);
        add(&counts.signal_ns, nanos(since.elapsed()));
        result
    }

    pub fn wait<T>(&self, guard: &mut MutexGuard<'_, T>) {
        self.signal(guard, |signal, guard| signal.wait(guard));
    }

    pub fn wait_for<T>(
        &self,
        guard: &mut MutexGuard<'_, T>,
        timeout: Duration,
    ) -> parking_lot::WaitTimeoutResult {
        self.signal(guard, |signal, guard| signal.wait_for(guard, timeout))
    }

    pub fn wait_until<T>(
        &self,
        guard: &mut MutexGuard<'_, T>,
        end: Instant,
    ) -> parking_lot::WaitTimeoutResult {
        self.signal(guard, |signal, guard| signal.wait_until(guard, end))
    }
}

/// Writers count as `WRITE`, readers as `READ`.
#[derive(Debug, Default)]
pub struct RwLock<T, const WRITE: usize, const READ: usize>(parking_lot::RwLock<T>);

impl<T, const WRITE: usize, const READ: usize> RwLock<T, WRITE, READ> {
    pub const fn new(value: T) -> Self {
        Self(parking_lot::RwLock::new(value))
    }

    #[inline]
    pub fn read(&self) -> RwLockReadGuard<'_, T> {
        Counted::new(take(READ, self.0.try_read(), || self.0.read()))
    }

    #[inline]
    pub fn read_recursive(&self) -> RwLockReadGuard<'_, T> {
        let wait = || self.0.read_recursive();
        Counted::new(take(READ, self.0.try_read_recursive(), wait))
    }

    #[inline]
    pub fn write(&self) -> RwLockWriteGuard<'_, T> {
        Counted::new(take(WRITE, self.0.try_write(), || self.0.write()))
    }

    #[inline]
    pub fn try_read(&self) -> Option<RwLockReadGuard<'_, T>> {
        Some(Counted::new(try_take(READ, self.0.try_read(), || None)?))
    }

    #[inline]
    pub fn try_write(&self) -> Option<RwLockWriteGuard<'_, T>> {
        Some(Counted::new(try_take(WRITE, self.0.try_write(), || None)?))
    }

    pub fn try_write_until(&self, end: Instant) -> Option<RwLockWriteGuard<'_, T>> {
        let wait = || self.0.try_write_until(end);
        Some(Counted::new(try_take(WRITE, self.0.try_write(), wait)?))
    }

    pub fn get_mut(&mut self) -> &mut T {
        self.0.get_mut()
    }
}
