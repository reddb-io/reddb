//! Zero-hop stack headroom guard and lazy concurrent 8 MiB worker pool.
//!
//! Normal OS threads (e.g. Linux default 8 MiB pthreads) execute directly on
//! the caller thread with zero thread spawn, zero channel hop, and zero lock
//! contention. Foreign callers with tiny stacks (such as 256 KiB Go goroutines
//! or small JVM threads) transparently dispatch onto a lazy per-handle pool of
//! reusable 8 MiB worker threads so concurrent small-stack callers still scale
//! across cores without risking stack overflow.

#[cfg(not(target_family = "wasm"))]
use std::sync::mpsc::{sync_channel, SyncSender};
#[cfg(not(target_family = "wasm"))]
use std::sync::Mutex;
#[cfg(not(target_family = "wasm"))]
use std::thread::{self, JoinHandle};

#[cfg(not(target_family = "wasm"))]
const EMBEDDED_WORKER_STACK_BYTES: usize = 8 * 1024 * 1024;

/// Minimum remaining stack headroom to execute hot query/prepared calls inline
/// on the caller thread. Debug frames in Rust are substantially larger than
/// release frames, so debug builds require a wider safety margin.
#[cfg(all(not(target_family = "wasm"), debug_assertions))]
pub(crate) const MIN_QUERY_INLINE_STACK_BYTES: usize = 2 * 1024 * 1024;
#[cfg(all(not(target_family = "wasm"), not(debug_assertions)))]
pub(crate) const MIN_QUERY_INLINE_STACK_BYTES: usize = 512 * 1024;

/// Minimum remaining stack headroom to execute heavy lifecycle operations
/// (`reddb_open`, `reddb_close` checkpoint) inline on the caller thread.
#[cfg(all(not(target_family = "wasm"), debug_assertions))]
pub(crate) const MIN_LIFECYCLE_INLINE_STACK_BYTES: usize = 4 * 1024 * 1024;
#[cfg(all(not(target_family = "wasm"), not(debug_assertions)))]
pub(crate) const MIN_LIFECYCLE_INLINE_STACK_BYTES: usize = 1536 * 1024;

/// Remaining stack that is enough for any statement the engine accepts. Its
/// limits on joins and nesting keep a statement below this in a release build.
#[cfg(not(target_family = "wasm"))]
pub(crate) const MAX_STATEMENT_STACK_BYTES: usize = 5 * 1024 * 1024;

/// Stack that a statement of this text may need when it reads no view.
///
/// Every join, set operation and nested SELECT makes the calls that run the
/// statement deeper, by about 14, 27 and 21 KiB in a release build.
#[cfg(not(target_family = "wasm"))]
pub(crate) fn statement_stack_bytes(text: &str) -> usize {
    let count = |word: &[u8]| {
        text.as_bytes()
            .windows(word.len())
            .filter(|part| part.eq_ignore_ascii_case(word))
            .count()
    };
    let steps = count(b"join").saturating_add(count(b"select").saturating_mul(2));
    MIN_QUERY_INLINE_STACK_BYTES.saturating_add(steps.saturating_mul(16 * 1024))
}

#[cfg(not(target_family = "wasm"))]
type BoxedJob = Box<dyn FnOnce() + Send + 'static>;

#[cfg(not(target_family = "wasm"))]
struct PoolWorker {
    sender: SyncSender<BoxedJob>,
    join: Option<JoinHandle<()>>,
}

#[cfg(not(target_family = "wasm"))]
impl PoolWorker {
    fn spawn() -> Result<Self, String> {
        let (sender, receiver) = sync_channel::<BoxedJob>(0);
        let join = thread::Builder::new()
            .name("reddb-ffi-worker".to_string())
            .stack_size(EMBEDDED_WORKER_STACK_BYTES)
            .spawn(move || {
                while let Ok(job) = receiver.recv() {
                    job();
                }
            })
            .map_err(|error| format!("start embedded worker: {error}"))?;
        Ok(Self {
            sender,
            join: Some(join),
        })
    }

    fn shutdown(mut self) {
        drop(self.sender);
        if let Some(join) = self.join.take() {
            let _ = join.join();
        }
    }
}

/// Lazy per-handle pool of reusable 8 MiB stack workers.
///
/// Normal-stack threads never touch this pool (zero threads spawned, zero locks
/// taken). Small-stack callers borrow a worker for the duration of one call and
/// return it to the idle pool on completion.
#[cfg(not(target_family = "wasm"))]
pub(crate) struct SmallStackPool {
    idle: Mutex<Vec<PoolWorker>>,
    max_idle: usize,
}

#[cfg(not(target_family = "wasm"))]
impl SmallStackPool {
    pub(crate) fn new() -> Self {
        let max_idle = thread::available_parallelism()
            .map(|n| n.get().clamp(2, 16))
            .unwrap_or(4);
        Self {
            idle: Mutex::new(Vec::new()),
            max_idle,
        }
    }

    /// Execute `operation` inline if the caller has at least `min_stack_bytes`
    /// of remaining stack headroom; otherwise run it on a pooled 8 MiB worker.
    pub(crate) fn run<R: Send + 'static>(
        &self,
        min_stack_bytes: usize,
        operation: impl FnOnce() -> R + Send + 'static,
    ) -> Result<R, String> {
        if has_sufficient_stack(min_stack_bytes) {
            return Ok(operation());
        }
        let worker = self.take_or_spawn_worker()?;
        let (reply_tx, reply_rx) = sync_channel::<std::thread::Result<R>>(0);
        let job: BoxedJob = Box::new(move || {
            let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(operation));
            let _ = reply_tx.send(outcome);
        });
        if worker.sender.send(job).is_err() {
            worker.shutdown();
            return Err("embedded worker stopped before executing call".to_string());
        }
        let outcome = match reply_rx.recv() {
            Ok(outcome) => outcome,
            Err(_) => {
                worker.shutdown();
                return Err("embedded worker stopped during call".to_string());
            }
        };
        match outcome {
            Ok(value) => {
                self.return_worker(worker);
                Ok(value)
            }
            Err(_) => {
                // Worker survived catch_unwind, still retire it conservatively
                // after a caught panic so no thread-local state lingers.
                worker.shutdown();
                Err("panic inside the embedded RedDB worker".to_string())
            }
        }
    }

    fn take_or_spawn_worker(&self) -> Result<PoolWorker, String> {
        let existing = self
            .idle
            .lock()
            .map_err(|_| "embedded worker pool lock is poisoned".to_string())?
            .pop();
        match existing {
            Some(worker) => Ok(worker),
            None => PoolWorker::spawn(),
        }
    }

    fn return_worker(&self, worker: PoolWorker) {
        if let Ok(mut idle) = self.idle.lock() {
            if idle.len() < self.max_idle {
                idle.push(worker);
                return;
            }
        }
        worker.shutdown();
    }

    pub(crate) fn shutdown(&self) {
        let workers = match self.idle.lock() {
            Ok(mut idle) => std::mem::take(&mut *idle),
            Err(_) => Vec::new(),
        };
        for worker in workers {
            worker.shutdown();
        }
    }
}

#[cfg(not(target_family = "wasm"))]
impl Drop for SmallStackPool {
    fn drop(&mut self) {
        self.shutdown();
    }
}

/// Run a one-shot lifecycle operation (such as `reddb_open` before a handle
/// exists) inline when stack headroom is sufficient, or on a temporary 8 MiB
/// thread otherwise.
#[cfg(not(target_family = "wasm"))]
pub(crate) fn run_with_lifecycle_stack<R: Send + 'static>(
    operation: impl FnOnce() -> R + Send + 'static,
) -> Result<R, String> {
    if has_sufficient_stack(MIN_LIFECYCLE_INLINE_STACK_BYTES) {
        return Ok(operation());
    }
    let join = thread::Builder::new()
        .name("reddb-ffi-open".to_string())
        .stack_size(EMBEDDED_WORKER_STACK_BYTES)
        .spawn(operation)
        .map_err(|error| format!("start embedded lifecycle thread: {error}"))?;
    join.join()
        .map_err(|_| "panic inside the embedded RedDB lifecycle thread".to_string())
}

#[cfg(not(target_family = "wasm"))]
#[inline]
pub(crate) fn has_sufficient_stack(min_bytes: usize) -> bool {
    remaining_stack_bytes().is_some_and(|remaining| remaining >= min_bytes)
}

#[cfg(windows)]
#[inline]
fn remaining_stack_bytes() -> Option<usize> {
    #[link(name = "kernel32")]
    extern "system" {
        fn GetCurrentThreadStackLimits(low_limit: *mut usize, high_limit: *mut usize);
    }
    let mut low: usize = 0;
    let mut high: usize = 0;
    // SAFETY: `low` and `high` are valid writable stack locations.
    unsafe { GetCurrentThreadStackLimits(&mut low, &mut high) };
    let sp = (&low as *const usize) as usize;
    (low != 0 && sp >= low && sp <= high).then(|| sp - low)
}

#[cfg(target_os = "linux")]
#[inline]
fn remaining_stack_bytes() -> Option<usize> {
    use std::cell::Cell;
    use std::ffi::{c_int, c_void};

    // Reserve an oversized, pointer-aligned buffer for `pthread_attr_t` so the
    // declaration works across glibc and musl on both 32-bit and 64-bit Linux
    // without taking an extra `libc` dependency in `reddb-ffi`.
    #[repr(C)]
    struct RawPthreadAttr {
        words: [usize; 16],
    }

    extern "C" {
        fn pthread_self() -> usize;
        fn pthread_getattr_np(thread: usize, attr: *mut RawPthreadAttr) -> c_int;
        fn pthread_attr_getstack(
            attr: *const RawPthreadAttr,
            stackaddr: *mut *mut c_void,
            stacksize: *mut usize,
        ) -> c_int;
        fn pthread_attr_destroy(attr: *mut RawPthreadAttr) -> c_int;
    }

    thread_local! {
        // Cached (low, high) stack bounds; (0, 0) means uninitialized, (1, 0) means unavailable.
        static STACK_BOUNDS: Cell<(usize, usize)> = const { Cell::new((0, 0)) };
    }

    let (low, high) = STACK_BOUNDS.with(|cell| {
        let bounds = cell.get();
        if bounds != (0, 0) {
            return bounds;
        }
        let mut attr = RawPthreadAttr { words: [0; 16] };
        let mut stack_addr: *mut c_void = std::ptr::null_mut();
        let mut stack_size: usize = 0;
        // SAFETY: `attr`, `stack_addr`, and `stack_size` are valid stack slots.
        let computed = unsafe {
            if pthread_getattr_np(pthread_self(), &mut attr) == 0 {
                let rc = pthread_attr_getstack(&attr, &mut stack_addr, &mut stack_size);
                let _ = pthread_attr_destroy(&mut attr);
                if rc == 0 && !stack_addr.is_null() && stack_size > 0 {
                    let lo = stack_addr as usize;
                    (lo, lo.saturating_add(stack_size))
                } else {
                    (1, 0)
                }
            } else {
                (1, 0)
            }
        };
        cell.set(computed);
        computed
    });

    if low >= high {
        return None;
    }
    let anchor: usize = 0;
    let sp = (&anchor as *const usize) as usize;
    (sp >= low && sp <= high).then(|| sp - low)
}

#[cfg(target_os = "macos")]
#[inline]
fn remaining_stack_bytes() -> Option<usize> {
    use std::cell::Cell;
    use std::ffi::c_void;

    extern "C" {
        fn pthread_self() -> *mut c_void;
        fn pthread_get_stackaddr_np(thread: *mut c_void) -> *mut c_void;
        fn pthread_get_stacksize_np(thread: *mut c_void) -> usize;
    }

    thread_local! {
        static STACK_BOUNDS: Cell<(usize, usize)> = const { Cell::new((0, 0)) };
    }

    let (low, high) = STACK_BOUNDS.with(|cell| {
        let bounds = cell.get();
        if bounds != (0, 0) {
            return bounds;
        }
        // SAFETY: `pthread_self()` returns a valid handle for the current thread.
        let computed = unsafe {
            let thread = pthread_self();
            let top = pthread_get_stackaddr_np(thread) as usize;
            let size = pthread_get_stacksize_np(thread);
            if top > 0 && size > 0 && top >= size {
                (top - size, top)
            } else {
                (1, 0)
            }
        };
        cell.set(computed);
        computed
    });

    if low >= high {
        return None;
    }
    let anchor: usize = 0;
    let sp = (&anchor as *const usize) as usize;
    (sp >= low && sp <= high).then(|| sp - low)
}

#[cfg(all(
    not(target_family = "wasm"),
    not(windows),
    not(target_os = "linux"),
    not(target_os = "macos")
))]
#[inline]
fn remaining_stack_bytes() -> Option<usize> {
    None
}
