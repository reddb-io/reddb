//! Stay-readable re-bootstrap with an atomic dataset swap (issue #837,
//! PRD #819).
//!
//! When a replica must re-bootstrap — discard its current dataset and
//! load a fresh snapshot from the primary — it must not go dark. Read
//! capacity is most precious exactly then, because a re-bootstrap is
//! often triggered *because* another node is already down. [`SwapDb`]
//! keeps the old data fully readable for the entire rebuild and swaps
//! to the fresh dataset in one atomic step at the end.
//!
//! ## The two-state guarantee
//!
//! * **Stay-readable.** Non-causal reads ([`SwapDb::read_noncausal`])
//!   are *always* served from the currently-installed dataset — the
//!   old data throughout the rebuild, the new data after the swap.
//!   They never block and never fail.
//! * **Causal correctness.** While a rebuild is in flight the node's
//!   applied frontier describes data it is *about to throw away*, so a
//!   bookmark read served from it could observe a commit that the
//!   post-swap dataset has not yet reached. [`SwapDb::read_causal`]
//!   therefore refuses ([`RebootstrapInProgress`]) for the duration of
//!   the rebuild; the caller routes that read to a caught-up peer. The
//!   same signal is surfaced on the wire via
//!   [`crate::replication::primary::ReplicaState::rebootstrapping`] so
//!   the *client* routing table excludes the node before the read ever
//!   reaches it.
//!
//! ## Atomicity
//!
//! The installed dataset is an `Arc<D>` behind an `RwLock`. A reader
//! clones the `Arc` under a short read lock and then works against its
//! own handle. [`SwapDb::complete_rebootstrap`] takes the write lock
//! just long enough to replace the pointer. A reader that captured the
//! old `Arc` before the swap keeps observing a complete old dataset;
//! a reader that captures after the swap sees a complete new one.
//! There is no window in which a half-built dataset is visible — the
//! swap publishes the fresh `D` only once it is fully constructed.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;

use parking_lot::RwLock;

const SWAP_SHARD_COUNT: usize = 16;

static NEXT_THREAD_SHARD: AtomicUsize = AtomicUsize::new(0);

thread_local! {
    static LOCAL_SWAP_SHARD: usize = NEXT_THREAD_SHARD.fetch_add(1, Ordering::Relaxed) & (SWAP_SHARD_COUNT - 1);
}

#[repr(align(64))]
struct SwapShard<D> {
    current: RwLock<Option<Arc<D>>>,
}

impl<D> SwapShard<D> {
    fn new(data: Arc<D>) -> Self {
        Self {
            current: RwLock::new(Some(data)),
        }
    }
}

/// Returned by [`SwapDb::try_exclusive_swap`] when an outside reader still
/// holds an `Arc<D>` reference to the pre-swap dataset.
#[derive(Debug)]
pub enum ExclusiveSwapError<E> {
    /// At least one reader still holds an `Arc<D>` clone; the original
    /// dataset remains installed so in-flight readers can finish without
    /// deadlocking. Callers should sleep briefly and retry.
    Busy,
    /// The cutover callback returned an error after dropping the old dataset.
    Failed(E),
}

/// A causal read was requested while the node is re-bootstrapping.
///
/// The node is intentionally refusing to serve a bookmark read from a
/// dataset it is about to discard. The caller is expected to route the
/// read elsewhere (a caught-up peer, or the primary) — never to treat
/// this as a hard error surfaced to the application.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RebootstrapInProgress;

impl std::fmt::Display for RebootstrapInProgress {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "node is re-bootstrapping; causal read must route to a caught-up peer"
        )
    }
}

impl std::error::Error for RebootstrapInProgress {}

/// A dataset that stays readable across an atomic re-bootstrap swap.
///
/// Generic over the installed dataset `D` so the replication engine,
/// the integration tests, and any future caller share one swap
/// discipline rather than re-implementing the lock dance. `D` is held
/// behind 16 cache-line-aligned reader shards so concurrent reads never
/// bounce a shared rwlock cache line across CPU cores, while swaps acquire
/// all 16 shard write locks in fixed order to replace every clone atomically.
pub struct SwapDb<D> {
    shards: [SwapShard<D>; SWAP_SHARD_COUNT],
    /// `true` from [`Self::begin_rebootstrap`] until the matching
    /// [`Self::complete_rebootstrap`]. Gates causal reads and is the
    /// value mirrored into the topology advertisement.
    rebootstrapping: AtomicBool,
}

impl<D> SwapDb<D> {
    /// Install `data` as the initial dataset. The node starts *not*
    /// re-bootstrapping — it is serving normally.
    pub fn new(data: D) -> Self {
        Self::from_arc(Arc::new(data))
    }

    /// Install an existing `Arc<D>` as the initial dataset.
    pub fn from_arc(data: Arc<D>) -> Self {
        let shards = std::array::from_fn(|_| SwapShard::new(Arc::clone(&data)));
        Self {
            shards,
            rebootstrapping: AtomicBool::new(false),
        }
    }

    #[inline]
    fn shard_index() -> usize {
        LOCAL_SWAP_SHARD.try_with(|idx| *idx).unwrap_or(0)
    }

    /// `true` while a re-bootstrap is in flight. This is exactly the
    /// value the topology advertiser surfaces as
    /// `ReplicaInfo::rebootstrapping`.
    pub fn is_rebootstrapping(&self) -> bool {
        self.rebootstrapping.load(Ordering::Acquire)
    }

    /// The currently-installed dataset, cloned as an `Arc`. Always
    /// available — this is the stay-readable path. During a rebuild it
    /// returns the *old* data; after [`Self::complete_rebootstrap`] it
    /// returns the new data.
    #[inline]
    pub fn snapshot(&self) -> Arc<D> {
        let idx = Self::shard_index();
        let guard = self.shards[idx].current.read();
        Arc::clone(
            guard
                .as_ref()
                .expect("invariant: SwapDb always holds an installed dataset outside cutover"),
        )
    }

    /// Serve a non-causal read: always the currently-installed
    /// dataset, rebuild in flight or not. Never blocks on the rebuild,
    /// never fails. Identical to [`Self::snapshot`]; named for intent
    /// at the call site.
    #[inline]
    pub fn read_noncausal(&self) -> Arc<D> {
        self.snapshot()
    }

    /// Serve a causal (bookmark) read.
    ///
    /// Returns the installed dataset only when the node is *not*
    /// re-bootstrapping. While a rebuild is in flight it returns
    /// [`RebootstrapInProgress`] so the caller bounces the read to a
    /// caught-up peer — never serving a bookmark from data the node is
    /// about to discard.
    pub fn read_causal(&self) -> Result<Arc<D>, RebootstrapInProgress> {
        if self.is_rebootstrapping() {
            return Err(RebootstrapInProgress);
        }
        Ok(self.snapshot())
    }

    /// Enter the re-bootstrap state. Idempotent: calling it while
    /// already rebuilding is a no-op. The installed dataset is left
    /// untouched, so non-causal reads keep flowing from the old data
    /// while the fresh snapshot loads in the background.
    pub fn begin_rebootstrap(&self) {
        self.rebootstrapping.store(true, Ordering::Release);
    }

    /// Leave the re-bootstrap state without replacing the dataset (e.g. if
    /// staging aborted cleanly before cutover).
    pub fn cancel_rebootstrap(&self) {
        self.rebootstrapping.store(false, Ordering::Release);
    }

    /// Atomically install `fresh` as the new dataset and leave the
    /// re-bootstrap state.
    pub fn complete_rebootstrap(&self, fresh: D) -> Arc<D> {
        self.complete_rebootstrap_arc(Arc::new(fresh))
    }

    /// Atomically install an `Arc<D>` as the new dataset while keeping
    /// `rebootstrapping == true` until the caller finishes rehydrating caches
    /// and invokes [`Self::finish_rebootstrap`].
    pub fn install_rebootstrap_arc(&self, fresh: Arc<D>) -> Arc<D> {
        let mut guards = Vec::with_capacity(SWAP_SHARD_COUNT);
        for shard in &self.shards {
            guards.push(shard.current.write());
        }
        let mut previous = None;
        for guard in &mut guards {
            let old = guard.replace(Arc::clone(&fresh));
            if previous.is_none() {
                previous = old;
            }
        }
        drop(guards);
        previous.expect("invariant: SwapDb previously held an installed dataset")
    }

    /// Clear `rebootstrapping` after the replacement dataset and all derived
    /// runtime caches are published.
    pub fn finish_rebootstrap(&self) {
        self.rebootstrapping.store(false, Ordering::Release);
    }

    /// Atomically install an `Arc<D>` as the new dataset and leave the
    /// re-bootstrap state.
    pub fn complete_rebootstrap_arc(&self, fresh: Arc<D>) -> Arc<D> {
        let previous = self.install_rebootstrap_arc(fresh);
        // Publish the new dataset before re-enabling causal reads.
        self.finish_rebootstrap();
        previous
    }

    /// Deadlock-free exclusive cutover for platforms (such as Windows) where
    /// the old dataset's OS file handles must be closed before renaming the
    /// replacement file into place.
    ///
    /// Locks all shards, drops internal shard clones, and checks whether any
    /// external reader still holds an `Arc<D>`. If an external reader is
    /// active (`Arc::strong_count > 1`), immediately restores the original
    /// dataset into all shards and returns `Err(ExclusiveSwapError::Busy)` so
    /// in-flight queries (even ones that call `snapshot()` recursively) can
    /// finish without deadlocking. Otherwise drops the old `D`, invokes
    /// `build_fresh`, installs the new dataset (or restores via `fallback` if
    /// provided by the caller), and clears `rebootstrapping` on success.
    pub fn try_exclusive_swap<F, E>(&self, build_fresh: F) -> Result<(), ExclusiveSwapError<E>>
    where
        F: FnOnce(Arc<D>) -> Result<Arc<D>, (E, Option<Arc<D>>)>,
    {
        let mut guards = Vec::with_capacity(SWAP_SHARD_COUNT);
        for shard in &self.shards {
            guards.push(shard.current.write());
        }
        let mut old: Option<Arc<D>> = None;
        for guard in &mut guards {
            let taken = guard.take();
            if old.is_none() {
                old = taken;
            }
        }
        let old = old.expect("invariant: SwapDb held an installed dataset");
        if Arc::strong_count(&old) > 1 {
            for guard in &mut guards {
                **guard = Some(Arc::clone(&old));
            }
            return Err(ExclusiveSwapError::Busy);
        }
        match build_fresh(old) {
            Ok(fresh) => {
                for guard in &mut guards {
                    **guard = Some(Arc::clone(&fresh));
                }
                drop(guards);
                Ok(())
            }
            Err((err, fallback)) => {
                if let Some(restored) = fallback {
                    for guard in &mut guards {
                        **guard = Some(Arc::clone(&restored));
                    }
                }
                Err(ExclusiveSwapError::Failed(err))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn serves_noncausal_reads_from_old_data_during_rebuild() {
        let db = SwapDb::new(vec![1, 2, 3]);
        db.begin_rebootstrap();
        assert!(db.is_rebootstrapping());
        // Old data stays readable for non-causal reads.
        assert_eq!(*db.read_noncausal(), vec![1, 2, 3]);
    }

    #[test]
    fn refuses_causal_reads_during_rebuild() {
        let db = SwapDb::new(vec![1, 2, 3]);
        assert!(db.read_causal().is_ok());
        db.begin_rebootstrap();
        assert_eq!(db.read_causal(), Err(RebootstrapInProgress));
    }

    #[test]
    fn swap_replaces_data_and_resumes_causal_reads() {
        let db = SwapDb::new(vec![1, 2, 3]);
        db.begin_rebootstrap();
        let old = db.complete_rebootstrap(vec![9, 9, 9, 9]);
        assert_eq!(*old, vec![1, 2, 3]);
        assert!(!db.is_rebootstrapping());
        // New data is now served on both paths.
        assert_eq!(*db.read_noncausal(), vec![9, 9, 9, 9]);
        assert_eq!(*db.read_causal().expect("causal ok"), vec![9, 9, 9, 9]);
    }

    #[test]
    fn swap_is_atomic_old_reader_keeps_complete_old_dataset() {
        let db = SwapDb::new(vec![1, 2, 3]);
        // Capture the dataset before the swap.
        let pre = db.read_noncausal();
        db.begin_rebootstrap();
        db.complete_rebootstrap(vec![7, 8]);
        // The pre-swap handle still observes the *whole* old dataset —
        // never a torn/half-built view.
        assert_eq!(*pre, vec![1, 2, 3]);
        // A fresh read sees the new dataset.
        assert_eq!(*db.read_noncausal(), vec![7, 8]);
    }

    #[test]
    fn begin_rebootstrap_is_idempotent() {
        let db = SwapDb::new(0u64);
        db.begin_rebootstrap();
        db.begin_rebootstrap();
        assert!(db.is_rebootstrapping());
        db.complete_rebootstrap(42);
        assert!(!db.is_rebootstrapping());
        assert_eq!(*db.snapshot(), 42);
    }

    #[test]
    fn rebuild_then_swap_cycle_can_repeat() {
        let db = SwapDb::new(1u32);
        for n in 2..=5 {
            db.begin_rebootstrap();
            assert!(db.read_causal().is_err());
            db.complete_rebootstrap(n);
            assert_eq!(*db.read_causal().expect("ok"), n);
        }
    }
}
