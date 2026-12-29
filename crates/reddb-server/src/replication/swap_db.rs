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

#[derive(Debug)]
pub enum ExclusiveSwapError<E> {
    Busy,
    Failed(E),
}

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

pub struct SwapDb<D> {
    shards: [SwapShard<D>; SWAP_SHARD_COUNT],
    rebootstrapping: AtomicBool,
}

impl<D> SwapDb<D> {
    pub fn new(data: D) -> Self {
        Self::from_arc(Arc::new(data))
    }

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

    pub fn is_rebootstrapping(&self) -> bool {
        self.rebootstrapping.load(Ordering::Acquire)
    }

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

    #[inline]
    pub fn read_noncausal(&self) -> Arc<D> {
        self.snapshot()
    }

    pub fn read_causal(&self) -> Result<Arc<D>, RebootstrapInProgress> {
        if self.is_rebootstrapping() {
            return Err(RebootstrapInProgress);
        }
        Ok(self.snapshot())
    }

    pub fn begin_rebootstrap(&self) {
        self.rebootstrapping.store(true, Ordering::Release);
    }

    pub fn cancel_rebootstrap(&self) {
        self.rebootstrapping.store(false, Ordering::Release);
    }

    pub fn complete_rebootstrap(&self, fresh: D) -> Arc<D> {
        self.complete_rebootstrap_arc(Arc::new(fresh))
    }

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

    pub fn finish_rebootstrap(&self) {
        self.rebootstrapping.store(false, Ordering::Release);
    }

    pub fn complete_rebootstrap_arc(&self, fresh: Arc<D>) -> Arc<D> {
        let previous = self.install_rebootstrap_arc(fresh);
        self.finish_rebootstrap();
        previous
    }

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
        assert_eq!(*db.read_noncausal(), vec![9, 9, 9, 9]);
        assert_eq!(*db.read_causal().expect("causal ok"), vec![9, 9, 9, 9]);
    }

    #[test]
    fn swap_is_atomic_old_reader_keeps_complete_old_dataset() {
        let db = SwapDb::new(vec![1, 2, 3]);
        let pre = db.read_noncausal();
        db.begin_rebootstrap();
        db.complete_rebootstrap(vec![7, 8]);
        assert_eq!(*pre, vec![1, 2, 3]);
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
