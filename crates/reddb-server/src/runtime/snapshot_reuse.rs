use std::sync::atomic::{AtomicU64, Ordering};

pub static GLOBAL_COMPLETION_COUNTER: AtomicU64 = AtomicU64::new(0);

pub fn bump_completion_counter() -> u64 {
    GLOBAL_COMPLETION_COUNTER.fetch_add(1, Ordering::Release) + 1
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
pub struct SnapshotId(pub u64);

#[derive(Debug, Default)]
pub struct SnapshotCache {
    cached: Option<SnapshotId>,
    last_seen_counter: u64,
}

impl SnapshotCache {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn try_reuse(&self) -> Option<SnapshotId> {
        let global = GLOBAL_COMPLETION_COUNTER.load(Ordering::Acquire);
        if global == self.last_seen_counter {
            self.cached
        } else {
            None
        }
    }

    pub fn cache(&mut self, snapshot: SnapshotId) {
        self.cached = Some(snapshot);
        self.last_seen_counter = GLOBAL_COMPLETION_COUNTER.load(Ordering::Acquire);
    }

    pub fn invalidate(&mut self) {
        self.cached = None;
        self.last_seen_counter = 0;
    }

    pub fn staleness(&self) -> u64 {
        let global = GLOBAL_COMPLETION_COUNTER.load(Ordering::Acquire);
        global.saturating_sub(self.last_seen_counter)
    }
}
