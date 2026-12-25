//! In-memory store for probabilistic data structures (HLL, Sketch, Filter)

use std::collections::{BTreeSet, HashMap};

use parking_lot::{Mutex, RwLock};

use crate::storage::primitives::count_min_sketch::CountMinSketch;
use crate::storage::primitives::cuckoo_filter::CuckooFilter;
use crate::storage::primitives::hyperloglog::HyperLogLog;

/// Central store for all probabilistic data structures.
/// Lives inside `RuntimeInner` and persists for the lifetime of the runtime.
pub struct ProbabilisticStore {
    pub hlls: RwLock<HashMap<String, HyperLogLog>>,
    pub sketches: RwLock<HashMap<String, CountMinSketch>>,
    pub filters: RwLock<HashMap<String, CuckooFilter>>,
    /// Sketches whose stored row is missing or older than what is above. The
    /// next checkpoint writes them.
    pub(crate) unsaved: Mutex<BTreeSet<(u8, String)>>,
    /// The first change in the log that the start could not apply.
    pub(crate) left_out: Mutex<Option<String>>,
}

impl ProbabilisticStore {
    pub fn new() -> Self {
        Self {
            hlls: RwLock::new(HashMap::new()),
            sketches: RwLock::new(HashMap::new()),
            filters: RwLock::new(HashMap::new()),
            unsaved: Mutex::new(BTreeSet::new()),
            left_out: Mutex::new(None),
        }
    }

    pub(crate) fn clear(&self) {
        self.hlls.write().clear();
        self.sketches.write().clear();
        self.filters.write().clear();
        self.unsaved.lock().clear();
    }
}

impl Default for ProbabilisticStore {
    fn default() -> Self {
        Self::new()
    }
}
