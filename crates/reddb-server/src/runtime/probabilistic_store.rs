use std::collections::{BTreeSet, HashMap};

use parking_lot::{Mutex, RwLock};

use crate::storage::primitives::count_min_sketch::CountMinSketch;
use crate::storage::primitives::cuckoo_filter::CuckooFilter;
use crate::storage::primitives::hyperloglog::HyperLogLog;

pub struct ProbabilisticStore {
    pub hlls: RwLock<HashMap<String, HyperLogLog>>,
    pub sketches: RwLock<HashMap<String, CountMinSketch>>,
    pub filters: RwLock<HashMap<String, CuckooFilter>>,
    pub(crate) unsaved: Mutex<BTreeSet<(u8, String)>>,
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
