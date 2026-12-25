//! The changed rows of a collection, collected while somebody copies it.
//!
//! The journal of a segment holds a fixed number of rows, enough for the next
//! delta. A copy that runs beside the writers needs all that change until it
//! ends, also those of one statement that alone goes past the journal.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use super::entity::EntityId;

/// Rows that change again and again are in the list more than once. Below this
/// many entries nobody sorts them out.
const SORTED_OUT_FROM: usize = 65_536;

#[derive(Debug, Default)]
struct ChangedRows {
    ids: Vec<EntityId>,
    sort_out_at: usize,
    max: usize,
    lost: bool,
}

impl ChangedRows {
    fn add(&mut self, ids: impl IntoIterator<Item = EntityId>) {
        if self.lost {
            return;
        }
        self.ids.extend(ids);
        if self.ids.len() > self.sort_out_at {
            self.sort_out();
        }
    }

    fn sort_out(&mut self) {
        self.ids.sort_unstable();
        self.ids.dedup();
        if self.ids.len() > self.max {
            self.lost = true;
            self.ids = Vec::new();
        }
        self.sort_out_at = (self.ids.len() * 2).max(SORTED_OUT_FROM);
    }
}

/// Everybody who copies one collection at the moment.
#[derive(Debug, Default)]
pub(super) struct ChangeWatches {
    active: AtomicUsize,
    lists: parking_lot::Mutex<Vec<Arc<parking_lot::Mutex<ChangedRows>>>>,
}

impl ChangeWatches {
    /// Call it while the segment is locked for the change: whoever reads the
    /// rows after a `take` then sees every change that is in it.
    pub(super) fn note(&self, ids: impl Iterator<Item = EntityId> + Clone) {
        if self.active.load(Ordering::Acquire) == 0 {
            return;
        }
        for list in self.lists.lock().iter() {
            list.lock().add(ids.clone());
        }
    }

    pub(super) fn watch(self: &Arc<Self>, max: usize) -> ChangeWatch {
        let list = Arc::new(parking_lot::Mutex::new(ChangedRows {
            ids: Vec::new(),
            sort_out_at: SORTED_OUT_FROM,
            max,
            lost: false,
        }));
        let mut lists = self.lists.lock();
        lists.push(Arc::clone(&list));
        self.active.store(lists.len(), Ordering::Release);
        drop(lists);
        ChangeWatch {
            watches: Arc::clone(self),
            list,
        }
    }
}

/// Collects the changed rows until it is dropped.
#[derive(Debug)]
pub struct ChangeWatch {
    watches: Arc<ChangeWatches>,
    list: Arc<parking_lot::Mutex<ChangedRows>>,
}

impl ChangeWatch {
    /// The rows changed since the last call, or `None` if there were more than
    /// this watch may hold.
    pub fn take(&self) -> Option<Vec<EntityId>> {
        let mut list = self.list.lock();
        if !list.lost {
            list.sort_out();
        }
        if list.lost {
            return None;
        }
        list.sort_out_at = SORTED_OUT_FROM;
        Some(std::mem::take(&mut list.ids))
    }

    /// Give back rows that were taken and not used.
    pub fn put_back(&self, ids: Vec<EntityId>) {
        self.list.lock().add(ids);
    }

    /// How many entries there are, some rows perhaps more than once.
    /// `usize::MAX` if there were too many.
    pub fn entries(&self) -> usize {
        let list = self.list.lock();
        if list.lost {
            usize::MAX
        } else {
            list.ids.len()
        }
    }

    /// How many rows there are. `usize::MAX` if there were too many.
    pub fn rows(&self) -> usize {
        let mut list = self.list.lock();
        if !list.lost {
            list.sort_out();
        }
        if list.lost {
            usize::MAX
        } else {
            list.ids.len()
        }
    }
}

impl Drop for ChangeWatch {
    fn drop(&mut self) {
        let mut lists = self.watches.lists.lock();
        lists.retain(|list| !Arc::ptr_eq(list, &self.list));
        self.watches.active.store(lists.len(), Ordering::Release);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ids(range: std::ops::Range<u64>) -> impl Iterator<Item = EntityId> + Clone {
        range.map(EntityId::new)
    }

    #[test]
    fn each_watch_has_its_own_rows() {
        let watches = Arc::new(ChangeWatches::default());
        watches.note(ids(0..5));
        let first = watches.watch(1_000);
        watches.note(ids(5..10));
        let second = watches.watch(1_000);
        watches.note(ids(8..12));
        assert_eq!(first.entries(), 9);
        assert_eq!(first.take(), Some(ids(5..12).collect()));
        assert_eq!(first.take(), Some(Vec::new()));
        drop(first);
        assert_eq!(second.rows(), 4);
        let taken = second.take().expect("rows");
        watches.note(ids(11..13));
        second.put_back(taken);
        assert_eq!(second.take(), Some(ids(8..13).collect()));
        drop(second);
        assert_eq!(watches.active.load(Ordering::Acquire), 0);
    }

    #[test]
    fn rows_that_change_again_do_not_fill_it() {
        let watches = Arc::new(ChangeWatches::default());
        let watch = watches.watch(100);
        for _ in 0..10_000 {
            watches.note(ids(0..100));
        }
        assert_eq!(watch.rows(), 100);
        watches.note(ids(100..101));
        assert_eq!(watch.rows(), usize::MAX);
        assert_eq!(watch.take(), None);
        watches.note(ids(0..1));
        assert_eq!(watch.entries(), usize::MAX);
    }
}
