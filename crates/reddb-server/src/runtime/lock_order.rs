use std::cell::RefCell;
use std::sync::Arc;

use parking_lot::{RwLock, RwLockReadGuard, RwLockWriteGuard};

use crate::application::collection_contract_enforcer::{
    row_constraint_lock, row_constraint_lock_for_manager, RowConstraintGuard, RowConstraintLock,
};
use crate::storage::query::nesting::Views;
use crate::storage::unified::store::publication_fence;
use crate::storage::unified::{SegmentManager, UnifiedStore};
use crate::RedDBRuntime;

thread_local! {
    static HELD: RefCell<Vec<(usize, bool)>> = const { RefCell::new(Vec::new()) };
}

pub(crate) fn any_topology_held_by_this_thread() -> bool {
    HELD.with(|held| !held.borrow().is_empty())
}

#[derive(Clone, Debug, Default)]
pub(crate) struct CollectionTopology(Arc<RwLock<()>>);

pub(crate) struct TopologyRead<'a> {
    topology: usize,
    guard: Option<RwLockReadGuard<'a, ()>>,
    _thread: std::marker::PhantomData<*const ()>,
}

pub(crate) struct TopologyWrite<'a> {
    topology: usize,
    guard: Option<RwLockWriteGuard<'a, ()>>,
    _thread: std::marker::PhantomData<*const ()>,
}

impl CollectionTopology {
    fn key(&self) -> usize {
        Arc::as_ptr(&self.0) as usize
    }
    fn held(&self) -> Option<bool> {
        let key = self.key();
        HELD.with(|held| {
            held.borrow()
                .iter()
                .filter(|(topology, _)| *topology == key)
                .map(|(_, exclusive)| *exclusive)
                .max()
        })
    }
    fn note(&self, exclusive: bool) {
        HELD.with(|held| held.borrow_mut().push((self.key(), exclusive)));
    }
    pub(crate) fn shared_by_this_thread(&self) -> bool {
        self.held() == Some(false)
    }
    pub(crate) fn read(&self) -> TopologyRead<'_> {
        let guard = match self.held() {
            Some(true) => None,
            Some(false) => Some(self.0.read_recursive()),
            None => {
                check_no_store_lock("the topology of a collection");
                Some(self.0.read())
            }
        };
        if guard.is_some() {
            self.note(false);
        }
        TopologyRead {
            topology: self.key(),
            guard,
            _thread: std::marker::PhantomData,
        }
    }
    pub(crate) fn write(&self) -> TopologyWrite<'_> {
        let guard = match self.held() {
            Some(true) => None,
            Some(false) => panic!("a write to a collection can't change the collection itself"),
            None => {
                check_no_store_lock("the topology of a collection");
                Some(self.0.write())
            }
        };
        if guard.is_some() {
            self.note(true);
        }
        TopologyWrite {
            topology: self.key(),
            guard,
            _thread: std::marker::PhantomData,
        }
    }
    #[cfg(test)]
    pub(crate) fn same_as(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
    #[cfg(test)]
    pub(crate) fn try_write(&self) -> Option<RwLockWriteGuard<'_, ()>> {
        self.0.try_write()
    }
    #[cfg(test)]
    pub(crate) fn try_write_for(
        &self,
        time: std::time::Duration,
    ) -> Option<RwLockWriteGuard<'_, ()>> {
        self.0.try_write_for(time)
    }
}

impl<'a> TopologyWrite<'a> {
    pub(crate) fn downgrade(mut self) -> TopologyRead<'a> {
        let guard = self.guard.take().map(RwLockWriteGuard::downgrade);
        if guard.is_some() {
            HELD.with(|held| {
                if let Some(entry) = held
                    .borrow_mut()
                    .iter_mut()
                    .rfind(|entry| **entry == (self.topology, true))
                {
                    entry.1 = false;
                }
            });
        }
        TopologyRead {
            topology: self.topology,
            guard,
            _thread: std::marker::PhantomData,
        }
    }
}

pub(crate) struct CollectionLocks {
    constraints: Vec<RowConstraintLock>,
    topologies: Vec<CollectionTopology>,
    store: Arc<UnifiedStore>,
}

pub(crate) struct HeldCollectionLocks<'a> {
    _store: publication_fence::PublicationFenceGuard<'a>,
    _topologies: Vec<TopologyWrite<'a>>,
    _constraints: Vec<RowConstraintGuard<'a>>,
}

impl CollectionLocks {
    pub(crate) fn lock(&self) -> HeldCollectionLocks<'_> {
        let constraints = self.constraints.iter().map(RowConstraintLock::lock);
        let constraints = constraints.collect();
        let topologies = self.topologies.iter().map(CollectionTopology::write);
        let topologies = topologies.collect();
        HeldCollectionLocks {
            _store: self.store.vault_publication_lock.lock(),
            _topologies: topologies,
            _constraints: constraints,
        }
    }
    fn are_those_of(&self, runtime: &RedDBRuntime, collection: &str) -> bool {
        let now = runtime.locks_to_change(collection).constraints;
        now.len() == self.constraints.len()
            && now
                .iter()
                .zip(&self.constraints)
                .all(|(now, held)| now.is_same(held))
    }
}

pub(crate) struct LocksBeforeKeys {
    constraint: Option<RowConstraintLock>,
    topology: CollectionTopology,
}

impl LocksBeforeKeys {
    pub(crate) fn lock(&self) -> (Option<RowConstraintGuard<'_>>, TopologyRead<'_>) {
        let constraint = self.constraint.as_ref().map(RowConstraintLock::lock);
        (constraint, self.topology.read())
    }
}

impl RedDBRuntime {
    pub(crate) fn locks_before_keys(&self, collection: &str) -> LocksBeforeKeys {
        LocksBeforeKeys {
            constraint: row_constraint_lock(self, collection),
            topology: self.index_store_ref().collection_topology_lock(collection),
        }
    }
    pub(crate) fn locks_to_change(&self, collection: &str) -> CollectionLocks {
        let store = self.db().store();
        let names = self.cascade_tables(collection);
        CollectionLocks {
            constraints: names
                .iter()
                .filter_map(|name| store.get_collection(name))
                .map(|rows| row_constraint_lock_for_manager(&rows))
                .collect(),
            topologies: names
                .iter()
                .map(|name| self.index_store_ref().collection_topology_lock(name))
                .collect(),
            store,
        }
    }
    pub(crate) fn with_locks_of<T>(&self, collection: &str, change: impl FnOnce() -> T) -> T {
        loop {
            let locks = self.locks_to_change(collection);
            let _held = locks.lock();
            if locks.are_those_of(self, collection) {
                return change();
            }
        }
    }
}

#[derive(Clone)]
pub(crate) struct ThisCollection(Arc<parking_lot::ReentrantMutex<()>>);

impl ThisCollection {
    pub(crate) fn named(store: &UnifiedStore, name: &str) -> Option<Self> {
        let rows = store.get_collection(name)?;
        Some(Self(rows.row_constraint_lock()))
    }
    pub(crate) fn has(&self, rows: &SegmentManager) -> bool {
        Arc::ptr_eq(&self.0, &rows.row_constraint_lock())
    }
    pub(crate) fn is_still(&self, store: &UnifiedStore, name: &str) -> bool {
        store
            .get_collection(name)
            .is_some_and(|rows| self.has(&rows))
    }
}

#[cfg(test)]
thread_local! {
    static BEFORE_STORING: std::cell::Cell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::Cell::new(None) };
}

#[cfg(test)]
pub(crate) fn before_storing() {
    if let Some(change) = BEFORE_STORING.take() {
        change();
    }
}

#[derive(Default)]
pub(crate) struct SharedViews(RwLock<Arc<Views>>);

pub(crate) struct ViewsToChange<'a>(RwLockWriteGuard<'a, Arc<Views>>);

impl SharedViews {
    pub(crate) fn read(&self) -> Arc<Views> {
        Arc::clone(&self.0.read())
    }
    pub(crate) fn hold(&self) -> RwLockReadGuard<'_, Arc<Views>> {
        self.0.read()
    }
    pub(crate) fn write(&self) -> ViewsToChange<'_> {
        ViewsToChange(self.0.write())
    }
}

impl std::ops::Deref for ViewsToChange<'_> {
    type Target = Views;
    fn deref(&self) -> &Views {
        &self.0
    }
}

impl std::ops::DerefMut for ViewsToChange<'_> {
    fn deref_mut(&mut self) -> &mut Views {
        Arc::make_mut(&mut self.0)
    }
}

fn forget(topology: usize, exclusive: bool) {
    HELD.with(|held| {
        let mut held = held.borrow_mut();
        if let Some(at) = held
            .iter()
            .rposition(|entry| *entry == (topology, exclusive))
        {
            held.swap_remove(at);
        }
    });
}

impl Drop for TopologyRead<'_> {
    fn drop(&mut self) {
        if self.guard.take().is_some() {
            forget(self.topology, false);
        }
    }
}

impl Drop for TopologyWrite<'_> {
    fn drop(&mut self) {
        if self.guard.take().is_some() {
            forget(self.topology, true);
        }
    }
}

#[inline]
pub(crate) fn check_no_store_lock(lock: &str) {
    if cfg!(debug_assertions) && publication_fence::held_by_current_thread() {
        broken(lock, "the store lock");
    }
}

#[inline]
pub(crate) fn check_first(lock: &str) {
    check_no_store_lock(lock);
    if cfg!(debug_assertions) && HELD.with(|held| !held.borrow().is_empty()) {
        broken(lock, "the topology of a collection");
    }
}

#[cold]
fn broken(lock: &str, held: &str) {
    panic!("lock order: this thread waits for {lock} while it holds {held}");
}

#[cfg(test)]
mod changes_beside_writes;

#[cfg(test)]
mod dropped_beside_writes;

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::mpsc;
    use std::time::Duration;
    #[test]
    fn a_thread_can_take_its_topology_again() {
        let topology = CollectionTopology::default();
        let outer = topology.write();
        drop(topology.write());
        drop(topology.read());
        assert!(topology.try_write().is_none());
        let shared = outer.downgrade();
        let other = topology.clone();
        let (started, waits) = mpsc::channel();
        let change = std::thread::spawn(move || {
            started.send(()).unwrap();
            drop(other.write());
        });
        waits.recv().unwrap();
        std::thread::sleep(Duration::from_millis(50));
        drop(topology.read());
        drop(shared);
        change.join().unwrap();
        assert!(HELD.with(|held| held.borrow().is_empty()));
        assert!(topology.try_write().is_some());
    }
    #[test]
    #[cfg(debug_assertions)]
    fn debug_builds_refuse_the_wrong_order() {
        let store = publication_fence::PublicationFence::new();
        let topology = CollectionTopology::default();
        for exclusive in [false, true] {
            let refused = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                let _store = store.lock();
                if exclusive {
                    drop(topology.write());
                } else {
                    drop(topology.read());
                }
            }));
            assert!(refused.is_err());
        }
        let _topology = topology.write();
        let _store = store.lock();
        drop(topology.write());
        drop(topology.read());
    }
}
