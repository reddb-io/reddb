//! The order in which a write or a definition change takes its locks.
//!
//! 1. The row constraint lock of a table (`row_constraint_lock`).
//! 2. The topology of a collection ([`CollectionTopology`]): shared for a write
//!    to its rows, exclusive for a change of the collection itself (`DROP`,
//!    `TRUNCATE`, `ALTER TABLE`, `CREATE INDEX`, `DROP INDEX`).
//! 3. Row and key locks (`rmw_locks`).
//! 4. The store lock (`vault_publication_lock`), shared or exclusive.
//! 5. The epoch of a log lane.
//!
//! Before all of them comes the wait for a row that a client has locked with
//! `SELECT … FOR UPDATE`: see `row_reservation.rs`.
//!
//! Every place that takes two of them takes them in this order. A write holds
//! the topology while it waits for the store lock, so whoever waits for the
//! topology with the store lock in hand stops the whole server for good
//! (B-868): no other write gets the store lock any more either.
//!
//! Locks of the same kind for several collections are taken in the order of
//! the collections' names, and all of one kind before the first of the next.
//! Nobody waits for one of the locks 1 to 4 while holding an epoch.
//!
//! A function that needs the topology and is also called with the store lock
//! in hand can't repair the order itself. Its outermost caller takes the
//! topology first; taking it again on the same thread is allowed and free.
//! Debug builds panic where the order is broken.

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
    /// The topologies this thread holds, and whether exclusively.
    static HELD: RefCell<Vec<(usize, bool)>> = const { RefCell::new(Vec::new()) };
}

/// Fences changes of one collection against writes to its rows.
#[derive(Clone, Debug, Default)]
pub(crate) struct CollectionTopology(Arc<RwLock<()>>);

/// Not `Send`, like the guard inside: the thread that takes it gives it back.
pub(crate) struct TopologyRead<'a> {
    topology: usize,
    guard: Option<RwLockReadGuard<'a, ()>>,
    /// Keeps a guard without a lock of its own on its thread as well.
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

    /// `Some(true)` if this thread holds it exclusively, `Some(false)` if shared.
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

    /// Shared, for a write to rows of the collection.
    pub(crate) fn read(&self) -> TopologyRead<'_> {
        let guard = match self.held() {
            Some(true) => None,
            // A plain `read` waits behind a writer that waits for this thread.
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

    /// Exclusive, for a change of the collection itself.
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
    /// Go on as a write to rows, without letting another change in between.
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

/// The locks 1, 2 and 4 of some collections, taken together. For a change of a
/// collection, and for a write that keeps the store lock from its first check
/// to its last row (versioned collections, foreign keys, graph contracts).
///
/// The topology is exclusive for such a write too, because the write may have
/// to create the index of the `id` column.
pub(crate) struct CollectionLocks {
    constraints: Vec<RowConstraintLock>,
    topologies: Vec<CollectionTopology>,
    store: Arc<UnifiedStore>,
}

/// Given back from top to bottom.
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

    /// Whether these are still the locks of `collection`. The caller holds
    /// them, so the answer stays true.
    fn are_those_of(&self, runtime: &RedDBRuntime, collection: &str) -> bool {
        let now = runtime.locks_to_change(collection).constraints;
        now.len() == self.constraints.len()
            && now
                .iter()
                .zip(&self.constraints)
                .all(|(now, held)| now.is_same(held))
    }
}

/// The locks 1 and 2 for a write that locks rows or keys itself, before it
/// calls the functions that store them.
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

    /// The locks for a change of `collection`, together with those of the
    /// tables that lose rows with it through `ON DELETE CASCADE`.
    pub(crate) fn locks_to_change(&self, collection: &str) -> CollectionLocks {
        self.locks_of(&self.cascade_tables(collection))
    }

    pub(crate) fn locks_of(&self, names: &std::collections::BTreeSet<String>) -> CollectionLocks {
        let store = self.db().store();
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

    /// The store lock, if a constraint of `collection` has come after its
    /// writer decided that none needs it. The writer holds the topology by now,
    /// so no other one can come.
    pub(crate) fn fence_for_new_constraint<'a>(
        &self,
        collection: &str,
        store: &'a UnifiedStore,
        has_it: bool,
    ) -> Option<publication_fence::PublicationFenceGuard<'a>> {
        (!has_it && self.needs_constraint_publication(collection))
            .then(|| store.vault_publication_lock.lock())
    }

    /// Runs `change` with the locks 1, 2 and 4 of `collection`.
    ///
    /// Another statement can create or drop the collection while this one waits
    /// for them, and `change` would then take the lock of the new rows after
    /// the store lock. So this gives all of them back and asks again. Each
    /// round needs another statement that has finished: a `REFRESH`, which can
    /// run all the time, leaves the locks of the rows as they are.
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

/// One collection, and not only its name: after `DROP` and `CREATE`, another one
/// has that name. It keeps no rows of a dropped collection in memory.
#[derive(Clone)]
pub(crate) struct ThisCollection(Arc<parking_lot::ReentrantMutex<()>>);

impl ThisCollection {
    pub(crate) fn named(store: &UnifiedStore, name: &str) -> Option<Self> {
        let rows = store.get_collection(name)?;
        Some(Self(rows.row_constraint_lock()))
    }

    /// Whether `rows` belong to it. New rows after a `REFRESH` do too.
    pub(crate) fn has(&self, rows: &SegmentManager) -> bool {
        Arc::ptr_eq(&self.0, &rows.row_constraint_lock())
    }

    /// Whether it still has its name in `store`. Only with a lock that keeps
    /// `DROP` away does the answer stay true.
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

/// This thread has looked its collection up and stores rows next. A test can
/// change the collection here, once.
#[cfg(test)]
pub(crate) fn before_storing() {
    if let Some(change) = BEFORE_STORING.take() {
        change();
    }
}

/// The definitions of all views. Whoever changes them holds the store lock and
/// waits for this one, so nobody may wait for the store lock with this one in
/// hand. Even a read of a contract can do that.
#[derive(Default)]
pub(crate) struct SharedViews(RwLock<Arc<Views>>);

pub(crate) struct ViewsToChange<'a>(RwLockWriteGuard<'a, Arc<Views>>);

impl SharedViews {
    /// The views of this moment. It holds no lock.
    pub(crate) fn read(&self) -> Arc<Views> {
        Arc::clone(&self.0.read())
    }

    /// The views, and nobody changes one until the end of the guard. Only for a
    /// look at saved rows, never with a call that can wait for the store lock.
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

/// Debug builds only: waiting for `lock` with the store lock in hand can stop
/// the server.
#[inline]
pub(crate) fn check_no_store_lock(lock: &str) {
    if cfg!(debug_assertions) && publication_fence::held_by_current_thread() {
        broken(lock, "the store lock");
    }
}

/// The same for a lock that comes before the topology.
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
        assert!(
            topology.try_write().is_none(),
            "the outer guard still counts"
        );
        let shared = outer.downgrade();
        // Another change waits now. A second read must not wait behind it.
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
        // In the right order, and again inside.
        let _topology = topology.write();
        let _store = store.lock();
        drop(topology.write());
        drop(topology.read());
    }
}
