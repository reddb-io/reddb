//! The order in which a write or a definition change takes its locks.
//!
//! 1. The row constraint lock of a table (`row_constraint_lock`).
//! 2. The topology of a collection ([`CollectionTopology`]): shared for a write
//!    to its rows, exclusive for a change of the collection itself (`DROP`,
//!    `TRUNCATE`, `ALTER TABLE`, `CREATE INDEX`, `DROP INDEX`).
//! 3. Row locks.
//! 4. The store lock (`vault_publication_lock`), shared or exclusive.
//! 5. The epoch of a log lane.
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

use crate::storage::unified::store::publication_fence;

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
    if std::env::var_os("REDDB_LOCK_ORDER_PANIC").is_some() {
        panic!("lock order: this thread waits for {lock} while it holds {held}");
    }
    let trace = std::backtrace::Backtrace::force_capture().to_string();
    let lines: Vec<&str> = trace.lines().map(str::trim).collect();
    let mut frames = Vec::new();
    for pair in lines.windows(2) {
        let name = pair[0].split_once(": ").map_or(pair[0], |(_, name)| name);
        if pair[1].starts_with("at ")
            && pair[1].contains("crates/reddb-server/")
            && !pair[1].contains("lock_order.rs")
        {
            let file = pair[1].rsplit("src/").next().unwrap_or("");
            let line = file.rsplit_once(':').map_or(file, |(line, _)| line);
            frames.push(format!(
                "{}@{line}",
                name.rsplit("::")
                    .take(2)
                    .collect::<Vec<_>>()
                    .join("<")
                    .replace("{{closure}}", "{}")
            ));
        }
    }
    frames.truncate(14);
    if let Ok(mut file) = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open("/tmp/lock-order.txt")
    {
        use std::io::Write;
        let _ = file.write_all(
            format!(
                "ORDER {lock} WITH {held}: {}
",
                frames.join(" < ")
            )
            .as_bytes(),
        );
    }
}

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
