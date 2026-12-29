//! Who was the last to commit a key.
//!
//! A transaction finds only the keys that its snapshot sees or that are stored
//! already. At `COMMIT` it has to know whether somebody else committed one of
//! its keys since it began. The rows do not tell: a checkpoint moves them to the
//! disk, and a cleanup removes them.

use super::{Snapshot, SnapshotManager, Xid};
use std::collections::hash_map::RandomState;
use std::collections::{HashMap, HashSet};
use std::hash::{BuildHasher, Hash};
use std::sync::atomic::Ordering;

/// Up to this many keys nothing is cleaned up.
const KEYS_FREE: usize = 1024;

struct LastCommit {
    writer: Xid,
    /// The next transaction number when the key was noted. Whoever has a
    /// greater one began later. The number of the writer does not tell that: a
    /// writer can begin early and commit late.
    number: Xid,
}

#[derive(Default)]
pub(super) struct CommittedKeys {
    /// A key is kept as 128 bits of hash. Two keys with the same ones would
    /// refuse a `COMMIT` that can be repeated, and hide nothing.
    hashers: [RandomState; 2],
    last: HashMap<[u64; 2], LastCommit>,
    clean_above: usize,
}

impl CommittedKeys {
    fn name<K: Hash>(&self, collection: &str, key: &K) -> [u64; 2] {
        self.hashers
            .each_ref()
            .map(|hasher| hasher.hash_one((collection, key)))
    }
}

impl SnapshotManager {
    /// `writer` commits `keys` of `collection` now. Call it with the
    /// publication lock held, before anybody can see the changes of `writer`. A
    /// writer without a transaction brings a number from
    /// [`allocate_committed_xid`](Self::allocate_committed_xid).
    pub fn note_committed_keys<K: Hash>(
        &self,
        writer: Xid,
        collection: &str,
        keys: impl IntoIterator<Item = K>,
    ) {
        let mut known = self.committed_keys.lock();
        let number = self.next_xid.load(Ordering::Relaxed);
        for key in keys {
            // The last one counts, whatever its number: who sees it sees all
            // that were committed before.
            let name = known.name(collection, &key);
            known.last.insert(name, LastCommit { writer, number });
        }
        if known.last.len() > known.clean_above.max(KEYS_FREE) {
            let oldest = self.oldest_live_required_xid().unwrap_or(Xid::MAX);
            known.last.retain(|_, commit| commit.number >= oldest);
            known.clean_above = known.last.len() * 2;
            let room = known.clean_above.max(KEYS_FREE);
            known.last.shrink_to(room);
        }
    }

    /// Who committed `key` of `collection` last, if `snapshot` does not see that
    /// writer and it is none of `own`.
    pub fn key_committed_since<K: Hash>(
        &self,
        snapshot: &Snapshot,
        own: &HashSet<Xid>,
        collection: &str,
        key: &K,
    ) -> Option<Xid> {
        let known = self.committed_keys.lock();
        let writer = known.last.get(&known.name(collection, key))?.writer;
        let unseen = writer > snapshot.xid || snapshot.in_progress.contains(&writer);
        (unseen && !own.contains(&writer)).then_some(writer)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn since(m: &SnapshotManager, snapshot: &Snapshot, key: &str) -> Option<Xid> {
        m.key_committed_since(snapshot, &HashSet::from([snapshot.xid]), "keys", &key)
    }

    fn begin(m: &SnapshotManager) -> Snapshot {
        m.snapshot(m.begin_transaction())
    }

    fn commit(m: &SnapshotManager, writer: Xid, key: &str) {
        m.note_committed_keys(writer, "keys", [key]);
        m.commit(writer);
    }

    #[test]
    fn a_key_of_a_writer_that_is_not_seen_is_found() {
        let m = SnapshotManager::new();
        let early = begin(&m);
        let me = begin(&m);
        let late = begin(&m);
        assert_eq!(since(&m, &me, "a"), None);
        // One that began before, one that began after, one without a transaction.
        commit(&m, early.xid, "a");
        commit(&m, late.xid, "b");
        let alone = m.allocate_committed_xid();
        m.note_committed_keys(alone, "keys", ["c"]);
        assert_eq!(since(&m, &me, "a"), Some(early.xid));
        assert_eq!(since(&m, &me, "b"), Some(late.xid));
        assert_eq!(since(&m, &me, "c"), Some(alone));
        assert_eq!(since(&m, &me, "d"), None);
        let other = m.key_committed_since(&me, &HashSet::new(), "others", &"a");
        assert_eq!(other, None);
        // An own key is no conflict, and whoever begins now sees the others.
        m.note_committed_keys(me.xid, "keys", ["a"]);
        assert_eq!(since(&m, &me, "a"), None);
        let next = begin(&m);
        assert_eq!(since(&m, &next, "b"), None);
        assert_eq!(since(&m, &next, "c"), None);
        assert_eq!(since(&m, &next, "a"), Some(me.xid), "not committed yet");
    }

    #[test]
    fn the_last_commit_counts_and_not_the_highest_number() {
        let m = SnapshotManager::new();
        let first = begin(&m);
        let me = begin(&m);
        let second = begin(&m);
        commit(&m, second.xid, "a");
        let between = begin(&m);
        commit(&m, first.xid, "a");
        assert!(first.xid < second.xid);
        assert_eq!(since(&m, &me, "a"), Some(first.xid));
        assert_eq!(since(&m, &between, "a"), Some(first.xid));
    }

    #[test]
    fn a_key_goes_only_when_nobody_can_ask_for_it() {
        let m = SnapshotManager::new();
        let me = begin(&m);
        for number in 0..3 * KEYS_FREE {
            let writer = m.allocate_committed_xid();
            m.note_committed_keys(writer, "keys", [format!("k{number}").as_str()]);
        }
        for number in [0, KEYS_FREE, 3 * KEYS_FREE - 1] {
            assert!(since(&m, &me, &format!("k{number}")).is_some(), "{number}");
        }
        assert_eq!(m.committed_keys.lock().last.len(), 3 * KEYS_FREE);
        // Nobody is open any more: the list does not grow.
        m.commit(me.xid);
        for number in 0..20 * KEYS_FREE {
            let writer = m.allocate_committed_xid();
            m.note_committed_keys(writer, "keys", [number]);
        }
        let left = m.committed_keys.lock().last.len();
        assert!(left <= 6 * KEYS_FREE, "{left}");
    }
}
