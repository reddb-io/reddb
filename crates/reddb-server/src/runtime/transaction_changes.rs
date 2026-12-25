//! Changes of an open transaction, kept out of the change log until `COMMIT`.

use std::collections::VecDeque;

use super::execution_context::current_connection_id;
use super::{OpenXid, RedDBRuntime};
use crate::replication::cdc::ChangeOperation;

struct PendingChange {
    /// The transaction or the savepoint that wrote the rows.
    xid: u64,
    operation: ChangeOperation,
    collection: String,
    entity_kind: String,
    ids: Vec<u64>,
    changed_columns: Option<Vec<String>>,
}

#[derive(Default)]
pub(super) struct PendingChanges {
    changes: VecDeque<PendingChange>,
    /// Rows in `changes`. The change log keeps only the last ones, so more
    /// than it can hold need no memory here either.
    rows: usize,
    /// Rows left out for that reason.
    left_out: usize,
    /// How many changes came in, for [`Self::back_to`].
    received: usize,
}

impl PendingChanges {
    pub(super) fn received(&self) -> usize {
        self.received
    }

    /// Forget what a failed statement added.
    pub(super) fn back_to(&mut self, received: usize) {
        while self.received > received {
            self.received -= 1;
            if let Some(change) = self.changes.pop_back() {
                self.rows -= change.ids.len();
            }
        }
    }

    fn push(&mut self, change: PendingChange, most: usize) {
        self.received += 1;
        self.rows += change.ids.len();
        self.changes.push_back(change);
        while self.changes.len() > 1 && self.rows - self.changes[0].ids.len() >= most {
            let oldest = self
                .changes
                .pop_front()
                .map_or(0, |change| change.ids.len());
            self.rows -= oldest;
            self.left_out += oldest;
        }
    }
}

impl RedDBRuntime {
    /// Write changes of `ids` to the change log and return their positions. In
    /// an open transaction, the entries follow with the `COMMIT`, at later
    /// positions, and a `ROLLBACK` drops them.
    pub(super) fn log_changes(
        &self,
        operation: ChangeOperation,
        collection: &str,
        entity_kind: &str,
        ids: impl ExactSizeIterator<Item = u64>,
    ) -> Vec<u64> {
        let Some(xid) = self.current_xid().map(OpenXid::for_bookkeeping) else {
            return self.inner.cdc.emit_batch_same_collection(
                operation,
                collection,
                entity_kind,
                ids,
            );
        };
        let first = self.inner.cdc.reserve(ids.len());
        let positions = (first..).take(ids.len()).collect();
        self.keep_change(xid, operation, collection, entity_kind, ids.collect(), None);
        positions
    }

    /// [`Self::log_changes`] for one row.
    pub(super) fn log_change(
        &self,
        operation: ChangeOperation,
        collection: &str,
        entity_kind: &str,
        id: u64,
        changed_columns: Option<Vec<String>>,
    ) -> u64 {
        let Some(xid) = self.current_xid().map(OpenXid::for_bookkeeping) else {
            return self.inner.cdc.emit_with_columns(
                operation,
                collection,
                id,
                entity_kind,
                changed_columns,
            );
        };
        self.keep_change(
            xid,
            operation,
            collection,
            entity_kind,
            vec![id],
            changed_columns,
        );
        self.inner.cdc.reserve(1)
    }

    fn keep_change(
        &self,
        xid: u64,
        operation: ChangeOperation,
        collection: &str,
        entity_kind: &str,
        ids: Vec<u64>,
        changed_columns: Option<Vec<String>>,
    ) {
        let change = PendingChange {
            xid,
            operation,
            collection: collection.to_string(),
            entity_kind: entity_kind.to_string(),
            ids,
            changed_columns,
        };
        self.inner
            .pending_changes
            .lock()
            .entry(current_connection_id())
            .or_default()
            .push(change, self.inner.cdc.max_size());
    }

    /// Write the changes of a committed transaction, without those of a
    /// savepoint that was rolled back.
    pub(super) fn log_transaction_changes(&self, connection_id: u64) {
        let Some(pending) = self.inner.pending_changes.lock().remove(&connection_id) else {
            return;
        };
        let cdc = &self.inner.cdc;
        if pending.left_out > 0 {
            cdc.reserve(pending.left_out);
        }
        for change in pending.changes {
            if self.snapshot_manager().is_aborted(change.xid) {
                continue;
            }
            if let &[id] = change.ids.as_slice() {
                cdc.emit_with_columns(
                    change.operation,
                    &change.collection,
                    id,
                    &change.entity_kind,
                    change.changed_columns,
                );
            } else {
                cdc.emit_batch_same_collection(
                    change.operation,
                    &change.collection,
                    &change.entity_kind,
                    change.ids,
                );
            }
        }
    }

    pub(super) fn discard_transaction_changes(&self, connection_id: u64) {
        self.inner.pending_changes.lock().remove(&connection_id);
    }
}

#[cfg(test)]
mod tests {
    use super::super::mvcc::{clear_current_connection_id, set_current_connection_id};
    use crate::replication::cdc::ChangeOperation::{self, Delete, Insert, Update};
    use crate::replication::ReplicationConfig;
    use crate::{RedDBOptions, RedDBRuntime};

    fn run(rt: &RedDBRuntime, sql: &str) {
        set_current_connection_id(1);
        let result = rt.execute_query(sql);
        clear_current_connection_id();
        result.unwrap_or_else(|error| panic!("{sql}: {error}"));
    }

    fn table(options: RedDBOptions, documents: bool) -> RedDBRuntime {
        let rt = RedDBRuntime::with_options(options).expect("runtime");
        if documents {
            run(&rt, "CREATE DOCUMENT t");
        } else {
            run(&rt, "CREATE TABLE t (id INT, name TEXT)");
        }
        for id in 1..=3 {
            run(&rt, &insert(documents, &[id]));
        }
        rt
    }

    fn insert(documents: bool, ids: &[u64]) -> String {
        let rows: Vec<_> = ids
            .iter()
            .map(|id| match documents {
                true => format!(r#"({{"id":{id},"name":"a"}})"#),
                false => format!("({id}, 'a')"),
            })
            .collect();
        let target = if documents { "DOCUMENT" } else { "(id, name)" };
        format!("INSERT INTO t {target} VALUES {}", rows.join(", "))
    }

    fn log(rt: &RedDBRuntime, since: u64) -> Vec<ChangeOperation> {
        let found = rt.cdc_poll(since, 1_000);
        assert!(found.windows(2).all(|pair| pair[0].lsn < pair[1].lsn));
        found
            .into_iter()
            .filter(|change| change.collection == "t")
            .map(|change| change.operation)
            .collect()
    }

    #[test]
    fn the_change_log_gets_the_changes_of_a_transaction_with_its_commit() {
        let update = "UPDATE t SET name = 'b' WHERE id = 1";
        let delete = "DELETE FROM t WHERE id = 1";
        for (documents, primary) in [(false, false), (true, false), (false, true)] {
            let one = insert(documents, &[7]);
            let many = insert(documents, &[7, 8, 9]);
            let (one, many) = (one.as_str(), many.as_str());
            let cases: [(Vec<&str>, Vec<ChangeOperation>); 6] = [
                (vec![one], vec![Insert]),
                (vec![many], vec![Insert; 3]),
                (vec![update], vec![Update]),
                (vec![one, update, delete], vec![Insert, Update, Delete]),
                (
                    vec!["SAVEPOINT s", many, "ROLLBACK TO SAVEPOINT s", update],
                    vec![Update],
                ),
                (
                    vec!["SAVEPOINT s", update, "RELEASE SAVEPOINT s", one],
                    vec![Update, Insert],
                ),
            ];
            for (statements, expected) in cases {
                for end in ["COMMIT", "ROLLBACK"] {
                    let state = format!("{documents} {primary} {statements:?} {end}");
                    let directory = tempfile::tempdir().expect("directory");
                    let options = match primary {
                        true => RedDBOptions::persistent(directory.path().join("p.rdb"))
                            .with_replication(ReplicationConfig::primary()),
                        false => RedDBOptions::in_memory(),
                    };
                    let rt = table(options, documents);
                    let since = rt.cdc_current_lsn();
                    run(&rt, "BEGIN");
                    for sql in &statements {
                        run(&rt, sql);
                    }
                    assert!(log(&rt, since).is_empty(), "before the end: {state}");
                    // A reader has moved on in the meantime.
                    let since = rt.cdc_current_lsn();
                    run(&rt, end);
                    let expected = if end == "COMMIT" { &expected[..] } else { &[] };
                    assert_eq!(log(&rt, since), expected, "{state}");

                    let since = rt.cdc_current_lsn();
                    run(&rt, "UPDATE t SET name = 'c' WHERE id = 2");
                    assert_eq!(log(&rt, since), [Update], "after: {state}");
                }
            }
        }
    }

    #[test]
    fn a_transaction_keeps_no_more_changes_than_the_log() {
        let rt = table(RedDBOptions::in_memory().with_cdc_buffer_capacity(4), false);
        let since = rt.cdc_current_lsn();
        run(&rt, "BEGIN");
        for id in 10..30 {
            run(&rt, &insert(false, &[id]));
        }
        {
            let pending = rt.inner.pending_changes.lock();
            let pending = pending.get(&1).expect("changes");
            assert_eq!((pending.changes.len(), pending.rows), (4, 4));
            assert_eq!(pending.left_out, 16);
        }
        run(&rt, "UPDATE t SET name = 'b' WHERE id = 29");
        run(&rt, "COMMIT");
        assert_eq!(log(&rt, since), [Insert, Insert, Insert, Update]);
        assert!(rt.inner.pending_changes.lock().is_empty());
    }
}
