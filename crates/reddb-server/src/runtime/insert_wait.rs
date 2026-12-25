//! An `INSERT` that finds its key in the hands of a statement that is still
//! committing waits for that commit and looks again.
//!
//! A document `INSERT` stores its row and its index entries first and commits
//! after that, without a lock on its keys. Another `INSERT` with the same key
//! can find the row in between. The commit takes milliseconds, and after it
//! the ordinary rules give the answer: `ON CONFLICT` applies, the key is a
//! duplicate, or it is free because the other statement failed.
//!
//! The key of an open `BEGIN` is refused at once, as before: nobody knows when
//! that transaction ends.

use std::cell::Cell;
use std::time::{Duration, Instant};

use crate::api::{RedDBError, RedDBResult};
use crate::runtime::execution_context::{capture_current_snapshot, CurrentSnapshotGuard};
use crate::runtime::query_budget::QueryCancellationHandle;
use crate::runtime::{RedDBRuntime, RuntimeQueryResult};
use crate::storage::transaction::snapshot::Xid;
use crate::storage::unified::UnifiedStore;
use reddb_rql::ast::{InsertQuery, OnConflictAction};

/// How long a wait goes on before it looks whether the client has cancelled
/// the statement.
const CANCEL_CHECK: Duration = Duration::from_millis(100);

thread_local! {
    /// The active transaction that owns the key this thread's statement was
    /// refused for.
    static KEY_OWNER: Cell<Option<Xid>> = const { Cell::new(None) };
}

/// The error for a key that the active transaction `owner` holds.
pub(super) fn key_owned_by(owner: Xid, message: String) -> RedDBError {
    KEY_OWNER.set(Some(owner));
    RedDBError::Query(message)
}

impl RedDBRuntime {
    /// Runs `insert`, and again after each statement that held its key while
    /// committing. All waits together take at most the lock timeout. The
    /// failed attempt has released its locks and undone its rows, so nothing
    /// that the other statement needs is held here.
    pub(super) fn insert_after_key_owner(
        &self,
        query: &InsertQuery,
        insert: impl Fn() -> RedDBResult<RuntimeQueryResult>,
    ) -> RedDBResult<RuntimeQueryResult> {
        KEY_OWNER.set(None);
        let mut error = match insert() {
            Ok(result) => return Ok(result),
            Err(error) => error,
        };
        let deadline = Instant::now() + self.inner.lock_manager.config().default_timeout;
        while let Some(owner) = KEY_OWNER.take() {
            if !self.insert_can_run_again(query)
                || self.inner.transaction_state.is_open(owner)
                || !self.await_key_owner(owner, deadline)?
            {
                break;
            }
            let _snapshot = self.install_fresh_snapshot()?;
            error = match insert() {
                Ok(result) => return Ok(result),
                Err(error) => error,
            };
        }
        Err(error)
    }

    /// Whether a refused `INSERT` left nothing behind and holds nothing: it is
    /// its own transaction, and its rows are stored together or not at all.
    fn insert_can_run_again(&self, query: &InsertQuery) -> bool {
        let one_unit = !Self::has_multiple_insert_rows(query)
            || (self.is_document_batch(query)
                && !query.on_conflict.as_ref().is_some_and(|clause| {
                    matches!(clause.action, OnConflictAction::DoUpdate { .. })
                }));
        one_unit
            && self.current_xid().is_none()
            && self.graph_insert_xid().is_none()
            && !UnifiedStore::deferred_store_wal_capture_active()
            && !self
                .db()
                .store()
                .vault_publication_lock
                .is_owned_by_current_thread()
    }

    /// Returns whether `owner` ended before the deadline.
    fn await_key_owner(&self, owner: Xid, deadline: Instant) -> RedDBResult<bool> {
        let manager = self.snapshot_manager();
        let cancellation = QueryCancellationHandle::capture();
        loop {
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return Ok(false);
            }
            if manager.await_finished(owner, left.min(CANCEL_CHECK)) {
                return Ok(true);
            }
            cancellation.check()?;
        }
    }

    /// The statement's snapshot is older than the commit it waited for.
    fn install_fresh_snapshot(&self) -> RedDBResult<Option<CurrentSnapshotGuard>> {
        let Some(mut context) = capture_current_snapshot() else {
            return Ok(None);
        };
        context.snapshot = context.manager.fresh_read_snapshot();
        context.branch = self.vcs_branch_read_view(&context.snapshot, None)?;
        if !context.requires_index_fallback
            && context
                .manager
                .snapshot_hides_real_writers(&context.snapshot)
        {
            context.requires_index_fallback = true;
            context.hidden_writers_only = true;
        }
        Ok(Some(CurrentSnapshotGuard::install(context)))
    }
}

#[cfg(test)]
thread_local! {
    /// Runs once between the end of this thread's next `INSERT` and its commit.
    static BEFORE_COMMIT: Cell<Option<Box<dyn FnOnce() -> RedDBResult<()>>>> =
        const { Cell::new(None) };
}

#[cfg(test)]
pub(super) fn run_before_commit() -> RedDBResult<()> {
    BEFORE_COMMIT.take().map_or(Ok(()), |hook| hook())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runtime::mvcc::set_current_connection_id;
    use crate::RedDBOptions;
    use std::sync::mpsc::{channel, Receiver, RecvTimeoutError, Sender};
    use std::thread::JoinHandle;

    const LONG: Duration = Duration::from_secs(30);

    fn profiles() -> RedDBRuntime {
        let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
        for sql in [
            "CREATE DOCUMENT profiles",
            "CREATE UNIQUE INDEX profiles_email ON profiles (email) USING HASH",
        ] {
            runtime.execute_query(sql).expect(sql);
        }
        runtime
    }

    fn insert(emails: &[&str], writer: u32, on_conflict: &str) -> String {
        let rows = emails
            .iter()
            .map(|email| format!(r#"({{"email":"{email}","writer":{writer}}})"#))
            .collect::<Vec<_>>()
            .join(", ");
        format!("INSERT INTO profiles DOCUMENT VALUES {rows} {on_conflict}")
    }

    fn writers(runtime: &RedDBRuntime) -> Vec<String> {
        let rows = runtime
            .execute_query("SELECT email, writer FROM profiles ORDER BY email")
            .expect("read");
        rows.result
            .records
            .iter()
            .map(|row| {
                format!(
                    "{}:{}",
                    row.get("email")
                        .and_then(|email| email.as_text())
                        .expect("email"),
                    row.get("writer").expect("writer")
                )
            })
            .collect()
    }

    /// Writer 1 has stored `ada` and stands before its commit.
    fn committing(
        runtime: &RedDBRuntime,
        ends: RedDBResult<()>,
    ) -> (Sender<()>, JoinHandle<RedDBResult<RuntimeQueryResult>>) {
        let runtime = runtime.clone();
        let (stored, is_stored) = channel();
        let (commit, may_commit) = channel::<()>();
        let writer = std::thread::spawn(move || {
            set_current_connection_id(28_701);
            BEFORE_COMMIT.set(Some(Box::new(move || {
                stored.send(()).unwrap();
                may_commit.recv_timeout(LONG).unwrap();
                ends
            })));
            runtime.execute_query(&insert(&["ada"], 1, ""))
        });
        is_stored.recv_timeout(LONG).expect("writer 1 stored");
        (commit, writer)
    }

    fn start(runtime: &RedDBRuntime, sql: String) -> Receiver<RedDBResult<RuntimeQueryResult>> {
        let runtime = runtime.clone();
        let (done, result) = channel();
        std::thread::spawn(move || {
            set_current_connection_id(28_702);
            let _ = done.send(runtime.execute_query(&sql));
        });
        result
    }

    /// The result of `sql`, which must wait until writer 1 ends as `ends`.
    fn after_writer_1(
        runtime: &RedDBRuntime,
        ends: RedDBResult<()>,
        sql: String,
    ) -> RedDBResult<RuntimeQueryResult> {
        let (commit, writer) = committing(runtime, ends);
        let result = start(runtime, sql);
        assert!(
            matches!(
                result.recv_timeout(Duration::from_millis(300)),
                Err(RecvTimeoutError::Timeout)
            ),
            "the INSERT did not wait for the commit"
        );
        commit.send(()).unwrap();
        let _ = writer.join().expect("writer 1");
        result.recv_timeout(LONG).expect("the INSERT ended")
    }

    #[test]
    fn an_insert_waits_for_the_commit_that_owns_its_key() {
        let runtime = profiles();
        let skipped = after_writer_1(
            &runtime,
            Ok(()),
            insert(&["ada"], 2, "ON CONFLICT (email) DO NOTHING"),
        )
        .expect("DO NOTHING");
        assert_eq!(skipped.affected_rows, 0);
        assert_eq!(writers(&runtime), ["ada:1"]);

        let runtime = profiles();
        let updated = after_writer_1(
            &runtime,
            Ok(()),
            insert(
                &["ada"],
                2,
                "ON CONFLICT (email) DO UPDATE SET writer = EXCLUDED.writer",
            ),
        )
        .expect("DO UPDATE");
        assert_eq!(updated.affected_rows, 1);
        assert_eq!(writers(&runtime), ["ada:2"]);

        let runtime = profiles();
        let error = after_writer_1(&runtime, Ok(()), insert(&["ada"], 2, ""))
            .expect_err("a duplicate")
            .to_string();
        assert!(!error.contains("serialization conflict"), "{error}");
        assert_eq!(writers(&runtime), ["ada:1"]);
    }

    #[test]
    fn a_batch_that_waited_stores_each_row_once() {
        let runtime = profiles();
        let stored = after_writer_1(
            &runtime,
            Ok(()),
            insert(&["bob", "ada", "eve"], 2, "ON CONFLICT (email) DO NOTHING"),
        )
        .expect("batch");
        assert_eq!(stored.affected_rows, 2);
        assert_eq!(writers(&runtime), ["ada:1", "bob:2", "eve:2"]);
    }

    #[test]
    fn an_insert_takes_the_key_of_a_statement_that_failed() {
        let runtime = profiles();
        let stored = after_writer_1(
            &runtime,
            Err(RedDBError::Internal("writer 1 fails".into())),
            insert(&["ada"], 2, ""),
        )
        .expect("the key is free");
        assert_eq!(stored.affected_rows, 1);
        assert_eq!(writers(&runtime), ["ada:2"]);
    }

    #[test]
    fn an_insert_does_not_wait_for_an_open_transaction() {
        let runtime = profiles();
        set_current_connection_id(28_703);
        runtime.execute_query("BEGIN").expect("begin");
        runtime
            .execute_query(&insert(&["ada"], 1, ""))
            .expect("insert in the transaction");
        let limit = runtime.inner.lock_manager.config().default_timeout;
        let started = Instant::now();
        let error = start(
            &runtime,
            insert(&["ada"], 2, "ON CONFLICT (email) DO NOTHING"),
        )
        .recv_timeout(LONG)
        .expect("the INSERT ended")
        .expect_err("the key belongs to an open transaction");
        assert!(started.elapsed() < limit / 2);
        assert!(error.to_string().contains("serialization conflict"));

        // A savepoint of that transaction owns its keys as well.
        runtime.execute_query("SAVEPOINT s").expect("savepoint");
        runtime
            .execute_query(&insert(&["bob"], 1, ""))
            .expect("insert in the savepoint");
        let started = Instant::now();
        start(&runtime, insert(&["bob"], 2, ""))
            .recv_timeout(LONG)
            .expect("the INSERT ended")
            .expect_err("the key belongs to an open savepoint");
        assert!(started.elapsed() < limit / 2);
        runtime.execute_query("ROLLBACK").expect("rollback");
    }

    #[test]
    fn a_wait_ends_with_the_lock_timeout() {
        let runtime = profiles();
        let limit = runtime.inner.lock_manager.config().default_timeout;
        let (commit, writer) = committing(&runtime, Ok(()));
        let started = Instant::now();
        let error = start(&runtime, insert(&["ada"], 2, ""))
            .recv_timeout(limit + LONG)
            .expect("the INSERT ended")
            .expect_err("the other statement never committed");
        assert!(error.to_string().contains("serialization conflict"));
        assert!(started.elapsed() >= limit);
        commit.send(()).unwrap();
        writer.join().expect("writer 1").expect("writer 1 commits");
        assert_eq!(writers(&runtime), ["ada:1"]);
    }
}
