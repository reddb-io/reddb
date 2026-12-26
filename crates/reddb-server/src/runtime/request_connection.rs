//! A connection number for each HTTP request and each gRPC call.
//!
//! Transactions, savepoints and advisory locks belong to a connection number.
//! These requests have no session, so each one gets a number of its own. The
//! writes of one request then never join the transaction of another, and a
//! `ROLLBACK` removes only its own.

use std::sync::atomic::{AtomicU64, Ordering};

use super::execution_context::{current_connection_id, set_current_connection_id};
use super::RedDBRuntime;
use crate::storage::transaction::IsolationLevel;
use crate::{RedDBError, RedDBResult};

/// No other kind of connection uses this range: pooled and stdio connections
/// count up from small numbers, PostgreSQL ones from `0x5047 << 48`, and batch
/// transactions count down from `u64::MAX`.
const FIRST: u64 = 0x5251 << 48;
const LAST: u64 = FIRST | (u64::MAX >> 16);

const LEFT_OPEN: &str = "rolled back: this request ended with an open transaction, \
     and a transaction cannot continue in the next HTTP or gRPC request. \
     Send BEGIN ... COMMIT in one gRPC BatchQuery or MCP batch, \
     or use RedWire or the PostgreSQL port";

/// Runs one request under its own connection number. When the request ends, also
/// after an error or a panic, its open transaction is rolled back and its
/// advisory locks are released.
pub(crate) struct RequestConnection<'a> {
    runtime: &'a RedDBRuntime,
    id: u64,
    previous: u64,
}

impl<'a> RequestConnection<'a> {
    pub(crate) fn enter(runtime: &'a RedDBRuntime) -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(FIRST);
        let previous = current_connection_id();
        let id = NEXT.fetch_add(1, Ordering::Relaxed);
        set_current_connection_id(id);
        Self {
            runtime,
            id,
            previous,
        }
    }
}

impl Drop for RequestConnection<'_> {
    fn drop(&mut self) {
        if self.runtime.connection_in_transaction(self.id) {
            if let Err(error) = self.runtime.rollback_connection(self.id) {
                tracing::error!(%error, "could not roll back the transaction of a finished request");
            }
        }
        crate::auth::locks::global().release_all(self.id);
        set_current_connection_id(self.previous);
    }
}

/// All HTTP, gRPC and MCP requests, for state that outlives a transaction.
pub(crate) const SHARED: u64 = 0;

/// The connection for state that outlives a transaction, such as the
/// checked-out branch. A request cannot keep any for the next one, so all
/// requests share one connection.
pub(crate) fn lasting_connection_id() -> u64 {
    match current_connection_id() {
        FIRST..=LAST => SHARED,
        id => id,
    }
}

/// Whether `connection` ends with the HTTP, gRPC or MCP request that has it.
pub(crate) fn is_request_connection(connection: u64) -> bool {
    matches!(connection, FIRST..=LAST)
}

impl RedDBRuntime {
    /// Forget what belongs to a connection that closes: its advisory locks,
    /// its isolation level and its branch position, with the merge that waits
    /// on it. Call it before anyone else can get the number.
    pub(crate) fn end_connection(&self, connection: u64) {
        crate::auth::locks::global().release_all(connection);
        self.db().store().open_positions.lock().remove(&connection);
        self.inner.transaction_state.forget_isolation(connection);
    }

    /// The isolation level that the client of a new connection asked for.
    pub(crate) fn begin_with_isolation(&self, connection: u64, level: Option<IsolationLevel>) {
        if level.is_some() {
            self.inner
                .transaction_state
                .set_initial_isolation(connection, level);
        }
    }

    /// A request must not answer "ok" for a transaction that ends with it. Call
    /// this once all its statements have run, inside its [`RequestConnection`]:
    /// it rolls back a transaction that is still open and returns the error.
    pub(crate) fn refuse_open_transaction(&self) -> RedDBResult<()> {
        let connection = current_connection_id();
        if !self.connection_in_transaction(connection) {
            return Ok(());
        }
        self.rollback_connection(connection)?;
        Err(RedDBError::InvalidOperation(LEFT_OPEN.to_string()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::RedDBOptions;

    fn runtime() -> RedDBRuntime {
        let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
        runtime
            .execute_query("CREATE TABLE orders (id INTEGER PRIMARY KEY)")
            .expect("table");
        runtime
    }

    fn ids(runtime: &RedDBRuntime) -> usize {
        let rows = runtime.execute_query("SELECT id FROM orders");
        rows.expect("orders").result.records.len()
    }

    #[test]
    fn an_unfinished_request_loses_only_its_own_writes() {
        let runtime = runtime();
        let before = current_connection_id();
        {
            let _request = RequestConnection::enter(&runtime);
            runtime.execute_query("BEGIN").expect("begin");
            runtime
                .execute_query("INSERT INTO orders (id) VALUES (1)")
                .expect("own row");
            std::thread::scope(|scope| {
                scope.spawn(|| {
                    let _other = RequestConnection::enter(&runtime);
                    assert_eq!(ids(&runtime), 0, "the row is not committed");
                    runtime
                        .execute_query("INSERT INTO orders (id) VALUES (2)")
                        .expect("row of another request");
                    runtime.refuse_open_transaction().expect("autocommit");
                });
            });
            let error = runtime.refuse_open_transaction().expect_err("left open");
            assert!(error.to_string().contains("BatchQuery"), "{error}");
            runtime.refuse_open_transaction().expect("rolled back");
        }
        assert_eq!(current_connection_id(), before);
        assert_eq!(ids(&runtime), 1, "only the committed row is left");
        assert!(!runtime.inner.transaction_state.has_active_transactions());
    }

    #[test]
    fn a_panicking_request_rolls_back() {
        let runtime = runtime();
        let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _request = RequestConnection::enter(&runtime);
            runtime.execute_query("BEGIN").expect("begin");
            runtime
                .execute_query("INSERT INTO orders (id) VALUES (1)")
                .expect("row");
            panic!("handler failed");
        }));
        assert!(panicked.is_err());
        assert_eq!(ids(&runtime), 0);
        assert!(!runtime.inner.transaction_state.has_active_transactions());
    }

    #[test]
    fn an_advisory_lock_ends_with_its_request() {
        let runtime = runtime();
        let key = 297_001;
        let locks = crate::auth::locks::global();
        {
            let _request = RequestConnection::enter(&runtime);
            runtime
                .execute_query(&format!("SELECT pg_advisory_lock({key})"))
                .expect("lock");
            assert!(!locks.try_acquire(key, 1), "another client must wait");
        }
        assert!(locks.try_acquire(key, 1));
        assert!(locks.release(key, 1));
    }

    #[test]
    fn advisory_locks_end_with_their_connection() {
        let runtime = std::sync::Arc::new(runtime());
        let previous = current_connection_id();
        let try_lock = |id: u64, key: i64| {
            set_current_connection_id(id);
            let sql = format!("SELECT pg_try_advisory_lock({key}) AS got");
            let answer = runtime.execute_query(&sql).expect("lock").result;
            set_current_connection_id(previous);
            answer.records[0].get("got").cloned() == Some(reddb_types::Value::Boolean(true))
        };
        let keys = [305_001, 305_002];
        let other = 305_000;

        let connection = runtime.acquire().expect("connection");
        let first = connection.id();
        for key in keys {
            assert!(try_lock(first, key));
            assert!(!try_lock(other, key), "the connection is open");
        }
        drop(connection);
        assert!(try_lock(other, keys[0]), "the connection is closed");
        // The next one gets the number, not the lock.
        let connection = runtime.acquire().expect("connection");
        assert_eq!(connection.id(), first);
        assert!(!try_lock(first, keys[0]));
        drop(connection);
        assert!(!try_lock(other + 1, keys[0]), "not a lock of that one");

        let mut session =
            crate::rpc_stdio::EmbeddedRpcSession::new(std::sync::Arc::clone(&runtime));
        let request = format!(
            r#"{{"jsonrpc":"2.0","id":1,"method":"query","params":{{"sql":"SELECT pg_try_advisory_lock({})"}}}}"#,
            keys[1]
        );
        let (answer, _) = session.handle(&request);
        assert!(!answer.contains("error"), "{answer}");
        assert!(!try_lock(other, keys[1]), "the session is open");
        drop(session);
        assert!(try_lock(other, keys[1]), "the session is closed");
        crate::auth::locks::global().release_all(other);
    }

    /// A client that leaves while it waits must not get the lock later.
    #[test]
    fn a_cancelled_statement_stops_waiting_for_its_lock() {
        use super::super::query_budget::RequestCancellation;

        let runtime = runtime();
        let locks = crate::auth::locks::global();
        let (key, owner, waiting) = (305_003, 305_010, 305_011);
        assert!(locks.try_acquire(key, owner));
        let request = RequestCancellation::new();
        std::thread::scope(|scope| {
            let statement = scope.spawn(|| {
                let _request = request.install();
                set_current_connection_id(waiting);
                runtime.execute_query(&format!("SELECT pg_advisory_lock({key})"))
            });
            std::thread::sleep(std::time::Duration::from_millis(200));
            assert!(!statement.is_finished(), "another client has the lock");
            request.cancel();
            let error = statement.join().expect("thread").expect_err("cancelled");
            assert!(error.to_string().contains("cancelled"), "{error}");
        });
        assert!(locks.release(key, owner));
        assert!(!locks.is_held(key));
    }

    #[test]
    fn requests_share_one_checkout() {
        let runtime = runtime();
        runtime
            .execute_query("ALTER TABLE orders SET VERSIONED = true")
            .expect("versioned");
        let in_request = |sql: &str| {
            let _request = RequestConnection::enter(&runtime);
            runtime
                .execute_query(sql)
                .unwrap_or_else(|error| panic!("{sql}: {error}"))
        };
        in_request("INSERT INTO orders (id) VALUES (1)");
        in_request("CHECKPOINT 'first'");
        in_request("CREATE BRANCH 'draft'");
        in_request("CHECKOUT draft");
        in_request("INSERT INTO orders (id) VALUES (2)");
        let rows = |sql: &str| in_request(sql).result.records.len();
        assert_eq!(rows("SELECT id FROM orders"), 2, "still on the branch");
        in_request("CHECKOUT main");
        assert_eq!(
            rows("SELECT id FROM orders"),
            1,
            "the row stayed on the branch"
        );
    }

    #[test]
    fn a_branch_that_requests_are_on_cannot_be_dropped() {
        let runtime = runtime();
        let in_request = |sql: &str| {
            let _request = RequestConnection::enter(&runtime);
            runtime.execute_query(sql)
        };
        for sql in [
            "ALTER TABLE orders SET VERSIONED = true",
            "CHECKPOINT 'first'",
            "CREATE BRANCH 'draft'",
            "CHECKOUT draft",
            "INSERT INTO orders (id) VALUES (1)",
        ] {
            in_request(sql).unwrap_or_else(|error| panic!("{sql}: {error}"));
        }
        let drop = "DROP BRANCH 'draft'";
        // Also from a connection of its own.
        let previous = current_connection_id();
        let connection = runtime.acquire().expect("connection");
        let on_it = |sql: &str| {
            set_current_connection_id(connection.id());
            let answer = runtime.execute_query(sql);
            set_current_connection_id(previous);
            answer
        };
        for refused in [on_it(drop), in_request(drop)] {
            let error = refused.expect_err(drop).to_string();
            assert!(error.contains("CHECKOUT"), "{error}");
        }
        let rows = in_request("SELECT id FROM orders").expect("rows");
        assert_eq!(rows.result.records.len(), 1, "still on the branch");
        on_it("CHECKOUT draft").expect("draft");
        in_request("CHECKOUT main").expect("main");
        assert!(in_request(drop).is_err(), "the connection is still on it");
        std::mem::drop(connection);
        in_request(drop).expect(drop);
    }

    fn copy_files(from: &std::path::Path, to: &std::path::Path) {
        for entry in std::fs::read_dir(from).expect("directory") {
            let entry = entry.expect("entry");
            let target = to.join(entry.file_name());
            if entry.file_type().expect("type").is_dir() {
                std::fs::create_dir_all(&target).expect("directory");
                copy_files(&entry.path(), &target);
            } else {
                std::fs::copy(entry.path(), &target).expect("file");
            }
        }
    }

    #[test]
    fn a_branch_position_ends_with_its_connection() {
        let directory = tempfile::tempdir().expect("directory");
        let path = directory.path().join("positions.rdb");
        let stopped = tempfile::tempdir().expect("directory");
        let open = |path: &std::path::Path| {
            RedDBRuntime::with_options(RedDBOptions::persistent(path)).expect("runtime")
        };
        let previous = current_connection_id();
        let run = |runtime: &RedDBRuntime, id: u64, sql: &str| {
            set_current_connection_id(id);
            let answer = runtime.execute_query(sql);
            set_current_connection_id(previous);
            answer
        };
        let ok = |runtime: &RedDBRuntime, id: u64, sql: &str| {
            run(runtime, id, sql).unwrap_or_else(|error| panic!("{sql}: {error}"))
        };
        let notes = |runtime: &RedDBRuntime, id: u64| {
            let rows = ok(runtime, id, "SELECT id, note FROM orders ORDER BY id").result;
            let note = |name| rows.records.iter().map(move |row| row.get(name).cloned());
            note("id").zip(note("note")).collect::<Vec<_>>()
        };
        let first = {
            let runtime = open(&path);
            for sql in [
                "CREATE TABLE orders (id INTEGER PRIMARY KEY, note TEXT)",
                "ALTER TABLE orders SET VERSIONED = true",
                "INSERT INTO orders (id, note) VALUES (1, 'a'), (2, 'a')",
                "CHECKPOINT 'first'",
                "CREATE BRANCH 'draft'",
                "CREATE BRANCH 'kept'",
            ] {
                ok(&runtime, SHARED, sql);
            }
            let connection = runtime.acquire().expect("connection");
            let first = connection.id();
            for sql in [
                "CHECKOUT draft",
                "UPDATE orders SET note = 'draft'",
                "CHECKPOINT 'on the draft'",
            ] {
                ok(&runtime, first, sql);
            }
            drop(connection);

            // The next one gets the number, not the branch.
            let connection = runtime.acquire().expect("connection");
            assert_eq!(connection.id(), first);
            let main = notes(&runtime, SHARED);
            assert_eq!(notes(&runtime, first), main);
            ok(&runtime, first, "UPDATE orders SET note = 'main'");
            ok(&runtime, first, "CHECKPOINT 'on main'");
            let main = notes(&runtime, SHARED);

            // A merge that waits for its conflicts ends with its connection.
            ok(&runtime, first, "MERGE draft");
            let write = "INSERT INTO orders (id, note) VALUES (3, 'new')";
            let conflicts = ok(&runtime, first, "SELECT id FROM red.conflicts").result;
            assert_eq!(conflicts.records.len(), 2);
            let Some(reddb_types::Value::Text(one)) = conflicts.records[0].get("id").cloned()
            else {
                panic!("a conflict has an id");
            };
            ok(
                &runtime,
                first,
                &format!("RESOLVE CONFLICT '{one}' USING THEIRS"),
            );
            assert!(run(&runtime, SHARED, write).is_err(), "the merge waits");
            drop(connection);
            assert_eq!(notes(&runtime, SHARED), main, "nothing of the merge");
            ok(&runtime, SHARED, write);
            ok(&runtime, SHARED, "DELETE FROM orders WHERE id = 3");
            ok(&runtime, SHARED, "CHECKPOINT 'after it'");
            // Requests keep their branch.
            ok(&runtime, SHARED, "CHECKOUT kept");

            // The same merge asks for both conflicts again.
            let connection = runtime.acquire().expect("connection");
            ok(&runtime, first, "MERGE draft");
            assert!(run(&runtime, first, "CHECKPOINT 'merged'").is_err());
            let again = ok(&runtime, first, "SELECT id FROM red.conflicts").result;
            assert_eq!(again.records.len(), 2);
            // The files of a server that stops with both open.
            copy_files(directory.path(), stopped.path());
            drop(connection);
            first
        };

        let runtime = open(&stopped.path().join("positions.rdb"));
        assert_eq!(
            notes(&runtime, SHARED)[0].1,
            Some(reddb_types::Value::text("a"))
        );
        let connection = runtime.acquire().expect("connection");
        assert_eq!(connection.id(), first, "numbers start again");
        let note = |id| notes(&runtime, id)[0].1.clone();
        assert_eq!(note(first), Some(reddb_types::Value::text("main")));
        ok(
            &runtime,
            first,
            "INSERT INTO orders (id, note) VALUES (4, 'free')",
        );
    }

    /// A writer who may merge can also give the merge up, without reading its
    /// conflicts. Nothing of it stays.
    #[test]
    fn a_waiting_merge_can_be_given_up() {
        use super::super::masking::tests::{as_user, setup_auth_runtime};
        use crate::application::vcs::{Author, MergeInput, MergeOpts};
        use crate::auth::Role;

        let (runtime, auth) = setup_auth_runtime();
        auth.create_user("other", "other-pw", Role::Write)
            .expect("user");
        let in_request = |who: &str, sql: &str| {
            let role = if who == "admin" {
                Role::Admin
            } else {
                Role::Write
            };
            let _request = RequestConnection::enter(&runtime);
            as_user(who, role, || runtime.execute_query(sql))
        };
        let ok = |who: &str, sql: &str| {
            in_request(who, sql).unwrap_or_else(|error| panic!("{who}: {sql}: {error}"))
        };
        for sql in [
            "CREATE TABLE orders (id INTEGER PRIMARY KEY, note TEXT)",
            "ALTER TABLE orders SET VERSIONED = true",
            "INSERT INTO orders (id, note) VALUES (1, 'a')",
            "CHECKPOINT 'first'",
            "CREATE BRANCH 'draft'",
            "CHECKOUT draft",
            "UPDATE orders SET note = 'draft' WHERE id = 1",
            "CHECKPOINT 'on the draft'",
            "CHECKOUT main",
            "UPDATE orders SET note = 'main' WHERE id = 1",
            "CHECKPOINT 'on main'",
        ] {
            ok("admin", sql);
        }
        let read = |sql: &str| {
            let records = ok("admin", sql).result.records;
            let fields = records.iter().map(|record| {
                let fields = record.iter_fields();
                let mut fields: Vec<_> = fields.map(|field| format!("{field:?}")).collect();
                fields.sort();
                fields
            });
            fields.collect::<Vec<_>>()
        };
        let state = || {
            let rows = read("SELECT * FROM orders");
            let past = read("SELECT * FROM orders AS OF BRANCH 'draft'");
            let head = read("SELECT * FROM red.branches");
            let waiting = ok("admin", "SELECT * FROM red.conflicts").result.records;
            format!("{rows:?} {past:?} {head:?} {}", waiting.len())
        };
        let before = state();
        let branches = ok("writer", "SELECT name FROM red.branches").result;
        assert_eq!(branches.records.len(), 2);

        let write = "INSERT INTO orders (id, note) VALUES (2, 'new')";
        for who in ["writer", "admin"] {
            ok("writer", "MERGE draft");
            assert!(in_request("other", write).is_err(), "the merge waits");
            assert!(in_request("other", "MERGE ABORT").is_err(), "not theirs");
            ok(who, "MERGE ABORT");
            assert_eq!(state(), before, "{who}");
            assert!(in_request(who, "MERGE ABORT").is_err(), "nothing waits");
        }

        // The option gives it up at once.
        let outcome = as_user("writer", Role::Write, || {
            runtime.vcs_merge(MergeInput {
                connection_id: SHARED,
                from: "draft".into(),
                opts: MergeOpts {
                    abort_on_conflict: true,
                    ..MergeOpts::default()
                },
                author: Author {
                    name: "test".into(),
                    email: String::new(),
                },
            })
        });
        let outcome = outcome.expect("merge");
        assert_eq!((outcome.conflicts.len(), outcome.merge_state_id), (1, None));
        assert_eq!(state(), before);
        ok("other", write);
    }

    #[test]
    fn a_checkout_for_every_request_needs_an_administrator() {
        use super::super::masking::tests::{as_user, setup_auth_runtime};
        use crate::auth::Role;

        let (runtime, _auth) = setup_auth_runtime();
        let run = |who: &str, role, sql: &str| as_user(who, role, || runtime.execute_query(sql));
        let in_request = |who: &str, role, sql: &str| {
            let _request = RequestConnection::enter(&runtime);
            run(who, role, sql)
        };
        let branch = || {
            let result = in_request("admin", Role::Admin, "SELECT head_ref FROM red.status");
            result.expect("status").result.records[0]
                .get("head_ref")
                .cloned()
        };
        let main = Some(reddb_types::Value::text("refs/heads/main"));
        let draft = Some(reddb_types::Value::text("refs/heads/draft"));
        for sql in [
            "CREATE TABLE orders (id INTEGER PRIMARY KEY)",
            "ALTER TABLE orders SET VERSIONED = true",
            "CHECKPOINT 'first'",
            "CREATE BRANCH 'draft'",
        ] {
            in_request("admin", Role::Admin, sql).expect(sql);
        }
        assert_eq!(branch(), main);

        let refused = in_request("writer", Role::Write, "CHECKOUT draft").expect_err("a writer");
        let refused = refused.to_string();
        assert!(refused.contains("administrator"), "{refused}");
        assert_eq!(branch(), main);

        // A connection of its own keeps its own branch.
        let previous = current_connection_id();
        let connection = runtime.acquire().expect("connection");
        set_current_connection_id(connection.id());
        run("writer", Role::Write, "CHECKOUT draft").expect("own connection");
        set_current_connection_id(previous);
        assert_eq!(branch(), main);

        in_request("admin", Role::Admin, "CHECKOUT draft").expect("administrator");
        assert_eq!(branch(), draft);
        assert!(in_request("writer", Role::Write, "CHECKOUT main").is_err());
        assert_eq!(branch(), draft);
    }
}
