//! Reads by index inside of a transaction (B-715). Every answer is compared
//! with a full read of the same table by the same connection.

use super::index_store::MutationTestPhase;
use crate::auth::Role;
use crate::runtime::impl_core::{
    clear_current_auth_identity, clear_current_tenant, set_current_auth_identity,
    set_current_tenant,
};
use crate::runtime::mvcc::{clear_current_connection_id, set_current_connection_id};
use crate::{RedDBOptions, RedDBResult, RedDBRuntime};
use reddb_types::Value;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;

#[test]
fn committed_savepoints_survive_restart_together() {
    const CHILD: &str = "REDDB_TEST_SAVEPOINT_COMMIT_PATH";
    let open = |path: &std::path::Path| {
        RedDBRuntime::with_options(RedDBOptions::persistent(path)).expect("open")
    };
    let query = |rt: &RedDBRuntime, client, sql: &str| {
        set_current_connection_id(client);
        let result = rt.execute_query(sql);
        clear_current_connection_id();
        result.unwrap_or_else(|error| panic!("{client}: {sql}: {error}"))
    };
    let rows = |rt: &RedDBRuntime, client| {
        let answer = query(rt, client, "SELECT id, v FROM ledger ORDER BY id");
        answer
            .result
            .records
            .iter()
            .map(|row| {
                (
                    row.get("id").unwrap().clone(),
                    row.get("v").unwrap().clone(),
                )
            })
            .collect::<Vec<_>>()
    };
    let before = vec![(Value::Integer(1), Value::Integer(10))];
    let after = vec![
        (Value::Integer(1), Value::Integer(7)),
        (Value::Integer(2), Value::Integer(2)),
        (Value::Integer(3), Value::Integer(1)),
    ];
    if let Some(path) = std::env::var_os(CHILD) {
        let rt = open(std::path::Path::new(&path));
        query(
            &rt,
            1,
            "CREATE TABLE ledger (id INTEGER PRIMARY KEY, v INTEGER)",
        );
        assert_eq!(
            query(&rt, 1, "INSERT INTO ledger (id, v) VALUES (1, 10)").affected_rows,
            1
        );
        query(&rt, 2, "BEGIN");
        assert_eq!(
            query(&rt, 2, "UPDATE ledger SET v = 7 WHERE id = 1").affected_rows,
            1
        );
        query(&rt, 2, "SAVEPOINT kept");
        assert_eq!(
            query(&rt, 2, "INSERT INTO ledger (id, v) VALUES (2, 2)").affected_rows,
            1
        );
        query(&rt, 2, "RELEASE SAVEPOINT kept");
        query(&rt, 2, "SAVEPOINT undone");
        assert_eq!(
            query(&rt, 2, "INSERT INTO ledger (id, v) VALUES (4, 99)").affected_rows,
            1
        );
        query(&rt, 2, "ROLLBACK TO SAVEPOINT undone");
        query(&rt, 2, "SAVEPOINT last_part");
        assert_eq!(
            query(&rt, 2, "INSERT INTO ledger (id, v) VALUES (3, 1)").affected_rows,
            1
        );
        query(&rt, 3, "BEGIN");
        assert_eq!(rows(&rt, 3), before);
        query(&rt, 2, "COMMIT");
        assert_eq!(rows(&rt, 3), before);
        query(&rt, 3, "ROLLBACK");
        assert_eq!(rows(&rt, 3), after);
        eprintln!("\nwriter-ok committed_savepoints_survive_restart_together");
        std::process::exit(72);
    }
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("savepoint.rdb");
    let status = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "runtime::transaction_index_tests::committed_savepoints_survive_restart_together",
            "--nocapture",
        ])
        .env(CHILD, &path)
        .status()
        .unwrap();
    assert_eq!(status.code(), Some(72), "missing commit or comparison");
    assert_eq!(rows(&open(&path), 4), after);
    eprintln!(
        "\nreopen-ok committed_savepoints_survive_restart_together child={} rows={}",
        status.code().unwrap(),
        after.len()
    );
}

thread_local! {
    /// [`Server::by_index`] of this thread alone.
    pub(super) static READS_BY_INDEX: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

pub(super) struct Server {
    pub(super) runtime: RedDBRuntime,
    by_index: Arc<AtomicUsize>,
    /// Connection 1 has the role `read`, all others are administrators.
    login: AtomicBool,
    documents: bool,
    _directory: tempfile::TempDir,
}

impl Server {
    /// `items` has the rows 0 to 299, with 30 values of `v`.
    pub(super) fn start(method: &str, on_disk: bool) -> Self {
        Self::start_with(method, on_disk, false)
    }

    /// [`start`](Self::start) with a document for each row.
    pub(super) fn start_documents(method: &str, on_disk: bool) -> Self {
        Self::start_with(method, on_disk, true)
    }

    fn start_with(method: &str, on_disk: bool, documents: bool) -> Self {
        let directory = tempfile::tempdir().expect("directory");
        let options = RedDBOptions::persistent(directory.path().join("data.rdb"))
            .with_bounded_disk_residency(on_disk);
        let runtime = RedDBRuntime::with_options(options).expect("runtime");
        let by_index = Arc::new(AtomicUsize::new(0));
        let server = Self {
            runtime,
            by_index,
            login: Default::default(),
            documents,
            _directory: directory,
        };
        server.at_phase(|_| {});
        let [create, index] = if documents {
            [
                "CREATE DOCUMENT items",
                "CREATE INDEX items_id ON items (id)",
            ]
        } else {
            [
                "CREATE TABLE items (id INTEGER, v INTEGER, owner INTEGER, org TEXT)",
                "CREATE UNIQUE INDEX items_id ON items (id)",
            ]
        };
        for sql in [
            "SET CONFIG runtime.result_cache.enabled = false",
            create,
            "CREATE TABLE others (id INTEGER)",
            index,
        ] {
            server.run(1, sql);
        }
        server.run(
            1,
            &format!("CREATE INDEX items_v ON items (v) USING {method}"),
        );
        let rows: Vec<_> = (0..300).map(|id| (id, id % 30, id % 4)).collect();
        server.run(1, &server.insert(&rows));
        if on_disk {
            server.checkpoint();
        }
        server
    }

    /// The statement that adds the rows or documents with this `id`, `v` and
    /// `owner`.
    pub(super) fn insert(&self, rows: &[(u64, u64, u64)]) -> String {
        let row = |(id, v, owner): &(u64, u64, u64)| match self.documents {
            true => format!(
                "({{\"id\": {id}, \"v\": {v}, \"owner\": {owner}, \"org\": \"org{owner}\"}})"
            ),
            false => format!("({id}, {v}, {owner}, 'org{owner}')"),
        };
        let start = if self.documents {
            "INSERT INTO items DOCUMENT VALUES"
        } else {
            "INSERT INTO items (id, v, owner, org) VALUES"
        };
        let rows: Vec<String> = rows.iter().map(row).collect();
        format!("{start} {}", rows.join(", "))
    }

    /// Calls `action` at every step of a change of `items`.
    pub(super) fn at_phase(&self, action: impl Fn(MutationTestPhase) + Send + Sync + 'static) {
        let count = Arc::clone(&self.by_index);
        let hook = move |table: &str, phase| {
            if table != "items" {
                return;
            }
            if phase == MutationTestPhase::IndexedReadChecked {
                count.fetch_add(1, Ordering::SeqCst);
                READS_BY_INDEX.set(READS_BY_INDEX.get() + 1);
            }
            action(phase);
        };
        self.runtime
            .index_store_ref()
            .set_mutation_test_hook(Some(Arc::new(hook)));
    }

    pub(super) fn try_run(
        &self,
        connection: u64,
        sql: &str,
    ) -> RedDBResult<crate::runtime::RuntimeQueryResult> {
        set_current_connection_id(71_500 + connection);
        if self.login.load(Ordering::Relaxed) {
            let role = if connection == 1 {
                Role::Read
            } else {
                Role::Admin
            };
            set_current_auth_identity(format!("user{connection}"), role);
        }
        let result = self.runtime.execute_query(sql);
        clear_current_auth_identity();
        clear_current_connection_id();
        result
    }

    pub(super) fn run(&self, connection: u64, sql: &str) -> u64 {
        self.try_run(connection, sql)
            .unwrap_or_else(|error| panic!("{sql}: {error}"))
            .affected_rows
    }

    pub(super) fn checkpoint(&self) {
        self.runtime.flush().expect("checkpoint");
    }

    fn ids(&self, connection: u64, condition: &str) -> Vec<i64> {
        let sql = format!("SELECT id FROM items WHERE {condition}");
        let answer = self
            .try_run(connection, &sql)
            .unwrap_or_else(|error| panic!("{sql}: {error}"));
        let mut ids: Vec<i64> = answer
            .result
            .records
            .iter()
            .map(|row| match row.get("id") {
                Some(Value::Integer(id)) => *id,
                other => panic!("{sql}: {other:?}"),
            })
            .collect();
        ids.sort_unstable();
        ids
    }

    /// The rows with this value, by the index and by a full read. Also
    /// whether the index was allowed to answer.
    fn with_value(&self, connection: u64, v: i64) -> (Vec<i64>, bool) {
        let before = self.by_index.load(Ordering::SeqCst);
        let found = self.ids(connection, &format!("v = {v}"));
        let allowed = self.by_index.load(Ordering::SeqCst) > before;
        assert_eq!(
            found,
            self.ids(connection, &format!("v + 0 = {v}")),
            "v = {v}"
        );
        let range = self.ids(connection, &format!("v >= {v} AND v < {}", v + 2));
        let every = format!("v + 0 >= {v} AND v + 0 < {}", v + 2);
        assert_eq!(range, self.ids(connection, &every), "{every}");
        (found, allowed)
    }
}

/// The rows of [`Server::start`] with this value.
pub(super) fn first_rows(v: i64) -> Vec<i64> {
    (0..10).map(|n| v + n * 30).collect()
}

fn with(mut ids: Vec<i64>, more: &[i64]) -> Vec<i64> {
    ids.extend(more);
    ids.sort_unstable();
    ids
}

fn without(mut ids: Vec<i64>, less: &[i64]) -> Vec<i64> {
    ids.retain(|id| !less.contains(id));
    ids
}

pub(super) const SETUPS: [(&str, bool); 4] = [
    ("HASH", false),
    ("BTREE", false),
    ("HASH", true),
    ("BTREE", true),
];

#[test]
fn a_transaction_finds_its_own_changes_through_an_index() {
    for (method, on_disk) in SETUPS {
        for checkpoint_inside in [false, true] {
            for level in ["", " ISOLATION LEVEL READ COMMITTED"] {
                let server = Server::start(method, on_disk);
                let check = |v, expected: Vec<i64>, allowed| {
                    if checkpoint_inside {
                        server.checkpoint();
                    }
                    let setup = format!("{method}, on disk: {on_disk}, checkpoint: {checkpoint_inside}{level}, v = {v}");
                    assert_eq!(server.with_value(1, v), (expected, allowed), "{setup}");
                };
                server.run(1, &format!("BEGIN{level}"));
                check(5, first_rows(5), true);
                server.run(1, "INSERT INTO items (id, v, owner) VALUES (1000, 5, 1)");
                check(5, with(first_rows(5), &[1000]), true);
                assert_eq!(server.run(1, "UPDATE items SET v = 5 WHERE id = 7"), 1);
                check(5, with(first_rows(5), &[7, 1000]), true);
                check(7, without(first_rows(7), &[7]), true);
                assert_eq!(server.run(1, "DELETE FROM items WHERE v = 6"), 10);
                check(6, vec![], true);
                // A key that the transaction gave up is free, any other is not.
                server.run(1, "INSERT INTO items (id, v, owner) VALUES (6, 6, 1)");
                check(6, vec![6], true);

                server.run(1, "SAVEPOINT here");
                assert_eq!(server.run(1, "UPDATE items SET v = 50 WHERE v = 5"), 12);
                check(5, vec![], true);
                check(50, with(first_rows(5), &[7, 1000]), true);
                server.run(1, "SAVEPOINT deeper");
                server.run(1, "UPDATE items SET v = 60 WHERE v = 50 AND id < 100");
                server.run(1, "RELEASE SAVEPOINT deeper");
                check(60, vec![5, 7, 35, 65, 95], true);
                server.run(1, "ROLLBACK TO SAVEPOINT here");
                // Undone numbers count as those of another writer. A statement
                // with a newer view does not meet them.
                let newer = !level.is_empty();
                check(5, with(first_rows(5), &[7, 1000]), newer);
                check(50, vec![], newer);
                check(60, vec![], newer);
                server.run(1, "COMMIT");
                assert_eq!(server.with_value(2, 5).0, with(first_rows(5), &[7, 1000]));
                assert_eq!(server.with_value(2, 6).0, [6]);
                assert_eq!(server.with_value(2, 50).0, [0i64; 0]);
                for id in [8, 6, 1000] {
                    server.run(1, &format!("BEGIN{level}"));
                    let sql = format!("INSERT INTO items (id, v, owner) VALUES ({id}, 8, 1)");
                    assert!(server.try_run(1, &sql).is_err(), "the key {id} is taken");
                    server.run(1, "ROLLBACK");
                }
            }
        }
    }
}

#[test]
fn a_transaction_reads_the_table_when_others_changed_it() {
    for (method, on_disk) in SETUPS {
        for commits in [true, false] {
            let server = Server::start(method, on_disk);
            let end = if commits { "COMMIT" } else { "ROLLBACK" };
            // Open before the reader, and it changed the table before.
            server.run(2, "BEGIN");
            server.run(2, "UPDATE items SET v = 50 WHERE id = 5");
            // Open before the reader, and it changes the table after.
            server.run(3, "BEGIN");
            server.run(3, "INSERT INTO others (id) VALUES (1)");

            server.run(1, "BEGIN");
            let unchanged = |step: &str| {
                for (v, expected) in [(5, first_rows(5)), (50, vec![]), (6, first_rows(6))] {
                    let setup = format!("{method}, on disk: {on_disk}, {end}: {step}");
                    assert_eq!(server.with_value(1, v), (expected, false), "{setup}");
                }
            };
            unchanged("changed before");
            server.run(2, end);
            unchanged("changed before and ended");
            server.checkpoint();
            unchanged("after a checkpoint");
            server.run(1, "COMMIT");

            server.run(1, "BEGIN");
            let now = if commits {
                without(first_rows(5), &[5])
            } else {
                first_rows(5)
            };
            assert_eq!(server.with_value(1, 5), (now.clone(), true));
            server.run(3, "DELETE FROM items WHERE id = 35");
            assert_eq!(server.with_value(1, 5), (now.clone(), false));
            server.run(3, end);
            assert_eq!(server.with_value(1, 5), (now, false));
            server.run(1, "COMMIT");

            // A statement without a transaction.
            server.run(1, "BEGIN");
            assert!(server.with_value(1, 9).1);
            server.run(2, "INSERT INTO items (id, v, owner) VALUES (2000, 9, 1)");
            assert_eq!(server.with_value(1, 9), (first_rows(9), true), "only added");
            server.run(2, "UPDATE items SET v = 90 WHERE id = 9");
            assert_eq!(server.with_value(1, 9), (first_rows(9), false));
            // The transaction's own change does not hide that of the other.
            server.run(1, "UPDATE items SET v = 9 WHERE id = 10");
            let own = with(first_rows(9), &[10]);
            assert_eq!(server.with_value(1, 9), (own, false));
            server.run(1, "ROLLBACK");
        }
    }
}

#[test]
fn an_index_built_later_does_not_answer_for_an_older_transaction() {
    for on_disk in [false, true] {
        for how in ["INDEX", "INDEX CONCURRENTLY"] {
            let server = Server::start("BTREE", on_disk);
            server.run(1, "DROP INDEX items_v ON items");
            server.run(1, "BEGIN");
            assert_eq!(server.with_value(1, 5), (first_rows(5), true));
            server.run(2, "UPDATE items SET v = 50 WHERE id = 5");
            server.run(2, &format!("CREATE {how} items_v ON items (v) USING BTREE"));
            assert_eq!(server.with_value(1, 5), (first_rows(5), false), "{how}");
            server.run(1, "COMMIT");

            // Nobody changed a row, and the index is new.
            server.run(1, "BEGIN");
            assert!(server.with_value(1, 6).1);
            server.run(2, "DROP INDEX items_v ON items");
            server.run(2, &format!("CREATE {how} items_v ON items (v) USING BTREE"));
            assert_eq!(server.with_value(1, 6), (first_rows(6), false), "{how}");
            server.run(1, "COMMIT");
            server.run(1, "BEGIN");
            assert_eq!(server.with_value(1, 6), (first_rows(6), true), "{how}");
            server.run(1, "COMMIT");
        }
    }
}

#[test]
fn a_serializable_transaction_reads_the_table() {
    let server = Server::start("HASH", false);
    server.run(1, "BEGIN ISOLATION LEVEL SERIALIZABLE");
    assert_eq!(server.with_value(1, 5), (first_rows(5), false));
    server.run(1, "COMMIT");
}

#[test]
fn serializable_transactions_refuse_a_write_skew_whenever_they_read() {
    for on_disk in [false, true] {
        for reads_after_the_commit in [false, true] {
            let setup = format!("on disk: {on_disk}, reads after: {reads_after_the_commit}");
            let server = Server::start("HASH", on_disk);
            for connection in [1, 2] {
                server.run(connection, "BEGIN ISOLATION LEVEL SERIALIZABLE");
            }
            let read = |connection| {
                let ids = server.ids(connection, "id < 2 AND v < 2");
                assert_eq!(ids, [0, 1], "{setup}");
            };
            read(2);
            if !reads_after_the_commit {
                read(1);
            }
            server.run(2, "UPDATE items SET v = 100 WHERE id = 1");
            server.run(2, "COMMIT");
            if reads_after_the_commit {
                read(1);
            }
            server.run(1, "UPDATE items SET v = 100 WHERE id = 0");
            let error = server.try_run(1, "COMMIT").expect_err(&setup).to_string();
            assert!(error.contains("serialization conflict"), "{setup}: {error}");
            assert_eq!(server.ids(3, "id < 2 AND v < 2"), [0], "{setup}");
        }
    }
}

#[test]
fn serializable_transactions_without_a_circle_commit() {
    for on_disk in [false, true] {
        for rolled_back in [false, true] {
            let server = Server::start("HASH", on_disk);
            for connection in [1, 2] {
                server.run(connection, "BEGIN ISOLATION LEVEL SERIALIZABLE");
            }
            server.ids(2, "id < 2");
            server.run(2, "UPDATE items SET v = 100 WHERE id = 1");
            server.run(2, if rolled_back { "ROLLBACK" } else { "COMMIT" });
            assert_eq!(server.ids(1, "id < 2 AND v < 2"), [0, 1]);
            if rolled_back {
                server.run(1, "UPDATE items SET v = 100 WHERE id = 0");
            }
            // It only read, or the change of the other one is gone.
            server.run(1, "COMMIT");
        }
    }
}

#[test]
fn row_policies_and_tenancy_give_the_answer_of_a_full_read() {
    // Rows of `owner` 1, which is `org1`, with v = 5: 5, 65, 125, 185, 245.
    let first = [5, 65, 125, 185, 245];
    for (method, on_disk) in SETUPS {
        for tenancy in [false, true] {
            let server = Server::start(method, on_disk);
            let rules = if tenancy {
                vec!["ALTER TABLE items ENABLE TENANCY ON (org)"]
            } else {
                vec![
                    "CREATE POLICY own ON items FOR SELECT TO read USING (owner = 1)",
                    "CREATE POLICY every ON items FOR SELECT TO admin USING (id >= 0)",
                    "CREATE POLICY change ON items FOR UPDATE TO admin USING (id >= 0)",
                    "ALTER TABLE items ENABLE ROW LEVEL SECURITY",
                ]
            };
            for sql in rules {
                server.run(1, sql);
            }
            server.login.store(!tenancy, Ordering::Relaxed);
            if tenancy {
                set_current_tenant("org1".to_string());
            }
            let check = |step: &str, expected: &[i64]| {
                let setup = format!("{method}, on disk: {on_disk}, tenancy: {tenancy}: {step}");
                let (found, allowed) = server.with_value(1, 5);
                assert_eq!(found, expected, "{setup}");
                allowed
            };

            server.run(2, "BEGIN");
            assert_eq!(server.run(2, "UPDATE items SET v = 50 WHERE id = 5"), 1);
            server.run(1, "BEGIN");
            check("changed before", &first);
            server.run(2, "COMMIT");
            check("changed before and ended", &first);
            assert_eq!(server.run(2, "UPDATE items SET v = 5 WHERE id = 1"), 1);
            check("changed after", &first);
            if !tenancy {
                // One row becomes hidden, another one visible.
                server.run(2, "UPDATE items SET owner = 2 WHERE id = 65");
                server.run(2, "UPDATE items SET owner = 1 WHERE id = 35");
                check("another owner", &first);
            }
            server.run(1, "COMMIT");

            let now: &[i64] = if tenancy {
                &[1, 65, 125, 185, 245]
            } else {
                &[1, 35, 125, 185, 245]
            };
            server.run(1, "BEGIN");
            let allowed = check("a new transaction", now);
            assert!(
                allowed || tenancy,
                "{method}: the policy kept the index away"
            );
            assert_eq!(server.run(2, "UPDATE items SET v = 50 WHERE id = 125"), 1);
            assert!(!check("changed again", now));
            server.run(1, "COMMIT");
            clear_current_tenant();
        }
    }
}

/// Four connections, each with rows of its own to change, in random order.
/// Most steps stay with the connection of the step before, so that a
/// transaction often has the table for itself.
#[test]
fn random_transactions_get_the_answer_of_a_full_read() {
    let mut inside_by_index = 0;
    for (setup, (method, on_disk)) in SETUPS.into_iter().enumerate() {
        let server = Server::start(method, on_disk);
        let mut state = 0x9E37_79B9_7F4A_7C15_u64 ^ (setup as u64 + 1);
        let mut random = |below: u64| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            (state % below) as i64
        };
        let mut savepoints = [0; 5];
        let mut next_id = 10_000;
        let mut connection = 1;
        for step in 0..150 {
            if random(4) == 0 {
                connection = 1 + random(4) as u64;
            }
            let own = connection - 1;
            let open = server
                .runtime
                .connection_in_transaction(71_500 + connection);
            let (from, to) = (random(12), random(12));
            let saved = &mut savepoints[connection as usize];
            match random(16) {
                0..=2 if !open => {
                    *saved = 0;
                    let level = ["", " ISOLATION LEVEL READ COMMITTED"][random(2) as usize];
                    server.run(connection, &format!("BEGIN{level}"));
                }
                0 if open => {
                    server.run(connection, ["COMMIT", "ROLLBACK"][random(2) as usize]);
                }
                1 if open => {
                    server.run(connection, "SAVEPOINT s");
                    *saved += 1;
                }
                2 if open && *saved > 0 => {
                    if random(2) == 0 {
                        server.run(connection, "RELEASE SAVEPOINT s");
                        *saved -= 1;
                    } else {
                        server.run(connection, "ROLLBACK TO SAVEPOINT s");
                    }
                }
                3..=5 => {
                    next_id += 1;
                    let row = format!("({next_id}, {to}, {own})");
                    let sql = format!("INSERT INTO items (id, v, owner) VALUES {row}");
                    server.run(connection, &sql);
                }
                kind @ 6..=10 => {
                    let mine = |v: &str| format!("{v} = {from} AND owner = {own}");
                    let every = server.ids(connection, &mine("v + 0")).len() as u64;
                    let sql = if kind == 10 {
                        format!("DELETE FROM items WHERE {}", mine("v"))
                    } else {
                        format!("UPDATE items SET v = {to} WHERE {}", mine("v"))
                    };
                    assert_eq!(server.run(connection, &sql), every, "step {step}: {sql}");
                }
                11 if random(8) == 0 => server.checkpoint(),
                12 if !open && random(12) == 0 => {
                    server.run(connection, "DROP INDEX items_v ON items");
                    let sql = format!("CREATE INDEX items_v ON items (v) USING {method}");
                    server.run(connection, &sql);
                }
                _ => {}
            }
            for reader in [connection, 1 + random(4) as u64] {
                let allowed = server.with_value(reader, random(12)).1;
                let inside = server.runtime.connection_in_transaction(71_500 + reader);
                inside_by_index += usize::from(allowed && inside);
            }
        }
    }
    assert!(
        inside_by_index > 100,
        "only {inside_by_index} reads by index"
    );
}
