//! What an UPDATE or DELETE does that waited for an ALTER TABLE (B-1192).

use std::time::{Duration, Instant};

use super::lock_manager::LockMode;
use super::locking::{LockerGuard, Resource};
use super::masking::tests::as_user;
use super::mvcc::set_current_connection_id;
use super::statement_frame::BEFORE_THE_LOCK;
use super::*;
use crate::auth::enforcement_mode::PolicyEnforcementMode;
use crate::auth::policies::Policy;
use crate::auth::store::PrincipalRef;
use crate::auth::{AuthConfig, AuthStore, Role, UserId};
use crate::RedDBOptions;

fn run(runtime: &RedDBRuntime, sql: &str) -> RuntimeQueryResult {
    let result = runtime.execute_query(sql);
    result.unwrap_or_else(|error| panic!("{sql}: {error}"))
}

fn table(mode: &str) -> RedDBRuntime {
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
    for sql in [
        &format!("CREATE TABLE t (id INTEGER PRIMARY KEY, old INTEGER, mark INTEGER) {mode}"),
        "INSERT INTO t (id, old, mark) VALUES (1, 1, 0), (2, 1, 0), (3, 1, 0)",
    ] {
        run(&runtime, sql);
    }
    runtime
}

fn rows(runtime: &RedDBRuntime) -> Vec<String> {
    let found = run(runtime, "SELECT id, mark FROM t ORDER BY id").result;
    let row = |record: &UnifiedRecord| {
        ["id", "mark"].map(|name| record.get(name).map_or("-".into(), |v| v.to_string()))
    };
    found.records.iter().map(|r| row(r).join(" ")).collect()
}

/// Run `sql` while another connection makes `changes` between its checks and
/// its lock. For the statement that is the same as a wait for them.
fn run_beside(
    runtime: &RedDBRuntime,
    sql: &str,
    values: &[Value],
    changes: &'static [&'static str],
) -> Result<u64, String> {
    let other = runtime.clone();
    BEFORE_THE_LOCK.set(Some(Box::new(move || {
        let change = move || changes.iter().for_each(|sql| drop(run(&other, sql)));
        std::thread::spawn(change).join().expect("the change");
    })));
    let result = if values.is_empty() {
        runtime.execute_query(sql)
    } else {
        runtime.execute_query_with_params(sql, values)
    };
    assert!(
        BEFORE_THE_LOCK.take().is_none(),
        "{sql} did not come to its lock"
    );
    result
        .map(|result| result.affected_rows)
        .map_err(|error| error.to_string())
}

/// `old` is 1 in every row, so none of these conditions accepts a row, before
/// the change or after it.
#[test]
fn a_write_that_waited_changes_no_other_row() {
    let changes: [&'static [&'static str]; 5] = [
        &["ALTER TABLE t DROP COLUMN old"],
        &["ALTER TABLE t RENAME COLUMN old TO new"],
        &[
            "ALTER TABLE t DROP COLUMN old",
            "ALTER TABLE t ADD COLUMN old TEXT DEFAULT '1'",
        ],
        &[
            "ALTER TABLE t DROP COLUMN old",
            "ALTER TABLE t ADD COLUMN old INTEGER",
        ],
        &[
            "DROP TABLE t",
            "CREATE TABLE t (id INTEGER PRIMARY KEY, old INTEGER, mark INTEGER)",
            "INSERT INTO t (id, mark) VALUES (1, 0), (2, 0), (3, 0)",
        ],
    ];
    let mut wrong = Vec::new();
    for mode in ["", "STRICT", "WITH (schema_mode = 'dynamic')"] {
        for change in changes {
            for (condition, values) in [
                ("NOT (old = 1)", &[][..]),
                ("old <> 1", &[]),
                ("old NOT IN (1)", &[]),
                ("old IS NULL", &[]),
                ("COALESCE(old, 0) = 0", &[]),
                ("NOT (old = $1)", &[Value::Integer(1)]),
                ("COALESCE(old, $1) = $1", &[Value::Integer(0)]),
            ] {
                for write in ["DELETE FROM t WHERE", "UPDATE t SET mark = 1 WHERE"] {
                    let runtime = table(mode);
                    let before = rows(&runtime);
                    let sql = format!("{write} {condition}");
                    let answer = run_beside(&runtime, &sql, values, change);
                    let after = rows(&runtime);
                    if after != before {
                        wrong.push(format!("{mode} {change:?} {sql}: {answer:?} {after:?}"));
                    }
                }
            }
        }
    }
    assert!(
        wrong.is_empty(),
        "{} wrong:\n{}",
        wrong.len(),
        wrong.join("\n")
    );
}

/// Without a column that is gone, the statement runs as ever. (A condition such
/// as `id = 2` alone goes another way, without a wait.)
#[test]
fn a_write_that_waited_still_changes_its_own_rows() {
    let runtime = table("");
    let sql = "UPDATE t SET mark = 5 WHERE id + 0 = 2";
    let answer = run_beside(&runtime, sql, &[], &["ALTER TABLE t DROP COLUMN old"]);
    assert_eq!(answer, Ok(1));
    let sql = "DELETE FROM t WHERE id + 0 IN ($1, $2)";
    let ids = [Value::Integer(1), Value::Integer(7)];
    let answer = run_beside(&runtime, sql, &ids, &["ALTER TABLE t ADD COLUMN more TEXT"]);
    assert_eq!(answer, Ok(1));
    assert_eq!(rows(&runtime), ["2 5", "3 0"]);
}

/// Rows can have a field that the table doesn't declare.
#[test]
fn a_field_that_nobody_declared_is_lost_too() {
    for mode in ["", "WITH (schema_mode = 'dynamic')"] {
        for condition in ["NOT (extra = 1)", "extra IS NULL"] {
            let runtime = table(mode);
            run(&runtime, "UPDATE t SET extra = 1");
            let sql = format!("DELETE FROM t WHERE {condition}");
            let answer = run_beside(&runtime, &sql, &[], &["ALTER TABLE t DROP COLUMN extra"]);
            assert_eq!(rows(&runtime).len(), 3, "{mode} {sql}: {answer:?}");
            let error = answer.expect_err("the field is gone");
            assert!(error.contains("unknown column 'extra'"), "{sql}: {error}");
        }
    }
}

/// The text of the statement names only the view.
#[test]
fn a_view_can_name_the_lost_column() {
    const VIEW: &str = "CREATE VIEW v AS SELECT id FROM u WHERE NOT (gone = 1)";
    let changes: [&'static [&'static str]; 2] = [
        &["DROP VIEW v", "ALTER TABLE u DROP COLUMN gone", VIEW],
        &["ALTER TABLE u RENAME COLUMN gone TO other"],
    ];
    for change in changes {
        // The second view only has a `*`.
        for view in ["v", "outer_view"] {
            let runtime = table("");
            run(&runtime, "CREATE TABLE u (id INTEGER, gone INTEGER)");
            run(&runtime, "INSERT INTO u (id, gone) VALUES (1, 1), (2, 1)");
            run(&runtime, VIEW);
            run(&runtime, "CREATE VIEW outer_view AS SELECT * FROM v");
            let sql = format!("DELETE FROM t WHERE id IN (SELECT id FROM {view})");
            let answer = run_beside(&runtime, &sql, &[], change);
            assert_eq!(rows(&runtime).len(), 3, "{change:?} {sql}: {answer:?}");
            let error = answer.expect_err("u.gone is gone");
            assert!(error.contains("a table behind a view"), "{error}");
            assert!(!error.contains("gone") && !error.contains("'u'"), "{error}");
        }
    }
}

/// `clerk` can't see `u`, and `keeper` can't see `v`.
fn two_people(runtime: &RedDBRuntime) {
    let store = Arc::new(AuthStore::new(AuthConfig::default()));
    for (user, hidden) in [("clerk", "table:u"), ("keeper", "table:v")] {
        store.create_user(user, "p", Role::Write).expect("user");
        let policy = format!(
            r#"{{"id":"{user}","version":1,"statements":[
                {{"effect":"allow","actions":["*"],"resources":["*"]}},
                {{"effect":"deny","actions":["*"],"resources":["{hidden}"]}}]}}"#
        );
        let policy = Policy::from_json_str(&policy).expect("policy");
        store.put_policy(policy).expect("stored");
        store
            .attach_policy(PrincipalRef::User(UserId::platform(user)), user)
            .expect("attached");
    }
    store.set_enforcement_mode(PolicyEnforcementMode::PolicyOnly);
    runtime.set_auth_store(store);
}

/// An error says no more names than the statement or its sender knows.
#[test]
fn the_errors_name_only_what_the_caller_knows() {
    let runtime = table("");
    for sql in [
        "CREATE TABLE u (id INTEGER, gone INTEGER)",
        "INSERT INTO u (id, gone) VALUES (1, 1), (2, 1)",
        "CREATE VIEW v AS SELECT id FROM u WHERE NOT (gone = 1)",
    ] {
        run(&runtime, sql);
    }
    two_people(&runtime);

    let error = as_user("keeper", Role::Write, || {
        runtime.execute_query("ALTER TABLE u DROP COLUMN gone")
    })
    .expect_err("a view names it")
    .to_string();
    assert!(
        error.contains("used by a view that you may not see"),
        "{error}"
    );
    assert!(!error.contains("'v'"), "{error}");
    run(&runtime, "CREATE VIEW w AS SELECT gone FROM u");
    let error = as_user("keeper", Role::Write, || {
        runtime.execute_query("ALTER TABLE u DROP COLUMN gone")
    })
    .expect_err("two views name it")
    .to_string();
    assert!(error.contains("used by the view 'w'"), "{error}");

    let answer = as_user("clerk", Role::Write, || {
        run_beside(
            &runtime,
            "DELETE FROM t WHERE id IN (SELECT id FROM v)",
            &[],
            &["ALTER TABLE u RENAME COLUMN gone TO other"],
        )
    });
    assert_eq!(rows(&runtime).len(), 3, "{answer:?}");
    let error = answer.expect_err("a column is gone");
    assert!(error.contains("a table behind a view"), "{error}");
    assert!(!error.contains("gone") && !error.contains("'u'"), "{error}");
}

#[test]
fn the_second_table_of_a_write_can_lose_the_column() {
    for write in [
        "DELETE FROM t USING u WHERE t.id = u.id AND NOT (u.gone = 1)",
        "UPDATE t SET mark = 1 FROM u WHERE t.id = u.id AND NOT (u.gone = 1)",
    ] {
        let runtime = table("");
        run(&runtime, "CREATE TABLE u (id INTEGER, gone INTEGER)");
        run(&runtime, "INSERT INTO u (id, gone) VALUES (1, 1), (2, 1)");
        let answer = run_beside(&runtime, write, &[], &["ALTER TABLE u DROP COLUMN gone"]);
        let error = answer.expect_err("u.gone is gone");
        assert!(error.contains("'gone' in table 'u'"), "{write}: {error}");
        assert_eq!(rows(&runtime), ["1 0", "2 0", "3 0"], "{write}");
    }
}

/// The column of a table that the statement only reads counts too.
#[test]
fn a_write_names_a_lost_column_of_another_table() {
    let runtime = table("");
    run(&runtime, "CREATE TABLE u (id INTEGER, gone INTEGER)");
    run(&runtime, "INSERT INTO u (id, gone) VALUES (1, 1), (2, 1)");
    let answer = run_beside(
        &runtime,
        "DELETE FROM t WHERE id IN (SELECT id FROM u WHERE NOT (gone = 1))",
        &[],
        &["ALTER TABLE u DROP COLUMN gone"],
    );
    let error = answer.expect_err("u.gone is gone");
    assert!(
        error.contains("unknown column 'gone' in table 'u'"),
        "{error}"
    );
    assert_eq!(rows(&runtime).len(), 3);
}

/// Two connections, without a hook: the ALTER TABLE holds the lock of the
/// table, and the write waits for it.
#[test]
fn a_write_waits_for_an_alter_table_of_another_connection() {
    for write in ["DELETE FROM t WHERE", "UPDATE t SET mark = 1 WHERE"] {
        let runtime = table("");
        let locks = || runtime.inner.lock_manager.stats();
        let reach = |what: &str, reached: &dyn Fn() -> bool| {
            let start = Instant::now();
            while !reached() {
                assert!(start.elapsed() < Duration::from_secs(20), "{what}");
                std::thread::sleep(Duration::from_millis(2));
            }
        };
        let send = |connection: u64, sql: String| {
            let runtime = runtime.clone();
            std::thread::spawn(move || {
                set_current_connection_id(connection);
                runtime
                    .execute_query(&sql)
                    .map(|result| result.affected_rows)
                    .map_err(|error| error.to_string())
            })
        };
        // The ALTER TABLE takes the lock of the table first, and stops here.
        let topology = runtime.index_store_ref().collection_topology_lock("t");
        let stop = topology.write();
        let waiting = locks().waiting;
        let alter = send(1_192_001, "ALTER TABLE t DROP COLUMN old".into());
        reach("the ALTER TABLE has its locks", &|| {
            let mut look = LockerGuard::new(runtime.inner.lock_manager.clone());
            let table = Resource::Collection("t".into());
            look.acquire_within(table, LockMode::IntentShared, Duration::from_millis(1))
                .is_err()
        });
        let write = send(1_192_002, format!("{write} NOT (old = 1)"));
        reach("the write waits", &|| locks().waiting == waiting + 1);
        drop(stop);
        alter.join().expect("the thread").expect("ALTER TABLE");
        let error = write.join().expect("the thread").expect_err("old is gone");
        assert!(
            error.contains("unknown column 'old' in table 't'"),
            "{error}"
        );
        assert_eq!(rows(&runtime), ["1 0", "2 0", "3 0"]);
    }
}

/// A write that meets a locked row gives up its locks, waits for the row and
/// starts again. The table can change in between.
#[test]
fn a_write_that_waited_for_a_locked_row_keeps_to_its_columns_too() {
    const DROP: &str = "ALTER TABLE t DROP COLUMN old";
    const ADD: &str = "ALTER TABLE t ADD COLUMN old INTEGER";
    let both: [&'static [&'static str]; 2] = [&[DROP], &[DROP, ADD]];
    for changes in both {
        for write in ["DELETE FROM t WHERE", "UPDATE t SET mark = 1 WHERE"] {
            let runtime = table("");
            // The only row that the write wants.
            run(&runtime, "UPDATE t SET old = 2 WHERE id = 1");
            set_current_connection_id(1_192_010);
            run(&runtime, "BEGIN");
            let row = "SELECT * FROM t WHERE id = 1";
            let row = reddb_rql::modes::parse_multi(row).expect("query");
            let locked = runtime.select_for_update(&row, None, false);
            assert_eq!(locked.expect("the row").result.records.len(), 1);

            let writer = runtime.clone();
            let sql = format!("{write} NOT (old = 1)");
            let answer = std::thread::spawn(move || {
                set_current_connection_id(1_192_011);
                let answer = writer.execute_query(&sql);
                answer
                    .map(|answer| answer.affected_rows)
                    .map_err(|error| error.to_string())
            });
            // Time to arrive at the row.
            std::thread::sleep(Duration::from_millis(300));
            assert!(!answer.is_finished(), "{write} waits for the row");
            let other = runtime.clone();
            std::thread::spawn(move || {
                set_current_connection_id(1_192_012);
                changes.iter().for_each(|sql| drop(run(&other, sql)));
            })
            .join()
            .expect("the change");
            assert!(!answer.is_finished(), "{write} still waits for the row");
            run(&runtime, "COMMIT");
            let answer = answer.join().expect("the write");
            assert_eq!(
                rows(&runtime),
                ["1 0", "2 0", "3 0"],
                "{changes:?} {write}: {answer:?}"
            );
            let error = answer.expect_err("old is gone");
            assert!(error.contains("unknown column 'old'"), "{write}: {error}");
        }
    }
}

/// A time series is a collection that can be made again too.
#[test]
fn a_write_to_a_new_time_series_with_the_old_name_is_refused() {
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
    run(&runtime, "CREATE TIMESERIES s");
    let answer = run_beside(
        &runtime,
        "DELETE FROM s WHERE NOT (value = 1)",
        &[],
        &["DROP TIMESERIES s", "CREATE TIMESERIES s"],
    );
    let error = answer.expect_err("another time series");
    assert!(error.contains("dropped and created again"), "{error}");
}
