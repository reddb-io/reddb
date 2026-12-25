//! A row that a client has locked with `SELECT … FOR UPDATE` stops who wants to
//! change it, and nobody else: least of all the client that has it.

use crate::application::entity::{DeleteEntityInput, PatchEntityInput};
use crate::application::ports::RuntimeEntityPort;
use crate::runtime::mvcc::set_current_connection_id;
use crate::{RedDBOptions, RedDBRuntime};
use reddb_types::Value;
use std::sync::mpsc;
use std::time::{Duration, Instant};

const LONG: Duration = Duration::from_secs(30);
/// Long enough for a statement that doesn't wait for a locked row. Such a wait
/// ends after five seconds.
const SHORT: Duration = Duration::from_secs(2);
/// Time for a statement of another thread to arrive at the locked row.
const ARRIVAL: Duration = Duration::from_millis(300);
const LAST: i64 = 2_400;

/// `t` with the rows 1 to [`LAST`], `n` equal to `id`; two parents `p` with a
/// child `c` each; `u` with one row for a joined `UPDATE`.
fn tables() -> RedDBRuntime {
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
    let rows: Vec<String> = (1..=LAST).map(|id| format!("({id}, {id}, 'a')")).collect();
    for sql in [
        "CREATE TABLE t (id INT PRIMARY KEY, n INT, v TEXT)",
        &format!("INSERT INTO t (id, n, v) VALUES {}", rows.join(", ")),
        "CREATE TABLE u (id INT PRIMARY KEY)",
        "INSERT INTO u (id) VALUES (1)",
        "CREATE TABLE p (id INT PRIMARY KEY)",
        "INSERT INTO p (id) VALUES (1), (2)",
        "CREATE TABLE c (id INT PRIMARY KEY, n INT, parent INT, FOREIGN KEY (parent) REFERENCES p (id) ON DELETE CASCADE)",
        "INSERT INTO c (id, n, parent) VALUES (1, 0, 1), (2, 0, 2)",
    ] {
        ok(&runtime, 1, sql);
    }
    runtime
}

/// Runs `sql` as the client `client`. Returns the number of rows, or the error.
fn run(runtime: &RedDBRuntime, client: u64, sql: &str) -> Result<u64, String> {
    set_current_connection_id(client);
    let answer = runtime
        .execute_query(sql)
        .map_err(|error| error.to_string())?;
    Ok(if answer.statement_type == "select" {
        answer.result.records.len() as u64
    } else {
        answer.affected_rows
    })
}

fn ok(runtime: &RedDBRuntime, client: u64, sql: &str) -> u64 {
    run(runtime, client, sql).unwrap_or_else(|error| panic!("client {client}: {sql}: {error}"))
}

/// `SELECT … FOR UPDATE`, which comes over the PostgreSQL protocol only.
fn lock(runtime: &RedDBRuntime, client: u64, sql: &str, nowait: bool) -> Result<usize, String> {
    set_current_connection_id(client);
    let query = reddb_rql::modes::parse_multi(sql).expect("query");
    runtime
        .select_for_update(&query, None, nowait)
        .map(|answer| answer.result.records.len())
        .map_err(|error| error.to_string())
}

/// What the waiting client does.
#[derive(Clone, Copy, Debug)]
enum Write {
    Sql(&'static str),
    /// An `UPDATE` with the key as a parameter.
    Bound(&'static str),
    /// A statement in a transaction of its own.
    InTransaction(&'static str),
    /// The same as an HTTP or gRPC client sends for a row by its id.
    Patch,
    Remove,
}

fn write(runtime: &RedDBRuntime, client: u64, what: Write) -> Result<(), String> {
    set_current_connection_id(client);
    let collection = "t".to_string();
    let first_row = || {
        let rows = runtime.db().store().get_collection("t").expect("t");
        let found = rows.query_all(|row| {
            let id = row.data.as_row().and_then(|row| row.get_field("id"));
            matches!(id, Some(Value::BigInt(1) | Value::Integer(1)))
        });
        found.first().expect("row 1").logical_id()
    };
    match what {
        Write::Sql(sql) => run(runtime, client, sql).map(drop),
        Write::Bound(sql) => runtime
            .execute_query_with_params(sql, &[Value::Integer(1)])
            .map(drop)
            .map_err(|error| error.to_string()),
        Write::InTransaction(sql) => {
            ok(runtime, client, "BEGIN ISOLATION LEVEL READ COMMITTED");
            let answer = run(runtime, client, sql);
            let end = if answer.is_ok() { "COMMIT" } else { "ROLLBACK" };
            run(runtime, client, end)?;
            answer.map(drop)
        }
        Write::Patch => runtime
            .patch_entity(PatchEntityInput {
                collection,
                id: first_row(),
                payload: crate::json!({"fields": crate::json!({"v": "b"})}),
                operations: Vec::new(),
            })
            .map(drop)
            .map_err(|error| error.to_string()),
        Write::Remove => runtime
            .delete_entity(DeleteEntityInput {
                collection,
                id: first_row(),
            })
            .map(drop)
            .map_err(|error| error.to_string()),
    }
}

/// Client 2 locks a row, client 3 wants to change it. Client 2 then changes
/// other rows of the table and the row itself, in ways that need the locks of
/// the whole table, while client 4 changes many rows at once.
#[test]
fn the_owner_of_a_locked_row_does_not_wait_for_who_wants_it() {
    let row = "SELECT * FROM t WHERE id = 1";
    let gone = "SELECT id FROM t WHERE id = 1";
    let changed = "SELECT id FROM t WHERE id = 1 AND v = 'b' AND n = 2";
    let added = "SELECT id FROM t WHERE id = 1 AND n = 102";
    let cases = [
        (row, Write::Sql("UPDATE t SET n = n + 100 WHERE id = 1"), added, 1),
        (row, Write::Bound("UPDATE t SET n = n + 100 WHERE id = $1"), added, 1),
        (row, Write::Sql("UPDATE t SET n = n + 100 WHERE id < 2"), added, 1),
        (row, Write::Sql("UPDATE t SET v = 'b' WHERE id < 1000"), changed, 1),
        (row, Write::Sql("UPDATE t SET v = 'b' FROM u WHERE u.id = t.id"), changed, 1),
        (
            row,
            Write::Sql("INSERT INTO t (id, n, v) VALUES (1, 0, 'c') ON CONFLICT (id) DO UPDATE SET v = 'b'"),
            changed,
            1,
        ),
        (
            row,
            Write::Sql("INSERT INTO t (id, n, v) VALUES (2, 0, 'c'), (1, 0, 'c') ON CONFLICT (id) DO UPDATE SET v = 'b'"),
            changed,
            1,
        ),
        (row, Write::Sql("DELETE FROM t WHERE id = 1"), gone, 0),
        (row, Write::Sql("DELETE FROM t WHERE id < 1000"), gone, 0),
        (row, Write::InTransaction("UPDATE t SET v = 'b' WHERE id = 1"), changed, 1),
        (row, Write::InTransaction("UPDATE t SET n = n + 100 WHERE id = 1"), added, 1),
        (row, Write::InTransaction("DELETE FROM t WHERE id = 1"), gone, 0),
        (row, Write::Patch, changed, 1),
        (row, Write::Remove, gone, 0),
        (
            "SELECT * FROM c WHERE id = 1",
            Write::Sql("DELETE FROM p WHERE id = 1"),
            "SELECT id FROM c WHERE id = 1",
            0,
        ),
    ];
    for (locked, what, after, rows) in cases {
        let runtime = tables();
        ok(&runtime, 2, "BEGIN");
        assert_eq!(lock(&runtime, 2, locked, false), Ok(1));
        let (done, is_done) = mpsc::channel();
        std::thread::scope(|scope| {
            let runtime = &runtime;
            scope.spawn(move || done.send(write(runtime, 3, what)).expect("test waits"));
            let early = is_done.recv_timeout(ARRIVAL);
            assert!(early.is_err(), "{what:?} did not wait: {early:?}");
            let others = scope.spawn(move || {
                let started = Instant::now();
                ok(
                    runtime,
                    4,
                    "UPDATE t SET v = 'c' WHERE n > 1100 AND n < 1900",
                );
                started.elapsed()
            });
            for sql in [
                "DELETE FROM t WHERE n = 2300",
                "UPDATE t SET v = 'c' WHERE n = 2200",
                "UPDATE c SET n = n + 1 WHERE id = 2",
                "UPDATE t SET n = n + 1 WHERE id = 1",
            ] {
                let started = Instant::now();
                assert_eq!(ok(runtime, 2, sql), 1, "{what:?}: {sql}");
                let took = started.elapsed();
                assert!(took < SHORT, "{what:?}: {sql} took {took:?}");
            }
            let took = others.join().expect("client 4");
            assert!(took < SHORT, "{what:?}: client 4 took {took:?}");
            ok(runtime, 2, "COMMIT");
            let answer = is_done.recv_timeout(LONG).expect("the row is free");
            // `COMMIT` still refuses a change of a row that somebody else has
            // changed since `BEGIN`, also with READ COMMITTED (B-1025).
            let refused = matches!(what, Write::InTransaction(_))
                && matches!(&answer, Err(error) if error.contains("serialization conflict"));
            if !refused {
                assert_eq!(answer, Ok(()), "{what:?}");
                assert_eq!(ok(runtime, 1, after), rows, "{what:?}: {after}");
            }
        });
        // Nobody holds a row any more.
        let all = lock(&runtime, 1, "SELECT * FROM t WHERE id < 10", true);
        assert!(all.is_ok(), "{what:?}: {all:?}");
    }
}

/// A `DELETE` of more rows than one batch, in a transaction. The locked row is
/// in the second batch, so the first must not be gone already.
#[test]
fn a_delete_in_batches_waits_before_its_first_batch() {
    let runtime = tables();
    ok(&runtime, 2, "BEGIN");
    let last = format!("SELECT * FROM t WHERE id = {LAST}");
    assert_eq!(lock(&runtime, 2, &last, false), Ok(1));
    std::thread::scope(|scope| {
        let runtime = &runtime;
        let delete = scope.spawn(move || {
            ok(runtime, 3, "BEGIN ISOLATION LEVEL READ COMMITTED");
            let rows = ok(runtime, 3, "DELETE FROM t WHERE id > 0");
            // As above: the other client has changed one of them.
            let committed = run(runtime, 3, "COMMIT");
            (rows, committed.is_ok())
        });
        std::thread::sleep(ARRIVAL);
        let started = Instant::now();
        assert_eq!(ok(runtime, 2, "UPDATE t SET v = 'c' WHERE n = 7"), 1);
        let took = started.elapsed();
        assert!(took < SHORT, "{took:?}");
        ok(runtime, 2, "COMMIT");
        let (rows, committed) = delete.join().expect("client 3");
        assert_eq!(rows, LAST as u64);
        let left = if committed { 0 } else { rows };
        assert_eq!(ok(runtime, 1, "SELECT id FROM t"), left);
    });
}

/// Every `UPDATE` in a transaction keeps its rows from a locking read, also one
/// with constants only.
#[test]
fn an_open_update_keeps_its_row_from_a_locking_read() {
    let runtime = tables();
    let row = "SELECT * FROM t WHERE id = 1";
    for sql in [
        "UPDATE t SET v = 'b' WHERE id = 1",
        "UPDATE t SET n = n + 1 WHERE id = 1",
        "DELETE FROM t WHERE id = 1",
    ] {
        ok(&runtime, 2, "BEGIN");
        assert_eq!(ok(&runtime, 2, sql), 1);
        let started = Instant::now();
        let error = lock(&runtime, 3, row, true).expect_err(sql);
        assert!(
            error.contains("could not obtain row lock"),
            "{sql}: {error}"
        );
        assert!(started.elapsed() < SHORT, "{sql}: NOWAIT has waited");
        ok(&runtime, 2, "ROLLBACK");
        assert_eq!(lock(&runtime, 3, row, true), Ok(1), "{sql}");
    }
}

/// A row that stays locked: the waits of a statement end together after five
/// seconds, also when it waits a second time for another row.
#[test]
fn a_wait_ends_with_an_error() {
    let runtime = tables();
    for client in [2, 5] {
        ok(&runtime, client, "BEGIN");
        let row = format!("SELECT * FROM t WHERE id = {client}");
        assert_eq!(lock(&runtime, client, &row, false), Ok(1));
    }
    let started = Instant::now();
    let error = run(&runtime, 3, "UPDATE t SET n = 0 WHERE id < 10").expect_err("locked");
    assert!(error.contains("could not obtain row lock"), "{error}");
    let took = started.elapsed();
    assert!(
        took > Duration::from_secs(4) && took < Duration::from_secs(9),
        "{took:?}"
    );
    for client in [2, 5] {
        ok(&runtime, client, "COMMIT");
    }
    assert_eq!(ok(&runtime, 3, "UPDATE t SET n = 0 WHERE id < 10"), 9);
}

/// 48 clients add to one row. Half of them lock it first, the others change it
/// at once, by its key or after a search. Nobody waits in a circle, and every
/// confirmed change counts.
#[test]
fn forty_eight_clients_change_one_row_in_both_orders() {
    const CLIENTS: u64 = 48;
    const ROUNDS: u64 = 5;
    let runtime = tables();
    let (report, answers) = mpsc::channel::<Result<(), String>>();
    std::thread::scope(|scope| {
        for client in 10..10 + CLIENTS {
            let runtime = &runtime;
            let report = report.clone();
            scope.spawn(move || {
                for _ in 0..ROUNDS {
                    let answer = match client % 4 {
                        0 => run(runtime, client, "UPDATE t SET n = n + 1 WHERE id = 1").map(drop),
                        1 => run(runtime, client, "UPDATE t SET n = n + 1 WHERE id < 2").map(drop),
                        _ => {
                            ok(runtime, client, "BEGIN ISOLATION LEVEL READ COMMITTED");
                            let add = "UPDATE t SET n = n + 1 WHERE id = 1";
                            let answer =
                                lock(runtime, client, "SELECT * FROM t WHERE id = 1", false)
                                    .and_then(|_| run(runtime, client, add))
                                    .and_then(|_| run(runtime, client, "COMMIT"));
                            if answer.is_err() {
                                let _ = run(runtime, client, "ROLLBACK");
                            }
                            answer.map(drop)
                        }
                    };
                    report.send(answer).expect("test reads");
                }
            });
        }
    });
    drop(report);
    let answers: Vec<_> = answers.iter().collect();
    let added = answers.iter().filter(|answer| answer.is_ok()).count() as i64;
    println!("{added} of {} changes", answers.len());
    for error in answers.iter().filter_map(|answer| answer.as_ref().err()) {
        assert!(!error.contains("could not obtain row lock"), "{error}");
    }
    assert!(added > 0);
    let sum = format!("SELECT id FROM t WHERE id = 1 AND n = {}", 1 + added);
    assert_eq!(ok(&runtime, 1, &sum), 1, "{added} changes are confirmed");
}
