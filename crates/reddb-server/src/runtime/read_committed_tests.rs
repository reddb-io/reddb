//! A `COMMIT` under `READ COMMITTED` refuses what others have changed since
//! the statement that made the change, not since `BEGIN` (B-1025).

use crate::runtime::mvcc::set_current_connection_id;
use crate::{RedDBOptions, RedDBRuntime};
use reddb_types::Value;

const LEVEL: &str = "BEGIN ISOLATION LEVEL READ COMMITTED";
const N: &str = "SELECT n FROM t WHERE id = 1";
const KEY: &str = "KV GET settings.a";
const NEW_KEY: &str = "KV GET settings.b";

fn run(runtime: &RedDBRuntime, client: u64, sql: &str) -> Result<Vec<String>, String> {
    set_current_connection_id(client);
    let answer = runtime.execute_query(sql).map_err(|e| e.to_string())?;
    let column = if sql == N { "n" } else { "value" };
    let values = answer.result.records.iter().filter_map(|row| {
        Some(match row.get(column)? {
            Value::Integer(n) | Value::BigInt(n) => n.to_string(),
            Value::Text(text) => text.to_string(),
            other => format!("{other:?}"),
        })
    });
    Ok(values.collect())
}

fn ok(runtime: &RedDBRuntime, client: u64, sql: &str) -> Vec<String> {
    run(runtime, client, sql).unwrap_or_else(|error| panic!("{sql}: {error}"))
}

fn refused(answer: Result<Vec<String>, String>, what: &str) {
    let error = answer.expect_err(what);
    assert!(error.contains("serialization conflict"), "{what}: {error}");
}

fn tables() -> RedDBRuntime {
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
    for sql in [
        "CREATE TABLE t (id INT PRIMARY KEY, n INT)",
        "CREATE INDEX t_n ON t (n)",
        "INSERT INTO t (id, n) VALUES (1, 1), (2, 1)",
        "CREATE KV settings",
        "KV PUT settings.a = 1",
    ] {
        ok(&runtime, 1, sql);
    }
    runtime
}

#[test]
fn a_statement_changes_what_others_have_committed_before_it() {
    let other = &["UPDATE t SET n = 10 WHERE id = 1"][..];
    let again = &[
        "DELETE FROM t WHERE id = 1",
        "INSERT INTO t (id, n) VALUES (1, 20)",
    ][..];
    // What the other client commits, the statement, where to look and what is
    // there afterwards.
    let cases: [(&[&str], &str, &str, &[&str]); 9] = [
        (other, "UPDATE t SET n = n + 1 WHERE id = 1", N, &["11"]),
        (other, "UPDATE t SET n = 5 WHERE id = 1", N, &["5"]),
        (other, "UPDATE t SET n = n + 1 WHERE n = 10", N, &["11"]),
        (other, "UPDATE t SET n = n + 1", N, &["11"]),
        (other, "DELETE FROM t WHERE id = 1", N, &[]),
        (again, "UPDATE t SET n = n + 1 WHERE id = 1", N, &["21"]),
        (again, "DELETE FROM t WHERE id < 2", N, &[]),
        (
            &["KV PUT settings.a = 2"],
            "KV PUT settings.a = 3",
            KEY,
            &["3"],
        ),
        (
            &["KV PUT settings.b = 2"],
            "KV PUT settings.b = 3",
            NEW_KEY,
            &["3"],
        ),
    ];
    for (others, statement, look, expected) in cases {
        for in_transaction in [false, true] {
            for savepoint in [false, true] {
                let what = format!("{others:?}, {statement}, {in_transaction}, {savepoint}");
                let runtime = tables();
                ok(&runtime, 2, LEVEL);
                ok(&runtime, 2, look);
                if in_transaction {
                    ok(&runtime, 3, "BEGIN");
                }
                for sql in others {
                    ok(&runtime, 3, sql);
                }
                if in_transaction {
                    ok(&runtime, 3, "COMMIT");
                }
                if savepoint {
                    // The first try is taken back, the second one counts.
                    ok(&runtime, 2, "SAVEPOINT s");
                    ok(&runtime, 2, statement);
                    ok(&runtime, 2, "ROLLBACK TO SAVEPOINT s");
                }
                ok(&runtime, 2, statement);
                let commit = run(&runtime, 2, "COMMIT");
                assert!(commit.is_ok(), "{what}: {commit:?}");
                assert_eq!(ok(&runtime, 4, look), expected, "{what}");
            }
        }
    }
}

#[test]
fn a_snapshot_still_refuses_what_others_have_changed_since_begin() {
    for level in ["BEGIN", "BEGIN ISOLATION LEVEL SERIALIZABLE"] {
        for (other, statement, look, expected) in [
            (
                "UPDATE t SET n = 10 WHERE id = 1",
                "UPDATE t SET n = 5 WHERE id = 1",
                N,
                "10",
            ),
            (
                "UPDATE t SET n = 10 WHERE id = 1",
                "DELETE FROM t WHERE id = 1",
                N,
                "10",
            ),
            ("KV PUT settings.a = 2", "KV PUT settings.a = 3", KEY, "2"),
        ] {
            let runtime = tables();
            ok(&runtime, 2, level);
            ok(&runtime, 2, look);
            ok(&runtime, 3, other);
            let answer = run(&runtime, 2, statement).and_then(|_| run(&runtime, 2, "COMMIT"));
            refused(answer, statement);
            assert_eq!(ok(&runtime, 4, look), [expected], "{level}, {statement}");
        }
    }
}

/// Nobody may lose the change that another client commits between a statement
/// and its `COMMIT`, whatever the transaction does after that.
#[test]
fn a_change_after_the_statement_is_still_refused() {
    for (statement, other, look, expected) in [
        (
            "UPDATE t SET n = n + 1 WHERE id = 1",
            "UPDATE t SET n = 50 WHERE id = 1",
            N,
            "50",
        ),
        (
            "DELETE FROM t WHERE id = 1",
            "UPDATE t SET n = 50 WHERE id = 1",
            N,
            "50",
        ),
        (
            "KV PUT settings.b = 3",
            "KV PUT settings.b = 50",
            NEW_KEY,
            "50",
        ),
    ] {
        for afterwards in [None, Some("UPDATE t SET n = n + 1 WHERE id = 2")] {
            let runtime = tables();
            // It begins first, so that it does not see the change of client 2.
            ok(&runtime, 3, "BEGIN");
            ok(&runtime, 3, look);
            ok(&runtime, 2, LEVEL);
            ok(&runtime, 2, statement);
            ok(&runtime, 3, other);
            ok(&runtime, 3, "COMMIT");
            if let Some(sql) = afterwards {
                ok(&runtime, 2, sql);
            }
            refused(run(&runtime, 2, "COMMIT"), statement);
            assert_eq!(ok(&runtime, 4, look), [expected], "{statement}");
        }
    }
}

/// Every confirmed change is in the sum, and no other.
#[test]
fn clients_that_count_in_one_row_lose_nothing() {
    const CLIENTS: u64 = 6;
    const EACH: usize = 40;
    let runtime = tables();
    let refusals: usize = std::thread::scope(|scope| {
        let clients: Vec<_> = (0..CLIENTS)
            .map(|client| {
                let runtime = &runtime;
                scope.spawn(move || {
                    let client = 100 + client;
                    let (mut done, mut refusals) = (0, 0);
                    while done < EACH {
                        ok(runtime, client, LEVEL);
                        let answer = run(runtime, client, "UPDATE t SET n = n + 1 WHERE id = 1")
                            .and_then(|_| run(runtime, client, "COMMIT"));
                        match answer {
                            Ok(_) => done += 1,
                            Err(error) => {
                                assert!(error.contains("serialization conflict"), "{error}");
                                // Nothing is left to undo after a failed COMMIT.
                                let _ = run(runtime, client, "ROLLBACK");
                                refusals += 1;
                                assert!(refusals < 100_000, "no progress");
                            }
                        }
                    }
                    refusals
                })
            })
            .collect();
        clients
            .into_iter()
            .map(|client| client.join().expect("client"))
            .sum()
    });
    println!("{refusals} refusals");
    let expected = 1 + CLIENTS as usize * EACH;
    assert_eq!(ok(&runtime, 1, N), [expected.to_string()]);
}
