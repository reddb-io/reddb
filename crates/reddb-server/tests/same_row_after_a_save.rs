//! Two transactions change the same row, and a checkpoint moves versions of it
//! out of memory. No change may be lost without an error.
use reddb_server::replication::ReplicationConfig;
use reddb_server::runtime::mvcc::set_current_connection_id;
use reddb_server::{RedDBOptions, RedDBRuntime};

const FIRST: u64 = 1;
const SECOND: u64 = 2;
const SERVERS: [&str; 4] = ["default", "rows on disk", "rows in memory", "primary"];
const SAVES: [&str; 3] = ["never", "after the first COMMIT", "before the last COMMIT"];

/// Name, change of the first client, change of the second one.
const CHANGES: [(&str, &str, &str); 5] = [
    (
        "both add one",
        "UPDATE t SET n = n + 1 WHERE id = 1",
        "UPDATE t SET n = n + 1 WHERE id = 1",
    ),
    (
        "two columns",
        "UPDATE t SET a = 1 WHERE id = 1",
        "UPDATE t SET b = 1 WHERE id = 1",
    ),
    (
        "one value each",
        "UPDATE t SET n = 10 WHERE id = 1",
        "UPDATE t SET n = 20 WHERE id = 1",
    ),
    (
        "UPDATE, DELETE",
        "UPDATE t SET n = 10 WHERE id = 1",
        "DELETE FROM t WHERE id = 1",
    ),
    (
        "DELETE, UPDATE",
        "DELETE FROM t WHERE id = 1",
        "UPDATE t SET n = 20 WHERE id = 1",
    ),
];

fn open(directory: &tempfile::TempDir, server: &str) -> RedDBRuntime {
    let options = RedDBOptions::persistent(directory.path().join("data.rdb"));
    let options = match server {
        "rows on disk" => options
            .with_memory_budget(64 * 1024 * 1024)
            .with_bounded_disk_residency(true),
        "rows in memory" => options.with_bounded_disk_residency(false),
        "primary" => options.with_replication(ReplicationConfig::primary()),
        _ => options,
    };
    RedDBRuntime::with_options(options).expect("runtime")
}

fn on(runtime: &RedDBRuntime, client: u64, sql: &str) -> Result<(), String> {
    set_current_connection_id(client);
    let answer = runtime.execute_query(sql).map(drop);
    answer.map_err(|error| error.to_string().chars().take(100).collect())
}

/// `[n, a, b]` of every row with `id = 1`.
fn left(runtime: &RedDBRuntime) -> Vec<Vec<String>> {
    set_current_connection_id(3);
    let answer = runtime
        .execute_query("SELECT n, a, b FROM t WHERE id = 1")
        .expect("read");
    let rows = answer.result.records.iter();
    rows.map(|row| {
        let value = |name: &str| {
            row.get(name)
                .map_or("none".into(), |value| value.to_string())
        };
        ["n", "a", "b"].map(value).to_vec()
    })
    .collect()
}

/// What the row must be if the two clients kept these changes.
fn right(change: &str, first: bool, second: bool) -> Vec<Vec<String>> {
    let row = |n: i64, a: bool, b: bool| {
        vec![vec![
            n.to_string(),
            i64::from(a).to_string(),
            i64::from(b).to_string(),
        ]]
    };
    match (change, first, second) {
        ("both add one", _, _) => row(i64::from(first) + i64::from(second), false, false),
        ("two columns", a, b) => row(0, a, b),
        ("UPDATE, DELETE", _, true) | ("DELETE, UPDATE", true, _) => Vec::new(),
        ("one value each" | "DELETE, UPDATE", _, true) => row(20, false, false),
        ("one value each" | "UPDATE, DELETE", true, false) => row(10, false, false),
        _ => row(0, false, false),
    }
}

const KINDS: [(&str, &str, &str); 2] = [
    (
        "table",
        "CREATE TABLE t (id INTEGER PRIMARY KEY, n INTEGER, a INTEGER, b INTEGER)",
        "INSERT INTO t (id, n, a, b) VALUES (1, 0, 0, 0), (2, 0, 0, 0)",
    ),
    (
        "document",
        "CREATE DOCUMENT t",
        r#"INSERT INTO t DOCUMENT VALUES ({"id": 1, "n": 0, "a": 0, "b": 0}), ({"id": 2, "n": 0, "a": 0, "b": 0})"#,
    ),
];

fn filled(directory: &tempfile::TempDir, server: &str, kind: (&str, &str, &str)) -> RedDBRuntime {
    let runtime = open(directory, server);
    on(&runtime, FIRST, kind.1).expect(kind.1);
    on(&runtime, FIRST, kind.2).expect(kind.2);
    runtime.checkpoint().expect("checkpoint");
    runtime
}

#[test]
fn two_transactions_change_one_row() {
    let mut wrong = 0;
    for kind in KINDS {
        for server in SERVERS {
            for (change, first_sql, second_sql) in CHANGES {
                // `crossed`: both change the row before the first one commits.
                for crossed in [false, true] {
                    for save in SAVES {
                        let directory = tempfile::tempdir().expect("directory");
                        let runtime = filled(&directory, server, kind);
                        let save_now = |moment| {
                            if save == moment {
                                runtime.checkpoint().expect("checkpoint");
                            }
                        };
                        for client in [SECOND, FIRST] {
                            on(&runtime, client, "BEGIN").expect("BEGIN");
                            on(&runtime, client, "SELECT n FROM t WHERE id = 1").expect("read");
                        }
                        let end = |client, written: &Result<(), String>| {
                            let sql = if written.is_ok() {
                                "COMMIT"
                            } else {
                                "ROLLBACK"
                            };
                            on(&runtime, client, sql)
                        };
                        let early = crossed.then(|| on(&runtime, SECOND, second_sql));
                        let first = on(&runtime, FIRST, first_sql);
                        let first_end = end(FIRST, &first);
                        save_now("after the first COMMIT");
                        let second = early.unwrap_or_else(|| on(&runtime, SECOND, second_sql));
                        save_now("before the last COMMIT");
                        let second_end = end(SECOND, &second);
                        let kept = [
                            first.is_ok() && first_end.is_ok(),
                            second.is_ok() && second_end.is_ok(),
                        ];
                        let found = left(&runtime);
                        // Both saw the row unchanged, so only one may stay.
                        let good = found == right(change, kept[0], kept[1]) && kept != [true, true];
                        if !good {
                            wrong += 1;
                        }
                        println!(
                            "RESULT {}|{server}|{change}|crossed {crossed}|{save}|OK to first {}, to second {}|left {found:?}|{}",
                            kind.0, kept[0], kept[1], if good { "right" } else { "WRONG" }
                        );
                        if !good {
                            println!("ANSWERS {first:?} {first_end:?} {second:?} {second_end:?}");
                        }
                    }
                }
            }
        }
    }
    assert_eq!(wrong, 0);
}

#[test]
fn a_rollback_after_a_checkpoint_undoes_the_change() {
    let mut wrong = 0;
    for kind in KINDS {
        for server in SERVERS {
            for (change, _, sql) in CHANGES {
                let directory = tempfile::tempdir().expect("directory");
                let runtime = filled(&directory, server, kind);
                on(&runtime, SECOND, "BEGIN").expect("BEGIN");
                on(&runtime, SECOND, sql).expect(sql);
                runtime.checkpoint().expect("checkpoint");
                on(&runtime, SECOND, "ROLLBACK").expect("ROLLBACK");
                let found = left(&runtime);
                let again = on(&runtime, FIRST, "UPDATE t SET n = n + 5 WHERE id = 1");
                let after = left(&runtime);
                let row = |n: &str| vec![vec![n.to_string(), "0".into(), "0".into()]];
                let good = found == row("0") && again.is_ok() && after == row("5");
                if !good {
                    wrong += 1;
                }
                println!(
                    "RESULT ROLLBACK {}|{server}|{change}|left {found:?}|then {again:?} {after:?}|{}",
                    kind.0, if good { "right" } else { "WRONG" }
                );
            }
        }
    }
    assert_eq!(wrong, 0);
}

/// The second client reads, the first one changes two rows together and
/// commits, a checkpoint runs, and the second one goes on. `BEGIN` alone and
/// everything above READ COMMITTED promise one picture for the whole transaction.
#[test]
fn what_a_transaction_reads_after_a_checkpoint() {
    let mut wrong = 0;
    for kind in KINDS {
        for server in SERVERS {
            for level in [
                "",
                " ISOLATION LEVEL READ COMMITTED",
                " ISOLATION LEVEL REPEATABLE READ",
                " ISOLATION LEVEL SERIALIZABLE",
            ] {
                for save in [false, true] {
                    let directory = tempfile::tempdir().expect("directory");
                    let runtime = filled(&directory, server, kind);
                    let read = |client: u64, id: u8| {
                        set_current_connection_id(client);
                        let sql = format!("SELECT n FROM t WHERE id = {id}");
                        match runtime.execute_query(&sql) {
                            Ok(found) => {
                                let rows = found.result.records.iter();
                                rows.map(|row| {
                                    row.get("n").map_or("none".into(), |n| n.to_string())
                                })
                                .collect::<Vec<_>>()
                                .join("+")
                            }
                            Err(error) => error.to_string(),
                        }
                    };
                    let sum = |client: u64| {
                        set_current_connection_id(client);
                        let found = runtime.execute_query("SELECT SUM(n) AS s FROM t");
                        found.map_or_else(
                            |error| error.to_string(),
                            |found| {
                                found
                                    .result
                                    .records
                                    .first()
                                    .and_then(|row| row.get("s"))
                                    .map_or("none".into(), |s| s.to_string())
                            },
                        )
                    };
                    on(&runtime, SECOND, &format!("BEGIN{level}")).expect("BEGIN");
                    let before = read(SECOND, 1);
                    on(&runtime, FIRST, "BEGIN").expect("BEGIN");
                    on(&runtime, FIRST, "UPDATE t SET n = 1 WHERE id = 1").expect("one");
                    on(&runtime, FIRST, "UPDATE t SET n = 1 WHERE id = 2").expect("two");
                    on(&runtime, FIRST, "COMMIT").expect("COMMIT");
                    if save {
                        runtime.checkpoint().expect("checkpoint");
                    }
                    let (again, other, all) = (read(SECOND, 1), read(SECOND, 2), sum(SECOND));
                    let written = on(&runtime, SECOND, "UPDATE t SET n = n + 1 WHERE id = 1");
                    let (own, other_after) = (read(SECOND, 1), read(SECOND, 2));
                    let end = on(
                        &runtime,
                        SECOND,
                        if written.is_ok() {
                            "COMMIT"
                        } else {
                            "ROLLBACK"
                        },
                    );
                    let last = format!("{}, {}", read(3, 1), read(3, 2));
                    let one_picture = !level.contains("COMMITTED");
                    let good = before == "0"
                        && (!one_picture
                            || (again == "0"
                                && other == "0"
                                && all.trim_end_matches(".0") == "0"
                                && other_after == "0"
                                && !(written.is_ok() && end.is_ok())));
                    if !good {
                        wrong += 1;
                    }
                    println!(
                        "RESULT READ {}|{server}|BEGIN{level}|checkpoint {save}|row 1: {before}, then {again}|row 2: {other}|sum {all}|UPDATE {written:?}|row 1: {own}, row 2: {other_after}|COMMIT {end:?}|at the end {last}|{}",
                        kind.0, if good { "right" } else { "WRONG" }
                    );
                }
            }
        }
    }
    assert_eq!(wrong, 0);
}
