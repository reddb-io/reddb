//! Two transactions change the same row, and a checkpoint moves versions of it
//! out of memory. No change may be lost without an error.
use reddb_server::replication::ReplicationConfig;
use reddb_server::runtime::mvcc::set_current_connection_id;
use reddb_server::{RedDBOptions, RedDBRuntime};

const FIRST: u64 = 1;
const SECOND: u64 = 2;
const SERVERS: [&str; 3] = ["default", "rows in memory", "primary"];
const SAVES: [&str; 3] = ["never", "after the first COMMIT", "before the last COMMIT"];

/// What two clients do to the row `[n, a, b] = [0, 0, 0]`, and what is left if
/// only one of them is kept. A deleted row is `None`.
struct Change {
    name: &'static str,
    first: &'static [&'static str],
    second: &'static str,
    only_first: Option<[i64; 3]>,
    only_second: Option<[i64; 3]>,
}

const ADD: &str = "UPDATE t SET n = n + 1 WHERE id = 1";
const DELETE: &str = "DELETE FROM t WHERE id = 1";
const CHANGES: [Change; 9] = [
    Change {
        name: "adds and sets a",
        first: &["UPDATE t SET n = n + 1, a = 10 WHERE id = 1"],
        second: "UPDATE t SET n = n + 1, a = 20 WHERE id = 1",
        only_first: Some([1, 10, 0]),
        only_second: Some([1, 20, 0]),
    },
    Change {
        name: "one adds, one sets a",
        first: &[ADD],
        second: "UPDATE t SET a = 20 WHERE id = 1",
        only_first: Some([1, 0, 0]),
        only_second: Some([0, 20, 0]),
    },
    Change {
        name: "one sets a, one adds and sets a",
        first: &["UPDATE t SET a = 10 WHERE id = 1"],
        second: "UPDATE t SET n = n + 1, a = 20 WHERE id = 1",
        only_first: Some([0, 10, 0]),
        only_second: Some([1, 20, 0]),
    },
    Change {
        name: "both set a",
        first: &["UPDATE t SET a = 10 WHERE id = 1"],
        second: "UPDATE t SET a = 20 WHERE id = 1",
        only_first: Some([0, 10, 0]),
        only_second: Some([0, 20, 0]),
    },
    Change {
        name: "both add",
        first: &[ADD],
        second: ADD,
        only_first: Some([1, 0, 0]),
        only_second: Some([1, 0, 0]),
    },
    Change {
        name: "one adds twice, one adds",
        first: &[ADD, ADD],
        second: ADD,
        only_first: Some([2, 0, 0]),
        only_second: Some([1, 0, 0]),
    },
    Change {
        name: "one sets a, one deletes",
        first: &["UPDATE t SET a = 10 WHERE id = 1"],
        second: DELETE,
        only_first: Some([0, 10, 0]),
        only_second: None,
    },
    Change {
        name: "one deletes, one adds",
        first: &[DELETE],
        second: ADD,
        only_first: None,
        only_second: Some([1, 0, 0]),
    },
    Change {
        name: "both delete",
        first: &[DELETE],
        second: DELETE,
        only_first: None,
        only_second: None,
    },
];

fn open(directory: &tempfile::TempDir, server: &str) -> RedDBRuntime {
    let options = RedDBOptions::persistent(directory.path().join("data.rdb"));
    let options = match server {
        "rows in memory" => options.with_bounded_disk_residency(false),
        "primary" => options.with_replication(ReplicationConfig::primary()),
        _ => options,
    };
    RedDBRuntime::with_options(options).expect("runtime")
}

fn on(runtime: &RedDBRuntime, client: u64, sql: &str) -> Result<(), String> {
    changed(runtime, client, sql).map(drop)
}

/// How many rows the client was told that it changed.
fn changed(runtime: &RedDBRuntime, client: u64, sql: &str) -> Result<u64, String> {
    set_current_connection_id(client);
    let answer = runtime
        .execute_query(sql)
        .map(|answer| answer.affected_rows);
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

fn rows(row: Option<[i64; 3]>) -> Vec<Vec<String>> {
    row.into_iter()
        .map(|row| row.iter().map(ToString::to_string).collect())
        .collect()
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

fn two_transactions_change_one_row(server: &str) {
    let mut wrong = 0;
    for kind in KINDS {
        for change in &CHANGES {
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
                    let end = |client, written: bool| {
                        let sql = if written { "COMMIT" } else { "ROLLBACK" };
                        on(&runtime, client, sql)
                    };
                    let early = crossed.then(|| changed(&runtime, SECOND, change.second));
                    let first = change
                        .first
                        .iter()
                        .try_for_each(|sql| on(&runtime, FIRST, sql));
                    let first_end = end(FIRST, first.is_ok());
                    save_now("after the first COMMIT");
                    let second = early.unwrap_or_else(|| changed(&runtime, SECOND, change.second));
                    save_now("before the last COMMIT");
                    let second_end = end(SECOND, second.is_ok());
                    let kept = [
                        first.is_ok() && first_end.is_ok(),
                        second.as_ref().is_ok_and(|rows| *rows > 0) && second_end.is_ok(),
                    ];
                    let found = left(&runtime);
                    // Both saw the row unchanged, so only one may stay.
                    let good = match kept {
                        [true, false] => found == rows(change.only_first),
                        [false, true] => found == rows(change.only_second),
                        _ => false,
                    };
                    if !good {
                        wrong += 1;
                    }
                    println!(
                            "RESULT {}|{server}|{}|crossed {crossed}|{save}|OK to first {}, to second {} {second:?}|left {found:?}|{}",
                            kind.0, change.name, kept[0], kept[1], if good { "right" } else { "WRONG" }
                        );
                    if !good {
                        println!("ANSWERS {first:?} {first_end:?} {second:?} {second_end:?}");
                    }
                }
            }
        }
    }
    assert_eq!(wrong, 0);
}

#[test]
fn the_second_writer_is_refused_with_rows_on_disk() {
    two_transactions_change_one_row("default");
}

#[test]
fn the_second_writer_is_refused_with_rows_in_memory() {
    two_transactions_change_one_row("rows in memory");
}

#[test]
fn the_second_writer_is_refused_on_a_primary() {
    two_transactions_change_one_row("primary");
}

/// A checkpoint and a cleanup, twice, with other changes in between: enough of
/// them that the server forgets who changed which row.
#[test]
fn a_transaction_that_stays_open_still_knows_who_came_first() {
    for kind in KINDS {
        for server in SERVERS {
            for many in [false, true] {
                let directory = tempfile::tempdir().expect("directory");
                let runtime = filled(&directory, server, kind);
                let ok = |client: u64, sql: &str| {
                    on(&runtime, client, sql).unwrap_or_else(|error| panic!("{sql}: {error}"));
                };
                for start in (100..5_100).step_by(500) {
                    let row = |id: u64| match kind.0 {
                        "table" => format!("({id}, 0, 0, 0)"),
                        _ => format!(r#"({{"id": {id}, "n": 0, "a": 0, "b": 0}})"#),
                    };
                    let rows: Vec<_> = (start..start + 500).map(row).collect();
                    let (into, _) = kind.2.split_once("VALUES").expect("VALUES");
                    ok(3, &format!("{into} VALUES {}", rows.join(", ")));
                }
                for client in [SECOND, 4] {
                    ok(client, "BEGIN");
                    ok(client, "SELECT n FROM t WHERE id = 1");
                }
                ok(FIRST, ADD);
                for _ in 0..2 {
                    if many {
                        ok(FIRST, "UPDATE t SET b = b + 1 WHERE id >= 100");
                    }
                    runtime.checkpoint().expect("checkpoint");
                    ok(FIRST, "VACUUM t");
                }
                let case = format!("{}, {server}, many {many}", kind.0);
                // Nobody else changed row 2.
                ok(4, "UPDATE t SET a = 5 WHERE id = 2");
                ok(4, "COMMIT");
                let written = on(&runtime, SECOND, ADD);
                let end = written
                    .clone()
                    .and_then(|()| on(&runtime, SECOND, "COMMIT"));
                let _ = on(&runtime, SECOND, "ROLLBACK");
                println!(
                    "RESULT OPEN {case}: {written:?} {end:?} {:?}",
                    left(&runtime)
                );
                assert!(end.is_err(), "{case}: both changes were confirmed");
                assert_eq!(left(&runtime), rows(Some([1, 0, 0])), "{case}");
            }
        }
    }
}

/// A third client marks the row on top of the second one and stays open, before
/// or after the `COMMIT` of the first one.
#[test]
fn a_third_writer_hides_nobody() {
    for kind in KINDS {
        for server in SERVERS {
            for save in ["never", "before the third", "before the last COMMIT"] {
                for (third, third_ends) in [
                    (ADD, None),
                    (DELETE, None),
                    (ADD, Some("ROLLBACK")),
                    (DELETE, Some("ROLLBACK")),
                ] {
                    for commit in ["never", "after the third", "before the third"] {
                        let between = commit != "never";
                        let case = format!(
                            "{}, {server}, save {save}, third {third} {third_ends:?}, first COMMIT {commit}",
                            kind.0
                        );
                        let directory = tempfile::tempdir().expect("directory");
                        let runtime = filled(&directory, server, kind);
                        let ok = |client: u64, sql: &str| {
                            on(&runtime, client, sql)
                                .unwrap_or_else(|error| panic!("{case}: {sql}: {error}"));
                        };
                        for client in [SECOND, 4] {
                            ok(client, "BEGIN");
                            ok(client, "SELECT n FROM t WHERE id = 1");
                        }
                        ok(SECOND, "UPDATE t SET a = 20 WHERE id = 1");
                        if between {
                            ok(FIRST, "BEGIN");
                            ok(FIRST, "UPDATE t SET a = 10 WHERE id = 1");
                        }
                        if commit == "before the third" {
                            ok(FIRST, "COMMIT");
                        }
                        if save == "before the third" {
                            runtime.checkpoint().expect("checkpoint");
                        }
                        let third = on(&runtime, 4, third);
                        if commit == "after the third" {
                            ok(FIRST, "COMMIT");
                        }
                        if let Some(end) = third_ends {
                            ok(4, end);
                        }
                        if save == "before the last COMMIT" {
                            runtime.checkpoint().expect("checkpoint");
                        }
                        let end = on(&runtime, SECOND, "COMMIT");
                        println!(
                            "RESULT THREE {case}: {third:?} {end:?} {:?}",
                            left(&runtime)
                        );
                        assert_eq!(end.is_ok(), !between, "{case}: {end:?}");
                        let expected = rows(Some([0, if between { 10 } else { 20 }, 0]));
                        assert_eq!(left(&runtime), expected, "{case}");
                        // The third one came last in both cases.
                        if third.is_ok() && third_ends.is_none() {
                            assert!(on(&runtime, 4, "COMMIT").is_err(), "{case}");
                            assert_eq!(left(&runtime), expected, "{case}, at the end");
                        }
                    }
                }
            }
        }
    }
}

/// What must still be confirmed, with and without a checkpoint.
#[test]
fn who_did_not_come_second_is_not_refused() {
    for kind in KINDS {
        for server in SERVERS {
            for save in [false, true] {
                let directory = tempfile::tempdir().expect("directory");
                let runtime = filled(&directory, server, kind);
                let ok = |client: u64, sql: &str| {
                    on(&runtime, client, sql).unwrap_or_else(|error| {
                        panic!("{}, {server}, {save}: {sql}: {error}", kind.0)
                    });
                };
                // The first writer takes back its change of the row.
                for (undo, second, then) in [
                    ("ROLLBACK TO SAVEPOINT s", ADD, Some([1, 0, 0])),
                    ("ROLLBACK", ADD, Some([2, 0, 0])),
                    ("ROLLBACK", DELETE, None),
                ] {
                    for crossed in [false, true] {
                        let directory = tempfile::tempdir().expect("directory");
                        let runtime = filled(&directory, server, kind);
                        let ok = |client: u64, sql: &str| {
                            on(&runtime, client, sql).unwrap_or_else(|error| {
                                panic!(
                                    "{}, {server}, {save}, {undo}, {crossed}: {sql}: {error}",
                                    kind.0
                                )
                            });
                        };
                        if then == Some([2, 0, 0]) {
                            ok(3, ADD);
                        }
                        ok(SECOND, "BEGIN");
                        ok(SECOND, "SELECT n FROM t WHERE id = 1");
                        ok(FIRST, "BEGIN");
                        ok(FIRST, "SAVEPOINT s");
                        if crossed {
                            ok(SECOND, second);
                        }
                        ok(FIRST, "UPDATE t SET a = 7 WHERE id = 1");
                        ok(FIRST, undo);
                        if undo != "ROLLBACK" {
                            ok(FIRST, "UPDATE t SET a = 7 WHERE id = 2");
                            ok(FIRST, "COMMIT");
                        }
                        if save {
                            runtime.checkpoint().expect("checkpoint");
                        }
                        if !crossed {
                            ok(SECOND, second);
                        }
                        ok(SECOND, "COMMIT");
                        assert_eq!(
                            left(&runtime),
                            rows(then),
                            "{}, {server}, {save}, {undo}, {crossed}, {second}",
                            kind.0
                        );
                    }
                }
                // A message that came after BEGIN is for whoever takes it.
                ok(3, "CREATE QUEUE jobs");
                ok(SECOND, "BEGIN");
                ok(SECOND, "SELECT n FROM t WHERE id = 1");
                ok(3, "QUEUE PUSH jobs 'one'");
                if save {
                    runtime.checkpoint().expect("checkpoint");
                }
                ok(SECOND, "QUEUE POP jobs");
                ok(SECOND, "COMMIT");
            }
        }
    }
}

/// What a client that did not know of the TRUNCATE changed does not come back.
#[test]
fn a_truncated_table_stays_empty() {
    for server in SERVERS {
        for save in [false, true] {
            for second in [ADD, "UPDATE t SET a = 20 WHERE id = 1"] {
                let directory = tempfile::tempdir().expect("directory");
                let runtime = filled(&directory, server, KINDS[0]);
                let ok = |client: u64, sql: &str| {
                    on(&runtime, client, sql).unwrap_or_else(|error| panic!("{sql}: {error}"));
                };
                ok(SECOND, "BEGIN");
                ok(SECOND, second);
                let truncated = on(&runtime, FIRST, "TRUNCATE TABLE t");
                if save {
                    runtime.checkpoint().expect("checkpoint");
                }
                let end = on(&runtime, SECOND, "COMMIT");
                let found = left(&runtime);
                println!(
                    "RESULT TRUNCATE {server}|{save}|{second}|{truncated:?}|{end:?}|{found:?}"
                );
                assert!(truncated.is_err() || end.is_err() && found.is_empty());
            }
        }
    }
}

/// A copy of the files is what a killed server leaves.
#[test]
fn a_start_after_a_kill_finds_one_version() {
    for kind in KINDS {
        for change in &CHANGES {
            for end in ["COMMIT", "ROLLBACK"] {
                let directory = tempfile::tempdir().expect("directory");
                let runtime = filled(&directory, "default", kind);
                let ok = |client: u64, sql: &str| {
                    on(&runtime, client, sql).unwrap_or_else(|error| panic!("{sql}: {error}"));
                };
                ok(SECOND, "BEGIN");
                ok(SECOND, "SELECT n FROM t WHERE id = 1");
                for sql in change.first {
                    ok(FIRST, sql);
                }
                runtime.checkpoint().expect("checkpoint");
                let written = on(&runtime, SECOND, change.second);
                runtime.checkpoint().expect("checkpoint");
                let end = written.and_then(|()| on(&runtime, SECOND, end));
                let copy = tempfile::tempdir().expect("directory");
                copy_files(directory.path(), copy.path());
                let started = open(&copy, "default");
                let case = format!("{}, {}, {end:?}", kind.0, change.name);
                assert_eq!(left(&runtime), rows(change.only_first), "{case}");
                assert_eq!(left(&started), rows(change.only_first), "{case}, started");
            }
        }
    }
}

fn copy_files(from: &std::path::Path, to: &std::path::Path) {
    for entry in std::fs::read_dir(from).expect("directory") {
        let entry = entry.expect("entry");
        let to = to.join(entry.file_name());
        if entry.file_type().expect("type").is_dir() {
            std::fs::create_dir_all(&to).expect("directory");
            copy_files(&entry.path(), &to);
        } else {
            std::fs::copy(entry.path(), &to).expect("copy");
        }
    }
}

/// COMMIT knows the answer without reading the rows it changed.
#[test]
fn a_commit_reads_no_page_of_its_rows() {
    use reddb_engine::storage::scan_metrics;
    let count: usize = std::env::var("REDDB_TEST_ROWS")
        .ok()
        .and_then(|count| count.parse().ok())
        .unwrap_or(10_000);
    for server in SERVERS {
        // A primary has a limit for the changes of one transaction.
        let count = if server == "primary" {
            count.min(10_000)
        } else {
            count
        };
        let directory = tempfile::tempdir().expect("directory");
        let runtime = filled(&directory, server, KINDS[0]);
        for start in (100..100 + count).step_by(1_000) {
            let rows: Vec<_> = (start..start + 1_000)
                .map(|id| format!("({id}, 0, 0, 0)"))
                .collect();
            let sql = format!("INSERT INTO t (id, n, a, b) VALUES {}", rows.join(", "));
            on(&runtime, FIRST, &sql).expect("INSERT");
        }
        for (what, sql) in [
            ("one row", ADD),
            ("all rows", "UPDATE t SET n = n + 1 WHERE id >= 100"),
        ] {
            for save in [false, true] {
                runtime.checkpoint().expect("checkpoint");
                on(&runtime, SECOND, "BEGIN").expect("BEGIN");
                let (_, statement) =
                    scan_metrics::capture(|| on(&runtime, SECOND, sql).expect(sql));
                if save {
                    runtime.checkpoint().expect("checkpoint");
                }
                let begin = std::time::Instant::now();
                let (_, commit) = scan_metrics::capture(|| {
                    on(&runtime, SECOND, "COMMIT").expect("COMMIT");
                });
                let took = begin.elapsed();
                println!(
                    "RESULT PAGES {server}|{what} of {count}|checkpoint before COMMIT {save}|UPDATE {}|COMMIT {} in {took:?}",
                    statement.logical_page_reads, commit.logical_page_reads
                );
                assert!(commit.logical_page_reads < 50, "{server}, {what}, {save}");
            }
        }
    }
}

#[test]
fn a_rollback_after_a_checkpoint_undoes_the_change() {
    let mut wrong = 0;
    for kind in KINDS {
        for server in SERVERS {
            for (change, sql) in CHANGES
                .iter()
                .take(7)
                .map(|change| (change.name, change.second))
            {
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
/// everything above READ COMMITTED promise one picture for the whole
/// transaction, and every level refuses the second writer of a row.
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
                        && !(written.is_ok() && end.is_ok())
                        && last == "1, 1"
                        && (!one_picture
                            || (again == "0"
                                && other == "0"
                                && all.trim_end_matches(".0") == "0"
                                && other_after == "0"));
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
