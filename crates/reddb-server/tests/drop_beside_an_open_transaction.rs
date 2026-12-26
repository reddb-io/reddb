//! A transaction has changed a table when another client drops it, empties it or
//! makes a new table with its name. After a stop without a checkpoint the
//! database must be as it was before the stop. A new table must not have rows
//! that the transaction gave to the old one.
use std::path::Path;

use reddb_server::replication::ReplicationConfig;
use reddb_server::runtime::mvcc::set_current_connection_id;
use reddb_server::{RedDBOptions, RedDBRuntime};

const FIRST: u64 = 1;
const SECOND: u64 = 2;

const WRITES: [(&str, &str); 3] = [
    ("insert", "INSERT INTO t (id, n) VALUES (99, 99)"),
    ("update", "UPDATE t SET n = 77 WHERE id = 1"),
    ("delete", "DELETE FROM t WHERE id = 1"),
];
const DROP: &str = "DROP TABLE t";
const CHANGES: [(&str, &[&str]); 4] = [
    ("drop", &[DROP]),
    ("truncate", &["TRUNCATE TABLE t"]),
    (
        "drop, create",
        &[DROP, "CREATE TABLE t (id INT PRIMARY KEY, n INT)"],
    ),
    (
        "drop, create with a foreign key",
        &[
            DROP,
            "CREATE TABLE t (id INT PRIMARY KEY, n INT, FOREIGN KEY (n) REFERENCES parents (id))",
        ],
    ),
];

fn open(path: &Path, primary: bool) -> Result<RedDBRuntime, String> {
    let mut options = RedDBOptions::persistent(path).with_auto_checkpoint(0);
    if primary {
        options = options.with_replication(ReplicationConfig::primary());
    }
    RedDBRuntime::with_options(options).map_err(|error| error.to_string())
}

fn on(runtime: &RedDBRuntime, client: u64, sql: &str) -> String {
    set_current_connection_id(client);
    match runtime.execute_query(sql) {
        Ok(_) => "ok".into(),
        Err(error) => error.to_string().chars().take(110).collect(),
    }
}

/// The rows of `t`, or the error of the read.
fn rows(runtime: &RedDBRuntime) -> String {
    set_current_connection_id(3);
    match runtime.execute_query("SELECT id, n FROM t ORDER BY id") {
        Ok(answer) => {
            let rows: Vec<String> = answer
                .result
                .records
                .iter()
                .map(|row| {
                    let field = |name| {
                        row.get(name)
                            .map_or("missing".into(), |value| value.display_string())
                    };
                    format!("({}, {})", field("id"), field("n"))
                })
                .collect();
            format!("[{}]", rows.join(" "))
        }
        Err(_) => "no table".into(),
    }
}

/// Opens a copy of the files as they are now: the end of the process, without
/// another checkpoint.
fn stopped_and_opened(
    runtime: RedDBRuntime,
    directory: &Path,
    primary: bool,
) -> Result<RedDBRuntime, String> {
    std::mem::forget(runtime);
    let copy = directory.join("after");
    copy_directory(directory, &copy);
    open(&copy.join("t.rdb"), primary)
}

fn copy_directory(from: &Path, to: &Path) {
    let files: Vec<_> = std::fs::read_dir(from)
        .expect("files")
        .map(|file| file.expect("file"))
        .collect();
    std::fs::create_dir(to).expect("directory");
    for file in files {
        let target = to.join(file.file_name());
        if file.file_type().expect("type").is_dir() {
            copy_directory(&file.path(), &target);
        } else {
            std::fs::copy(file.path(), target).expect("copy");
        }
    }
}

#[test]
fn a_stop_after_a_drop_beside_an_open_transaction_changes_nothing() {
    let mut wrong = Vec::new();
    for (primary, reads_first) in [(false, false), (true, false), (false, true), (true, true)] {
        for (write_name, write) in WRITES {
            for (change_name, change) in CHANGES {
                let directory = tempfile::tempdir().expect("directory");
                let runtime = open(&directory.path().join("t.rdb"), primary).expect("runtime");
                for sql in [
                    "CREATE TABLE parents (id INT PRIMARY KEY)",
                    "CREATE TABLE t (id INT PRIMARY KEY, n INT)",
                    "INSERT INTO t (id, n) VALUES (1, 1), (2, 2)",
                ] {
                    assert_eq!(on(&runtime, SECOND, sql), "ok", "{sql}");
                }
                runtime.checkpoint().expect("checkpoint");
                let mut answers = vec![on(&runtime, FIRST, "BEGIN")];
                let read = "SELECT id, n FROM t ORDER BY id";
                answers.push(on(&runtime, FIRST, if reads_first { read } else { write }));
                for sql in change {
                    answers.push(on(&runtime, SECOND, sql));
                }
                if reads_first {
                    answers.push(on(&runtime, FIRST, write));
                }
                answers.push(on(&runtime, FIRST, "COMMIT"));
                let before = rows(&runtime);
                let after = match stopped_and_opened(runtime, directory.path(), primary) {
                    Ok(runtime) => rows(&runtime),
                    Err(error) => format!("the start failed: {error}"),
                };
                // The transaction wrote to the old table, before the change.
                let moved = !reads_first && change.len() == 2 && before != "[]";
                let line = format!(
                    "primary {primary}, reads first {reads_first}, {write_name}, {change_name}: {answers:?}; before the stop {before}, after the start {after}"
                );
                println!(
                    "RESULT DROP {} {line}",
                    match (moved, before == after) {
                        (true, _) => "WRONG BEFORE THE STOP",
                        (_, false) => "WRONG AFTER THE START",
                        _ => "same",
                    }
                );
                if moved || before != after {
                    wrong.push(line);
                }
            }
        }
    }
    assert!(
        wrong.is_empty(),
        "{} of 48 cases:\n{}",
        wrong.len(),
        wrong.join("\n")
    );
}
