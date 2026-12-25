//! Calls without SQL that name a row by its id: change it, remove it. They
//! have to do what an `UPDATE` or a `DELETE` of the same row does.

use crate::application::entity::{DeleteEntityInput, PatchEntityInput};
use crate::application::ports::RuntimeEntityPort;
use crate::runtime::mvcc::set_current_connection_id;
use crate::storage::EntityId;
use crate::{RedDBOptions, RedDBRuntime};
use std::path::Path;

fn open(path: &Path) -> RedDBRuntime {
    RedDBRuntime::with_options(
        RedDBOptions::persistent(path)
            .with_durability_mode(crate::api::DurabilityMode::WalDurableGrouped),
    )
    .expect("open")
}

/// The server as a kill at this moment would leave it.
fn killed(directory: &Path) -> (tempfile::TempDir, RedDBRuntime) {
    let copy = tempfile::tempdir().expect("copy");
    let mut folders = vec![(directory.to_path_buf(), copy.path().to_path_buf())];
    while let Some((from, to)) = folders.pop() {
        std::fs::create_dir_all(&to).expect("folder");
        for file in std::fs::read_dir(&from).expect("files") {
            let file = file.expect("file");
            let to = to.join(file.file_name());
            if file.file_type().expect("type").is_dir() {
                folders.push((file.path(), to));
            } else {
                std::fs::copy(file.path(), to).expect("copy a file");
            }
        }
    }
    let runtime = open(&copy.path().join("rows.rdb"));
    (copy, runtime)
}

fn run(
    runtime: &RedDBRuntime,
    client: u64,
    sql: &str,
) -> Result<crate::runtime::RuntimeQueryResult, String> {
    set_current_connection_id(client);
    runtime.invalidate_result_cache();
    runtime
        .execute_query(sql)
        .map_err(|error| error.to_string())
}

/// The rows that `client` sees. A read through an index has to agree with the
/// full read; if not, the difference is in the answer.
fn rows(runtime: &RedDBRuntime, client: u64) -> String {
    let read = |condition: &str| {
        let sql = format!("SELECT id, v, n FROM d{condition}");
        let answer = run(runtime, client, &sql).unwrap_or_else(|error| panic!("{sql}: {error}"));
        let mut rows: Vec<String> = answer
            .result
            .records
            .iter()
            .map(|row| {
                ["id", "v", "n"]
                    .map(|name| {
                        row.get(name)
                            .map_or("?".to_string(), |value| value.plain_text())
                    })
                    .join(" ")
            })
            .collect();
        rows.sort();
        rows
    };
    let all = read("");
    let mut answer = all.join(", ");
    for (condition, column, value) in [
        (" WHERE id = 2", 0, "2"),
        (" WHERE v = 'old'", 1, "old"),
        (" WHERE v = 'x'", 1, "x"),
    ] {
        let mut wanted = all.clone();
        wanted.retain(|row| row.split(' ').nth(column) == Some(value));
        let found = read(condition);
        if found != wanted {
            answer += &format!("; but{condition}: {}", found.join(", "));
        }
    }
    answer
}

const CHANGE: &str = "UPDATE d SET n = 7 WHERE id = 2";
const AGAIN: &str = "UPDATE d SET n = 9 WHERE id = 2";
const DELETE: &str = "DELETE FROM d WHERE id = 2";
/// The call by row id.
const CALL: &str = "call";
const CHECKPOINT: &str = "checkpoint";
/// Row 1, which nobody touches.
const OTHER: &str = "1 old 0";

/// Whether the call was done, whether all else was, and row 2 after it if the
/// call is a change of `v` to `x`, and if it is a removal.
type Allowed = (bool, bool, &'static str, &'static str);

struct Case {
    name: &'static str,
    /// Client and statement.
    steps: &'static [(u64, &'static str)],
    allowed: &'static [Allowed],
}

const CASES: &[Case] = &[
    Case {
        name: "a row nobody changed",
        steps: &[(1, CALL)],
        allowed: &[(true, true, "2 x 0", "")],
    },
    Case {
        name: "after an UPDATE",
        steps: &[(2, CHANGE), (1, CALL)],
        allowed: &[(true, true, "2 x 7", "")],
    },
    Case {
        name: "after two UPDATEs",
        steps: &[(2, CHANGE), (2, AGAIN), (1, CALL)],
        allowed: &[(true, true, "2 x 9", "")],
    },
    Case {
        name: "after an UPDATE and a checkpoint",
        steps: &[(2, CHANGE), (2, CHECKPOINT), (1, CALL)],
        allowed: &[(true, true, "2 x 7", "")],
    },
    Case {
        name: "in a transaction that ends with ROLLBACK",
        steps: &[(1, "BEGIN"), (1, CALL), (1, "ROLLBACK")],
        allowed: &[(true, true, "2 old 0", "2 old 0")],
    },
    Case {
        name: "after an UPDATE in a transaction that ends with ROLLBACK",
        steps: &[(1, "BEGIN"), (1, CHANGE), (1, CALL), (1, "ROLLBACK")],
        allowed: &[(true, true, "2 old 0", "2 old 0")],
    },
    Case {
        name: "in a transaction that ends with COMMIT",
        steps: &[(1, "BEGIN"), (1, CALL), (1, "COMMIT")],
        allowed: &[(true, true, "2 x 0", "")],
    },
    Case {
        name: "after an UPDATE in a transaction that ends with COMMIT",
        steps: &[(1, "BEGIN"), (1, CHANGE), (1, CALL), (1, "COMMIT")],
        allowed: &[(true, true, "2 x 7", "")],
    },
    Case {
        name: "beside an open UPDATE that ends with COMMIT",
        steps: &[(2, "BEGIN"), (2, CHANGE), (1, CALL), (2, "COMMIT")],
        allowed: &[
            (false, true, "2 old 7", "2 old 7"),
            (true, false, "2 x 0", ""),
        ],
    },
    Case {
        name: "beside an open UPDATE that ends with ROLLBACK",
        steps: &[(2, "BEGIN"), (2, CHANGE), (1, CALL), (2, "ROLLBACK")],
        allowed: &[
            (false, true, "2 old 0", "2 old 0"),
            (true, true, "2 x 0", ""),
        ],
    },
    Case {
        name: "beside an open DELETE that ends with COMMIT",
        steps: &[(2, "BEGIN"), (2, DELETE), (1, CALL), (2, "COMMIT")],
        allowed: &[(false, true, "", ""), (true, false, "2 x 0", "")],
    },
    Case {
        name: "beside an open DELETE that ends with ROLLBACK",
        steps: &[(2, "BEGIN"), (2, DELETE), (1, CALL), (2, "ROLLBACK")],
        allowed: &[
            (false, true, "2 old 0", "2 old 0"),
            (true, true, "2 x 0", ""),
        ],
    },
    Case {
        name: "before the UPDATE of an older transaction",
        steps: &[
            (2, "BEGIN"),
            (2, "SELECT id FROM d"),
            (1, CALL),
            (2, CHANGE),
            (2, "COMMIT"),
        ],
        allowed: &[(true, false, "2 x 0", "")],
    },
    Case {
        name: "in a transaction, after an UPDATE of another client",
        steps: &[
            (1, "BEGIN"),
            (1, "SELECT id FROM d"),
            (2, CHANGE),
            (1, CALL),
            (1, "COMMIT"),
        ],
        allowed: &[
            (false, true, "2 old 7", "2 old 7"),
            (true, false, "2 old 7", "2 old 7"),
        ],
    },
];

const KINDS: [(&str, &[&str]); 3] = [
    (
        "table",
        &[
            "CREATE TABLE d (id BIGINT PRIMARY KEY, v TEXT, n BIGINT)",
            "CREATE INDEX d_v ON d (v)",
            "INSERT INTO d (id, v, n) VALUES (1, 'old', 0), (2, 'old', 0)",
        ],
    ),
    (
        "table without a key",
        &[
            "CREATE TABLE d (id BIGINT, v TEXT, n BIGINT)",
            "INSERT INTO d (id, v, n) VALUES (1, 'old', 0), (2, 'old', 0)",
        ],
    ),
    (
        "documents",
        &[
            "CREATE DOCUMENT d",
            r#"INSERT INTO d DOCUMENT VALUES ({"id": 1, "v": "old", "n": 0})"#,
            r#"INSERT INTO d DOCUMENT VALUES ({"id": 2, "v": "old", "n": 0})"#,
        ],
    ),
];

fn call(runtime: &RedDBRuntime, client: u64, id: u64, remove: bool) -> Result<bool, String> {
    set_current_connection_id(client);
    let (collection, id) = ("d".to_string(), EntityId::new(id));
    let done = if remove {
        runtime
            .delete_entity(DeleteEntityInput { collection, id })
            .map(|answer| answer.deleted)
    } else {
        runtime
            .patch_entity(PatchEntityInput {
                collection,
                id,
                payload: crate::json::from_str(r#"{"fields": {"v": "x"}}"#).expect("payload"),
                operations: Vec::new(),
            })
            .map(|_| true)
    };
    done.map_err(|error| error.to_string())
}

fn prepared(setup: &[&str], saved: bool) -> (tempfile::TempDir, RedDBRuntime, u64) {
    let directory = tempfile::tempdir().expect("directory");
    let runtime = open(&directory.path().join("rows.rdb"));
    for sql in setup {
        run(&runtime, 9, sql).unwrap_or_else(|error| panic!("{sql}: {error}"));
    }
    if saved {
        runtime.checkpoint().expect("checkpoint");
    }
    let found = run(&runtime, 9, "SELECT * FROM d WHERE id = 2").expect("row 2");
    let id = found.result.records[0].get("rid").expect("rid");
    let id = id.plain_text().parse().expect("a number");
    (directory, runtime, id)
}

#[test]
fn a_call_by_row_id_does_what_sql_does() {
    let mut wrong = 0;
    for (kind, setup) in KINDS {
        for saved in [false, true] {
            for case in CASES {
                for remove in [false, true] {
                    let (directory, runtime, id) = prepared(setup, saved);
                    let (mut done, mut others) = (false, true);
                    let mut answers = Vec::new();
                    for &(client, step) in case.steps {
                        let answer = match step {
                            CALL => {
                                let answer = call(&runtime, client, id, remove);
                                done = answer == Ok(true);
                                answer.map(|done| done.to_string())
                            }
                            CHECKPOINT => runtime
                                .checkpoint()
                                .map(|_| "ok".to_string())
                                .map_err(|error| error.to_string()),
                            sql => {
                                let answer = run(&runtime, client, sql);
                                others &= answer.is_ok();
                                answer.map(|answer| answer.affected_rows.to_string())
                            }
                        };
                        answers.push(format!("{step}: {answer:?}"));
                    }
                    let _ = run(&runtime, 1, "ROLLBACK");
                    let _ = run(&runtime, 2, "ROLLBACK");
                    let is_allowed = |found: &str| {
                        case.allowed.iter().any(|&(call, all, changed, removed)| {
                            let row = if remove { removed } else { changed };
                            let wanted = match row {
                                "" => OTHER.to_string(),
                                row => format!("{OTHER}, {row}"),
                            };
                            (call, all) == (done, others) && found == wanted
                        })
                    };
                    let now = rows(&runtime, 9);
                    let later = rows(&killed(directory.path()).1, 9);
                    let good = is_allowed(&now) && is_allowed(&later);
                    println!(
                        "CASE {} {kind}, saved: {saved}, {} {}: {}; now: {now}; \
                         after a kill: {later}",
                        if good { "good" } else { "WRONG" },
                        if remove { "remove" } else { "change" },
                        case.name,
                        answers.join(", ")
                    );
                    wrong += usize::from(!good);
                }
            }
        }
    }
    assert_eq!(wrong, 0, "wrong cases, see the lines above");
}

/// A transaction reads the state of its start, whoever changes the row.
#[test]
fn an_older_transaction_still_sees_the_row() {
    let mut wrong = 0;
    for (kind, setup) in KINDS {
        for updated in [false, true] {
            for remove in [false, true] {
                let (_directory, runtime, id) = prepared(setup, false);
                if updated {
                    run(&runtime, 1, CHANGE).expect("UPDATE");
                }
                run(&runtime, 2, "BEGIN").expect("BEGIN");
                let before = rows(&runtime, 2);
                let answer = call(&runtime, 1, id, remove);
                let after = rows(&runtime, 2);
                let good = before == after;
                println!(
                    "READER {} {kind}, updated: {updated}, {}: {answer:?}, \
                     before: {before}; after: {after}",
                    if good { "good" } else { "WRONG" },
                    if remove { "remove" } else { "change" },
                );
                wrong += usize::from(!good);
            }
        }
    }
    assert_eq!(wrong, 0, "wrong cases, see the lines above");
}

/// A `PATCH` of `v`, as a call by row id.
fn set_v(runtime: &RedDBRuntime, client: u64, id: u64, value: &str) {
    set_current_connection_id(client);
    let payload = format!(r#"{{"fields": {{"v": "{value}"}}}}"#);
    runtime
        .patch_entity(PatchEntityInput {
            collection: "d".to_string(),
            id: EntityId::new(id),
            payload: crate::json::from_str(&payload).expect("payload"),
            operations: Vec::new(),
        })
        .expect("PATCH");
}

const ADD_ONE: &str = "UPDATE d SET n = n + 1 WHERE id = 2";

/// The short way for an `UPDATE` of one row has read its row when the call
/// arrives. The call waits for it, and none of the two is lost (B-1019).
#[test]
fn a_call_waits_for_a_short_update_that_has_read_the_row() {
    for saved in [false, true] {
        for remove in [false, true] {
            let what = format!("saved: {saved}, remove: {remove}");
            let (directory, runtime, id) = prepared(KINDS[0].1, saved);
            let (done, is_done) = std::sync::mpsc::channel();
            let (early, was_early) = std::sync::mpsc::channel();
            let other = runtime.clone();
            super::FAST_UPDATE_READ.set(Some(Box::new(move || {
                std::thread::spawn(move || {
                    done.send(call(&other, 1, id, remove)).expect("test waits");
                });
                let answer = is_done.recv_timeout(std::time::Duration::from_millis(300));
                early.send((answer.is_ok(), is_done)).expect("test waits");
            })));
            let updated = run(&runtime, 2, ADD_ONE).expect(ADD_ONE);
            assert_eq!(updated.affected_rows, 1, "{what}");
            let (too_early, is_done) = was_early.try_recv().expect("the short way");
            assert!(!too_early, "{what}: the call did not wait");
            let answer = is_done
                .recv_timeout(std::time::Duration::from_secs(20))
                .expect("the row is free");
            assert_eq!(answer, Ok(true), "{what}");
            let wanted = match remove {
                true => OTHER.to_string(),
                false => format!("{OTHER}, 2 x 1"),
            };
            assert_eq!(rows(&runtime, 9), wanted, "{what}");
            assert_eq!(rows(&killed(directory.path()).1, 9), wanted, "{what}");
        }
    }
}

/// Both at the same moment, whoever is first.
#[test]
fn calls_and_short_updates_of_one_row_lose_nothing() {
    const ROUNDS: u64 = 300;
    let (directory, runtime, id) = prepared(KINDS[0].1, true);
    for round in 1..=ROUNDS {
        // From disk in every second round, else from memory.
        if round % 2 == 0 {
            runtime.checkpoint().expect("checkpoint");
        }
        let start = std::sync::Barrier::new(2);
        std::thread::scope(|scope| {
            scope.spawn(|| {
                start.wait();
                set_v(&runtime, 1, id, &format!("v{round}"));
            });
            start.wait();
            let updated = run(&runtime, 2, ADD_ONE).expect(ADD_ONE);
            assert_eq!(updated.affected_rows, 1, "round {round}");
        });
        assert_eq!(
            rows(&runtime, 9),
            format!("{OTHER}, 2 v{round} {round}"),
            "round {round}"
        );
    }
    assert_eq!(
        rows(&killed(directory.path()).1, 9),
        format!("{OTHER}, 2 v{ROUNDS} {ROUNDS}")
    );
}
