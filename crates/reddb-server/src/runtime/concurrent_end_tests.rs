//! What a statement sees while another transaction that changed one of its
//! rows ends. The other transaction stops at a fixed point of its ROLLBACK or
//! COMMIT until the statement is finished, so nothing depends on timing.

use std::sync::{mpsc, Arc, Mutex};
use std::time::Duration;

use super::index_store::MutationTestPhase;
use super::mvcc::{clear_current_connection_id, current_connection_id, set_current_connection_id};
use crate::{RedDBOptions, RedDBRuntime};

const ROWS: i64 = 20;
const CHANGED: i64 = 11;
const PEER: u64 = 880_001;
const OTHER: u64 = 880_002;
const TIMEOUT: Duration = Duration::from_secs(60);

/// When the watched statement's own transaction begins.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Own {
    /// No transaction: the statement alone.
    Single,
    /// Before the other transaction begins.
    Before,
    /// After the other transaction changed its row, before it ends.
    After,
}

const OWN: [Own; 3] = [Own::Single, Own::Before, Own::After];

fn numbers(runtime: &RedDBRuntime, sql: &str) -> Vec<(i64, i64)> {
    runtime
        .execute_query(sql)
        .unwrap_or_else(|error| panic!("{sql}: {error}"))
        .result
        .records
        .iter()
        .map(|row| {
            let number = |name| match row.get(name) {
                Some(reddb_types::Value::Integer(value)) => *value,
                other => panic!("{name}: {other:?}"),
            };
            (number("id"), number("n"))
        })
        .collect()
}

fn table_with_rows(runtime: &RedDBRuntime, table: &str, key: bool, saved: bool) {
    let run = |sql: &str| runtime.execute_query(sql);
    let id = if key {
        "INTEGER PRIMARY KEY"
    } else {
        "INTEGER"
    };
    run(&format!("CREATE TABLE {table} (id {id}, n INTEGER)")).expect("table");
    let values: Vec<_> = (1..=ROWS).map(|id| format!("({id}, 0)")).collect();
    run(&format!(
        "INSERT INTO {table} (id, n) VALUES {}",
        values.join(",")
    ))
    .expect("rows");
    if saved {
        runtime.flush().expect("save");
    }
}

type Outcome = Result<(Vec<(i64, i64)>, u64), String>;

/// What the statement answered, and what is wrong with it.
fn judge(
    runtime: &RedDBRuntime,
    table: &str,
    end: &str,
    statement: &str,
    outcome: &Outcome,
) -> (String, Option<String>) {
    let one = statement.contains("WHERE");
    let expected = if one { 1 } else { ROWS as u64 };
    let after = numbers(runtime, &format!("SELECT id, n FROM {table} ORDER BY id"));
    let committed = i64::from(end == "COMMIT");
    let target = |id: i64| !one || id == CHANGED;
    let base = |id: i64| if id == CHANGED { committed } else { 0 };
    match outcome {
        Err(error) => {
            let kept = after == (1..=ROWS).map(|id| (id, base(id))).collect::<Vec<_>>();
            let known = error.contains("conflict");
            (
                "conflict".to_string(),
                (!known || !kept).then(|| format!("{error}; afterwards {after:?}")),
            )
        }
        Ok((seen, _)) if statement.starts_with("SELECT") => {
            let changed: Vec<_> = seen.iter().filter(|(id, _)| *id == CHANGED).collect();
            let right = seen.len() as u64 == expected
                && changed.len() == 1
                && (0..=committed).contains(&changed[0].1);
            (
                format!("{} rows", seen.len()),
                (!right).then(|| format!("read {seen:?}")),
            )
        }
        Ok((_, affected)) => {
            let wanted: Vec<_> = (1..=ROWS)
                .filter(|id| !(statement.starts_with("DELETE") && target(*id)))
                .map(|id| {
                    let n = match (target(id), statement.contains("n + 10")) {
                        (false, _) => base(id),
                        (true, true) => base(id) + 10,
                        (true, false) => 100,
                    };
                    (id, n)
                })
                .collect();
            (
                format!("{affected} rows"),
                (after != wanted || *affected != expected).then(|| {
                    let missed: Vec<_> = after.iter().filter(|row| !wanted.contains(row)).collect();
                    format!("counted {affected} of {expected}; wrong afterwards: {missed:?}")
                }),
            )
        }
    }
}

/// The fault of one case, or None.
fn case(
    runtime: &RedDBRuntime,
    table: &str,
    key: bool,
    saved: bool,
    end: &str,
    phase: MutationTestPhase,
    own: Own,
    statement: &str,
) -> (String, Option<String>) {
    table_with_rows(runtime, table, key, saved);
    let run = |sql: &str| runtime.execute_query(sql);
    let transaction = own != Own::Single;
    let sql = statement.replace("{t}", table);
    let (reached, wait_reached) = mpsc::channel();
    let (resume, wait_resume) = mpsc::channel::<()>();
    let gate = Mutex::new(Some(wait_resume));
    let watched = table.to_string();
    runtime
        .index_store_ref()
        .set_mutation_test_hook(Some(Arc::new(move |collection, at| {
            if at == phase
                && (collection == watched || collection.is_empty())
                && current_connection_id() == PEER
            {
                if let Some(wait) = gate.lock().expect("gate").take() {
                    reached.send(()).expect("reached");
                    // A statement that needs a lock of the peer goes on later.
                    let _ = wait.recv_timeout(Duration::from_millis(1200));
                }
            }
        })));

    let (outcome, waited) = std::thread::scope(|scope| {
        let (start_peer, wait_start) = mpsc::channel::<()>();
        let (changed, wait_changed) = mpsc::channel::<()>();
        let (end_peer, wait_end) = mpsc::channel::<()>();
        let peer = scope.spawn(move || {
            set_current_connection_id(PEER);
            wait_start.recv_timeout(TIMEOUT).expect("start");
            run("BEGIN").expect("peer begins");
            run(&format!(
                "UPDATE {table} SET n = n + 1 WHERE id = {CHANGED}"
            ))
            .expect("peer");
            changed.send(()).expect("changed");
            wait_end.recv_timeout(TIMEOUT).expect("end");
            run(end).expect("peer ends");
            clear_current_connection_id();
        });
        let (begin_own, wait_begin) = mpsc::channel::<()>();
        let (begun, wait_begun) = mpsc::channel::<()>();
        let (go, wait_go) = mpsc::channel::<()>();
        let (done, wait_done) = mpsc::channel();
        let other = scope.spawn(move || {
            set_current_connection_id(OTHER);
            wait_begin.recv_timeout(TIMEOUT).expect("begin own");
            if transaction {
                run("BEGIN").expect("begin");
            }
            begun.send(()).expect("begun");
            wait_go.recv_timeout(TIMEOUT).expect("go");
            let mut outcome = if sql.starts_with("SELECT") {
                Ok((numbers(runtime, &sql), 0))
            } else {
                run(&sql)
                    .map(|result| (Vec::new(), result.affected_rows))
                    .map_err(|error| error.to_string())
            };
            let _ = done.send(());
            if transaction {
                let end = if outcome.is_ok() {
                    "COMMIT"
                } else {
                    "ROLLBACK"
                };
                if let Err(error) = run(end) {
                    outcome = Err(error.to_string());
                }
            }
            clear_current_connection_id();
            outcome
        });
        let start_own = || {
            begin_own.send(()).expect("begin own");
            wait_begun.recv_timeout(TIMEOUT).expect("own transaction");
        };
        if own == Own::Before {
            start_own();
        }
        start_peer.send(()).expect("start peer");
        wait_changed.recv_timeout(TIMEOUT).expect("peer's change");
        if own != Own::Before {
            start_own();
        }
        end_peer.send(()).expect("end peer");
        wait_reached.recv_timeout(TIMEOUT).expect("the peer's end");
        go.send(()).expect("go");
        let waited = wait_done.recv_timeout(Duration::from_millis(800)).is_err();
        let _ = resume.send(());
        peer.join().expect("peer thread");
        (other.join().expect("other thread"), waited)
    });
    runtime.index_store_ref().set_mutation_test_hook(None);

    let (text, fault) = judge(runtime, table, end, statement, &outcome);
    let name = format!(
        "{}{} {end} at {phase:?}, {own:?}, {statement}",
        if key { "primary key" } else { "no key" },
        if saved { ", saved" } else { "" },
    );
    let wait = if waited { " (waited for the peer)" } else { "" };
    (format!("{name}: {text}{wait}"), fault)
}

#[test]
fn a_statement_keeps_every_row_while_another_transaction_ends() {
    let directory = tempfile::tempdir().expect("directory");
    let runtime =
        RedDBRuntime::with_options(RedDBOptions::persistent(directory.path().join("data.rdb")))
            .expect("runtime");
    let mut faults = Vec::new();
    let mut number = 0;
    for (key, saved) in [(false, false), (true, false), (false, true), (true, true)] {
        for (end, phase) in [
            ("ROLLBACK", MutationTestPhase::BeforeUndoTopology),
            ("ROLLBACK", MutationTestPhase::UndoIndexRemoved),
            ("ROLLBACK", MutationTestPhase::UndoVersionRemoved),
            ("COMMIT", MutationTestPhase::TransactionWalCommitted),
        ] {
            for own in OWN {
                for statement in STATEMENTS {
                    number += 1;
                    let table = format!("ending_{number}");
                    let (line, fault) =
                        case(&runtime, &table, key, saved, end, phase, own, statement);
                    report(&line, fault, &mut faults);
                }
            }
        }
    }
    assert!(faults.is_empty(), "{}", faults.join("\n"));
}

const STATEMENTS: [&str; 8] = [
    "UPDATE {t} SET n = n + 10 WHERE id = 11",
    "UPDATE {t} SET n = n + 10",
    "UPDATE {t} SET n = 100 WHERE id = 11",
    "UPDATE {t} SET n = 100",
    "DELETE FROM {t} WHERE id = 11",
    "DELETE FROM {t}",
    "SELECT id, n FROM {t} WHERE id = 11",
    "SELECT id, n FROM {t}",
];

fn report(line: &str, fault: Option<String>, faults: &mut Vec<String>) {
    match &fault {
        None => println!("CASE ok    {line}"),
        Some(fault) => println!("CASE WRONG {line}: {fault}"),
    }
    faults.extend(fault.map(|fault| format!("{line}: {fault}")));
}

/// The other transaction ends while the statement is between two rows of its
/// scan: after it passed `position` of them.
fn case_during_scan(
    runtime: &RedDBRuntime,
    table: &str,
    saved: bool,
    end: &str,
    own: Own,
    position: usize,
    statement: &str,
) -> (String, Option<String>) {
    table_with_rows(runtime, table, false, saved);
    let run = |sql: &str| runtime.execute_query(sql);
    let sql = statement.replace("{t}", table);
    let (end_peer, wait_end) = mpsc::channel::<()>();
    let (ended, wait_ended) = mpsc::channel::<()>();
    let gate = Mutex::new((0usize, end_peer, wait_ended));
    let ended_inside = Arc::new(Mutex::new(None));
    let seen_inside = Arc::clone(&ended_inside);
    let watched = table.to_string();
    runtime
        .index_store_ref()
        .set_mutation_test_hook(Some(Arc::new(move |collection, at| {
            if at == MutationTestPhase::DmlTargetScanCandidate
                && collection == watched
                && current_connection_id() == OTHER
            {
                let mut gate = gate.lock().expect("gate");
                gate.0 += 1;
                if gate.0 == position {
                    let _ = gate.1.send(());
                    // The peer may need a lock of the scan: then it ends later.
                    let inside = gate.2.recv_timeout(Duration::from_millis(1000)).is_ok();
                    *seen_inside.lock().expect("seen") = Some(inside);
                }
            }
        })));
    set_current_connection_id(OTHER);
    if own == Own::Before {
        run("BEGIN").expect("begin");
    }
    let outcome: Outcome = std::thread::scope(|scope| {
        let (changed, wait_changed) = mpsc::channel::<()>();
        let peer = scope.spawn(move || {
            set_current_connection_id(PEER);
            run("BEGIN").expect("peer begins");
            run(&format!(
                "UPDATE {table} SET n = n + 1 WHERE id = {CHANGED}"
            ))
            .expect("peer");
            changed.send(()).expect("changed");
            // The scan may never pass that many rows, or none at all.
            let _ = wait_end.recv_timeout(Duration::from_secs(3));
            run(end).expect("peer ends");
            let _ = ended.send(());
            clear_current_connection_id();
        });
        wait_changed.recv_timeout(TIMEOUT).expect("peer's change");
        if own == Own::After {
            run("BEGIN").expect("begin");
        }
        let mut outcome = run(&sql)
            .map(|result| (Vec::new(), result.affected_rows))
            .map_err(|error| error.to_string());
        if own != Own::Single {
            let end = if outcome.is_ok() {
                "COMMIT"
            } else {
                "ROLLBACK"
            };
            if let Err(error) = run(end) {
                outcome = Err(error.to_string());
            }
        }
        peer.join().expect("peer thread");
        outcome
    });
    clear_current_connection_id();
    runtime.index_store_ref().set_mutation_test_hook(None);
    let (text, fault) = judge(runtime, table, end, statement, &outcome);
    let inside = match *ended_inside.lock().expect("inside") {
        Some(true) => "ended there",
        Some(false) => "could not end there",
        None => "no such row",
    };
    (
        format!(
            "{end} after {position} rows of the scan ({inside}){}, {own:?}, {statement}: {text}",
            if saved { ", saved" } else { "" },
        ),
        fault,
    )
}

#[test]
fn a_scan_keeps_every_row_while_another_transaction_ends() {
    let directory = tempfile::tempdir().expect("directory");
    let runtime =
        RedDBRuntime::with_options(RedDBOptions::persistent(directory.path().join("data.rdb")))
            .expect("runtime");
    let mut faults = Vec::new();
    let mut number = 0;
    for saved in [false, true] {
        for end in ["ROLLBACK", "COMMIT"] {
            for own in OWN {
                for statement in &STATEMENTS[..6] {
                    for position in [1, CHANGED as usize, CHANGED as usize + 1, ROWS as usize] {
                        number += 1;
                        let table = format!("scanned_{number}");
                        let (line, fault) = case_during_scan(
                            &runtime, &table, saved, end, own, position, statement,
                        );
                        report(&line, fault, &mut faults);
                    }
                }
            }
        }
    }
    assert!(faults.is_empty(), "{}", faults.join("\n"));
}
