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

/// The fault of one case, or None.
fn case(
    runtime: &RedDBRuntime,
    table: &str,
    key: bool,
    end: &str,
    phase: MutationTestPhase,
    transaction: bool,
    statement: &str,
) -> (String, Option<String>) {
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

    let sql = statement.replace("{t}", table);
    let one = sql.contains("WHERE");
    let expected = if one { 1 } else { ROWS as u64 };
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
                    let _ = wait.recv_timeout(Duration::from_secs(2));
                }
            }
        })));

    let (outcome, waited) = std::thread::scope(|scope| {
        let peer = scope.spawn(|| {
            set_current_connection_id(PEER);
            run("BEGIN").expect("peer begins");
            run(&format!(
                "UPDATE {table} SET n = n + 1 WHERE id = {CHANGED}"
            ))
            .expect("peer");
            run(end).expect("peer ends");
            clear_current_connection_id();
        });
        wait_reached.recv_timeout(TIMEOUT).expect("the peer's end");
        let (done, wait_done) = mpsc::channel();
        let other = scope.spawn(move || {
            set_current_connection_id(OTHER);
            if transaction {
                run("BEGIN").expect("begin");
            }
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
        let waited = wait_done.recv_timeout(Duration::from_millis(1500)).is_err();
        let _ = resume.send(());
        peer.join().expect("peer thread");
        (other.join().expect("other thread"), waited)
    });
    runtime.index_store_ref().set_mutation_test_hook(None);

    let after = numbers(runtime, &format!("SELECT id, n FROM {table} ORDER BY id"));
    let committed = i64::from(end == "COMMIT");
    let target = |id: i64| !one || id == CHANGED;
    let base = |id: i64| if id == CHANGED { committed } else { 0 };
    let (text, fault) = match &outcome {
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
    };
    let name = format!(
        "{} {end} at {phase:?}, {}, {statement}",
        if key { "primary key" } else { "no key" },
        if transaction { "BEGIN" } else { "single" },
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
    for key in [false, true] {
        for (end, phase) in [
            ("ROLLBACK", MutationTestPhase::BeforeUndoTopology),
            ("ROLLBACK", MutationTestPhase::UndoIndexRemoved),
            ("ROLLBACK", MutationTestPhase::UndoVersionRemoved),
            ("COMMIT", MutationTestPhase::TransactionWalCommitted),
        ] {
            for transaction in [false, true] {
                for statement in [
                    "UPDATE {t} SET n = n + 10 WHERE id = 11",
                    "UPDATE {t} SET n = n + 10",
                    "UPDATE {t} SET n = 100 WHERE id = 11",
                    "UPDATE {t} SET n = 100",
                    "DELETE FROM {t} WHERE id = 11",
                    "DELETE FROM {t}",
                    "SELECT id, n FROM {t} WHERE id = 11",
                    "SELECT id, n FROM {t}",
                ] {
                    number += 1;
                    let table = format!("ending_{number}");
                    let (line, fault) =
                        case(&runtime, &table, key, end, phase, transaction, statement);
                    match &fault {
                        None => println!("CASE ok    {line}"),
                        Some(fault) => println!("CASE WRONG {line}: {fault}"),
                    }
                    faults.extend(fault.map(|fault| format!("{line}: {fault}")));
                }
            }
        }
    }
    assert!(faults.is_empty(), "{}", faults.join("\n"));
}
