//! An UPDATE that meets the ROLLBACK of another transaction. The rollback
//! stops at a fixed point, so nothing depends on timing.

use std::sync::{mpsc, Arc, Mutex};
use std::time::Duration;

use super::index_store::MutationTestPhase;
use super::mvcc::{clear_current_connection_id, current_connection_id, set_current_connection_id};
use crate::{RedDBOptions, RedDBRuntime};

const ROWS: u64 = 20;
const PEER: u64 = 880_001;
const OTHER: u64 = 880_002;

/// The rows the UPDATE reported, and the rows it changed. Stop the rollback
/// between versions, or roll back during or immediately after target selection.
fn update_during_a_rollback(
    runtime: &RedDBRuntime,
    table: &str,
    key: &str,
    saved: bool,
    phase: MutationTestPhase,
    condition: &str,
) -> (u64, usize) {
    let run = |sql: &str| {
        runtime
            .execute_query(sql)
            .unwrap_or_else(|error| panic!("{sql}: {error}"))
    };
    run(&format!(
        "CREATE TABLE {table} (id INTEGER {key}, n INTEGER)"
    ));
    let values: Vec<_> = (1..=ROWS).map(|id| format!("({id}, 0)")).collect();
    run(&format!(
        "INSERT INTO {table} (id, n) VALUES {}",
        values.join(",")
    ));
    if saved {
        runtime.flush().expect("save");
    }

    let (rollback, wait_rollback) = mpsc::channel::<()>();
    let (update, wait_update) = mpsc::channel::<()>();
    let (updated, wait_updated) = mpsc::channel::<()>();
    let (undone, wait_undone) = mpsc::channel::<()>();
    let gate = Mutex::new((
        0,
        rollback.clone(),
        update.clone(),
        wait_updated,
        wait_undone,
    ));
    let watched = table.to_string();
    // Each side waits only for a while: the other one can need a lock of it.
    let hook = move |collection: &str, at: MutationTestPhase| {
        if collection != watched {
            return;
        }
        if phase == MutationTestPhase::UndoVersionRemoved
            && at == phase
            && current_connection_id() == PEER
        {
            let gate = gate.lock().expect("gate");
            let _ = gate.2.send(());
            let _ = gate.3.recv_timeout(Duration::from_millis(500));
        } else if at == phase && current_connection_id() == OTHER {
            let mut gate = gate.lock().expect("gate");
            gate.0 += 1;
            if at == MutationTestPhase::DmlTargetsSelected {
                gate.1.send(()).expect("rollback after selection");
                gate.4
                    .recv_timeout(Duration::from_secs(10))
                    .expect("rollback before locking rows");
            } else if gate.0 == ROWS / 2 {
                let _ = gate.1.send(());
                let _ = gate.4.recv_timeout(Duration::from_millis(500));
            }
        }
    };
    runtime
        .index_store_ref()
        .set_mutation_test_hook(Some(Arc::new(hook)));

    let affected = std::thread::scope(|scope| {
        set_current_connection_id(OTHER);
        run("BEGIN");
        let (changed, wait_changed) = mpsc::channel::<()>();
        scope.spawn(move || {
            set_current_connection_id(PEER);
            run("BEGIN");
            run(&format!("UPDATE {table} SET n = n + 1 WHERE id = 11"));
            changed.send(()).expect("changed");
            wait_rollback
                .recv_timeout(Duration::from_secs(15))
                .expect("rollback");
            run("ROLLBACK");
            let _ = undone.send(());
            clear_current_connection_id();
        });
        wait_changed.recv().expect("the other transaction's change");
        if phase == MutationTestPhase::UndoVersionRemoved {
            rollback.send(()).expect("rollback");
            wait_update.recv().expect("the rollback's stop");
        }
        let affected = run(&format!("UPDATE {table} SET n = n + 10 {condition}")).affected_rows;
        let _ = updated.send(());
        let _ = rollback.send(());
        run("COMMIT");
        clear_current_connection_id();
        affected
    });
    runtime.index_store_ref().set_mutation_test_hook(None);
    let changed = run(&format!("SELECT id FROM {table} WHERE n = 10"));
    (affected, changed.result.records.len())
}

#[test]
fn an_update_keeps_a_row_whose_other_change_is_rolled_back() {
    let directory = tempfile::tempdir().expect("directory");
    let runtime =
        RedDBRuntime::with_options(RedDBOptions::persistent(directory.path().join("data.rdb")))
            .expect("runtime");
    let mut wrong = Vec::new();
    let mut number = 0;
    for (key, saved) in [("", false), ("", true), ("PRIMARY KEY", false)] {
        for phase in [
            MutationTestPhase::UndoVersionRemoved,
            MutationTestPhase::DmlTargetScanCandidate,
            MutationTestPhase::DmlTargetsSelected,
        ] {
            for (condition, expected) in [("", ROWS), ("WHERE id = 11", 1)] {
                if phase == MutationTestPhase::DmlTargetScanCandidate && !key.is_empty() {
                    continue; // The key's index answers: there is no scan.
                }
                number += 1;
                let table = format!("undone_{number}");
                let found =
                    update_during_a_rollback(&runtime, &table, key, saved, phase, condition);
                if found != (expected, expected as usize) {
                    wrong.push(format!(
                        "key '{key}', saved {saved}, {phase:?}, '{condition}': {found:?}"
                    ));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}
