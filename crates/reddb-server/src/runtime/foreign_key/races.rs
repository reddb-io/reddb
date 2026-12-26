//! Two transactions that are each right alone and wrong together: one gives a
//! child a key while the other takes the parent away. One of them must fail,
//! wherever the first one is when the second one runs.

use super::{pause_at_next, PausePoint};
use crate::api::RedDBOptions;
use crate::application::entity::{DeleteEntityInput, PatchEntityInput};
use crate::application::ports::RuntimeEntityPort;
use crate::runtime::lock_manager::LockMode;
use crate::runtime::locking::{LockerGuard, Resource};
use crate::runtime::mvcc::{clear_current_connection_id, set_current_connection_id};
use crate::runtime::RedDBRuntime;
use crate::storage::EntityId;
use std::cell::RefCell;
use std::rc::Rc;
use std::sync::mpsc::{channel, Receiver, Sender};
use std::time::Duration;

const STACK: usize = 8 * 1024 * 1024;

type Outcome = Result<(), String>;

fn run(runtime: &RedDBRuntime, sql: &str) -> Outcome {
    let result = runtime.execute_query(sql);
    result
        .map(|_| ())
        .map_err(|error| format!("{sql}: {error}"))
}

/// `sql` alone, or between `BEGIN` and `COMMIT`.
fn change(runtime: &RedDBRuntime, sql: &str, transaction: bool) -> Outcome {
    if !transaction {
        return run(runtime, sql);
    }
    run(runtime, "BEGIN").expect("BEGIN");
    let result = run(runtime, sql).and_then(|()| run(runtime, "COMMIT"));
    if result.is_err() {
        let _ = run(runtime, "ROLLBACK");
    }
    result
}

/// Where the first transaction is while the second one runs.
#[derive(Clone, Copy, Debug)]
enum At {
    /// The statement is done and the transaction is open.
    Statement,
    /// The same, and a checkpoint runs after the second one.
    Saved,
    /// `COMMIT` has begun and doesn't hold the publication fence yet.
    Commit,
    /// `COMMIT` has checked the keys and holds the fence.
    Checked,
    /// A statement without `BEGIN` has checked its keys and holds the fence.
    Alone,
}

/// What both of them answer.
fn pair(
    runtime: &RedDBRuntime,
    first: &str,
    second: &str,
    at: At,
    transaction: bool,
) -> (Outcome, Outcome) {
    let started = Rc::new(RefCell::new(None));
    let start = {
        let started = Rc::clone(&started);
        let runtime = runtime.clone();
        let second = second.to_owned();
        move || {
            let (done, wait) = std::sync::mpsc::channel();
            let peer = std::thread::Builder::new()
                .stack_size(STACK)
                .spawn(move || {
                    set_current_connection_id(114_602);
                    let result = change(&runtime, &second, transaction);
                    clear_current_connection_id();
                    let _ = done.send(());
                    result
                })
                .expect("thread");
            // It can't end while this one holds the fence.
            let _ = wait.recv_timeout(Duration::from_millis(100));
            *started.borrow_mut() = Some(peer);
        }
    };
    set_current_connection_id(114_601);
    let result = if matches!(at, At::Alone) {
        pause_at_next(PausePoint::Checked, start);
        run(runtime, first)
    } else {
        run(runtime, "BEGIN").expect("BEGIN");
        run(runtime, first).expect("the first statement runs alone");
        match at {
            At::Commit => pause_at_next(PausePoint::BeforeFence, start),
            At::Checked => pause_at_next(PausePoint::Checked, start),
            At::Saved => {
                start();
                set_current_connection_id(114_603);
                runtime.checkpoint().expect("checkpoint");
                set_current_connection_id(114_601);
            }
            _ => start(),
        }
        let result = run(runtime, "COMMIT");
        if result.is_err() {
            let _ = run(runtime, "ROLLBACK");
        }
        result
    };
    clear_current_connection_id();
    let peer = started.borrow_mut().take().expect("the second one ran");
    (result, peer.join().expect("second"))
}

#[test]
fn a_child_and_its_parent_do_not_pass_each_other() {
    const DELETE: &str = "DELETE FROM parents WHERE id = 1";
    // Two changes, and whether they contradict each other.
    let pairs = [
        (
            "INSERT INTO children (num, parent) VALUES (1, 1)",
            DELETE,
            true,
        ),
        ("UPDATE children SET parent = 1 WHERE num = 2", DELETE, true),
        (
            "UPDATE children SET parent = 1 WHERE num = 2",
            "UPDATE parents SET id = 99 WHERE id = 1",
            true,
        ),
        (
            "INSERT INTO children (num, parent) VALUES (1, 3)",
            DELETE,
            false,
        ),
        // Two children of one parent.
        (
            "INSERT INTO children (num, parent) VALUES (1, 1)",
            "INSERT INTO children (num, parent) VALUES (3, 1)",
            false,
        ),
    ];
    let mut wrong = Vec::new();
    for parent_key in ["PRIMARY KEY", "UNIQUE"] {
        for child_index in [true, false] {
            for saved in [false, true] {
                let directory = tempfile::tempdir().expect("directory");
                let options = RedDBOptions::persistent(directory.path().join("pairs.rdb"));
                let runtime = RedDBRuntime::with_options(options).expect("runtime");
                let sql = |sql: &str| run(&runtime, sql).unwrap();
                sql(&format!(
                    "CREATE TABLE parents (id INT {parent_key}, name TEXT)"
                ));
                sql("CREATE TABLE children (num INT PRIMARY KEY, parent INT, FOREIGN KEY (parent) REFERENCES parents (id))");
                if child_index {
                    sql("CREATE INDEX children_parent ON children (parent) USING HASH");
                }
                let mut first_case = true;
                for (child, parent, contradict) in pairs {
                    for (first, second) in [(child, parent), (parent, child)] {
                        for at in [At::Statement, At::Saved, At::Commit, At::Checked, At::Alone] {
                            for transaction in [false, true] {
                                sql("DELETE FROM children");
                                sql("DELETE FROM parents");
                                sql("INSERT INTO parents (id, name) VALUES (1, 'a'), (2, 'b'), (3, 'c')");
                                sql("INSERT INTO children (num, parent) VALUES (2, 2)");
                                if saved && std::mem::take(&mut first_case) {
                                    runtime.checkpoint().expect("checkpoint");
                                }
                                let results = pair(&runtime, first, second, at, transaction);
                                let passed = [&results.0, &results.1]
                                    .iter()
                                    .filter(|result| result.is_ok())
                                    .count();
                                let whole = runtime.check_imported_references();
                                let expected = if contradict { 1 } else { 2 };
                                if passed != expected || whole.is_err() {
                                    wrong.push(format!(
                                        "{parent_key}, index: {child_index}, saved: {saved}, {at:?}, second in a transaction: {transaction}\n  {first}: {:?}\n  {second}: {:?}\n  all rows: {whole:?}",
                                        results.0, results.1
                                    ));
                                }
                            }
                        }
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

/// How the parent with the key 1 goes away.
#[derive(Clone, Copy, Debug)]
enum Loss {
    Delete,
    Update,
    DeleteById,
    PatchById,
}

impl Loss {
    fn run(self, runtime: &RedDBRuntime, id: EntityId) -> Outcome {
        let collection = "parents".to_string();
        let result = match self {
            Self::Delete => return run(runtime, "DELETE FROM parents WHERE id = 1"),
            Self::Update => return run(runtime, "UPDATE parents SET id = 99 WHERE id = 1"),
            Self::DeleteById => runtime
                .delete_entity(DeleteEntityInput { collection, id })
                .map(|answer| assert!(answer.deleted)),
            Self::PatchById => runtime
                .patch_entity(PatchEntityInput {
                    collection,
                    id,
                    payload: crate::json::from_str(r#"{"fields": {"id": 99}}"#).expect("payload"),
                    operations: Vec::new(),
                })
                .map(|_| ()),
        };
        result.map_err(|error| format!("{self:?}: {error}"))
    }
}

/// Where the parent's transaction or statement is when the first table that
/// refers to the parent is created and gets its child.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Created {
    /// It has decided how to lock. The child comes when it has checked its keys.
    Decided,
    /// The same, but it has the slow statement lock, because another definition
    /// was changing when it began.
    DecidedSlowly,
    /// It has asked for foreign keys and found none.
    Unreferenced,
    /// The statement is done and the transaction is open.
    Statement,
    /// `COMMIT` has begun.
    Commit,
    /// `COMMIT` has just taken the keys to check.
    Taken,
}

/// Another connection that creates the table, and then, when it is told so,
/// the child. It can be told before it has the table.
struct NewTable {
    told: Option<Sender<()>>,
    done: Receiver<()>,
    thread: std::thread::JoinHandle<(Outcome, Outcome)>,
}

impl NewTable {
    fn start(runtime: &RedDBRuntime) -> Self {
        let (told, wait) = channel();
        let (note, done) = channel();
        let runtime = runtime.clone();
        let thread = std::thread::Builder::new()
            .stack_size(STACK)
            .spawn(move || {
                set_current_connection_id(114_602);
                let table = run(
                    &runtime,
                    "CREATE TABLE children (num INT, parent INT, FOREIGN KEY (parent) REFERENCES parents (id))",
                );
                let _ = note.send(());
                let _ = wait.recv();
                let child = run(&runtime, "INSERT INTO children (num, parent) VALUES (1, 1)");
                let _ = note.send(());
                clear_current_connection_id();
                (table, child)
            })
            .expect("thread");
        Self {
            told: Some(told),
            done,
            thread,
        }
    }

    /// It can't end while the other one holds what it needs.
    fn wait(&self) {
        let _ = self.done.recv_timeout(Duration::from_secs(1));
    }

    fn insert(&mut self) {
        self.told.take();
        self.wait();
    }
}

#[test]
fn a_new_foreign_key_sees_a_parent_that_is_going_away() {
    use Loss::*;
    let mut wrong = Vec::new();
    for loss in [Delete, Update, DeleteById, PatchById] {
        for (created, transaction) in [
            (Created::Decided, false),
            (Created::Decided, true),
            (Created::DecidedSlowly, false),
            (Created::DecidedSlowly, true),
            (Created::Unreferenced, false),
            (Created::Unreferenced, true),
            (Created::Statement, true),
            (Created::Commit, true),
            (Created::Taken, true),
        ] {
            let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
            run(
                &runtime,
                "CREATE TABLE parents (id INT PRIMARY KEY, name TEXT)",
            )
            .unwrap();
            run(
                &runtime,
                "INSERT INTO parents (id, name) VALUES (1, 'a'), (2, 'b')",
            )
            .unwrap();
            let found = runtime
                .execute_query("SELECT * FROM parents WHERE id = 1")
                .expect("row 1");
            let id = found.result.records[0].get("rid").expect("rid");
            let id = EntityId::new(id.plain_text().parse().expect("a number"));

            let decided = matches!(created, Created::Decided | Created::DecidedSlowly);
            let other_change = (created == Created::DecidedSlowly).then(|| {
                let mut guard = LockerGuard::new(runtime.inner.lock_manager.clone());
                guard
                    .acquire(Resource::Collection("other".into()), LockMode::Shared)
                    .expect("nobody else is there");
                guard
            });
            let peer = Rc::new(RefCell::new(None));
            let start = {
                let (peer, runtime) = (Rc::clone(&peer), runtime.clone());
                move || {
                    drop(other_change);
                    let mut table = NewTable::start(&runtime);
                    table.wait();
                    if !decided {
                        table.insert();
                    }
                    *peer.borrow_mut() = Some(table);
                    if decided {
                        pause_at_next(PausePoint::Checked, move || {
                            peer.borrow_mut().as_mut().expect("peer").insert();
                        });
                    }
                }
            };
            set_current_connection_id(114_601);
            if transaction {
                run(&runtime, "BEGIN").expect("BEGIN");
            }
            match created {
                Created::Decided | Created::DecidedSlowly => {
                    pause_at_next(PausePoint::Decided, start)
                }
                Created::Unreferenced => pause_at_next(PausePoint::Unreferenced, start),
                Created::Commit => pause_at_next(PausePoint::BeforeFence, start),
                Created::Taken => pause_at_next(PausePoint::Taken, start),
                Created::Statement => {
                    loss.run(&runtime, id).expect("alone");
                    start();
                }
            }
            let mut result = match created {
                Created::Statement => Ok(()),
                _ => loss.run(&runtime, id),
            };
            if transaction {
                result = result.and_then(|()| run(&runtime, "COMMIT"));
                if result.is_err() {
                    let _ = run(&runtime, "ROLLBACK");
                }
            }
            super::PAUSE.take();
            clear_current_connection_id();
            let mut table = peer.borrow_mut().take().expect("the table was created");
            table.told.take();
            let (table, child) = table.thread.join().expect("peer");
            let whole = runtime.check_imported_references();
            if table.is_err() || result.is_ok() == child.is_ok() || whole.is_err() {
                wrong.push(format!(
                    "{loss:?}, {created:?}, in a transaction: {transaction}\n  parent: {result:?}\n  table: {table:?}\n  child: {child:?}\n  all rows: {whole:?}"
                ));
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

#[test]
fn many_writers_leave_no_child_without_a_parent() {
    let directory = tempfile::tempdir().expect("directory");
    let options = RedDBOptions::persistent(directory.path().join("many.rdb"));
    let runtime = RedDBRuntime::with_options(options).expect("runtime");
    let sql = |sql: &str| run(&runtime, sql).unwrap();
    sql("CREATE TABLE parents (id INT PRIMARY KEY, name TEXT)");
    sql("CREATE TABLE children (num INT PRIMARY KEY, parent INT, FOREIGN KEY (parent) REFERENCES parents (id))");
    sql("CREATE INDEX children_parent ON children (parent) USING HASH");
    let writers: Vec<_> = (0..16_u64)
        .map(|writer| {
            let runtime = runtime.clone();
            std::thread::Builder::new()
                .stack_size(STACK)
                .spawn(move || {
                    set_current_connection_id(114_700 + writer);
                    let mut state = writer + 1;
                    let mut next = |below: u64| {
                        state = state
                            .wrapping_mul(6_364_136_223_846_793_005)
                            .wrapping_add(1_442_695_040_888_963_407);
                        (state >> 33) % below
                    };
                    let mut done = 0;
                    for round in 0..40 {
                        let transaction = next(2) == 0;
                        if transaction {
                            run(&runtime, "BEGIN").expect("BEGIN");
                        }
                        let mut result = Ok(());
                        for step in 0..=next(3) {
                            let parent = next(8);
                            let child = writer * 1_000 + round * 10 + step;
                            let sql = match next(6) {
                                0 | 1 => format!(
                                    "INSERT INTO parents (id, name) VALUES ({parent}, 'w{writer}')"
                                ),
                                2 => format!("DELETE FROM parents WHERE id = {parent}"),
                                3 => format!(
                                    "UPDATE children SET parent = {parent} WHERE parent = {}",
                                    next(8)
                                ),
                                4 => format!("DELETE FROM children WHERE parent = {parent}"),
                                _ => format!(
                                    "INSERT INTO children (num, parent) VALUES ({child}, {parent})"
                                ),
                            };
                            result = run(&runtime, &sql);
                            if result.is_err() && transaction {
                                break;
                            }
                        }
                        if transaction {
                            let end = if result.is_ok() { "COMMIT" } else { "ROLLBACK" };
                            result = result.and(run(&runtime, end));
                            if result.is_err() {
                                let _ = run(&runtime, "ROLLBACK");
                            }
                        }
                        done += usize::from(result.is_ok());
                    }
                    clear_current_connection_id();
                    done
                })
                .expect("thread")
        })
        .collect();
    let done: usize = writers
        .into_iter()
        .map(|writer| writer.join().expect("writer"))
        .sum();
    println!("RACES {done} of 640 rounds went through");
    assert!(done > 0);
    runtime
        .check_imported_references()
        .expect("every child has its parent");
}
