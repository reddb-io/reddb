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

fn reply(runtime: &RedDBRuntime, sql: &str) -> Result<u64, String> {
    match runtime.execute_query(sql) {
        Ok(answer) => Ok(answer.affected_rows),
        Err(crate::api::RedDBError::CommitUncertain { lsn, detail }) => {
            panic!("{sql}: uncertain at {lsn}, cannot infer a refusal: {detail}")
        }
        Err(error) => Err(format!("{sql}: {error}")),
    }
}

fn run(runtime: &RedDBRuntime, sql: &str) -> Outcome {
    reply(runtime, sql).map(|_| ())
}

fn change_one(runtime: &RedDBRuntime, sql: &str) -> Outcome {
    let affected = reply(runtime, sql)?;
    assert_eq!(affected, 1, "{sql}");
    Ok(())
}

fn pair_reply(runtime: &RedDBRuntime, sql: &str) -> Outcome {
    match runtime.execute_query(sql) {
        Ok(answer) => {
            if sql != "COMMIT" {
                assert_eq!(answer.affected_rows, 1, "{sql}");
            }
            Ok(())
        }
        Err(crate::api::RedDBError::Query(detail)) => {
            assert_eq!(
                detail,
                "foreign key violation: constraint 'child_fk' on 'children' references 'parents'",
                "{sql}"
            );
            Err(detail)
        }
        Err(error) => panic!("{sql}: unexpected or uncertain result: {error:?}"),
    }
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
    const LIMIT: Duration = Duration::from_secs(10);
    let (ready, prepared) = channel();
    let (go, paused) = channel();
    let (entered, overlap) = channel();
    let (done, finished) = channel();
    let other = runtime.clone();
    let second = second.to_owned();
    let peer = std::thread::Builder::new()
        .stack_size(STACK)
        .spawn(move || {
            set_current_connection_id(114_602);
            if transaction {
                run(&other, "BEGIN").expect("peer BEGIN");
            }
            ready.send(()).expect("first writer");
            paused.recv_timeout(LIMIT).expect("first writer paused");
            if !matches!(at, At::Alone) {
                assert!(other.inner.transaction_state.in_transaction(114_601));
            }
            pause_at_next(PausePoint::QueryEntered, move || {
                entered.send(()).expect("overlapping writes");
            });
            let mut result = pair_reply(&other, &second);
            if transaction {
                if result.is_ok() {
                    result = pair_reply(&other, "COMMIT");
                } else {
                    run(&other, "ROLLBACK").expect("peer ROLLBACK");
                }
            }
            clear_current_connection_id();
            done.send(()).expect("waiting for peer");
            result
        })
        .expect("peer thread");
    prepared.recv_timeout(LIMIT).expect("peer ready");
    let finished = Rc::new(finished);
    let before_commit = Rc::clone(&finished);
    let start = move || {
        go.send(()).expect("peer waiting");
        overlap.recv_timeout(LIMIT).expect("peer entered DML");
        if matches!(at, At::Statement | At::Saved) {
            before_commit
                .recv_timeout(LIMIT)
                .expect("peer committed first");
        }
    };
    set_current_connection_id(114_601);
    let result = if matches!(at, At::Alone) {
        pause_at_next(PausePoint::Checked, start);
        pair_reply(runtime, first)
    } else {
        run(runtime, "BEGIN").expect("BEGIN");
        change_one(runtime, first).expect("the first statement runs alone");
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
        pair_reply(runtime, "COMMIT")
    };
    clear_current_connection_id();
    if !matches!(at, At::Statement | At::Saved) {
        finished.recv_timeout(LIMIT).expect("peer finished");
    }
    let second = peer.join().expect("second");
    for id in [114_601, 114_602] {
        assert!(!runtime.inner.transaction_state.in_transaction(id), "{id}");
    }
    (result, second)
}

#[derive(Clone, Copy, Debug)]
enum Edit {
    Insert(i64, i64),
    MoveChild,
    DeleteParent,
    RekeyParent,
}

impl Edit {
    fn sql(self) -> String {
        match self {
            Self::Insert(num, parent) => {
                format!("INSERT INTO children (num, parent) VALUES ({num}, {parent})")
            }
            Self::MoveChild => "UPDATE children SET parent = 1 WHERE num = 2".into(),
            Self::DeleteParent => "DELETE FROM parents WHERE id = 1".into(),
            Self::RekeyParent => "UPDATE parents SET id = 99 WHERE id = 1".into(),
        }
    }
}

#[derive(Clone, Debug)]
struct Rows {
    parents: Vec<(i64, &'static str)>,
    children: Vec<(i64, i64)>,
}

impl Rows {
    // The only possible refusal in these pairs is a broken reference.
    // Apply each change to a copy so a refusal leaves both tables intact.
    fn apply(&mut self, edit: Edit) -> bool {
        let mut next = self.clone();
        match edit {
            Edit::Insert(num, parent) => next.children.push((num, parent)),
            Edit::MoveChild => next.children.iter_mut().find(|r| r.0 == 2).unwrap().1 = 1,
            Edit::DeleteParent => next.parents.retain(|r| r.0 != 1),
            Edit::RekeyParent => next.parents.iter_mut().find(|r| r.0 == 1).unwrap().0 = 99,
        }
        if next
            .children
            .iter()
            .any(|(_, parent)| !next.parents.iter().any(|(id, _)| id == parent))
        {
            return false;
        }
        *self = next;
        true
    }

    fn after(self, edits: [Edit; 2], replies: [&Outcome; 2]) -> Self {
        let accepted = replies.map(|reply| match reply {
            Ok(()) => true,
            Err(error) if error.contains("foreign key violation") => false,
            Err(error) => panic!("{edits:?}: unexpected failure: {error}"),
        });
        // The calls overlap. Either may publish first. When both succeed,
        // the two edits touch different rows and give the same final state.
        for [a, b] in [[0, 1], [1, 0]] {
            let mut rows = self.clone();
            if rows.apply(edits[a]) == accepted[a] && rows.apply(edits[b]) == accepted[b] {
                rows.parents.sort_unstable();
                rows.children.sort_unstable();
                return rows;
            }
        }
        panic!("no serial order for {edits:?}: {replies:?}");
    }

    fn check(&self, runtime: &RedDBRuntime, case: &str) {
        use reddb_types::Value;
        let parents = runtime
            .execute_query("SELECT id, name FROM parents ORDER BY id")
            .expect("parents");
        let children = runtime
            .execute_query("SELECT num, parent FROM children ORDER BY num")
            .expect("children");
        assert_eq!(
            parents.result.records.len(),
            self.parents.len(),
            "{case}: parents"
        );
        assert_eq!(
            children.result.records.len(),
            self.children.len(),
            "{case}: children"
        );
        for (row, &(id, name)) in parents.result.records.iter().zip(&self.parents) {
            assert_eq!(
                row.get("id"),
                Some(&Value::Integer(id)),
                "{case}: parent {id}"
            );
            assert_eq!(
                row.get("name"),
                Some(&Value::text(name)),
                "{case}: parent {id}"
            );
        }
        for (row, &(num, parent)) in children.result.records.iter().zip(&self.children) {
            assert_eq!(
                row.get("num"),
                Some(&Value::Integer(num)),
                "{case}: child {num}"
            );
            assert_eq!(
                row.get("parent"),
                Some(&Value::Integer(parent)),
                "{case}: child {num}"
            );
        }
    }
}

#[test]
fn child_move_and_parent_change_reopen_in_commit_order() {
    use Edit::{DeleteParent, MoveChild, RekeyParent};

    let both = vec![(1, "a"), (2, "b")];
    for (staged, committed, parents, parent) in [
        (MoveChild, DeleteParent, vec![(2, "b")], 2),
        (MoveChild, RekeyParent, vec![(2, "b"), (99, "a")], 2),
        (DeleteParent, MoveChild, both.clone(), 1),
        (RekeyParent, MoveChild, both, 1),
    ] {
        let case = format!("{staged:?} pending when {committed:?} commits");
        let directory = tempfile::tempdir().expect("directory");
        let path = directory.path().join("data.rdb");
        let open = || {
            RedDBRuntime::with_options(RedDBOptions::persistent(&path).with_background_work(false))
                .expect("open database")
        };
        let runtime = open();
        for sql in [
            "CREATE TABLE parents (id INT PRIMARY KEY, name TEXT)",
            "CREATE TABLE children (num INT PRIMARY KEY, parent INT, \
             CONSTRAINT child_fk FOREIGN KEY (parent) REFERENCES parents (id))",
            "CREATE INDEX children_parent ON children (parent) USING HASH",
        ] {
            run(&runtime, sql).expect(sql);
        }
        let seed = "INSERT INTO parents (id, name) VALUES (1, 'a'), (2, 'b')";
        assert_eq!(reply(&runtime, seed).expect(seed), 2);
        change_one(&runtime, &Edit::Insert(2, 2).sql()).expect("seed child");
        runtime.checkpoint().expect("save initial rows");

        set_current_connection_id(114_601);
        run(&runtime, "BEGIN").expect("BEGIN");
        change_one(&runtime, &staged.sql()).expect(&case);
        let peer = runtime.clone();
        let (done, wait) = channel();
        let writer = std::thread::Builder::new()
            .stack_size(STACK)
            .spawn(move || {
                set_current_connection_id(114_602);
                let result = change_one(&peer, &committed.sql());
                clear_current_connection_id();
                done.send(()).expect("waiting transaction");
                result
            })
            .expect("peer");
        wait.recv_timeout(Duration::from_secs(10)).expect(&case);
        writer.join().expect("peer panicked").expect(&case);
        let result = runtime.execute_query("COMMIT");
        clear_current_connection_id();
        match result {
            Err(crate::api::RedDBError::Query(detail)) => assert_eq!(
                detail,
                "foreign key violation: constraint 'child_fk' on 'children' references 'parents'",
                "{case}"
            ),
            Err(error) => panic!("{case}: unexpected COMMIT error: {error:?}"),
            Ok(_) => panic!("{case}: both changes committed"),
        }

        assert!(
            !runtime.inner.transaction_state.in_transaction(114_601),
            "{case}"
        );
        let expected = Rows {
            parents,
            children: vec![(2, parent)],
        };
        expected.check(&runtime, &case);
        drop(runtime);
        let reopened = open();
        reopened.check_imported_references().expect(&case);
        expected.check(&reopened, &format!("{case} after reopen"));
        eprintln!("{case}: COMMIT refused by child_fk, reopened {expected:?}");
    }
}

#[test]
fn a_child_and_its_parent_do_not_pass_each_other() {
    use Edit::*;
    // Two changes, and whether they contradict each other.
    let pairs = [
        (Insert(1, 1), DeleteParent, true),
        (MoveChild, DeleteParent, true),
        (MoveChild, RekeyParent, true),
        (Insert(1, 3), DeleteParent, false),
        // Two children of one parent.
        (Insert(1, 1), Insert(3, 1), false),
    ];
    let mut outcomes = [0; 3];
    let mut reopened = [0; 3];
    for parent_key in ["PRIMARY KEY", "UNIQUE"] {
        for child_index in [true, false] {
            for saved in [false, true] {
                let directory = tempfile::tempdir().expect("directory");
                let path = directory.path().join("pairs.rdb");
                let open = || {
                    RedDBRuntime::with_options(RedDBOptions::persistent(&path)).expect("runtime")
                };
                let mut runtime = open();
                let sql = |sql: &str| run(&runtime, sql).unwrap();
                sql(&format!(
                    "CREATE TABLE parents (id INT {parent_key}, name TEXT)"
                ));
                sql("CREATE TABLE children (num INT PRIMARY KEY, parent INT, CONSTRAINT child_fk FOREIGN KEY (parent) REFERENCES parents (id))");
                if child_index {
                    sql("CREATE INDEX children_parent ON children (parent) USING HASH");
                }
                let mut first_case = true;
                let mut previous = (0, 0);
                for (child, parent, contradict) in pairs {
                    for (first, second) in [(child, parent), (parent, child)] {
                        let edits = [first, second];
                        let (first, second) = (first.sql(), second.sql());
                        for at in [At::Statement, At::Saved, At::Commit, At::Checked, At::Alone] {
                            for transaction in [false, true] {
                                let clear = |sql: &str| reply(&runtime, sql).expect(sql);
                                assert_eq!(clear("DELETE FROM children"), previous.0);
                                assert_eq!(clear("DELETE FROM parents"), previous.1);
                                let seed = "INSERT INTO parents (id, name) VALUES (1, 'a'), (2, 'b'), (3, 'c')";
                                assert_eq!(reply(&runtime, seed).expect(seed), 3);
                                change_one(
                                    &runtime,
                                    "INSERT INTO children (num, parent) VALUES (2, 2)",
                                )
                                .expect("seed child");
                                if saved && std::mem::take(&mut first_case) {
                                    runtime.checkpoint().expect("checkpoint");
                                }
                                let results = pair(&runtime, &first, &second, at, transaction);
                                let case = format!("{parent_key}, index={child_index}, saved={saved}, {at:?}, transaction={transaction}, {edits:?}");
                                let outcome =
                                    match (results.0.is_ok(), results.1.is_ok(), contradict) {
                                        (true, false, true)
                                            if !matches!(at, At::Statement | At::Saved) =>
                                        {
                                            0
                                        }
                                        (false, true, true)
                                            if !matches!(at, At::Checked | At::Alone) =>
                                        {
                                            1
                                        }
                                        (true, true, false) => 2,
                                        _ => {
                                            panic!("{case}: invalid order or replies: {results:?}")
                                        }
                                    };
                                runtime.check_imported_references().expect(&case);
                                let rows = Rows {
                                    parents: vec![(1, "a"), (2, "b"), (3, "c")],
                                    children: vec![(2, 2)],
                                }
                                .after(edits, [&results.0, &results.1]);
                                rows.check(&runtime, &case);
                                previous = (rows.children.len() as u64, rows.parents.len() as u64);
                                outcomes[outcome] += 1;
                                if saved && transaction && matches!(at, At::Saved | At::Checked) {
                                    runtime.stop_background_tasks_for_test();
                                    drop(runtime);
                                    runtime = open();
                                    runtime
                                        .check_imported_references()
                                        .expect("references after reopen");
                                    rows.check(&runtime, &format!("{case} after reopen"));
                                    reopened[outcome] += 1;
                                    eprintln!("FK reopened {case} outcome={outcome} {rows:?}");
                                }
                            }
                        }
                    }
                }
            }
        }
    }
    let [first, second, both] = outcomes;
    assert_eq!(first + second, 480);
    assert!(first >= 192 && second >= 192);
    assert_eq!(both, 320);
    assert_eq!(reopened, [24, 24, 32]);
    eprintln!("FK overlaps=800 first={first} second={second} both={both} reopened={reopened:?}");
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
            Self::Delete => return change_one(runtime, "DELETE FROM parents WHERE id = 1"),
            Self::Update => return change_one(runtime, "UPDATE parents SET id = 99 WHERE id = 1"),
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
        match result {
            Err(crate::api::RedDBError::CommitUncertain { lsn, detail }) => {
                panic!("{self:?}: uncertain at {lsn}, cannot infer a refusal: {detail}")
            }
            other => other.map_err(|error| format!("{self:?}: {error}")),
        }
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
                let child = change_one(&runtime, "INSERT INTO children (num, parent) VALUES (1, 1)");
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
            let parent = match loss {
                Delete | DeleteById => Edit::DeleteParent,
                Update | PatchById => Edit::RekeyParent,
            };
            Rows {
                parents: vec![(1, "a"), (2, "b")],
                children: vec![],
            }
            .after([parent, Edit::Insert(1, 1)], [&result, &child])
            .check(
                &runtime,
                &format!("{loss:?}, {created:?}, transaction={transaction}"),
            );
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
