use super::{arm_checkpoint_kill, at_checkpoint_points, take_republished_collections};
use super::{EntityId, UnifiedStore};
use crate::runtime::mvcc::{clear_current_connection_id, set_current_connection_id};
use crate::{RedDBOptions, RedDBResult, RedDBRuntime};
use reddb_types::Value;
use std::cell::RefCell;
use std::collections::{BTreeMap, HashSet};
use std::path::Path;
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

type Rows = BTreeMap<i64, i64>;

const WRITER: u64 = 921;
const OTHER: u64 = 922;

fn open(path: &Path, bounded: bool) -> RedDBRuntime {
    let options = RedDBOptions::persistent(path)
        .with_memory_budget(256 * 1024 * 1024)
        .with_durability_mode(crate::api::DurabilityMode::WalDurableGrouped)
        .with_auto_checkpoint(0);
    let options = if bounded {
        options.with_bounded_disk_residency(true)
    } else {
        options
            .with_storage_profile(
                crate::storage::StorageDeployPreset::PrimaryReplicaDev.selection(),
            )
            .expect("")
    };
    let mut store = RedDBRuntime::with_options(options).expect("");
    store.stop_background_tasks_for_test();
    store
}

fn try_run(store: &RedDBRuntime, connection: u64, sql: &str) -> RedDBResult<u64> {
    set_current_connection_id(connection);
    let answer = store.execute_query(sql);
    clear_current_connection_id();
    answer.map(|done| done.affected_rows)
}

fn run(store: &RedDBRuntime, connection: u64, sql: &str) {
    try_run(store, connection, sql).unwrap_or_else(|error| panic!("{sql}: {error}"));
}

fn integer(value: Option<&Value>) -> i64 {
    match value {
        Some(Value::Integer(value)) => *value,
        Some(Value::UnsignedInteger(value)) => *value as i64,
        other => panic!("{other:?}"),
    }
}

fn check(store: &RedDBRuntime, rows: &Rows, context: &str) {
    let select = |sql: &str| {
        store
            .execute_query(sql)
            .unwrap_or_else(|error| panic!("{context}: {sql}: {error}"))
            .result
            .records
    };
    let records = select("SELECT id, score FROM scores");
    let found: Rows = records
        .iter()
        .map(|row| (integer(row.get("id")), integer(row.get("score"))))
        .collect();
    let differing: Vec<_> = rows
        .keys()
        .chain(found.keys())
        .filter(|id| rows.get(id) != found.get(id))
        .take(10)
        .map(|id| (id, rows.get(id), found.get(id)))
        .collect();
    assert!(differing.is_empty());
    assert_eq!(records.len(), rows.len());
    let count = select("SELECT COUNT(*) AS n FROM scores");
    assert_eq!(integer(count[0].get("n")), rows.len() as i64);
    for score in [3, 103, 7_003, 7_103] {
        let mut found: Vec<i64> = select(&format!("SELECT id FROM scores WHERE score = {score}"))
            .iter()
            .map(|row| integer(row.get("id")))
            .collect();
        found.sort_unstable();
        let expected: Vec<i64> = rows
            .iter()
            .filter(|(_, &value)| value == score)
            .map(|(id, _)| *id)
            .collect();
        assert_eq!(found, expected);
    }
    for id in [0, 52, 62, 67, 82, 86, 89, 305, 5_005, 20_015, 20_049] {
        let found: Vec<i64> = select(&format!("SELECT score FROM scores WHERE id = {id}"))
            .iter()
            .map(|row| integer(row.get("score")))
            .collect();
        let expected: Vec<i64> = rows.get(&id).copied().into_iter().collect();
        assert_eq!(found, expected);
    }
}

fn rows_since_the_last_checkpoint(store: &RedDBRuntime) -> Rows {
    run(
        store,
        1,
        "CREATE TABLE scores (id INTEGER PRIMARY KEY, score INTEGER, payload TEXT)",
    );
    run(store, 1, "CREATE INDEX scores_score ON scores (score)");
    let mut rows = Rows::new();
    let mut insert = |ids: std::ops::Range<i64>| {
        for start in ids.clone().step_by(500) {
            let values = (start..(start + 500).min(ids.end))
                .map(|id| format!("({id}, {}, 'payload-{id}')", id % 7))
                .collect::<Vec<_>>()
                .join(",");
            let sql = format!("INSERT INTO scores (id, score, payload) VALUES {values}");
            run(store, 1, &sql);
        }
        rows.extend(ids.map(|id| (id, id % 7)));
    };
    insert(0..20_000);
    store.checkpoint().expect("");
    insert(20_000..20_050);
    run(
        store,
        1,
        "UPDATE scores SET score = score + 100 WHERE id >= 0 AND id < 100",
    );
    rows.range_mut(0..100).for_each(|(_, score)| *score += 100);
    run(store, 1, "DELETE FROM scores WHERE id >= 300 AND id < 310");
    rows.retain(|id, _| !(300..310).contains(id));
    rows
}

fn transaction(store: &RedDBRuntime) {
    for sql in [
        "BEGIN",
        "UPDATE scores SET score = score + 7000 WHERE id >= 50 AND id < 60",
        "UPDATE scores SET score = score + 7000 WHERE id >= 5000 AND id < 5010",
        "UPDATE scores SET score = score + 7000 WHERE id >= 20010 AND id < 20020",
        "DELETE FROM scores WHERE id >= 80 AND id < 85",
        "SAVEPOINT kept",
        "UPDATE scores SET score = score + 7000 WHERE id >= 60 AND id < 65",
        "DELETE FROM scores WHERE id >= 85 AND id < 88",
        "SAVEPOINT undone",
        "UPDATE scores SET score = score + 7000 WHERE id >= 65 AND id < 70",
        "DELETE FROM scores WHERE id >= 88 AND id < 91",
        "ROLLBACK TO SAVEPOINT undone",
    ] {
        run(store, WRITER, sql);
    }
}

fn after_its_commit(rows: &Rows) -> Rows {
    let mut rows = rows.clone();
    for ids in [50..65, 5_000..5_010, 20_010..20_020] {
        rows.range_mut(ids).for_each(|(_, score)| *score += 7_000);
    }
    rows.retain(|id, _| !(80..88).contains(id));
    rows
}

fn unfinished(store: &RedDBRuntime) -> HashSet<u64> {
    let store = store.db().store();
    let snapshots = store.snapshot_manager.get().expect("");
    snapshots.checkpoint_excluded_state().1
}

fn nothing_unfinished_is_published(
    store: &RedDBRuntime,
    unfinished: &HashSet<u64>,
    context: &str,
) -> usize {
    let store: Arc<UnifiedStore> = store.db().store();
    let manager = store.get_collection("scores").expect("");
    let mut hidden: Vec<EntityId> = Vec::new();
    let mut marked: Vec<EntityId> = Vec::new();
    manager
        .try_for_each_physical_with_metadata(|entity, _| {
            if unfinished.contains(&entity.xmin) {
                hidden.push(entity.id);
            } else if unfinished.contains(&entity.xmax) {
                marked.push(entity.id);
            }
            true
        })
        .expect("");
    let trees = store.btree_indices.read();
    let published = |id: &EntityId| trees["scores"].get(&id.raw().to_be_bytes()).expect("");
    for id in &hidden {
        assert!(published(id).is_none());
    }
    for id in &marked {
        let bytes = published(id).unwrap_or_else(|| panic!("{context} {id:?}"));
        let (entity, _) =
            UnifiedStore::deserialize_entity_record(&bytes, store.format_version()).expect("");
        assert_eq!(entity.xmax, 0);
    }
    marked.len()
}

fn copies_of_the_table() -> Vec<String> {
    take_republished_collections()
        .into_iter()
        .filter(|copy| copy.starts_with("scores:"))
        .collect()
}

fn as_a_kill_leaves_it(from: &Path, to: &Path) {
    std::fs::create_dir(to).expect("");
    for entry in std::fs::read_dir(from).expect("") {
        let entry = entry.expect("");
        let target = to.join(entry.file_name());
        if entry.file_type().expect("").is_dir() {
            as_a_kill_leaves_it(&entry.path(), &target);
        } else {
            std::fs::copy(entry.path(), target).expect("");
        }
    }
}

fn starts_with(directory: &Path, bounded: bool, rows: &Rows, context: &str) {
    let path = directory.join("data.rdb");
    let store = open(&path, bounded);
    check(&store, rows, &format!("{context}, first start"));
    store.checkpoint().expect("");
    check(&store, rows, &format!("{context}, checkpoint after it"));
    store.graceful_shutdown(false).expect("");
    drop(store);
    let report = crate::storage::compact::scrub_paged(&path).expect("");
    let findings = report.trees.findings;
    assert!(findings.is_empty());
    assert_eq!(report.unclassified_pages, 0);
    let store = open(&path, bounded);
    check(&store, rows, &format!("{context}, second start"));
    store.graceful_shutdown(false).expect("");
}

const POINTS: [&str; 4] = ["compared:scores", "collections", "published", "cut"];

fn a_checkpoint_beside_it(bounded: bool, end: &'static str, during: bool) {
    let context = format!("bounded {bounded}, {end}, during the checkpoint: {during}");
    let base = tempfile::tempdir().expect("");
    let live = base.path().join("live");
    std::fs::create_dir(&live).expect("");
    let path = live.join("data.rdb");
    let store = open(&path, bounded);
    let before = rows_since_the_last_checkpoint(&store);
    transaction(&store);
    check(&store, &before, &format!("{context}, before"));
    let after = match end {
        "COMMIT" => after_its_commit(&before),
        _ => before.clone(),
    };

    let answered = Arc::new(AtomicBool::new(false));
    let ending = Rc::new(RefCell::new(None));
    let seen = Rc::new(RefCell::new(Vec::new()));
    let unfinished = unfinished(&store);
    copies_of_the_table();
    at_checkpoint_points(Some(Box::new({
        let (store, answered) = (store.clone(), Arc::clone(&answered));
        let (ending, seen) = (Rc::clone(&ending), Rc::clone(&seen));
        let (live, base) = (live.clone(), base.path().to_owned());
        move |point: &str| {
            let Some(number) = POINTS.iter().position(|name| *name == point) else {
                return;
            };
            if number == 0 && during {
                let (store, answered) = (store.clone(), Arc::clone(&answered));
                *ending.borrow_mut() = Some(std::thread::spawn(move || {
                    run(&store, WRITER, end);
                    answered.store(true, Ordering::Release);
                }));
                std::thread::sleep(Duration::from_millis(300));
            }
            assert!(end != "COMMIT" || !answered.load(Ordering::Acquire));
            as_a_kill_leaves_it(&live, &base.join(format!("kill-{number}")));
            seen.borrow_mut().push(number);
        }
    })));
    store.checkpoint().expect("");
    at_checkpoint_points(None);
    assert_eq!(copies_of_the_table(), Vec::<String>::new());
    assert_eq!(*seen.borrow(), [0, 1, 2, 3]);
    if !during {
        let marked = nothing_unfinished_is_published(&store, &unfinished, &context);
        assert_eq!(marked, 43);
        check(&store, &before, &format!("{context}, checkpoint"));
        run(
            &store,
            1,
            "UPDATE scores SET score = score + 0 WHERE id >= 400 AND id < 410",
        );
        store.checkpoint().expect("");
        assert_eq!(copies_of_the_table(), Vec::<String>::new());
        nothing_unfinished_is_published(&store, &unfinished, &context);
    }
    match ending.borrow_mut().take() {
        Some(ending) => ending.join().expect(""),
        None => run(&store, WRITER, end),
    }
    check(&store, &after, &format!("{context}, after its end"));
    as_a_kill_leaves_it(&live, &base.path().join("kill-4"));
    store.checkpoint().expect("");
    assert_eq!(copies_of_the_table(), Vec::<String>::new());
    check(&store, &after, &format!("{context}, checkpoint after it"));
    as_a_kill_leaves_it(&live, &base.path().join("kill-5"));
    store.graceful_shutdown(false).expect("");
    drop(store);
    starts_with(&live, bounded, &after, &context);
    for kill in 0..6 {
        let rows = if kill < POINTS.len() { &before } else { &after };
        let directory = base.path().join(format!("kill-{kill}"));
        starts_with(
            &directory,
            bounded,
            rows,
            &format!("{context}, kill {kill}"),
        );
    }
}

#[test]
fn a_commit_waits_between_the_comparison_and_the_write() {
    a_checkpoint_beside_it(true, "COMMIT", true);
}

#[test]
fn a_rollback_between_the_comparison_and_the_write() {
    a_checkpoint_beside_it(true, "ROLLBACK", true);
}

#[test]
fn a_commit_after_the_checkpoint() {
    a_checkpoint_beside_it(true, "COMMIT", false);
}

#[test]
fn a_rollback_after_the_checkpoint() {
    a_checkpoint_beside_it(true, "ROLLBACK", false);
}

#[test]
fn a_commit_during_the_checkpoint_of_a_resident_table() {
    a_checkpoint_beside_it(false, "COMMIT", true);
}

#[test]
fn a_rollback_after_the_checkpoint_of_a_resident_table() {
    a_checkpoint_beside_it(false, "ROLLBACK", false);
}

fn two_transactions_want_a_row(late: bool, first_end: &str) {
    let context = format!("late {late}, first one: {first_end}");
    let base = tempfile::tempdir().expect("");
    let live = base.path().join("live");
    std::fs::create_dir(&live).expect("");
    let store = open(&live.join("data.rdb"), true);
    let mut rows = rows_since_the_last_checkpoint(&store);
    let kill = |number: usize| {
        as_a_kill_leaves_it(&live, &base.path().join(format!("kill-{number}")));
    };
    let try_it = || {
        let said = [
            "UPDATE scores SET score = score + 7000 WHERE id >= 50 AND id < 52",
            "DELETE FROM scores WHERE id >= 82 AND id < 84",
        ]
        .map(|sql| try_run(&store, OTHER, sql).map_err(|error| error.to_string()));
        eprintln!("{context}: the other one: {said:?}");
        said
    };
    run(&store, OTHER, "BEGIN");
    run(&store, OTHER, "SELECT COUNT(*) AS n FROM scores");
    transaction(&store);
    if late {
        run(&store, WRITER, first_end);
    }
    let said = try_it();
    if late && first_end == "COMMIT" {
        rows = after_its_commit(&rows);
    }
    check(&store, &rows, &format!("{context}, both"));
    let unfinished = unfinished(&store);
    copies_of_the_table();
    store.checkpoint().expect("");
    eprintln!("{context}: copies {:?}", copies_of_the_table());
    check(&store, &rows, &format!("{context}, checkpoint"));
    let mut left = vec![rows.clone()];
    kill(0);
    if !late {
        nothing_unfinished_is_published(&store, &unfinished, &context);
        run(&store, WRITER, first_end);
        if first_end == "COMMIT" {
            rows = after_its_commit(&rows);
        }
        check(&store, &rows, &format!("{context}, end of the first"));
        left.push(rows.clone());
        kill(1);
        store.checkpoint().expect("");
        left.push(rows.clone());
        kill(2);
    }
    let ended = try_run(&store, OTHER, "COMMIT").map_err(|error| error.to_string());
    eprintln!("{context}: COMMIT of the other one: {ended:?}");
    let _ = try_run(&store, OTHER, "ROLLBACK");
    let changed = said.iter().any(|answer| matches!(answer, Ok(1..)));
    if first_end == "COMMIT" {
        assert!(ended.is_err() || !changed);
    } else if ended.is_ok() && said.iter().all(|answer| answer.is_ok()) {
        assert_eq!(said, [Ok(2), Ok(2)]);
        rows.range_mut(50..52)
            .for_each(|(_, score)| *score += 7_000);
        rows.retain(|id, _| !(82..84).contains(id));
    }
    check(&store, &rows, &format!("{context}, end of both"));
    left.push(rows.clone());
    kill(left.len() - 1);
    store.checkpoint().expect("");
    check(&store, &rows, &format!("{context}, last checkpoint"));
    store.graceful_shutdown(false).expect("");
    drop(store);
    starts_with(&live, true, &rows, &context);
    for (number, rows) in left.iter().enumerate() {
        let directory = base.path().join(format!("kill-{number}"));
        starts_with(&directory, true, rows, &format!("{context}, kill {number}"));
    }
}

#[test]
fn two_open_transactions_want_a_row_and_the_first_commits() {
    two_transactions_want_a_row(false, "COMMIT");
}

#[test]
fn two_open_transactions_want_a_row_and_the_first_rolls_back() {
    two_transactions_want_a_row(false, "ROLLBACK");
}

#[test]
fn an_older_transaction_wants_a_row_whose_change_is_committed() {
    two_transactions_want_a_row(true, "COMMIT");
}

#[test]
fn a_process_killed_inside_the_checkpoint_leaves_what_was_committed() {
    const CHILD: &str = "REDDB_TEST_OPEN_ROWS_DIRECTORY";
    const POINT: &str = "REDDB_TEST_OPEN_ROWS_POINT";
    if let Some(directory) = std::env::var_os(CHILD) {
        let store = open(&Path::new(&directory).join("data.rdb"), true);
        rows_since_the_last_checkpoint(&store);
        transaction(&store);
        let wanted = std::env::var(POINT).expect("");
        arm_checkpoint_kill(POINTS.into_iter().find(|point| *point == wanted));
        store.checkpoint().expect("");
        panic!("{wanted}");
    }
    let model = {
        let directory = tempfile::tempdir().expect("");
        let store = open(&directory.path().join("data.rdb"), true);
        rows_since_the_last_checkpoint(&store)
    };
    let test = concat!(
        module_path!(),
        "::a_process_killed_inside_the_checkpoint_leaves_what_was_committed"
    );
    let (_, test) = test.split_once("::").expect("");
    for point in POINTS {
        let directory = tempfile::tempdir().expect("");
        let output = std::process::Command::new(std::env::current_exe().expect(""))
            .args(["--exact", test, "--nocapture"])
            .env(CHILD, directory.path())
            .env(POINT, point)
            .output()
            .expect("");
        let said = String::from_utf8_lossy(&output.stderr);
        assert!(
            !output.status.success() && said.contains(&format!("checkpoint killed at {point}"))
        );
        starts_with(
            directory.path(),
            true,
            &model,
            &format!("killed at {point}"),
        );
    }
}
