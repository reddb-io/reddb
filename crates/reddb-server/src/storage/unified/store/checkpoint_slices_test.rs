//! A delta goes into its base in slices while statements run between them.
//! What they answer, and what a kill at any moment leaves, is what was
//! committed.
use super::{arm_checkpoint_kill, take_republished_collections};
use crate::runtime::mvcc::{clear_current_connection_id, set_current_connection_id};
use crate::{RedDBOptions, RedDBRuntime};
use reddb_types::Value;
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

/// Gaps between slices in which statements run.
const GAPS: usize = 12;

/// The statements, and the rows they leave. The parent of a killed process
/// goes through the same ones without a store.
struct Workload {
    store: Option<RedDBRuntime>,
    rows: BTreeMap<i64, i64>,
}

impl Workload {
    fn sql(&self, sql: &str) {
        if let Some(store) = &self.store {
            store
                .execute_query(sql)
                .unwrap_or_else(|error| panic!("{sql}: {error}"));
        }
    }

    fn insert(&mut self, ids: std::ops::Range<i64>) {
        for start in ids.clone().step_by(500) {
            let values = (start..(start + 500).min(ids.end))
                .map(|id| format!("({id}, {}, 'payload-{id}')", id % 7))
                .collect::<Vec<_>>()
                .join(",");
            self.sql(&format!(
                "INSERT INTO scores (id, score, payload) VALUES {values}"
            ));
        }
        self.rows.extend(ids.map(|id| (id, id % 7)));
    }

    fn add(&mut self, ids: std::ops::Range<i64>, by: i64) {
        self.sql(&format!(
            "UPDATE scores SET score = score + {by} WHERE id >= {} AND id < {}",
            ids.start, ids.end
        ));
        for (_, score) in self.rows.range_mut(ids) {
            *score += by;
        }
    }

    fn delete(&mut self, ids: std::ops::Range<i64>) {
        self.sql(&format!(
            "DELETE FROM scores WHERE id >= {} AND id < {}",
            ids.start, ids.end
        ));
        self.rows.retain(|id, _| !ids.contains(id));
    }

    fn before_the_checkpoint(&mut self) {
        self.sql("CREATE TABLE scores (id INTEGER PRIMARY KEY, score INTEGER, payload TEXT)");
        self.sql("CREATE INDEX scores_score ON scores (score)");
        self.insert(0..8_000);
        if let Some(store) = &self.store {
            store.checkpoint().expect("first checkpoint");
        }
        self.add(0..3_000, 100);
        self.delete(3_000..3_400);
        self.insert(8_000..8_500);
        // Open while the slices are written, and not in `rows` before it ends.
        set_current_connection_id(901);
        self.sql("BEGIN");
        self.sql("UPDATE scores SET score = score + 7000 WHERE id >= 5000 AND id < 5010");
        set_current_connection_id(902);
        self.sql("BEGIN");
        self.sql("UPDATE scores SET score = score + 9000 WHERE id >= 100 AND id < 110");
        self.sql("DELETE FROM scores WHERE id >= 6000 AND id < 6010");
        clear_current_connection_id();
    }

    /// Rows a slice has written, rows none has written yet, and new ones.
    fn between_slices(&mut self, gap: usize) {
        let gap = gap as i64;
        self.add(gap * 37..gap * 37 + 20, 1_000);
        self.add(2_900 - gap * 31..2_900 - gap * 31 + 10, 1_000);
        self.delete(1_000 + gap * 10..1_000 + gap * 10 + 3);
        self.delete(8_000 + gap * 20..8_000 + gap * 20 + 4);
        self.delete(7_000 + gap * 10..7_000 + gap * 10 + 5);
        self.insert(9_000 + gap * 10..9_000 + gap * 10 + 6);
        match gap {
            2 => {
                // Ends the ownership epoch of the slices, and publishes the
                // base with the part of the delta it has.
                self.sql("CREATE TABLE beside (id INTEGER PRIMARY KEY)");
                if let Some(store) = &self.store {
                    store
                        .db()
                        .store()
                        .flush_paged_registry()
                        .expect("publish the registry between two slices");
                }
            }
            3 => {
                set_current_connection_id(901);
                self.sql("COMMIT");
                clear_current_connection_id();
                for (_, score) in self.rows.range_mut(5_000..5_010) {
                    *score += 7_000;
                }
            }
            5 => {
                set_current_connection_id(902);
                self.sql("ROLLBACK");
                clear_current_connection_id();
            }
            _ => {}
        }
    }
}

fn open(path: &Path) -> RedDBRuntime {
    let mut store = RedDBRuntime::with_options(
        RedDBOptions::persistent(path)
            .with_memory_budget(256 * 1024 * 1024)
            .with_bounded_disk_residency(true)
            .with_durability_mode(crate::api::DurabilityMode::WalDurableGrouped)
            .with_auto_checkpoint(0),
    )
    .expect("open store");
    store.stop_background_tasks_for_test();
    store
}

fn integer(value: Option<&Value>) -> i64 {
    match value {
        Some(Value::Integer(value)) => *value,
        Some(Value::UnsignedInteger(value)) => *value as i64,
        other => panic!("not an integer: {other:?}"),
    }
}

fn check(store: &RedDBRuntime, rows: &BTreeMap<i64, i64>, context: &str) {
    let select = |sql: &str| {
        store
            .execute_query(sql)
            .unwrap_or_else(|error| panic!("{context}: {sql}: {error}"))
            .result
            .records
    };
    let found: BTreeMap<i64, i64> = select("SELECT id, score FROM scores")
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
    assert!(
        differing.is_empty(),
        "{context}: (id, expected, found): {differing:?}"
    );
    let count = select("SELECT COUNT(*) AS n FROM scores");
    assert_eq!(
        integer(count[0].get("n")),
        rows.len() as i64,
        "{context}: count"
    );
    for score in [3, 103, 1_103, 7_003, 9_103] {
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
        assert_eq!(found, expected, "{context}: rows with score {score}");
    }
    for id in [0, 40, 1_001, 3_100, 5_001, 6_005, 7_011, 8_021, 9_012] {
        let found: Vec<i64> = select(&format!("SELECT score FROM scores WHERE id = {id}"))
            .iter()
            .map(|row| integer(row.get("score")))
            .collect();
        let expected: Vec<i64> = rows.get(&id).copied().into_iter().collect();
        assert_eq!(found, expected, "{context}: row {id}");
    }
}

/// A checkpoint in slices with statements between them. Dies after those of
/// gap `kill`, or at the named point of the checkpoint itself.
fn checkpoint_in_slices(path: &Path, kill: Option<&str>) -> BTreeMap<i64, i64> {
    let kill_gap = kill.and_then(|kill| kill.parse::<usize>().ok());
    let kill_point: Option<&'static str> = match kill {
        Some("collections") => Some("collections"),
        Some("published") => Some("published"),
        Some("cut") => Some("cut"),
        _ => None,
    };
    let store = open(path);
    let mut workload = Workload {
        store: Some(store.clone()),
        rows: BTreeMap::new(),
    };
    workload.before_the_checkpoint();
    check(&store, &workload.rows, "before the checkpoint");
    take_republished_collections();
    let workload = Arc::new(Mutex::new(workload));
    let gaps = Arc::new(AtomicUsize::new(0));
    let hook = {
        let workload = Arc::clone(&workload);
        let gaps = Arc::clone(&gaps);
        let checked = kill.is_none();
        move || {
            let gap = gaps.fetch_add(1, Ordering::AcqRel);
            if gap >= GAPS {
                return;
            }
            // Statements of another client, not of the checkpoint's thread.
            std::thread::scope(|scope| {
                scope.spawn(|| {
                    let mut workload = workload.lock().expect("workload");
                    workload.between_slices(gap);
                    if checked {
                        let store = workload.store.clone().expect("store");
                        check(&store, &workload.rows, &format!("after gap {gap}"));
                    }
                });
            });
            if kill_gap == Some(gap) {
                std::process::abort();
            }
        }
    };
    super::checkpoint_slices::BETWEEN_SLICES.with(|slot| *slot.borrow_mut() = Some(Box::new(hook)));
    super::checkpoint_slices::SLICES_WRITTEN.with(|written| written.set(0));
    arm_checkpoint_kill(kill_point);
    store.checkpoint().expect("checkpoint in slices");
    arm_checkpoint_kill(None);
    super::checkpoint_slices::BETWEEN_SLICES.with(|slot| slot.borrow_mut().take());
    assert!(kill.is_none(), "the kill at {kill:?} was not reached");
    let slices = super::checkpoint_slices::SLICES_WRITTEN.with(|written| written.get());
    assert!(slices >= GAPS, "{slices} slices");
    assert_eq!(
        take_republished_collections(),
        Vec::<String>::new(),
        "the checkpoint copied a collection"
    );
    let rows = workload.lock().expect("workload").rows.clone();
    check(&store, &rows, "after the checkpoint");
    store.graceful_shutdown(false).expect("shutdown");
    rows
}

fn assert_file_is_clean(path: &Path) {
    let report = crate::storage::compact::scrub_paged(path).expect("scrub");
    assert!(
        report.trees.findings.is_empty(),
        "{:?}",
        report.trees.findings
    );
    assert_eq!(report.unclassified_pages, 0, "unclassified pages");
}

#[test]
fn statements_between_the_slices_of_a_checkpoint_see_what_was_committed() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let path = directory.path().join("slices.rdb");
    let rows = checkpoint_in_slices(&path, None);
    assert_file_is_clean(&path);
    let store = open(&path);
    check(&store, &rows, "after a restart");
    store.graceful_shutdown(false).expect("shutdown");
}

/// A load only adds rows. The checkpoint prepares them while the load goes on,
/// for less than their slices cost.
#[test]
fn a_load_is_not_written_in_slices() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let path = directory.path().join("slices.rdb");
    let store = open(&path);
    let mut workload = Workload {
        store: Some(store.clone()),
        rows: BTreeMap::new(),
    };
    workload.sql("CREATE TABLE scores (id INTEGER PRIMARY KEY, score INTEGER, payload TEXT)");
    workload.sql("CREATE INDEX scores_score ON scores (score)");
    workload.insert(0..20_000);
    store.checkpoint().expect("first checkpoint");
    take_republished_collections();
    let slices = || super::checkpoint_slices::SLICES_WRITTEN.with(|written| written.get());
    super::checkpoint_slices::SLICES_WRITTEN.with(|written| written.set(0));
    workload.insert(20_000..24_000);
    // Fewer than the checkpoint writes with the writers stopped.
    workload.add(100..200, 100);
    store.checkpoint().expect("checkpoint of a load");
    assert_eq!(slices(), 0);
    check(&store, &workload.rows, "after the load");
    workload.insert(24_000..26_000);
    workload.add(1_000..3_000, 100);
    store.checkpoint().expect("checkpoint of changes");
    assert!(slices() > 0);
    check(&store, &workload.rows, "after the changes");
    assert_eq!(take_republished_collections(), Vec::<String>::new());
    store.graceful_shutdown(false).expect("shutdown");
    drop((store, workload.store.take()));
    assert_file_is_clean(&path);
    check(&open(&path), &workload.rows, "after a restart");
}

/// More rows change than one delta takes, half of them behind the slices.
/// Nobody waits for the checkpoint: the rows behind it are the next delta.
#[test]
fn statements_do_not_wait_while_a_long_delta_goes_into_its_base() {
    const ROWS: i64 = 40_000;
    let directory = tempfile::tempdir().expect("temporary directory");
    let store = open(&directory.path().join("slices.rdb"));
    let mut workload = Workload {
        store: Some(store.clone()),
        rows: BTreeMap::new(),
    };
    workload.sql("CREATE TABLE scores (id INTEGER PRIMARY KEY, score INTEGER, payload TEXT)");
    workload.insert(0..ROWS);
    store.checkpoint().expect("first checkpoint");
    let paged = store.db().store();
    // As a checkpoint by volume that the worker has taken over.
    let in_flight = paged
        .claim_volume_delta_handoff_for_test("scores")
        .expect("no checkpoint in flight");
    workload.add(0..5_000, 100);
    let waits = || paged.volume_delta_telemetry().handoff_headroom_waits;
    assert_eq!(waits(), 0);
    let workload = Arc::new(Mutex::new(workload));
    let gaps = Arc::new(AtomicUsize::new(0));
    let hook = {
        let workload = Arc::clone(&workload);
        let gaps = Arc::clone(&gaps);
        let paged = Arc::clone(&paged);
        move || {
            // One at the start, and two when the slices have made room.
            let gap = gaps.load(Ordering::Acquire) as i64;
            let written = paged
                .volume_deltas
                .slice_progress("scores")
                .map_or(0.0, |progress| progress.written);
            if gap >= 3 || written < gap as f64 * 0.35 {
                return;
            }
            gaps.fetch_add(1, Ordering::AcqRel);
            std::thread::scope(|scope| {
                scope.spawn(|| {
                    let first = 10_000 + gap * 2_000;
                    let mut workload = workload.lock().expect("workload");
                    workload.add(first..first + 2_000, 100);
                });
            });
        }
    };
    super::checkpoint_slices::BETWEEN_SLICES.with(|slot| *slot.borrow_mut() = Some(Box::new(hook)));
    take_republished_collections();
    store.checkpoint().expect("checkpoint in slices");
    super::checkpoint_slices::BETWEEN_SLICES.with(|slot| slot.borrow_mut().take());
    assert_eq!(gaps.load(Ordering::Acquire), 3);
    assert_eq!(waits(), 0, "statements that waited for the checkpoint");
    assert_eq!(take_republished_collections(), Vec::<String>::new());
    drop(in_flight);
    let rows = workload.lock().expect("workload").rows.clone();
    check(&store, &rows, "after the checkpoint");
    store.graceful_shutdown(false).expect("shutdown");
}

/// The references of all passes together reached their limit, and every writer
/// waited for the last pass.
#[test]
fn a_pass_gives_back_the_log_references_of_its_rows() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let store = open(&directory.path().join("slices.rdb"));
    let mut workload = Workload {
        store: Some(store.clone()),
        rows: BTreeMap::new(),
    };
    workload.sql("CREATE TABLE scores (id INTEGER PRIMARY KEY, score INTEGER, payload TEXT)");
    workload.insert(0..40_000);
    store.checkpoint().expect("first checkpoint");
    workload.add(0..5_000, 100);
    // Kept out of the base until the checkpoint after its COMMIT.
    set_current_connection_id(911);
    workload.sql("BEGIN");
    workload.sql("UPDATE scores SET score = score + 7000 WHERE id >= 100 AND id < 110");
    clear_current_connection_id();
    let paged = store.db().store();
    let listed = paged.row_references_for_test();
    assert!(listed >= 5_000, "{listed}");
    let workload = Arc::new(Mutex::new(workload));
    let gaps = Arc::new(AtomicUsize::new(0));
    // How many references there are in each gap.
    let seen = Arc::new(Mutex::new(Vec::new()));
    let hook = {
        let (workload, paged) = (Arc::clone(&workload), Arc::clone(&paged));
        let (gaps, seen) = (Arc::clone(&gaps), Arc::clone(&seen));
        move || {
            let gap = gaps.fetch_add(1, Ordering::AcqRel);
            seen.lock()
                .expect("references")
                .push(paged.row_references_for_test());
            if gap != 2 {
                return;
            }
            std::thread::scope(|scope| {
                scope.spawn(|| {
                    let mut workload = workload.lock().expect("workload");
                    // Written already, still to come, and not in the list.
                    workload.add(0..50, 1_000);
                    workload.add(4_900..4_950, 1_000);
                    workload.add(20_000..21_000, 100);
                });
            });
        }
    };
    super::checkpoint_slices::BETWEEN_SLICES.with(|slot| *slot.borrow_mut() = Some(Box::new(hook)));
    take_republished_collections();
    store.checkpoint().expect("checkpoint in slices");
    super::checkpoint_slices::BETWEEN_SLICES.with(|slot| slot.borrow_mut().take());
    let seen = seen.lock().expect("references").clone();
    let most = *seen.iter().max().expect("a gap");
    let last = *seen.last().expect("a gap");
    assert!(most > listed, "{listed} listed, {seen:?}");
    assert!(last <= most - listed / 2, "{listed} listed, {seen:?}");
    // The rows that changed again were a delta: none of them lost its record.
    assert_eq!(take_republished_collections(), Vec::<String>::new());
    let mut workload = workload.lock().expect("workload");
    set_current_connection_id(911);
    workload.sql("COMMIT");
    clear_current_connection_id();
    for (_, score) in workload.rows.range_mut(100..110) {
        *score += 7_000;
    }
    store.checkpoint().expect("the checkpoint after it");
    assert_eq!(take_republished_collections(), Vec::<String>::new());
    check(&store, &workload.rows, "after the checkpoint");
    store.graceful_shutdown(false).expect("shutdown");
}

/// The rows of the list go into the base. An `INSERT` counted them with those
/// behind them, and waited for a pass although there was room.
#[test]
fn an_insert_finds_the_room_behind_the_slices() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let store = open(&directory.path().join("room.rdb"));
    let mut workload = Workload {
        store: Some(store.clone()),
        rows: BTreeMap::new(),
    };
    workload.sql("CREATE TABLE scores (id INTEGER PRIMARY KEY, score INTEGER, payload TEXT)");
    workload.insert(0..40_000);
    store.checkpoint().expect("first checkpoint");
    workload.add(0..5_000, 100);
    let paged = store.db().store();
    let next = {
        let paged = Arc::clone(&paged);
        move || {
            let manager = paged.get_collection("scores").expect("collection");
            paged.rows_of_next_delta("scores", &manager)
        }
    };
    let listed = next().expect("rows of the list");
    assert!(listed >= 10_000, "{listed}");
    let workload = Arc::new(Mutex::new(workload));
    let behind = Arc::new(Mutex::new(None));
    {
        let (workload, behind) = (Arc::clone(&workload), Arc::clone(&behind));
        in_gap(2, move || {
            workload.lock().expect("workload").add(10_000..12_000, 100);
            *behind.lock().expect("rows") = next();
        });
    }
    store.checkpoint().expect("checkpoint in slices");
    super::checkpoint_slices::BETWEEN_SLICES.with(|slot| slot.borrow_mut().take());
    let behind = behind
        .lock()
        .expect("rows")
        .expect("rows behind the slices");
    // Two or three changes for a row, and nothing of the list.
    assert!((4_000..=6_000).contains(&behind), "{behind} of {listed}");
    let rows = workload.lock().expect("workload").rows.clone();
    check(&store, &rows, "after the checkpoint");
    store.graceful_shutdown(false).expect("shutdown");
}

/// Statements that found no room waited for the end of the whole checkpoint,
/// although its slices take the rows that filled it: 48 clients stood still
/// for 2.6 seconds.
#[test]
fn a_statement_without_room_goes_on_when_the_slices_begin() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let store = open(&directory.path().join("room.rdb"));
    store
        .execute_query("CREATE TABLE scores (id INTEGER PRIMARY KEY, score INTEGER)")
        .expect("create");
    let paged = store.db().store();
    let in_flight = paged
        .claim_volume_delta_handoff_for_test("scores")
        .expect("no checkpoint in flight");
    let limit = std::time::Duration::from_secs(60);
    let started = std::time::Instant::now();
    std::thread::scope(|scope| {
        let waiting = scope.spawn(|| paged.wait_for_volume_delta_or_slices("scores", limit));
        std::thread::sleep(std::time::Duration::from_millis(200));
        assert!(!waiting.is_finished(), "nothing has made room yet");
        paged.volume_deltas.begin_list("scores", Vec::new(), 0, 0);
        waiting.join().expect("statement");
    });
    assert!(
        started.elapsed() < limit / 2,
        "it waited for the checkpoint"
    );
    paged.volume_deltas.end_slices("scores");
    drop(in_flight);
}

/// Writers that are faster than the slices filled the room for the next delta
/// and then stood still until the last slice. Each slice makes some room.
#[test]
fn a_statement_without_room_waits_for_a_slice_and_not_for_the_last_one() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let store = open(&directory.path().join("room.rdb"));
    let mut workload = Workload {
        store: Some(store.clone()),
        rows: BTreeMap::new(),
    };
    workload.sql("CREATE TABLE scores (id INTEGER PRIMARY KEY, score INTEGER, payload TEXT)");
    workload.insert(0..40_000);
    store.checkpoint().expect("first checkpoint");
    let paged = store.db().store();
    let manager = paged.get_collection("scores").expect("collection");
    let limit = std::time::Duration::from_secs(60);
    let pace = || paged.pace_in_flight_volume_deltas(|name| name == "scores", limit);
    paged
        .volume_deltas
        .begin_list("scores", manager.checkpoint_revisions(), 0, 0);
    // A quarter of the room is open, and this takes more than that.
    pace();
    workload.add(0..2_000, 100);
    let waits = || paged.volume_delta_telemetry().handoff_headroom_waits;
    assert_eq!(waits(), 0);
    let started = std::time::Instant::now();
    std::thread::scope(|scope| {
        let waiting = scope.spawn(pace);
        let still_waits = || {
            std::thread::sleep(std::time::Duration::from_millis(200));
            !waiting.is_finished()
        };
        assert!(still_waits(), "no slice has made room yet");
        paged.volume_deltas.note_slice("scores", 1, 1_000);
        assert!(still_waits(), "a thousandth of the room isn't enough");
        paged.volume_deltas.note_slice("scores", 500, 1_000);
        waiting.join().expect("statement");
    });
    assert!(
        started.elapsed() < limit / 2,
        "it waited for the last slice"
    );
    assert_eq!(waits(), 1, "one statement that waited for two slices");
    paged.volume_deltas.end_slices("scores");
    check(&store, &workload.rows, "after the wait");
    store.graceful_shutdown(false).expect("shutdown");
}

/// Writers that never stop would keep each list as long as the last one, and
/// the checkpoint would not end.
#[test]
fn a_later_list_has_half_the_room_of_the_one_before_it() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let store = open(&directory.path().join("room.rdb"));
    let paged = store.db().store();
    let list = |rows| {
        paged
            .volume_deltas
            .begin_list("scores", Vec::new(), rows, 0);
        let open = || {
            let progress = paged.volume_deltas.slice_progress("scores");
            progress.expect("a list").rows_open(60_000)
        };
        let first = open();
        paged.volume_deltas.note_slice("scores", rows, rows);
        (first, open())
    };
    assert_eq!(list(40_000), (15_000, 60_000));
    assert_eq!(list(60_000), (7_500, 30_000));
    assert_eq!(list(30_000), (3_750, 15_000));
    assert_eq!(list(1_000), (512, 2_048));
    // Another checkpoint starts with all of it.
    paged.volume_deltas.end_slices("scores");
    assert_eq!(list(1_000), (15_000, 60_000));
    paged.volume_deltas.end_slices("scores");
}

/// Run `between` on another thread in the gap after slice `at`.
fn in_gap(at: usize, between: impl Fn() + Sync + 'static) {
    let mut gap = 0;
    let hook = move || {
        if gap == at {
            std::thread::scope(|scope| {
                scope.spawn(&between);
            });
        }
        gap += 1;
    };
    super::checkpoint_slices::BETWEEN_SLICES.with(|slot| *slot.borrow_mut() = Some(Box::new(hook)));
}

/// A definition ends the pass or goes by it. The table is what it says.
#[test]
fn definitions_between_the_slices_of_a_checkpoint_hold() {
    const CREATE: &str =
        "CREATE TABLE scores (id INTEGER PRIMARY KEY, score INTEGER, payload TEXT)";
    for definition in [
        &["ALTER TABLE scores ADD COLUMN extra INTEGER"][..],
        &["CREATE INDEX scores_payload ON scores (payload)"],
        &["DROP INDEX scores_score ON scores"],
        &["TRUNCATE TABLE scores"],
        &["DROP TABLE scores", CREATE],
    ] {
        let directory = tempfile::tempdir().expect("temporary directory");
        let path = directory.path().join("slices.rdb");
        let store = open(&path);
        let mut workload = Workload {
            store: Some(store.clone()),
            rows: BTreeMap::new(),
        };
        workload.sql(CREATE);
        workload.sql("CREATE INDEX scores_score ON scores (score)");
        workload.insert(0..6_000);
        store.checkpoint().expect("first checkpoint");
        workload.add(0..3_000, 100);
        let workload = Arc::new(Mutex::new(workload));
        {
            let workload = Arc::clone(&workload);
            in_gap(3, move || {
                let mut workload = workload.lock().expect("workload");
                for sql in definition {
                    workload.sql(sql);
                    if sql.starts_with("TRUNCATE") || sql.starts_with("DROP TABLE") {
                        workload.rows.clear();
                    }
                }
                workload.insert(6_000..6_100);
                workload.add(6_000..6_010, 100);
            });
        }
        store.checkpoint().expect("checkpoint in slices");
        super::checkpoint_slices::BETWEEN_SLICES.with(|slot| slot.borrow_mut().take());
        let rows = workload.lock().expect("workload").rows.clone();
        assert!(rows.contains_key(&6_001), "{definition:?} was not reached");
        check(&store, &rows, &format!("{definition:?}"));
        store.graceful_shutdown(false).expect("shutdown");
        drop((store, workload));
        assert_file_is_clean(&path);
        let store = open(&path);
        check(&store, &rows, &format!("{definition:?}, after a restart"));
        store.graceful_shutdown(false).expect("shutdown");
    }
}

/// A backup reads the file without its log. A checkpoint asked for during the
/// slices of another one leaves every row in the file.
#[test]
fn a_checkpoint_during_the_slices_of_another_one_is_complete() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let path = directory.path().join("slices.rdb");
    let store = open(&path);
    let mut workload = Workload {
        store: Some(store.clone()),
        rows: BTreeMap::new(),
    };
    workload.sql("CREATE TABLE scores (id INTEGER PRIMARY KEY, score INTEGER, payload TEXT)");
    workload.insert(0..6_000);
    store.checkpoint().expect("first checkpoint");
    workload.add(0..3_000, 100);
    let workload = Arc::new(Mutex::new(workload));
    let second = Arc::new(Mutex::new(None));
    {
        let (store, workload, second) = (store.clone(), Arc::clone(&workload), Arc::clone(&second));
        in_gap(2, move || {
            workload.lock().expect("workload").add(100..200, 1_000);
            let store = store.clone();
            *second.lock().expect("thread") = Some(std::thread::spawn(move || {
                store.checkpoint().expect("the second checkpoint");
                let store = store.db().store();
                store.mutations_since_checkpoint("scores")
            }));
        });
    }
    take_republished_collections();
    store.checkpoint().expect("checkpoint in slices");
    super::checkpoint_slices::BETWEEN_SLICES.with(|slot| slot.borrow_mut().take());
    let second = second.lock().expect("thread").take().expect("the gap");
    assert_eq!(second.join().expect("second checkpoint"), 0);
    assert_eq!(take_republished_collections(), Vec::<String>::new());
    let rows = workload.lock().expect("workload").rows.clone();
    check(&store, &rows, "after both checkpoints");
    store.graceful_shutdown(false).expect("shutdown");
}

/// What a power cut can leave of pages that a checkpoint was writing: any of
/// their blocks may be new while the others are old. Every page whose image
/// the log keeps can be such a page. Answers with their number.
fn tear_the_pages_a_checkpoint_changed(path: &Path) -> usize {
    use crate::storage::engine::PAGE_SIZE;
    use crate::storage::wal::{WalReader, WalRecord};
    use reddb_file::page_ownership_journal::PageOwnershipRecord;
    const BLOCK: usize = 4_096;
    let mut images = BTreeMap::new();
    let log = reddb_file::layout::unified_wal_path(path);
    for record in WalReader::open(&log).expect("log").iter() {
        match record {
            Ok((_, WalRecord::FullPageImage { page_id, data, .. })) => {
                images.insert(page_id, data);
            }
            Ok((_, WalRecord::PageOwnership { record })) => {
                if matches!(
                    record,
                    PageOwnershipRecord::Begin { .. } | PageOwnershipRecord::Finish { .. }
                ) {
                    images.clear();
                }
            }
            Ok(_) => {}
            // The kill cut the last write.
            Err(error) if error.kind() == std::io::ErrorKind::UnexpectedEof => break,
            Err(error) => panic!("{error}"),
        }
    }
    let mut file = std::fs::read(path).expect("pages");
    for (number, (&id, image)) in images.iter().enumerate() {
        let at = id as usize * PAGE_SIZE;
        let page = &mut file[at..at + PAGE_SIZE];
        page.copy_from_slice(image);
        let new = match number % 5 {
            // The header is old, and one or all of the other blocks are new.
            0 => BLOCK..PAGE_SIZE,
            1 => PAGE_SIZE - BLOCK..PAGE_SIZE,
            // The header is new, and the rest old.
            2 => 0..BLOCK,
            // A single byte, the last one.
            3 => PAGE_SIZE - 1..PAGE_SIZE,
            // Nothing of it was written.
            _ => 0..0,
        };
        for byte in &mut page[new] {
            *byte ^= 0x5a;
        }
    }
    std::fs::write(path, file).expect("half-written pages");
    images.len()
}

const KILL: &str = "REDDB_TEST_KILL_IN_SLICES";
const STORE: &str = "REDDB_TEST_KILL_IN_SLICES_STORE";

#[test]
fn a_kill_between_the_slices_of_a_checkpoint_keeps_every_commit() {
    if let Ok(kill) = std::env::var(KILL) {
        let path = std::env::var(STORE).expect("store of the killed process");
        checkpoint_in_slices(Path::new(&path), Some(&kill));
        return;
    }
    let module = module_path!()
        .split_once("::")
        .expect("module of a crate")
        .1;
    let test = format!("{module}::a_kill_between_the_slices_of_a_checkpoint_keeps_every_commit");
    let mut torn_pages = Vec::new();
    for (kill, torn) in [
        ("0", false),
        ("1", false),
        ("2", false),
        ("4", false),
        ("9", false),
        ("collections", false),
        ("published", false),
        ("cut", false),
        ("4", true),
        ("9", true),
        ("collections", true),
    ] {
        let directory = tempfile::tempdir().expect("temporary directory");
        let path = directory.path().join("slices.rdb");
        let child = std::process::Command::new(std::env::current_exe().expect("test binary"))
            .args(["--exact", &test, "--nocapture", "--test-threads=1"])
            .env(KILL, kill)
            .env(STORE, &path)
            .output()
            .expect("run the process to kill");
        let output = format!(
            "{}{}",
            String::from_utf8_lossy(&child.stdout),
            String::from_utf8_lossy(&child.stderr)
        );
        assert!(
            !child.status.success() && !output.contains("panicked at"),
            "{kill}: {}: {output}",
            child.status
        );
        let mut committed = Workload {
            store: None,
            rows: BTreeMap::new(),
        };
        committed.before_the_checkpoint();
        for gap in 0..kill.parse::<usize>().map_or(GAPS, |gap| gap + 1) {
            committed.between_slices(gap);
        }
        if torn {
            torn_pages.push((kill, tear_the_pages_a_checkpoint_changed(&path)));
        }
        let kill = format!("{kill}, half-written pages: {torn}");
        // For a store that does not open.
        eprintln!("killed at {kill}: {torn_pages:?}");
        let store = open(&path);
        check(&store, &committed.rows, &format!("killed at {kill}"));
        store.checkpoint().expect("checkpoint after the kill");
        check(
            &store,
            &committed.rows,
            &format!("killed at {kill}, then a checkpoint"),
        );
        store.graceful_shutdown(false).expect("shutdown");
        // The scrub takes the file for itself.
        drop(store);
        assert_file_is_clean(&path);
    }
    // Every way to tear a page was used.
    assert!(
        torn_pages.iter().any(|(_, pages)| *pages >= 5),
        "{torn_pages:?}"
    );
}
