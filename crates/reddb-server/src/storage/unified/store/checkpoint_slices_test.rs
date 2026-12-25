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
/// The gap before the slice that a kill at `exchange` meets.
const EXCHANGE_AFTER: usize = 8;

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
    let exchange = kill == Some("exchange");
    let build = kill == Some("build");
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
            if exchange && gap == EXCHANGE_AFTER {
                arm_checkpoint_kill(Some("exchange"));
            }
            if kill_gap == Some(gap) {
                std::process::abort();
            }
        }
    };
    super::checkpoint_slices::BETWEEN_SLICES.with(|slot| *slot.borrow_mut() = Some(Box::new(hook)));
    if build {
        let gaps = Arc::clone(&gaps);
        while_a_piece_is_built(move || {
            if gaps.load(Ordering::Acquire) == EXCHANGE_AFTER + 1 {
                std::process::abort();
            }
        });
    }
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

/// A load only adds rows. Their pages are built while the load goes on, and so
/// few rows are left that the checkpoint does not hold it for long.
#[test]
fn a_load_goes_into_its_base_beside_the_writers() {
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
    store.checkpoint().expect("checkpoint of a load");
    assert!(slices() > 0, "a load goes in pieces");
    check(&store, &workload.rows, "after the load");
    // As few as the checkpoint writes with the writers stopped.
    super::checkpoint_slices::SLICES_WRITTEN.with(|written| written.set(0));
    workload.insert(30_000..30_040);
    store.checkpoint().expect("checkpoint of a few rows");
    assert_eq!(slices(), 0);
    check(&store, &workload.rows, "after a few rows");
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
        move || {
            let gap = gaps.fetch_add(1, Ordering::AcqRel) as i64;
            if gap >= 3 {
                return;
            }
            std::thread::scope(|scope| {
                scope.spawn(|| {
                    let mut workload = workload.lock().expect("workload");
                    // Each of them small enough to use all of the room.
                    for part in 0..4 {
                        let first = 10_000 + gap * 2_000 + part * 500;
                        workload.add(first..first + 500, 100);
                    }
                });
            });
        }
    };
    super::checkpoint_slices::BETWEEN_SLICES.with(|slot| *slot.borrow_mut() = Some(Box::new(hook)));
    take_republished_collections();
    store.checkpoint().expect("checkpoint in slices");
    super::checkpoint_slices::BETWEEN_SLICES.with(|slot| slot.borrow_mut().take());
    assert!(gaps.load(Ordering::Acquire) >= 3);
    assert_eq!(waits(), 0, "statements that waited for the checkpoint");
    assert_eq!(take_republished_collections(), Vec::<String>::new());
    drop(in_flight);
    let rows = workload.lock().expect("workload").rows.clone();
    check(&store, &rows, "after the checkpoint");
    store.graceful_shutdown(false).expect("shutdown");
}

/// Statements of many rows leave a part of the room behind the slices to the
/// small ones: the third of them waits for the end of the list, and an
/// `UPDATE` of one row beside it does not.
#[test]
fn large_statements_leave_room_behind_the_slices_to_small_ones() {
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
    let in_flight = paged
        .claim_volume_delta_handoff_for_test("scores")
        .expect("no checkpoint in flight");
    workload.add(0..5_000, 100);
    let workload = Arc::new(Mutex::new(workload));
    let third = Arc::new(Mutex::new(None));
    let hook = {
        let workload = Arc::clone(&workload);
        let third = Arc::clone(&third);
        let store = store.clone();
        let mut first_gap = true;
        move || {
            if !std::mem::take(&mut first_gap) {
                return;
            }
            let paged = store.db().store();
            let waits = || paged.volume_delta_telemetry().handoff_headroom_waits;
            std::thread::scope(|scope| {
                scope.spawn(|| {
                    let mut workload = workload.lock().expect("workload");
                    workload.add(10_000..12_000, 100);
                    workload.add(12_000..14_000, 100);
                });
            });
            assert_eq!(waits(), 0, "two of them have room");
            let large = {
                let store = store.clone();
                std::thread::spawn(move || {
                    store
                        .execute_query(
                            "UPDATE scores SET score = score + 100                              WHERE id >= 14000 AND id < 16000",
                        )
                        .expect("third large statement");
                })
            };
            let limit = std::time::Instant::now() + std::time::Duration::from_secs(60);
            while waits() == 0 {
                assert!(!large.is_finished(), "the third one took the room");
                assert!(std::time::Instant::now() < limit, "it never waited");
                std::thread::sleep(std::time::Duration::from_millis(1));
            }
            std::thread::scope(|scope| {
                scope.spawn(|| workload.lock().expect("workload").add(20_000..20_001, 100));
            });
            assert_eq!(waits(), 1, "the statement of one row waited too");
            *third.lock().expect("third") = Some(large);
        }
    };
    super::checkpoint_slices::BETWEEN_SLICES.with(|slot| *slot.borrow_mut() = Some(Box::new(hook)));
    take_republished_collections();
    store.checkpoint().expect("checkpoint in slices");
    super::checkpoint_slices::BETWEEN_SLICES.with(|slot| slot.borrow_mut().take());
    let large = third.lock().expect("third").take();
    large
        .expect("a gap between two slices")
        .join()
        .expect("third large statement");
    assert_eq!(take_republished_collections(), Vec::<String>::new());
    drop(in_flight);
    let mut rows = workload.lock().expect("workload").rows.clone();
    for (_, score) in rows.range_mut(14_000..16_000) {
        *score += 100;
    }
    check(&store, &rows, "after the checkpoint");
    store.graceful_shutdown(false).expect("shutdown");
}

/// Rows written since the last checkpoint, and then replaced or deleted by a
/// transaction that is open during the next one. Their records in the log do
/// not have that change yet, and the checkpoint took this for a difference and
/// copied the whole table.
#[test]
fn an_open_transaction_on_new_rows_copies_no_table() {
    for end in ["COMMIT", "ROLLBACK"] {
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
        workload.add(0..100, 100);
        workload.insert(20_000..20_050);
        set_current_connection_id(921);
        workload.sql("BEGIN");
        workload.sql("UPDATE scores SET score = score + 7000 WHERE id >= 50 AND id < 60");
        workload.sql("UPDATE scores SET score = score + 7000 WHERE id >= 20010 AND id < 20020");
        workload.sql("DELETE FROM scores WHERE id >= 80 AND id < 85");
        clear_current_connection_id();
        take_republished_collections();
        store.checkpoint().expect("checkpoint beside it");
        assert_eq!(
            take_republished_collections(),
            Vec::<String>::new(),
            "{end}"
        );
        check(&store, &workload.rows, &format!("before {end}"));
        // Again with nothing new, and with other rows.
        store.checkpoint().expect("second checkpoint beside it");
        workload.add(200..210, 100);
        store.checkpoint().expect("third checkpoint beside it");
        assert_eq!(
            take_republished_collections(),
            Vec::<String>::new(),
            "{end}"
        );
        set_current_connection_id(921);
        workload.sql(end);
        clear_current_connection_id();
        if end == "COMMIT" {
            for ids in [50..60, 20_010..20_020] {
                for (_, score) in workload.rows.range_mut(ids) {
                    *score += 7_000;
                }
            }
            workload.rows.retain(|id, _| !(80..85).contains(id));
        }
        check(&store, &workload.rows, &format!("after {end}"));
        store.checkpoint().expect("checkpoint after it");
        assert_eq!(
            take_republished_collections(),
            Vec::<String>::new(),
            "{end}"
        );
        check(&store, &workload.rows, &format!("{end}, then a checkpoint"));
        store.graceful_shutdown(false).expect("shutdown");
        workload.store = None;
        drop(store);
        assert_file_is_clean(&path);
        let store = open(&path);
        check(&store, &workload.rows, &format!("{end}, then a start"));
        store.graceful_shutdown(false).expect("shutdown");
    }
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
    super::impl_pages::REPLACED_ROWS_FREED.with(|freed| freed.borrow_mut().clear());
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
    // Only a checkpoint by volume lets the writers go on before its pages.
    store
        .checkpoint_for_volume_delta(|| {})
        .expect("the checkpoint after it");
    // The rows in memory are freed when nobody waits for it.
    let freed = super::impl_pages::REPLACED_ROWS_FREED.with(|freed| freed.borrow().clone());
    assert!(
        freed.iter().any(|(segments, _)| *segments > 0) && freed.iter().all(|(_, held)| !held),
        "{freed:?}"
    );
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
        paged.volume_deltas.begin_list("scores", Vec::new());
        waiting.join().expect("statement");
    });
    assert!(
        started.elapsed() < limit / 2,
        "it waited for the checkpoint"
    );
    paged.volume_deltas.end_slices("scores");
    drop(in_flight);
}

/// A long read of a tree is waited for before a slice stops the writers, and
/// not with them stopped.
#[test]
fn no_slice_begins_while_a_reader_holds_a_tree() {
    use super::checkpoint_slices::{BETWEEN_SLICES, SLICES_BEGUN, SLICES_WRITTEN};
    let directory = tempfile::tempdir().expect("temporary directory");
    let store = open(&directory.path().join("slices.rdb"));
    let mut workload = Workload {
        store: Some(store.clone()),
        rows: BTreeMap::new(),
    };
    workload.sql("CREATE TABLE scores (id INTEGER PRIMARY KEY, score INTEGER, payload TEXT)");
    workload.sql("CREATE INDEX scores_score ON scores (score)");
    workload.insert(0..6_000);
    store.checkpoint().expect("first checkpoint");
    workload.add(0..3_000, 100);
    let held = Arc::new(AtomicUsize::new(0));
    let hook = {
        let (paged, held) = (store.db().store(), Arc::clone(&held));
        let mut gap = 0;
        move || {
            let tree = match gap {
                1 => paged.btree_indices.read().get("scores").cloned(),
                3 => paged
                    .key_indices
                    .read()
                    .get("scores")
                    .map(|keys| Arc::clone(&keys.tree)),
                5 => paged
                    .key_indices
                    .read()
                    .get("scores")
                    .and_then(|keys| keys.secondary.values().next())
                    .map(|index| Arc::clone(&index.tree)),
                _ => None,
            };
            gap += 1;
            if let Some(tree) = tree {
                held.fetch_add(1, Ordering::AcqRel);
                std::thread::spawn(move || {
                    std::thread::sleep(std::time::Duration::from_millis(300));
                    drop(tree);
                });
            }
        }
    };
    BETWEEN_SLICES.with(|slot| *slot.borrow_mut() = Some(Box::new(hook)));
    SLICES_BEGUN.with(|begun| begun.set(0));
    SLICES_WRITTEN.with(|written| written.set(0));
    take_republished_collections();
    store.checkpoint().expect("checkpoint in slices");
    BETWEEN_SLICES.with(|slot| slot.borrow_mut().take());
    assert_eq!(held.load(Ordering::Acquire), 3, "trees that were held");
    let written = SLICES_WRITTEN.with(|written| written.get());
    assert!(written > 6, "{written} slices");
    assert_eq!(SLICES_BEGUN.with(|begun| begun.get()), written);
    assert_eq!(take_republished_collections(), Vec::<String>::new());
    check(&store, &workload.rows, "after the checkpoint");
    store.graceful_shutdown(false).expect("shutdown");
}

/// A checkpoint writes a few hundred changed rows of one table itself. The same
/// number in each of many tables goes in pieces: together they are a long stop.
#[test]
fn many_tables_share_the_rows_left_to_the_checkpoint() {
    use super::checkpoint_slices::SLICES_WRITTEN;
    const TABLES: usize = 8;
    let directory = tempfile::tempdir().expect("temporary directory");
    let path = directory.path().join("slices.rdb");
    let store = open(&path);
    let sql = |store: &RedDBRuntime, sql: &str| {
        let answer = store.execute_query(sql);
        answer
            .unwrap_or_else(|error| panic!("{sql}: {error}"))
            .result
            .records
    };
    for table in 0..TABLES {
        sql(
            &store,
            &format!("CREATE TABLE many{table} (id INTEGER PRIMARY KEY, score INTEGER)"),
        );
        let rows: Vec<_> = (0..1_000).map(|id| format!("({id}, 0)")).collect();
        let rows = rows.join(",");
        sql(
            &store,
            &format!("INSERT INTO many{table} (id, score) VALUES {rows}"),
        );
    }
    store.checkpoint().expect("first checkpoint");
    let written = |tables: usize| {
        for table in 0..tables {
            sql(
                &store,
                &format!("UPDATE many{table} SET score = score + 1 WHERE id < 200"),
            );
        }
        SLICES_WRITTEN.with(|written| written.set(0));
        store.checkpoint().expect("checkpoint");
        SLICES_WRITTEN.with(|written| written.get())
    };
    assert_eq!(written(1), 0, "one table");
    assert!(written(TABLES) >= TABLES, "all tables");

    let check = |store: &RedDBRuntime| {
        for table in 0..TABLES {
            for (score, rows) in [(0, 800), (1 + i64::from(table == 0), 200)] {
                let found = sql(
                    store,
                    &format!("SELECT id FROM many{table} WHERE score = {score}"),
                );
                assert_eq!(found.len(), rows, "table {table}, score {score}");
            }
        }
    };
    check(&store);
    store.graceful_shutdown(false).expect("shutdown");
    drop(store);
    assert_file_is_clean(&path);
    check(&open(&path));
}

/// Rows that nobody changes are found over each of their keys, every time,
/// while checkpoints write changes of their neighbours that split and merge
/// the pages of the table and of its indexes.
#[test]
fn lookups_without_a_pause_beside_the_pages_of_checkpoints_find_every_row() {
    const ROWS: i64 = 12_000;
    const TURNS: i64 = 6;
    let directory = tempfile::tempdir().expect("temporary directory");
    let path = directory.path().join("slices.rdb");
    let store = open(&path);
    let mut workload = Workload {
        store: Some(store.clone()),
        rows: BTreeMap::new(),
    };
    workload.sql("CREATE TABLE scores (id INTEGER PRIMARY KEY, score INTEGER, payload TEXT)");
    workload.sql("CREATE INDEX scores_payload ON scores (payload)");
    workload.insert(0..ROWS);
    store.checkpoint().expect("first checkpoint");
    // Of 1,000 rows the first 50 stay as they are.
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let readers = (0..3_i64)
        .map(|k| {
            let (store, stop) = (store.clone(), Arc::clone(&stop));
            std::thread::spawn(move || {
                let mut lookups = 0_i64;
                while !stop.load(Ordering::Relaxed) {
                    let n = lookups * 7 + k;
                    let id = n % (ROWS / 1_000) * 1_000 + n / 12 % 50;
                    let by = match k {
                        0 | 1 => format!("id = {id}"),
                        _ => format!("payload = 'payload-{id}'"),
                    };
                    let sql = format!("SELECT id, score FROM scores WHERE {by}");
                    let found = store.execute_query(&sql).expect(&sql).result.records;
                    let found = found
                        .iter()
                        .map(|row| (integer(row.get("id")), integer(row.get("score"))))
                        .collect::<Vec<_>>();
                    assert_eq!(found, [(id, id % 7)], "{sql}, lookup {lookups}");
                    lookups += 1;
                }
                lookups
            })
        })
        .collect::<Vec<_>>();
    super::checkpoint_slices::SLICES_WRITTEN.with(|written| written.set(0));
    for turn in 0..TURNS {
        for block in 0..ROWS / 1_000 {
            let (first, end) = (block * 1_000 + 50, block * 1_000 + 1_000);
            if (block + turn) % 2 == 0 {
                workload.delete(first..end);
            } else if turn > 0 {
                // Deleted in the turn before.
                workload.insert(first..end);
            }
            if (block + turn) % 2 == 1 {
                workload.add(first..first + 300, 100);
            }
        }
        store.checkpoint().expect("checkpoint beside lookups");
        assert!(
            readers.iter().all(|reader| !reader.is_finished()),
            "a lookup failed in turn {turn}"
        );
    }
    stop.store(true, Ordering::Relaxed);
    for reader in readers {
        assert!(reader.join().expect("lookups") > 0);
    }
    assert!(super::checkpoint_slices::SLICES_WRITTEN.with(|written| written.get()) > 0);
    check(&store, &workload.rows, "after the last checkpoint");
    store.graceful_shutdown(false).expect("shutdown");
    drop((store, workload.store.take()));
    assert_file_is_clean(&path);
    check(&open(&path), &workload.rows, "after a restart");
}

/// Entries of rows that nobody changes are in their index, every time, while
/// slices split and merge its pages. The readers come without a lock and stay
/// for one descent, as a lookup by an index does.
#[test]
fn no_index_entry_is_missing_while_slices_merge_its_pages() {
    const ROWS: i64 = 12_000;
    let directory = tempfile::tempdir().expect("temporary directory");
    let store = open(&directory.path().join("slices.rdb"));
    let mut workload = Workload {
        store: Some(store.clone()),
        rows: BTreeMap::new(),
    };
    workload.sql("CREATE TABLE scores (id INTEGER PRIMARY KEY, score INTEGER, payload TEXT)");
    workload.sql("CREATE INDEX scores_payload ON scores (payload)");
    workload.insert(0..ROWS);
    store.checkpoint().expect("first checkpoint");
    let entries = |tree: &crate::storage::engine::BTree| {
        let mut keys = std::collections::BTreeSet::new();
        let mut cursor = tree.cursor_first().expect("cursor");
        while let Some((key, _)) = cursor.next().expect("an entry") {
            keys.insert(key);
        }
        keys
    };
    let paged = store.db().store();
    let find = {
        let paged = Arc::clone(&paged);
        let (name, identity) = {
            let keys = paged.key_indices.read();
            let (name, index) = keys["scores"]
                .secondary
                .iter()
                .find(|(name, _)| !name.contains("reddb/"))
                .expect("an index");
            (name.clone(), index.identity.clone())
        };
        move || {
            paged
                .resolve_secondary_index_unfenced_handles("scores", &name, &identity)
                .map(|(tree, _, _)| tree)
        }
    };
    let find = Arc::new(find);
    // Which entries stay is what the first round of changes leaves.
    let before = entries(&find().expect("the index"));
    let change = |workload: &mut Workload, turn: i64| {
        for block in 0..ROWS / 1_000 {
            let (first, end) = (block * 1_000 + 50, block * 1_000 + 1_000);
            if (block + turn) % 2 == 0 {
                workload.delete(first..end);
            } else if turn > 0 {
                workload.insert(first..end);
            }
        }
        store.checkpoint().expect("checkpoint");
    };
    change(&mut workload, 0);
    let first = entries(&find().expect("the index"));
    change(&mut workload, 1);
    let second = entries(&find().expect("the index"));
    let stay: Arc<Vec<Vec<u8>>> = Arc::new(
        before
            .intersection(&first)
            .filter(|key| second.contains(*key))
            .cloned()
            .collect(),
    );
    assert!(stay.len() >= 600, "{} entries stay", stay.len());

    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let readers = (0..3_usize)
        .map(|k| {
            let (find, stay, stop) = (Arc::clone(&find), Arc::clone(&stay), Arc::clone(&stop));
            std::thread::spawn(move || {
                let mut lookups = 0_usize;
                while !stop.load(Ordering::Relaxed) {
                    let key = &stay[(lookups * 7 + k) % stay.len()];
                    if let Some(tree) = find() {
                        let found = tree.get(key).expect("a lookup beside slices");
                        assert!(found.is_some(), "lookup {lookups}: an entry is missing");
                    }
                    lookups += 1;
                    // A slice needs a moment without a reader.
                    let resumed = std::time::Instant::now();
                    while resumed.elapsed() < std::time::Duration::from_micros(8) {
                        std::hint::spin_loop();
                    }
                }
                lookups
            })
        })
        .collect::<Vec<_>>();
    super::checkpoint_slices::SLICES_WRITTEN.with(|written| written.set(0));
    for turn in 2..10 {
        change(&mut workload, turn);
        assert!(
            readers.iter().all(|reader| !reader.is_finished()),
            "a lookup failed in turn {turn}"
        );
    }
    stop.store(true, Ordering::Relaxed);
    for reader in readers {
        assert!(reader.join().expect("lookups") > 1_000);
    }
    assert!(super::checkpoint_slices::SLICES_WRITTEN.with(|written| written.get()) > 8);
    check(&store, &workload.rows, "after the last checkpoint");
    store.graceful_shutdown(false).expect("shutdown");
}

/// A lookup that had the way to an index before the delta began can come for the
/// tree after its readers were counted. It keeps the tree as it was.
#[test]
fn an_index_that_a_lookup_took_last_does_not_change_under_it() {
    // In slices, and by the checkpoint itself.
    for changed in [3_000, 100] {
        let directory = tempfile::tempdir().expect("temporary directory");
        let store = open(&directory.path().join("slices.rdb"));
        let mut workload = Workload {
            store: Some(store.clone()),
            rows: BTreeMap::new(),
        };
        workload.sql("CREATE TABLE scores (id INTEGER PRIMARY KEY, score INTEGER, payload TEXT)");
        workload.sql("CREATE INDEX scores_score ON scores (score)");
        workload.insert(0..6_000);
        store.checkpoint().expect("first checkpoint");
        workload.add(0..changed, 100);

        let lookup = Arc::new(Mutex::new(None));
        let trees: Vec<_> = store.db().store().key_indices.read()["scores"]
            .secondary
            .values()
            .map(|index| Arc::downgrade(&index.tree))
            .collect();
        let hook = {
            let lookup = Arc::clone(&lookup);
            move || {
                let (took, waiting) = std::sync::mpsc::channel();
                let reader = std::thread::spawn(move || {
                    let trees: Vec<_> = trees
                        .iter()
                        .map(|tree| tree.upgrade().expect("a published index"))
                        .collect();
                    let entries = || {
                        let mut entries = Vec::new();
                        for tree in &trees {
                            let mut cursor = tree.cursor_first().expect("cursor");
                            while let Some((key, _)) = cursor.next().expect("an entry") {
                                entries.push(key);
                            }
                        }
                        entries
                    };
                    let first = entries();
                    // Not before: the change could be over by the first reading.
                    took.send(()).expect("the delta waits");
                    std::thread::sleep(std::time::Duration::from_millis(300));
                    first == entries()
                });
                waiting.recv().expect("the lookup has the trees");
                *lookup.lock().expect("lookup") = Some(reader);
            }
        };
        super::checkpoint_cold_append::BEFORE_THE_TREES_CHANGE
            .set(Some(("scores", Box::new(hook))));
        store.checkpoint().expect("checkpoint beside a lookup");
        let reader = lookup.lock().expect("lookup").take().expect("a delta");
        assert!(
            reader.join().expect("lookup"),
            "{changed} rows: an index changed under its reader"
        );
        check(&store, &workload.rows, "after the checkpoint");
        store.checkpoint().expect("checkpoint without a reader");
        check(&store, &workload.rows, "after the next checkpoint");
        store.graceful_shutdown(false).expect("shutdown");
    }
}

/// A lookup of an index holds no lock that a slice waits for. It waits itself
/// while the slice changes the trees: on its way down it could come to a page
/// that was merged into another one.
#[test]
fn no_lookup_enters_an_index_while_a_slice_changes_it() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let store = open(&directory.path().join("slices.rdb"));
    let mut workload = Workload {
        store: Some(store.clone()),
        rows: BTreeMap::new(),
    };
    workload.sql("CREATE TABLE scores (id INTEGER PRIMARY KEY, score INTEGER, payload TEXT)");
    workload.sql("CREATE INDEX scores_payload ON scores (payload)");
    workload.insert(0..6_000);
    store.checkpoint().expect("first checkpoint");
    workload.add(0..3_000, 100);

    let lookup = Arc::new(Mutex::new(None));
    let hook = {
        let (paged, lookup) = (store.db().store(), Arc::clone(&lookup));
        move || {
            let (name, identity) = {
                let keys = paged.key_indices.read();
                let (name, index) = keys["scores"].secondary.iter().next().expect("an index");
                (name.clone(), index.identity.clone())
            };
            let (began, waiting) = std::sync::mpsc::channel();
            let reader = std::thread::spawn(move || {
                began.send(()).expect("the slice waits");
                paged
                    .resolve_secondary_index_unfenced_handles("scores", &name, &identity)
                    .is_some()
            });
            waiting.recv().expect("the lookup began");
            std::thread::sleep(std::time::Duration::from_millis(300));
            assert!(!reader.is_finished(), "a lookup beside changing pages");
            *lookup.lock().expect("lookup") = Some(reader);
        }
    };
    super::checkpoint_cold_append::BEFORE_THE_TREES_CHANGE.set(Some(("scores", Box::new(hook))));
    super::checkpoint_slices::SLICES_WRITTEN.with(|written| written.set(0));
    store.checkpoint().expect("checkpoint in slices");
    assert!(super::checkpoint_slices::SLICES_WRITTEN.with(|written| written.get()) > 0);
    let reader = lookup.lock().expect("lookup").take().expect("a slice");
    assert!(reader.join().expect("lookup"), "the tree is there again");
    check(&store, &workload.rows, "after the checkpoint");
    store.graceful_shutdown(false).expect("shutdown");
}

fn while_a_piece_is_built(hook: impl FnMut() + 'static) {
    super::checkpoint_exchange::WHILE_A_PIECE_IS_BUILT
        .with(|slot| *slot.borrow_mut() = Some(Box::new(hook)));
}

/// A definition needs the page ownership epoch. It doesn't wait for the end of
/// the piece, and the rows of the piece are written by the next one.
#[test]
fn a_definition_takes_the_pages_of_a_piece_that_is_being_built() {
    const DEFINITIONS: usize = 3;
    let directory = tempfile::tempdir().expect("temporary directory");
    let path = directory.path().join("slices.rdb");
    let store = open(&path);
    let mut workload = Workload {
        store: Some(store.clone()),
        rows: BTreeMap::new(),
    };
    workload.sql("CREATE TABLE scores (id INTEGER PRIMARY KEY, score INTEGER, payload TEXT)");
    workload.sql("CREATE INDEX scores_score ON scores (score)");
    workload.insert(0..8_000);
    store.checkpoint().expect("first checkpoint");
    workload.add(0..3_000, 100);
    let definitions = Arc::new(Mutex::new(Vec::new()));
    {
        let (store, definitions) = (store.clone(), Arc::clone(&definitions));
        let mut looks = 0;
        while_a_piece_is_built(move || {
            looks += 1;
            let mut definitions = definitions.lock().expect("definitions");
            if looks % 3 != 0 || definitions.len() == DEFINITIONS {
                return;
            }
            let number = definitions.len();
            let entities = store.db().store();
            let epoch = entities.ownership_active_epoch.load(Ordering::Acquire);
            let store = store.clone();
            definitions.push(std::thread::spawn(move || {
                store
                    .execute_query(&format!("CREATE TABLE beside{number} (id INTEGER)"))
                    .expect("define a table");
                store
                    .db()
                    .store()
                    .flush_paged_registry()
                    .expect("publish the registry");
            }));
            let waited = std::time::Instant::now();
            while !entities.volume_deltas.is_prewrite_cancel_requested(epoch) {
                assert!(
                    waited.elapsed() < std::time::Duration::from_secs(30),
                    "nobody asked for the epoch"
                );
                std::thread::yield_now();
            }
        });
    }
    super::checkpoint_slices::SLICES_WRITTEN.with(|written| written.set(0));
    take_republished_collections();
    store.checkpoint().expect("checkpoint in pieces");
    super::checkpoint_exchange::WHILE_A_PIECE_IS_BUILT.with(|slot| slot.borrow_mut().take());
    let definitions = std::mem::take(&mut *definitions.lock().expect("definitions"));
    assert_eq!(definitions.len(), DEFINITIONS);
    for definition in definitions {
        definition.join().expect("definition");
    }
    let pieces = super::checkpoint_slices::SLICES_WRITTEN.with(|written| written.get());
    assert!(pieces >= 3_000 / 256, "{pieces} pieces");
    assert_eq!(take_republished_collections(), Vec::<String>::new());
    check(&store, &workload.rows, "after the checkpoint");
    store.graceful_shutdown(false).expect("shutdown");
    let rows = std::mem::take(&mut workload.rows);
    drop((store, workload));
    assert_file_is_clean(&path);
    let store = open(&path);
    check(&store, &rows, "after a restart");
    store.graceful_shutdown(false).expect("shutdown");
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
        ("build", false),
        ("exchange", false),
        ("collections", false),
        ("published", false),
        ("cut", false),
        ("4", true),
        ("9", true),
        ("exchange", true),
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
        let gaps = match kill {
            "exchange" | "build" => EXCHANGE_AFTER + 1,
            _ => kill.parse::<usize>().map_or(GAPS, |gap| gap + 1),
        };
        for gap in 0..gaps {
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
