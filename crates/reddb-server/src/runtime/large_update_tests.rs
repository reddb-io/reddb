//! An `UPDATE` of many rows beside statements that change other rows (B-1016).
use super::index_store::MutationTestPhase;
use super::mvcc::{clear_current_connection_id, set_current_connection_id};
use super::RedDBRuntime;
use reddb_types::Value;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{mpsc, Arc};
use std::time::Duration;

const ROWS: i64 = 2_000;

/// The key and a second column with `UNIQUE`.
fn table(directory: &tempfile::TempDir) -> Arc<RedDBRuntime> {
    table_with(directory, "INTEGER UNIQUE")
}

fn table_with(directory: &tempfile::TempDir, code: &str) -> Arc<RedDBRuntime> {
    let options = crate::RedDBOptions::persistent(directory.path().join("large.rdb"))
        .with_bounded_disk_residency(true)
        .with_memory_budget(128 * 1024 * 1024);
    let runtime = RedDBRuntime::with_options(options).expect("runtime");
    runtime
        .execute_query(&format!(
            "CREATE TABLE stock (id INTEGER PRIMARY KEY, code {code}, n INTEGER)"
        ))
        .expect("table");
    let rows = (0..ROWS)
        .map(|id| format!("({id},{id},0)"))
        .collect::<Vec<_>>();
    for rows in rows.chunks(500) {
        let sql = format!("INSERT INTO stock (id, code, n) VALUES {}", rows.join(","));
        runtime.execute_query(&sql).expect("rows");
    }
    runtime.checkpoint().expect("checkpoint");
    Arc::new(runtime)
}

fn number(runtime: &RedDBRuntime, sql: &str) -> i64 {
    let answer = runtime.execute_query(sql).expect(sql);
    match answer.result.records[0].get("n") {
        Some(Value::Integer(n) | Value::BigInt(n)) => *n,
        Some(Value::UnsignedInteger(n)) => *n as i64,
        Some(Value::Float(n)) => *n as i64,
        other => panic!("{sql}: {other:?}"),
    }
}

/// Starts `sql` on a thread and stops it after it has found its rows. The
/// sender lets it go on.
fn stopped_after_the_search(
    runtime: &Arc<RedDBRuntime>,
    sql: &'static str,
) -> (std::thread::JoinHandle<u64>, mpsc::Sender<()>) {
    let (found, has_found) = mpsc::channel();
    let (go, may_go) = mpsc::channel::<()>();
    let (found, may_go) = (
        parking_lot::Mutex::new(found),
        parking_lot::Mutex::new(may_go),
    );
    let first = AtomicBool::new(true);
    runtime
        .index_store_ref()
        .set_mutation_test_hook(Some(Arc::new(move |_, phase| {
            if phase == MutationTestPhase::DmlTargetsSelected && first.swap(false, Ordering::SeqCst)
            {
                let _ = found.lock().send(());
                let _ = may_go.lock().recv_timeout(Duration::from_secs(60));
            }
        })));
    let server = Arc::clone(runtime);
    let large = std::thread::spawn(move || server.execute_query(sql).expect(sql).affected_rows);
    has_found
        .recv_timeout(Duration::from_secs(60))
        .expect("the large UPDATE finds its rows");
    (large, go)
}

/// Runs `sql` on another thread; `None` when it is still waiting after a while.
fn soon(
    runtime: &Arc<RedDBRuntime>,
    sql: &'static str,
    wait: Duration,
) -> (Option<Result<u64, String>>, std::thread::JoinHandle<()>) {
    let (done, is_done) = mpsc::channel();
    let server = Arc::clone(runtime);
    let thread = std::thread::spawn(move || {
        let answer = server
            .execute_query(sql)
            .map(|answer| answer.affected_rows)
            .map_err(|error| error.to_string());
        let _ = done.send(answer);
    });
    (is_done.recv_timeout(wait).ok(), thread)
}

#[test]
fn a_large_update_lets_others_change_other_rows_and_its_own() {
    let directory = tempfile::tempdir().expect("directory");
    // An `INSERT` locks only its key where the key is the one rule.
    let runtime = table_with(&directory, "INTEGER");
    let (large, go) = stopped_after_the_search(
        &runtime,
        "UPDATE stock SET n = n + 1 WHERE id >= 0 AND id < 1000",
    );
    let long = Duration::from_secs(30);
    // A row that the large one does not have, one that it has found, and one
    // that no longer is what it looked for.
    for sql in [
        "UPDATE stock SET n = n + 10 WHERE id = 1500",
        "UPDATE stock SET n = n + 10 WHERE id = 500",
        "INSERT INTO stock (id, code, n) VALUES (5000, 5000, 0)",
    ] {
        let (answer, thread) = soon(&runtime, sql, long);
        assert_eq!(answer, Some(Ok(1)), "{sql}");
        thread.join().expect(sql);
    }
    // The keys stay taken, whether the large one has their rows or not.
    for sql in [
        "INSERT INTO stock (id, code, n) VALUES (500, 6000, 0)",
        "INSERT INTO stock (id, code, n) VALUES (1500, 6001, 0)",
    ] {
        let (answer, thread) = soon(&runtime, sql, long);
        assert!(matches!(answer, Some(Err(_))), "{sql}: {answer:?}");
        thread.join().expect(sql);
    }
    go.send(()).expect("the large UPDATE waits");
    assert_eq!(large.join().expect("large UPDATE"), 1_000);
    runtime.index_store_ref().set_mutation_test_hook(None);
    let n = |id: i64| number(&runtime, &format!("SELECT n FROM stock WHERE id = {id}"));
    assert_eq!((n(500), n(501), n(1500), n(5000)), (11, 1, 10, 0));
    let all = "SELECT SUM(n) AS n FROM stock";
    assert_eq!(number(&runtime, all), 1_020);
    assert_eq!(
        number(&runtime, "SELECT COUNT(*) AS n FROM stock"),
        ROWS + 1
    );
    drop(runtime);
    // The same after a start.
    let options = crate::RedDBOptions::persistent(directory.path().join("large.rdb"));
    let runtime = RedDBRuntime::with_options(options).expect("start");
    assert_eq!(number(&runtime, all), 1_020);
    assert_eq!(
        number(&runtime, "SELECT COUNT(*) AS n FROM stock"),
        ROWS + 1
    );
}

#[test]
fn a_row_that_stopped_matching_is_left_alone() {
    let directory = tempfile::tempdir().expect("directory");
    let runtime = table(&directory);
    let (large, go) = stopped_after_the_search(
        &runtime,
        "UPDATE stock SET n = n + 1 WHERE n = 0 AND id < 1000",
    );
    let (answer, thread) = soon(
        &runtime,
        "UPDATE stock SET n = 7 WHERE id = 500",
        Duration::from_secs(30),
    );
    assert_eq!(answer, Some(Ok(1)));
    thread.join().expect("one row");
    go.send(()).expect("the large UPDATE waits");
    assert_eq!(large.join().expect("large UPDATE"), 999);
    runtime.index_store_ref().set_mutation_test_hook(None);
    assert_eq!(number(&runtime, "SELECT n FROM stock WHERE id = 500"), 7);
    assert_eq!(number(&runtime, "SELECT SUM(n) AS n FROM stock"), 999 + 7);
}

/// A statement that changes a key, or a column with `UNIQUE`, still locks the
/// table, and it waits for a large one that does not. So does an `INSERT` into
/// a table with a second rule.
#[test]
fn an_update_of_a_key_still_waits_and_makes_others_wait() {
    let directory = tempfile::tempdir().expect("directory");
    let runtime = table(&directory);
    let short = Duration::from_millis(500);
    for (first, second) in [
        (
            "UPDATE stock SET id = id + 10000 WHERE id >= 0 AND id < 300",
            "UPDATE stock SET n = n + 1 WHERE id = 1500",
        ),
        (
            "UPDATE stock SET code = code + 10000 WHERE id >= 300 AND id < 600",
            "UPDATE stock SET n = n + 1 WHERE id = 1500",
        ),
        (
            "UPDATE stock SET n = n + 1 WHERE id >= 600 AND id < 900",
            "UPDATE stock SET id = 20000 WHERE id = 1600",
        ),
        (
            "UPDATE stock SET n = n + 1 WHERE id >= 600 AND id < 900",
            "DELETE FROM stock WHERE id = 1601",
        ),
        (
            "UPDATE stock SET n = n + 1 WHERE id >= 600 AND id < 900",
            "INSERT INTO stock (id, code, n) VALUES (30000, 30000, 0)",
        ),
    ] {
        let (large, go) = stopped_after_the_search(&runtime, first);
        let (answer, thread) = soon(&runtime, second, short);
        assert_eq!(answer, None, "{second} beside {first}");
        go.send(()).expect("the first one waits");
        assert_eq!(large.join().expect(first), 300, "{first}");
        thread.join().expect(second);
        runtime.index_store_ref().set_mutation_test_hook(None);
    }
    assert_eq!(number(&runtime, "SELECT SUM(n) AS n FROM stock"), 902);
    // One row less, one more.
    assert_eq!(number(&runtime, "SELECT COUNT(*) AS n FROM stock"), ROWS);
}

/// Large ones and one-row ones on the same rows, from many threads: no change
/// is lost, and no key appears twice.
#[test]
fn many_updates_of_the_same_rows_lose_nothing() {
    let directory = tempfile::tempdir().expect("directory");
    let runtime = table(&directory);
    let stop = Arc::new(AtomicBool::new(false));
    let ones = (0..4_i64)
        .map(|k| {
            let (runtime, stop) = (Arc::clone(&runtime), Arc::clone(&stop));
            std::thread::spawn(move || {
                let mut changed = 0;
                let mut id = k * 37;
                while !stop.load(Ordering::Relaxed) {
                    id = (id * 31 + 17) % ROWS;
                    let sql = format!("UPDATE stock SET n = n + 1 WHERE id = {id}");
                    changed += runtime.execute_query(&sql).expect(&sql).affected_rows;
                    let sql = format!("INSERT INTO stock (id, code, n) VALUES ({id}, -1, 0)");
                    assert!(runtime.execute_query(&sql).is_err(), "{id} is there twice");
                }
                changed
            })
        })
        .collect::<Vec<_>>();
    let large = (0..2_i64)
        .map(|k| {
            let runtime = Arc::clone(&runtime);
            std::thread::spawn(move || {
                let mut changed = 0;
                for turn in 0..15 {
                    let first = (k * 400 + turn * 130) % (ROWS - 700);
                    let end = first + 700;
                    let sql =
                        format!("UPDATE stock SET n = n + 1 WHERE id >= {first} AND id < {end}");
                    changed += runtime.execute_query(&sql).expect(&sql).affected_rows;
                }
                changed
            })
        })
        .collect::<Vec<_>>();
    let mut changed = 0;
    for thread in large {
        changed += thread.join().expect("large UPDATE");
    }
    assert_eq!(changed, 2 * 15 * 700);
    stop.store(true, Ordering::Relaxed);
    for thread in ones {
        changed += thread.join().expect("one-row UPDATE");
    }
    assert_eq!(
        number(&runtime, "SELECT SUM(n) AS n FROM stock"),
        changed as i64
    );
    assert_eq!(number(&runtime, "SELECT COUNT(*) AS n FROM stock"), ROWS);
}

const LONG_ROWS: i64 = 16_000;
const LARGE_TURNS: i64 = 40;

/// So many rows that a range of up to 500 keys is found over the key.
fn long_table(directory: &tempfile::TempDir) -> Arc<RedDBRuntime> {
    let options = crate::RedDBOptions::persistent(directory.path().join("long.rdb"))
        .with_bounded_disk_residency(true)
        .with_memory_budget(128 * 1024 * 1024);
    let runtime = RedDBRuntime::with_options(options).expect("runtime");
    runtime
        .execute_query("CREATE TABLE stock (id INTEGER PRIMARY KEY, n INTEGER)")
        .expect("table");
    for first in (0..LONG_ROWS).step_by(1_000) {
        let rows = (first..first + 1_000)
            .map(|id| format!("({id},0)"))
            .collect::<Vec<_>>();
        let sql = format!("INSERT INTO stock (id, n) VALUES {}", rows.join(","));
        runtime.execute_query(&sql).expect("rows");
    }
    runtime.checkpoint().expect("checkpoint");
    Arc::new(runtime)
}

/// Counts the rows that a walk of the table looks at.
fn count_walked(runtime: &RedDBRuntime) -> Arc<AtomicUsize> {
    let walked = Arc::new(AtomicUsize::new(0));
    let seen = Arc::clone(&walked);
    runtime
        .index_store_ref()
        .set_mutation_test_hook(Some(Arc::new(move |_, phase| {
            if phase == MutationTestPhase::DmlTargetScanCandidate {
                seen.fetch_add(1, Ordering::Relaxed);
            }
        })));
    walked
}

fn on_connection(runtime: &RedDBRuntime, connection: u64, sql: &str) -> u64 {
    set_current_connection_id(connection);
    let answer = runtime.execute_query(sql);
    clear_current_connection_id();
    answer.expect(sql).affected_rows
}

/// Another change of the table is under way during the whole search. The rows
/// were found by a walk of the table then, however few they were.
#[test]
fn a_key_range_is_found_over_the_key_while_others_write() {
    let directory = tempfile::tempdir().expect("directory");
    let runtime = long_table(&directory);
    let walked = count_walked(&runtime);
    let index_store = runtime.index_store_ref();
    let writer = index_store.begin_indexed_mutation("stock");
    let large = "UPDATE stock SET n = n + 1 WHERE id >= 1000 AND id < 1400";
    // Rows of the base, then rows changed since the checkpoint.
    for _ in 0..2 {
        let rows = runtime.execute_query(large).expect(large).affected_rows;
        assert_eq!((rows, walked.load(Ordering::Relaxed)), (400, 0));
    }
    drop(writer);
    index_store.set_mutation_test_hook(None);
    assert_eq!(number(&runtime, "SELECT SUM(n) AS n FROM stock"), 800);
}

/// Rows of the range that an open transaction has added, changed or deleted.
/// The large one does not wait for the first and waits for the others, and it
/// does what the end of the transaction makes right.
#[test]
fn a_key_range_with_rows_of_an_open_transaction() {
    let large = "UPDATE stock SET n = n + 1 WHERE id >= 1000 AND id < 1400";
    for commit in [true, false] {
        let end = if commit { "COMMIT" } else { "ROLLBACK" };
        let directory = tempfile::tempdir().expect("directory");
        let runtime = long_table(&directory);
        on_connection(&runtime, 41, "DELETE FROM stock WHERE id = 1300");
        on_connection(&runtime, 41, "BEGIN");
        on_connection(&runtime, 41, "INSERT INTO stock (id, n) VALUES (1300, 100)");
        let walked = count_walked(&runtime);
        let (answer, thread) = soon(&runtime, large, Duration::from_secs(30));
        assert_eq!(answer, Some(Ok(399)), "the new row is not there yet");
        thread.join().expect(large);
        assert_eq!(walked.load(Ordering::Relaxed), 0);
        on_connection(&runtime, 41, end);

        on_connection(&runtime, 41, "BEGIN");
        for sql in [
            "UPDATE stock SET n = n + 10 WHERE id = 1100",
            "UPDATE stock SET n = n + 10 WHERE id = 1100",
            "DELETE FROM stock WHERE id = 1200",
        ] {
            assert_eq!(on_connection(&runtime, 41, sql), 1, "{sql}");
        }
        let server = Arc::clone(&runtime);
        let thread = std::thread::spawn(move || {
            server
                .execute_query(large)
                .map(|answer| answer.affected_rows)
                .map_err(|error| error.to_string())
        });
        std::thread::sleep(Duration::from_millis(300));
        assert!(!thread.is_finished(), "it waits for the transaction");
        on_connection(&runtime, 41, end);
        // Either the added row is there and the deleted one is not, or neither
        // happened.
        assert_eq!(thread.join().expect(large), Ok(399), "{end}");
        runtime.index_store_ref().set_mutation_test_hook(None);
        let n = |id: i64| number(&runtime, &format!("SELECT n FROM stock WHERE id = {id}"));
        assert_eq!((n(1000), n(1100)), (2, if commit { 22 } else { 2 }));
        let left = number(&runtime, "SELECT COUNT(*) AS n FROM stock");
        assert_eq!(left, LONG_ROWS - 1, "{end}");
        let sum = number(&runtime, "SELECT SUM(n) AS n FROM stock");
        let expected = if commit { 397 * 2 + 22 + 101 } else { 399 * 2 };
        assert_eq!(sum, expected, "{end}");
    }
}

/// Key ranges beside one-row changes of the same rows, and checkpoints that
/// write them out: no change is lost, and hardly any search walks the table.
#[test]
fn key_ranges_beside_other_changes_and_checkpoints_lose_nothing() {
    let directory = tempfile::tempdir().expect("directory");
    let runtime = long_table(&directory);
    let walked = count_walked(&runtime);
    let stop = Arc::new(AtomicBool::new(false));
    let ones = (0..4_i64)
        .map(|k| {
            let (runtime, stop) = (Arc::clone(&runtime), Arc::clone(&stop));
            std::thread::spawn(move || {
                let (mut changed, mut id) = (0, k * 37);
                while !stop.load(Ordering::Relaxed) {
                    id = (id * 31 + 17) % 2_000;
                    let sql = format!("UPDATE stock SET n = n + 1 WHERE id = {id}");
                    changed += runtime.execute_query(&sql).expect(&sql).affected_rows;
                }
                changed
            })
        })
        .collect::<Vec<_>>();
    let checkpoints = {
        let (runtime, stop) = (Arc::clone(&runtime), Arc::clone(&stop));
        std::thread::spawn(move || {
            while !stop.load(Ordering::Relaxed) {
                // A reader can hold the base; the next one takes the rows.
                let _ = runtime.checkpoint();
                std::thread::sleep(Duration::from_millis(20));
            }
        })
    };
    let large = (0..2_i64)
        .map(|k| {
            let runtime = Arc::clone(&runtime);
            std::thread::spawn(move || {
                let mut changed = 0;
                for turn in 0..LARGE_TURNS {
                    let first = (k * 400 + turn * 130) % 1_500;
                    let end = first + 500;
                    let sql =
                        format!("UPDATE stock SET n = n + 1 WHERE id >= {first} AND id < {end}");
                    changed += runtime.execute_query(&sql).expect(&sql).affected_rows;
                }
                changed
            })
        })
        .collect::<Vec<_>>();
    let mut changed = 0;
    for thread in large {
        changed += thread.join().expect("large UPDATE");
    }
    assert_eq!(changed, 2 * LARGE_TURNS as u64 * 500);
    stop.store(true, Ordering::Relaxed);
    checkpoints.join().expect("checkpoints");
    for thread in ones {
        changed += thread.join().expect("one-row UPDATE");
    }
    runtime.index_store_ref().set_mutation_test_hook(None);
    let sum = "SELECT SUM(n) AS n FROM stock";
    let count = "SELECT COUNT(*) AS n FROM stock";
    assert_eq!(number(&runtime, sum), changed as i64);
    assert_eq!(number(&runtime, count), LONG_ROWS);
    let walks = walked.load(Ordering::Relaxed) as i64 / LONG_ROWS;
    assert!(
        walks <= LARGE_TURNS / 5,
        "{walks} of {} searches walked the table",
        2 * LARGE_TURNS
    );
    drop(runtime);
    let options = crate::RedDBOptions::persistent(directory.path().join("long.rdb"));
    let runtime = RedDBRuntime::with_options(options).expect("start");
    assert_eq!(number(&runtime, sum), changed as i64);
    assert_eq!(number(&runtime, count), LONG_ROWS);
}

/// `f` again and again on a thread of its own, until `stop`; its answers
/// together.
fn again_and_again(
    stop: &Arc<AtomicBool>,
    mut f: impl FnMut(i64) -> u64 + Send + 'static,
) -> std::thread::JoinHandle<u64> {
    let stop = Arc::clone(stop);
    std::thread::spawn(move || {
        let (mut turn, mut changed) = (0, 0);
        while !stop.load(Ordering::Relaxed) {
            changed += f(turn);
            turn += 1;
        }
        changed
    })
}

fn affected(runtime: &RedDBRuntime, sql: &str) -> u64 {
    runtime.execute_query(sql).expect(sql).affected_rows
}

/// Rows whose key moves out of the range and back while large ones run. The
/// rows that stay are changed by each of them, the moving ones are never lost
/// and never changed twice.
#[test]
fn keys_that_move_out_of_a_range_and_into_it() {
    let directory = tempfile::tempdir().expect("directory");
    let runtime = long_table(&directory);
    let stop = Arc::new(AtomicBool::new(false));
    let movers = (0..2_i64)
        .map(|k| {
            let runtime = Arc::clone(&runtime);
            again_and_again(&stop, move |turn| {
                let id = 1_000 + k + 2 * (turn % 50);
                for sql in [
                    format!("UPDATE stock SET id = {} WHERE id = {id}", id + 50_000),
                    format!("UPDATE stock SET id = {id} WHERE id = {}", id + 50_000),
                ] {
                    assert_eq!(affected(&runtime, &sql), 1, "{sql}");
                }
                0
            })
        })
        .collect::<Vec<_>>();
    let ones = {
        let runtime = Arc::clone(&runtime);
        again_and_again(&stop, move |turn| {
            let id = 2_000 + turn % 500;
            affected(
                &runtime,
                &format!("UPDATE stock SET n = n + 1 WHERE id = {id}"),
            )
        })
    };
    let large = "UPDATE stock SET n = n + 1 WHERE id >= 1000 AND id < 1400";
    let mut changed = 0;
    for _ in 0..LARGE_TURNS {
        let rows = affected(&runtime, large);
        // A row that moves may be out when the statement searches, and another
        // one when it locks: only the 300 that stay are certain, see `once`.
        assert!((300..=400).contains(&rows), "{rows} rows");
        changed += rows;
    }
    stop.store(true, Ordering::Relaxed);
    for mover in movers {
        mover.join().expect("mover");
    }
    changed += ones.join().expect("one-row UPDATE");
    let get = |sql: &str| number(&runtime, sql);
    assert_eq!(get("SELECT SUM(n) AS n FROM stock"), changed as i64);
    assert_eq!(get("SELECT COUNT(*) AS n FROM stock"), LONG_ROWS);
    // Exactly once by each large one: the rows that stayed.
    let once = format!(
        "SELECT COUNT(*) AS n FROM stock WHERE id >= 1100 AND id < 1400 AND n = {LARGE_TURNS}"
    );
    assert_eq!(get(&once), 300);
    let more = format!("SELECT COUNT(*) AS n FROM stock WHERE id < 1100 AND n > {LARGE_TURNS}");
    assert_eq!(get(&more), 0);
    assert_eq!(get("SELECT COUNT(*) AS n FROM stock WHERE id >= 50000"), 0);
}

/// The same with a column that has an index and is no key: its rows are changed
/// with the table open on both sides.
#[test]
fn values_that_move_out_of_an_indexed_range_and_into_it() {
    let directory = tempfile::tempdir().expect("directory");
    let runtime = long_table(&directory);
    affected(&runtime, "ALTER TABLE stock ADD COLUMN place INTEGER");
    affected(&runtime, "UPDATE stock SET place = id WHERE id >= 0");
    affected(
        &runtime,
        "CREATE INDEX stock_place ON stock (place) USING BTREE",
    );
    runtime.checkpoint().expect("checkpoint");
    let stop = Arc::new(AtomicBool::new(false));
    let movers = (0..2_i64)
        .map(|k| {
            let runtime = Arc::clone(&runtime);
            again_and_again(&stop, move |turn| {
                let id = 1_000 + k + 2 * (turn % 50);
                for place in [id + 50_000, id] {
                    let sql = format!("UPDATE stock SET place = {place} WHERE id = {id}");
                    assert_eq!(affected(&runtime, &sql), 1, "{sql}");
                }
                0
            })
        })
        .collect::<Vec<_>>();
    let large = "UPDATE stock SET n = n + 1 WHERE place >= 1000 AND place < 1400";
    let mut changed = 0;
    for _ in 0..LARGE_TURNS {
        let rows = affected(&runtime, large);
        // A row that moves may be out when the statement searches, and another
        // one when it locks: only the 300 that stay are certain, see `once`.
        assert!((300..=400).contains(&rows), "{rows} rows");
        changed += rows;
    }
    // It changes the column that it searches by: each row moves once.
    let moved = affected(
        &runtime,
        "UPDATE stock SET place = place + 300 WHERE place >= 3000 AND place < 3600",
    );
    assert_eq!(moved, 600);
    stop.store(true, Ordering::Relaxed);
    for mover in movers {
        mover.join().expect("mover");
    }
    let get = |sql: &str| number(&runtime, sql);
    assert_eq!(get("SELECT SUM(n) AS n FROM stock"), changed as i64);
    let once = format!(
        "SELECT COUNT(*) AS n FROM stock WHERE id >= 1100 AND id < 1400 AND n = {LARGE_TURNS}"
    );
    assert_eq!(get(&once), 300);
    let wrong = "SELECT COUNT(*) AS n FROM stock WHERE id >= 3000 AND id < 3600 AND place = id";
    assert_eq!(get(wrong), 0);
    let places = "SELECT SUM(place) AS n FROM stock";
    assert_eq!(get(places), LONG_ROWS * (LONG_ROWS - 1) / 2 + 600 * 300);
}

/// The key itself, moved within the range of the statement.
#[test]
fn a_large_update_of_the_key_it_searches_by_moves_each_row_once() {
    let directory = tempfile::tempdir().expect("directory");
    let runtime = long_table(&directory);
    let delete = "DELETE FROM stock WHERE id >= 1200 AND id < 1400";
    assert_eq!(affected(&runtime, delete), 200);
    let large = "UPDATE stock SET id = id + 200, n = n + 1 WHERE id >= 1000 AND id < 1400";
    assert_eq!(affected(&runtime, large), 200);
    let get = |sql: &str| number(&runtime, sql);
    assert_eq!(get("SELECT COUNT(*) AS n FROM stock"), LONG_ROWS - 200);
    let moved = "SELECT COUNT(*) AS n FROM stock WHERE id >= 1200 AND id < 1400 AND n = 1";
    assert_eq!(get(moved), 200);
    let left = "SELECT COUNT(*) AS n FROM stock WHERE id >= 1000 AND id < 1200";
    assert_eq!(get(left), 0);
}

/// Rows added, deleted, and changed or deleted by a transaction that rolls
/// back, all inside the range of large ones. A row that a transaction only
/// touched is changed by each large one like the rows nobody else has.
#[test]
fn rows_that_come_go_and_roll_back_inside_a_range() {
    let directory = tempfile::tempdir().expect("directory");
    let runtime = long_table(&directory);
    let free = "DELETE FROM stock WHERE id >= 1300 AND id < 1400";
    assert_eq!(affected(&runtime, free), 100);
    let stop = Arc::new(AtomicBool::new(false));
    let come_and_go = {
        let runtime = Arc::clone(&runtime);
        again_and_again(&stop, move |turn| {
            let id = 1_300 + turn % 100;
            let insert = format!("INSERT INTO stock (id, n) VALUES ({id}, 0)");
            assert_eq!(affected(&runtime, &insert), 1);
            let delete = format!("DELETE FROM stock WHERE id = {id}");
            assert_eq!(affected(&runtime, &delete), 1);
            0
        })
    };
    let rolls_back = {
        let runtime = Arc::clone(&runtime);
        again_and_again(&stop, move |turn| {
            let id = 1_200 + turn % 100;
            let sql = match turn % 3 {
                0 => format!("UPDATE stock SET n = n + 1000 WHERE id = {id}"),
                1 => format!("DELETE FROM stock WHERE id = {id}"),
                _ => format!("INSERT INTO stock (id, n) VALUES ({}, 1000)", id + 60_000),
            };
            set_current_connection_id(51);
            runtime.execute_query("BEGIN").expect("BEGIN");
            // A large one can have changed the row since `BEGIN`.
            let _ = runtime.execute_query(&sql);
            runtime.execute_query("ROLLBACK").expect("ROLLBACK");
            clear_current_connection_id();
            0
        })
    };
    let large = "UPDATE stock SET n = n + 1 WHERE id >= 1000 AND id < 1400";
    for turn in 0..LARGE_TURNS {
        let rows = affected(&runtime, large);
        assert!((300..=301).contains(&rows), "turn {turn}: {rows} rows");
        if turn % 8 == 7 {
            let _ = runtime.checkpoint();
        }
    }
    stop.store(true, Ordering::Relaxed);
    come_and_go.join().expect("INSERT and DELETE");
    rolls_back.join().expect("ROLLBACK");
    let get = |sql: &str| number(&runtime, sql);
    let once = format!(
        "SELECT COUNT(*) AS n FROM stock WHERE id >= 1000 AND id < 1300 AND n = {LARGE_TURNS}"
    );
    assert_eq!(get(&once), 300);
    assert_eq!(get("SELECT COUNT(*) AS n FROM stock"), LONG_ROWS - 100);
    let sum = "SELECT SUM(n) AS n FROM stock";
    assert_eq!(get(sum), 300 * LARGE_TURNS);
}

/// While a checkpoint writes what is left, a large `UPDATE` waits before it
/// locks a row: its rows are free for others, and what they wrote stays.
#[test]
fn a_large_update_waits_for_the_last_pass_without_a_row_lock() {
    let directory = tempfile::tempdir().expect("directory");
    let runtime = long_table(&directory);
    let index_store = runtime.index_store_ref();
    let last_pass = index_store.begin_last_pass().expect("nobody has it");
    assert!(index_store.begin_last_pass().is_none());
    let large = {
        let runtime = Arc::clone(&runtime);
        std::thread::spawn(move || {
            affected(
                &runtime,
                "UPDATE stock SET n = n + 1 WHERE id >= 1000 AND id < 3000",
            )
        })
    };
    std::thread::sleep(std::time::Duration::from_millis(300));
    assert!(!large.is_finished());
    assert!(!index_store.large_statement_runs());
    let small = "UPDATE stock SET n = n + 10 WHERE id = 1500";
    assert_eq!(affected(&runtime, small), 1);
    assert!(!large.is_finished());
    drop(last_pass);
    assert_eq!(large.join().expect("large UPDATE"), 2_000);
    assert!(!index_store.large_statement_runs());
    let n = |sql: &str| number(&runtime, sql);
    assert_eq!(n("SELECT n FROM stock WHERE id = 1500"), 11);
    assert_eq!(n("SELECT SUM(n) AS n FROM stock"), 2_010);
}
