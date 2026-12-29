//! While they fit for sure, reads and writes book their memory without counting
//! the pools and without waiting for whoever counts them. At the limit every
//! admission counts, and nothing is booked past the limit.

use std::sync::atomic::{AtomicU64, Ordering::SeqCst};
use std::sync::mpsc;
use std::time::{Duration, Instant};

use crate::storage::memory_pools::MemoryPool;
use crate::{RedDBOptions, RedDBRuntime};

const GIB: u64 = 1 << 30;
/// Just under what counts as a small answer.
const ANSWER: usize = 60 * 1024;

fn runtime(budget: u64) -> RedDBRuntime {
    let options = RedDBOptions::in_memory().with_memory_budget(budget);
    let mut runtime = RedDBRuntime::with_options(options).expect("runtime");
    runtime.stop_background_tasks_for_test();
    runtime
        .execute_query("CREATE TABLE t (id INTEGER PRIMARY KEY, n INTEGER)")
        .expect("table");
    runtime
        .execute_query("INSERT INTO t (id, n) VALUES (1, 1)")
        .expect("row");
    runtime.refresh_memory_accounting();
    runtime
}

fn counts(runtime: &RedDBRuntime) -> usize {
    runtime.inner.memory_reservations.lock().samples
}

/// A segment lists the ids of its rows. The list doubles when it is full, and
/// no write books that. It never has room for more than twice the rows.
fn doubled_list(rows: u64) -> u64 {
    rows * 16
}

fn free(runtime: &RedDBRuntime) -> u64 {
    runtime.memory_budget().resolved_bytes - runtime.memory_accounting().total_used_bytes()
}

#[test]
fn reads_and_writes_do_not_count_the_pools_each_time() {
    let runtime = runtime(GIB);
    let (before, began) = (counts(&runtime), Instant::now());
    for _ in 0..5_000 {
        drop(runtime.try_reserve_query_buffer(ANSWER).expect("a buffer"));
        drop(runtime.try_reserve_query_buffer_for_result(100));
        drop(runtime.try_reserve_memory_growth(100).expect("a write"));
    }
    // One for every 10 ms, and one after a break of the whole process.
    let allowed = began.elapsed().as_millis() as usize / 10 + 2;
    let counted = counts(&runtime) - before;
    assert!(counted <= allowed, "{counted} counts, allowed {allowed}");
}

#[test]
fn many_completed_writes_ask_for_a_count() {
    let runtime = runtime(GIB);
    let before = counts(&runtime);
    for _ in 0..64 {
        drop(runtime.try_reserve_memory_growth(GIB / 256));
    }
    assert!(counts(&runtime) - before >= 12);
    let reservations = runtime.inner.memory_reservations.lock();
    assert!(reservations.reserved_bytes <= GIB / 64 + GIB / 128);
}

#[test]
fn reads_and_writes_do_not_wait_for_a_count() {
    let runtime = runtime(GIB);
    let counting = runtime.hold_the_memory_count_for_test();
    std::thread::scope(|scope| {
        let (done, wait) = mpsc::channel();
        let runtime = &runtime;
        scope.spawn(move || {
            drop(runtime.try_reserve_query_buffer(ANSWER).expect("a buffer"));
            drop(runtime.try_reserve_memory_growth(100).expect("a write"));
            done.send(()).unwrap();
        });
        let ended = wait.recv_timeout(Duration::from_secs(10));
        // Before the join, also when the thread waits.
        drop(counting);
        ended.expect("neither may wait for the count");
    });
}

#[test]
fn callers_that_wait_together_share_a_count() {
    let runtime = runtime(GIB);
    let before = counts(&runtime);
    let counting = runtime.hold_the_memory_count_for_test();
    std::thread::scope(|scope| {
        for _ in 0..16 {
            scope.spawn(|| runtime.refresh_memory_accounting());
        }
        std::thread::sleep(Duration::from_millis(500));
        drop(counting);
    });
    let counted = counts(&runtime) - before;
    assert!(
        (1..16).contains(&counted),
        "{counted} counts for 16 callers"
    );
}

/// Servers with little memory are always near their limit, also with many tables.
#[test]
fn with_little_room_a_count_still_lasts_a_moment() {
    for (budget, used) in [(GIB, GIB / 100 * 85), (GIB / 4, GIB / 4 / 100 * 85)] {
        let runtime = runtime(budget);
        let _held = runtime.try_reserve_memory_growth(used).expect("used");
        let (before, began) = (counts(&runtime), Instant::now());
        for _ in 0..5_000 {
            drop(runtime.try_reserve_query_buffer(ANSWER).expect("a buffer"));
            drop(runtime.try_reserve_memory_growth(100).expect("a write"));
        }
        let allowed = began.elapsed().as_millis() as usize / 10 + 2;
        let counted = counts(&runtime) - before;
        assert!(counted <= allowed, "{counted} counts, allowed {allowed}");
    }
}

/// What an admission takes for used is never less than what is used, but for a
/// list that has just doubled.
#[test]
fn the_last_count_with_all_bookings_hides_nothing() {
    let runtime = runtime(GIB);
    for sql in [
        "CREATE TABLE wide (id INTEGER PRIMARY KEY, grp INTEGER, note TEXT)",
        "CREATE INDEX wide_grp ON wide (grp) USING HASH",
        "CREATE INDEX wide_note ON wide (note) USING BTREE",
    ] {
        runtime.execute_query(sql).expect(sql);
    }
    let real = || {
        let (db, store) = (runtime.db(), runtime.db().store());
        store.segment_memory_bytes()
            + runtime.index_store_ref().memory_bytes()
            + store.page_cache_bytes_in_use()
            + runtime.result_blob_cache().ram_bytes_in_use()
            + store.wal_buffer_bytes_in_use()
            + db.hypertables().clock_proof_bytes_in_use()
            + db.doc_bitmap_cache_bytes_in_use()
            + db.vector_sq8_cache_bytes_in_use()
    };
    runtime.refresh_memory_accounting();
    let (mut dice, mut next, mut hidden) = (7u64, 0u64, Vec::new());
    for step in 0..400 {
        dice = dice.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
        let (what, id) = (dice >> 60, (dice >> 20) % next.max(1));
        let sql = match what {
            0..=8 => {
                let rows: Vec<String> = (0..1 + (dice >> 40) % 40)
                    .map(|_| {
                        next += 1;
                        format!(
                            "({next}, {}, '{}')",
                            next % 9,
                            "n".repeat((dice >> 50) as usize % 300)
                        )
                    })
                    .collect();
                format!(
                    "INSERT INTO wide (id, grp, note) VALUES {}",
                    rows.join(", ")
                )
            }
            9..=12 => format!(
                "UPDATE wide SET note = '{step} {}', grp = {step} WHERE id = {id}",
                "u".repeat(200)
            ),
            13 => format!("DELETE FROM wide WHERE id = {id}"),
            _ => format!("SELECT * FROM wide WHERE id = {id}"),
        };
        runtime.execute_query(&sql).expect(&sql);
        let known = runtime.memory_accounting().admission_committed_bytes()
            + runtime.cache_growth_for_test();
        if known + doubled_list(next + step) < real() {
            hidden.push((
                step,
                sql.chars().take(40).collect::<String>(),
                real() - known,
            ));
        }
        if step % 50 == 49 {
            runtime.refresh_memory_accounting();
        }
    }
    assert!(hidden.is_empty(), "{} of 400: {hidden:?}", hidden.len());
}

/// The rows of a COMMIT count, whether they are in the last count or booked.
#[test]
fn the_rows_in_memory_are_never_taken_for_fewer() {
    let runtime = runtime(GIB);
    let rows = || runtime.db().store().segment_memory_bytes();
    for step in 0..60 {
        let sql = format!(
            "INSERT INTO t (id, n) VALUES {}",
            (0..50)
                .map(|k| format!("({}, {k})", 2 + step * 50 + k))
                .collect::<Vec<_>>()
                .join(", ")
        );
        runtime.execute_query(&sql).expect("rows");
        let known = runtime.segment_bytes_below(GIB, 0);
        let list = doubled_list(51 + step * 50);
        assert!(known + list >= rows(), "step {step}: {known} of {}", rows());
        // A limit that the bookings could reach is compared with the exact number.
        assert_eq!(
            runtime.segment_bytes_below(rows(), 0),
            rows(),
            "step {step}"
        );
    }
}

/// The same with a count right before each row, so that nothing else that is
/// booked hides a list that doubles.
#[test]
fn a_list_that_doubles_does_not_hide_the_limit() {
    // 16 bytes for each row are then at most an eighth of the rows.
    assert!(std::mem::size_of::<crate::storage::UnifiedEntity>() >= 128);
    let runtime = runtime(GIB);
    let rows = || runtime.db().store().segment_memory_bytes();
    let mut hidden = 0;
    for id in 2..1_200 {
        runtime.refresh_memory_accounting();
        let counting = runtime.hold_the_memory_count_for_test();
        let insert = format!("INSERT INTO t (id, n) VALUES ({id}, 1)");
        runtime.execute_query(&insert).expect("row");
        let real = rows();
        hidden += u64::from(runtime.segment_bytes_below(GIB, 0) < real);
        assert_eq!(runtime.segment_bytes_below(real, 0), real, "row {id}");
        drop(counting);
    }
    // Without such a row the test says nothing.
    assert!(hidden > 0);
}

/// One count at the beginning, so the list doubles many times without another.
#[test]
fn a_list_that_doubles_many_times_does_not_hide_the_limit() {
    // So much that no write asks for a count, which this thread could not wait
    // for.
    let runtime = runtime(8 * GIB);
    let rows = || runtime.db().store().segment_memory_bytes();
    let _counting = runtime.hold_the_memory_count_for_test();
    for first in (2..10_002).step_by(20) {
        let values: Vec<_> = (first..first + 20).map(|id| format!("({id}, 1)")).collect();
        let insert = format!("INSERT INTO t (id, n) VALUES {}", values.join(", "));
        runtime.execute_query(&insert).expect("rows");
        let real = rows();
        let known = runtime.segment_bytes_below(GIB, 0);
        let list = doubled_list(first + 20);
        assert!(known + list >= real, "row {first}: {known} of {real}");
        assert_eq!(runtime.segment_bytes_below(real, 0), real, "row {first}");
    }
}

#[test]
fn at_the_limit_every_admission_counts() {
    for budget in [GIB, GIB / 4] {
        let used = budget / 100 * 96;
        let runtime = runtime(budget);
        let _held = runtime.try_reserve_memory_growth(used).expect("used");
        let before = counts(&runtime);
        for _ in 0..10 {
            drop(runtime.try_reserve_query_buffer_for_result(ANSWER));
            drop(runtime.try_reserve_memory_growth(100));
        }
        assert_eq!(counts(&runtime) - before, 20, "budget {budget}");
    }
}

#[test]
fn many_small_answers_at_once_stay_within_the_limit() {
    for used in [GIB / 10 * 9, GIB / 10 * 7] {
        let runtime = runtime(GIB);
        let held = runtime.try_reserve_memory_growth(used).expect("used");
        let room = free(&runtime) - used;
        let each = room / 48 / ANSWER as u64 * 2;
        let (booked, refused) = (AtomicU64::new(0), AtomicU64::new(0));
        let barrier = std::sync::Barrier::new(48);
        std::thread::scope(|scope| {
            for _ in 0..48 {
                scope.spawn(|| {
                    let mut answers = Vec::new();
                    for _ in 0..each {
                        match runtime.try_reserve_query_buffer_for_result(ANSWER) {
                            Some(answer) => {
                                booked.fetch_add(ANSWER as u64, SeqCst);
                                answers.push(answer);
                            }
                            None => {
                                refused.fetch_add(1, SeqCst);
                            }
                        }
                    }
                    // Nobody gives anything back before all have asked.
                    barrier.wait();
                });
            }
        });
        let booked = booked.load(SeqCst);
        assert!(booked <= room, "{booked} bytes booked, room {room}");
        assert!(booked > room / 10 * 9, "{booked} bytes booked, room {room}");
        assert!(refused.load(SeqCst) > 0);
        drop(held);
        runtime.refresh_memory_accounting();
        let accounting = runtime.memory_accounting();
        assert_eq!(accounting.used_bytes(MemoryPool::QueryBuffers), 0);
    }
}

#[test]
fn a_count_beside_writers_loses_no_booking() {
    let runtime = runtime(GIB);
    std::thread::scope(|scope| {
        for _ in 0..8 {
            scope.spawn(|| {
                for _ in 0..2_000 {
                    let held = runtime.try_reserve_memory_growth(4096).expect("a write");
                    let reservations = runtime.inner.memory_reservations.lock();
                    let open = reservations.reserved_bytes - reservations.completed_bytes;
                    drop(reservations);
                    assert!(open >= 4096, "a count took an open booking");
                    drop(held);
                }
            });
        }
        scope.spawn(|| (0..2_000).for_each(|_| runtime.refresh_memory_accounting()));
    });
    runtime.refresh_memory_accounting();
    let reservations = runtime.inner.memory_reservations.lock();
    assert_eq!(
        (reservations.reserved_bytes, reservations.completed_bytes),
        (0, 0)
    );
}
