//! With plenty of room, reads and writes book their memory without counting
//! the pools and without waiting for whoever counts them. Near the limit every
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

#[test]
fn near_the_limit_every_admission_counts() {
    // A small container is always near its limit.
    for (budget, used) in [(GIB, GIB / 10 * 9), (GIB / 4, 0)] {
        let runtime = runtime(budget);
        let _held = runtime
            .try_reserve_memory_growth(used.max(1))
            .expect("used");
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
