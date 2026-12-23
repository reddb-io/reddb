//! Unit-style coverage for `runtime::locking` — compatibility matrix,
//! RAII release on drop, illegal-escalation rejection, the queue
//! behind waiting DDL, and a 50-thread intent-lock stress test that
//! must not deadlock or timeout.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use reddb::runtime::lock_manager::{LockConfig, LockManager, LockMode, LockResult};
use reddb::runtime::locking::{AcquireError, LockerGuard, Resource};

fn mgr() -> Arc<LockManager> {
    Arc::new(LockManager::with_defaults())
}

#[test]
fn resource_keys_do_not_collide() {
    assert_ne!(
        Resource::Global.key(),
        Resource::Collection("global".into()).key()
    );
    assert_ne!(
        Resource::Collection("a".into()).key(),
        Resource::Collection("b".into()).key()
    );
}

#[test]
fn guard_acquires_and_releases_on_drop() {
    let m = mgr();
    {
        let mut g = LockerGuard::new(m.clone());
        g.acquire(Resource::Global, LockMode::IntentShared).unwrap();
        g.acquire(
            Resource::Collection("orders".into()),
            LockMode::IntentShared,
        )
        .unwrap();
        assert_eq!(g.held_count(), 2);
    }
    // After drop, a second acquire in X must succeed — means the IS
    // guard really released.
    let mut g = LockerGuard::new(m);
    g.acquire(Resource::Global, LockMode::Exclusive).unwrap();
}

#[test]
fn compatible_intent_locks_do_not_block() {
    let m = mgr();
    let mut a = LockerGuard::new(m.clone());
    let mut b = LockerGuard::new(m);
    a.acquire(Resource::Global, LockMode::IntentExclusive)
        .unwrap();
    // Different txn takes IX on the same resource — IX/IX compatible,
    // acquire must not block indefinitely.
    b.acquire(Resource::Global, LockMode::IntentExclusive)
        .unwrap();
}

#[test]
fn rejects_illegal_escalation() {
    let m = mgr();
    let mut g = LockerGuard::new(m);
    g.acquire(Resource::Global, LockMode::Exclusive).unwrap();
    let err = g
        .acquire(Resource::Global, LockMode::Shared)
        .expect_err("X → S is not an upgrade");
    assert!(matches!(err, AcquireError::IncompatibleEscalation { .. }));
}

#[test]
fn stress_50_threads_random_intent_acquires_no_deadlock() {
    // 50 threads × 10 rounds each, each picking among 8 collections
    // and acquiring IS/IX via `Global → Collection`. Intent locks
    // are mutually compatible, so no thread should ever deadlock or
    // timeout.
    let m = mgr();
    let mut handles = Vec::new();
    for thread_no in 0..50 {
        let mm = m.clone();
        handles.push(thread::spawn(move || {
            for round in 0..10 {
                let coll = (thread_no * 7 + round) % 8;
                let mode = if (thread_no + round) % 2 == 0 {
                    LockMode::IntentShared
                } else {
                    LockMode::IntentExclusive
                };
                let mut g = LockerGuard::new(mm.clone());
                g.acquire(Resource::Global, mode).unwrap();
                g.acquire(Resource::Collection(format!("c{coll}")), mode)
                    .unwrap();
                // Drop releases both.
            }
        }));
    }
    for h in handles {
        h.join().unwrap();
    }
}

fn mgr_with_timeout(seconds: u64) -> Arc<LockManager> {
    Arc::new(LockManager::new(LockConfig {
        default_timeout: Duration::from_secs(seconds),
        ..LockConfig::default()
    }))
}

fn acquire_in_thread(
    manager: &Arc<LockManager>,
    txn_id: u64,
    resource: &'static [u8],
    mode: LockMode,
) -> thread::JoinHandle<LockResult> {
    let manager = Arc::clone(manager);
    thread::spawn(move || manager.acquire(txn_id, resource, mode))
}

fn wait_until_waiting(manager: &LockManager, requests: u64) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while manager.stats().waiting != requests {
        assert!(
            Instant::now() < deadline,
            "expected {requests} waiting requests, found {}",
            manager.stats().waiting
        );
        thread::sleep(Duration::from_millis(1));
    }
}

#[test]
fn new_writes_queue_behind_waiting_ddl() {
    let m = mgr_with_timeout(30);
    let (write, new_write, read, ddl) = (1, 2, 3, 4);
    assert_eq!(
        m.acquire(write, b"t", LockMode::IntentExclusive),
        LockResult::Granted
    );
    let waiting_ddl = acquire_in_thread(&m, ddl, b"t", LockMode::Exclusive);
    wait_until_waiting(&m, 1);
    let queued_write = acquire_in_thread(&m, new_write, b"t", LockMode::IntentExclusive);
    wait_until_waiting(&m, 2);

    // Reads pass as before, and the holder can ask for its own lock again.
    assert_eq!(
        m.acquire(read, b"t", LockMode::IntentShared),
        LockResult::Granted
    );
    assert_eq!(
        m.acquire(write, b"t", LockMode::IntentExclusive),
        LockResult::Upgraded
    );
    assert!(m.release(read, b"t"));

    assert!(m.release(write, b"t"));
    assert_eq!(waiting_ddl.join().unwrap(), LockResult::Granted);
    assert_eq!(m.holds_lock(new_write, b"t"), None);
    assert!(m.release(ddl, b"t"));
    assert_eq!(queued_write.join().unwrap(), LockResult::Granted);
}

#[test]
fn queued_writes_continue_when_ddl_gives_up() {
    let m = mgr_with_timeout(30);
    let (write, new_write, ddl) = (1, 2, 3);
    m.acquire(write, b"t", LockMode::IntentExclusive);
    let waiting_ddl = {
        let m = Arc::clone(&m);
        thread::spawn(move || {
            m.acquire_with_timeout(ddl, b"t", LockMode::Exclusive, Duration::from_millis(500))
        })
    };
    wait_until_waiting(&m, 1);
    let queued_write = acquire_in_thread(&m, new_write, b"t", LockMode::IntentExclusive);

    assert_eq!(waiting_ddl.join().unwrap(), LockResult::Timeout);
    // The first write still holds its lock.
    assert_eq!(queued_write.join().unwrap(), LockResult::Granted);
    assert!(m.try_acquire_fast_intent(2).is_some());
}

/// 3 waits behind DDL 4, which waits for 1, which waits behind DDL 2, which waits for 3.
#[test]
fn deadlock_through_the_queue_is_detected() {
    let m = mgr_with_timeout(30);
    m.acquire(1, b"a", LockMode::IntentExclusive);
    m.acquire(3, b"b", LockMode::IntentExclusive);
    let ddl_on_b = acquire_in_thread(&m, 2, b"b", LockMode::Exclusive);
    wait_until_waiting(&m, 1);
    let ddl_on_a = acquire_in_thread(&m, 4, b"a", LockMode::Exclusive);
    wait_until_waiting(&m, 2);
    let queued_write = acquire_in_thread(&m, 1, b"b", LockMode::IntentExclusive);
    wait_until_waiting(&m, 3);

    let last = m.acquire(3, b"a", LockMode::IntentExclusive);
    assert!(matches!(last, LockResult::Deadlock(_)), "{last:?}");

    assert!(m.release(3, b"b"));
    assert_eq!(ddl_on_b.join().unwrap(), LockResult::Granted);
    assert!(m.release(2, b"b"));
    assert_eq!(queued_write.join().unwrap(), LockResult::Granted);
    assert!(m.release(1, b"a"));
    assert_eq!(ddl_on_a.join().unwrap(), LockResult::Granted);
}

#[test]
fn a_nested_statement_passes_the_ddl_that_waits_for_its_outer_statement() {
    let m = mgr_with_timeout(5);
    let table = || Resource::Collection("t".into());
    let mut outer = LockerGuard::new(m.clone());
    outer.acquire(table(), LockMode::IntentExclusive).unwrap();
    let ddl = {
        let m = Arc::clone(&m);
        thread::spawn(move || LockerGuard::new(m).acquire(table(), LockMode::Exclusive))
    };
    wait_until_waiting(&m, 1);

    let mut nested = LockerGuard::new(m);
    nested
        .acquire(table(), LockMode::IntentExclusive)
        .expect("the outer statement can only end after this one");
    drop(nested);
    drop(outer);
    ddl.join().unwrap().expect("DDL runs after both");
}

#[test]
fn ddl_gets_its_turn_while_writes_overlap() {
    let m = mgr_with_timeout(5);
    let stop = Arc::new(AtomicBool::new(false));
    let writers: Vec<_> = (0..8)
        .map(|_| {
            let (m, stop) = (Arc::clone(&m), Arc::clone(&stop));
            thread::spawn(move || {
                let mut writes = 0;
                while !stop.load(Ordering::Acquire) {
                    let mut guard = LockerGuard::new(m.clone());
                    guard
                        .acquire(Resource::Collection("t".into()), LockMode::IntentExclusive)
                        .expect("write");
                    thread::sleep(Duration::from_millis(2));
                    writes += 1;
                }
                writes
            })
        })
        .collect();
    let results: Vec<_> = (0..5)
        .map(|_| {
            thread::sleep(Duration::from_millis(5));
            LockerGuard::new(m.clone())
                .acquire(Resource::Collection("t".into()), LockMode::Exclusive)
        })
        .collect();
    stop.store(true, Ordering::Release);
    for writer in writers {
        assert!(writer.join().expect("writer") > 0);
    }
    assert!(results.iter().all(Result::is_ok), "{results:?}");
}

/// A request can be granted at the moment it gives up. Nobody would release it.
#[test]
fn requests_that_give_up_leave_no_lock_behind() {
    let m = mgr_with_timeout(5);
    let threads: Vec<_> = (1..=8)
        .map(|txn_id| {
            let m = Arc::clone(&m);
            thread::spawn(move || {
                let mode = if txn_id % 2 == 0 {
                    LockMode::Exclusive
                } else {
                    LockMode::IntentExclusive
                };
                for _ in 0..100 {
                    match m.acquire_with_timeout(txn_id, b"t", mode, Duration::from_millis(1)) {
                        LockResult::Granted => {
                            thread::sleep(Duration::from_micros(500));
                            assert!(m.release(txn_id, b"t"));
                        }
                        LockResult::Timeout => {}
                        other => panic!("{other:?}"),
                    }
                }
            })
        })
        .collect();
    for thread in threads {
        thread.join().expect("lock user");
    }
    assert_eq!(m.acquire(9, b"t", LockMode::Exclusive), LockResult::Granted);
    assert_eq!(m.stats().waiting, 0);
}
