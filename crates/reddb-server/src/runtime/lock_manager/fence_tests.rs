//! Statements inside the fences of their tables, and definitions that wait.

use super::*;
use std::sync::atomic::AtomicBool;

const CATALOG: &[u8] = b"K/";

fn manager(timeout: Duration) -> Arc<LockManager> {
    Arc::new(LockManager::new(LockConfig {
        default_timeout: timeout,
        ..LockConfig::default()
    }))
}

fn tables<const N: usize>(names: [&str; N]) -> TableFences {
    TableFences::of(names).expect("one to four names")
}

/// What a definition of `names` gets, on a thread of its own.
fn define(manager: &Arc<LockManager>, names: Option<TableFences>) -> LockResult {
    let manager = Arc::clone(manager);
    let define = move || {
        let result = manager.acquire_on(
            1,
            CATALOG,
            LockMode::Exclusive,
            names,
            manager.config().default_timeout,
        );
        manager.release(1, CATALOG);
        result
    };
    std::thread::spawn(define).join().expect("definition")
}

#[test]
fn a_definition_waits_only_for_statements_on_its_own_tables() {
    let manager = manager(Duration::from_millis(80));
    let read = manager
        .try_acquire_fast_intent_on(2, tables(["a", "b"]))
        .expect("no definition");
    assert_eq!(define(&manager, Some(tables(["c"]))), LockResult::Granted);
    assert_eq!(define(&manager, Some(tables(["a"]))), LockResult::Timeout);
    assert_eq!(define(&manager, Some(tables(["b"]))), LockResult::Timeout);
    assert_eq!(
        define(&manager, None),
        LockResult::Timeout,
        "a definition that doesn't say what it changes"
    );
    drop(read);
    assert_eq!(define(&manager, Some(tables(["a"]))), LockResult::Granted);
    assert_eq!(define(&manager, None), LockResult::Granted);
}

#[test]
fn every_definition_waits_for_a_statement_that_may_touch_any_table() {
    let manager = manager(Duration::from_millis(80));
    let search = manager.try_acquire_fast_intent(2).expect("no definition");
    assert_eq!(define(&manager, Some(tables(["c"]))), LockResult::Timeout);
    assert_eq!(define(&manager, None), LockResult::Timeout);
    drop(search);
    assert_eq!(define(&manager, Some(tables(["c"]))), LockResult::Granted);
}

#[test]
fn one_table_has_one_fence_however_it_is_written() {
    assert_eq!(tables(["Orders"]), tables(["orders"]));
    assert_eq!(tables(["public.orders"]), tables(["orders"]));
    assert_ne!(tables(["orders"]), tables(["order_lines"]));
    assert!(tables(["orders"])
        .iter()
        .all(|fence| fence != RESERVED_FENCE));
    assert_eq!(TableFences::of([]), None);
    assert_eq!(TableFences::of(["a", "b", "c", "d", "e"]), None);
}

/// Long searches that overlap, so that one runs at any moment. The definition
/// waits for those that were there before it, and nobody else gets inside.
#[test]
fn a_definition_gets_its_turn_between_searches_that_overlap() {
    let manager = manager(Duration::from_secs(20));
    let stop = AtomicBool::new(false);
    std::thread::scope(|scope| {
        for client in 0..4_u64 {
            let (manager, stop) = (&manager, &stop);
            scope.spawn(move || {
                std::thread::sleep(Duration::from_millis(10 * client));
                while !stop.load(Ordering::Relaxed) {
                    match manager.try_acquire_fast_intent(2) {
                        Some(_search) => std::thread::sleep(Duration::from_millis(40)),
                        None => std::thread::sleep(Duration::from_millis(1)),
                    }
                }
            });
        }
        std::thread::sleep(Duration::from_millis(100));
        for _ in 0..10 {
            let began = Instant::now();
            assert_eq!(define(&manager, Some(tables(["t"]))), LockResult::Granted);
            // One search takes 40 ms. The rest is room for a busy machine.
            assert!(began.elapsed() < Duration::from_secs(5));
            std::thread::sleep(Duration::from_millis(50));
        }
        stop.store(true, Ordering::Relaxed);
    });
}

/// Nobody is inside the fence of a table while a definition of it has the lock.
#[test]
fn no_statement_is_inside_while_its_table_is_defined() {
    const NAMES: [&str; 3] = ["a", "b", "c"];
    let manager = manager(Duration::from_secs(30));
    let inside: [AtomicUsize; 3] = Default::default();
    let any = AtomicUsize::new(0);
    let entered = AtomicUsize::new(0);
    let stop = AtomicBool::new(false);
    std::thread::scope(|scope| {
        for client in 0..6_usize {
            let (manager, inside, any, entered, stop) = (&manager, &inside, &any, &entered, &stop);
            scope.spawn(move || {
                let mut turn = client;
                while !stop.load(Ordering::Relaxed) {
                    turn += 1;
                    let (guard, count) = if turn % 5 == 0 {
                        (manager.try_acquire_fast_intent(2), any)
                    } else {
                        let at = turn % NAMES.len();
                        let fences = tables([NAMES[at]]);
                        let guard = manager.try_acquire_fast_intent_on(2, fences);
                        (guard, &inside[at])
                    };
                    let Some(guard) = guard else {
                        std::thread::yield_now();
                        continue;
                    };
                    count.fetch_add(1, Ordering::SeqCst);
                    entered.fetch_add(1, Ordering::Relaxed);
                    std::hint::spin_loop();
                    count.fetch_sub(1, Ordering::SeqCst);
                    drop(guard);
                }
            });
        }
        let definitions: Vec<_> = (0..2_u64)
            .map(|client| {
                let (manager, inside, any) = (&manager, &inside, &any);
                scope.spawn(move || {
                    let id = 100 + client;
                    for round in 0..2_000_usize {
                        let at = round % NAMES.len();
                        let fences = Some(tables([NAMES[at]]));
                        assert_eq!(
                            manager.acquire_on(
                                id,
                                CATALOG,
                                LockMode::Exclusive,
                                fences,
                                manager.config().default_timeout
                            ),
                            LockResult::Granted
                        );
                        for _ in 0..20 {
                            assert_eq!(inside[at].load(Ordering::SeqCst), 0);
                            assert_eq!(any.load(Ordering::SeqCst), 0);
                        }
                        manager.release(id, CATALOG);
                    }
                })
            })
            .collect();
        let results: Vec<_> = definitions.into_iter().map(|one| one.join()).collect();
        stop.store(true, Ordering::Relaxed);
        for result in results {
            result.expect("definitions");
        }
    });
    assert!(entered.load(Ordering::Relaxed) > 0);
    assert!(manager
        .fences
        .iter()
        .all(|fence| fence.0.load(Ordering::SeqCst) == 0));
}
