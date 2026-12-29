use std::sync::Arc;
use std::thread;

use reddb::{RedDBOptions, RedDBRuntime};

fn open_runtime() -> RedDBRuntime {
    RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime should open in-memory")
}

fn exec(rt: &RedDBRuntime, sql: &str) {
    rt.execute_query(sql)
        .unwrap_or_else(|err| panic!("{sql}: {err:?}"));
}

#[test]
fn insert_acquires_intent_exclusive_locks() {
    let rt = open_runtime();
    exec(&rt, "CREATE TABLE t (id INT, v INT)");

    let before = rt.lock_manager().stats();
    exec(&rt, "INSERT INTO t (id, v) VALUES (1, 10)");
    let after = rt.lock_manager().stats();

    assert!(
        after.requests >= before.requests + 2,
        "INSERT should acquire ≥ 2 locks: delta = {}",
        after.requests - before.requests,
    );
    assert!(after.granted >= before.granted + 2);
}

#[test]
fn update_acquires_intent_exclusive_locks() {
    let rt = open_runtime();
    exec(&rt, "CREATE TABLE t (id INT, v INT)");
    exec(&rt, "INSERT INTO t (id, v) VALUES (1, 10)");

    let before = rt.lock_manager().stats();
    exec(&rt, "UPDATE t SET v = 99 WHERE id = 1");
    let after = rt.lock_manager().stats();
    assert!(after.granted >= before.granted + 2);
}

#[test]
fn delete_acquires_intent_exclusive_locks() {
    let rt = open_runtime();
    exec(&rt, "CREATE TABLE t (id INT)");
    exec(&rt, "INSERT INTO t (id) VALUES (1), (2)");

    let before = rt.lock_manager().stats();
    exec(&rt, "DELETE FROM t WHERE id = 1");
    let after = rt.lock_manager().stats();
    assert!(after.granted >= before.granted + 2);
}

#[test]
fn twenty_threads_five_collections_do_not_deadlock() {
    let rt = Arc::new(open_runtime());
    for c in 0..5 {
        exec(&rt, &format!("CREATE TABLE c{c} (id INT, v INT)"));
    }

    let mut handles = Vec::new();
    for t in 0..20 {
        let r = Arc::clone(&rt);
        handles.push(thread::spawn(move || {
            for i in 0..200 {
                let coll = (t + i) % 5;
                let sql = format!("INSERT INTO c{coll} (id, v) VALUES ({i}, {t})");
                r.execute_query(&sql)
                    .unwrap_or_else(|err| panic!("{sql}: {err:?}"));
            }
        }));
    }
    for h in handles {
        h.join().expect("writer thread panicked");
    }

    for c in 0..5 {
        let r = rt.execute_query(&format!("SELECT * FROM c{c}")).unwrap();
        assert!(!r.result.records.is_empty(), "c{c} empty");
    }
}
