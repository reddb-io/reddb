use crate::runtime_ext::RuntimeTestExt;
use reddb::runtime::mvcc::{clear_current_connection_id, set_current_connection_id};
use reddb::RedDBRuntime;
use reddb_types::Value;
use std::sync::Arc;
use std::thread;
use std::time::Duration;

fn rt() -> Arc<RedDBRuntime> {
    Arc::new(RedDBRuntime::in_memory().expect(""))
}

fn eval_bool(rt: &RedDBRuntime, sql: &str) -> bool {
    let result = rt.exec(sql);
    let rec = result
        .result
        .records
        .first()
        .unwrap_or_else(|| panic!("{sql}"));
    let (_, v) = rec.iter_fields().next().unwrap_or_else(|| panic!("{sql}"));
    match v {
        Value::Boolean(b) => *b,
        other => panic!("{sql} {other:?}"),
    }
}

#[test]
fn try_advisory_lock_succeeds_then_blocks_other_conn() {
    let rt = rt();

    set_current_connection_id(501);
    assert!(eval_bool(&rt, "SELECT pg_try_advisory_lock(42)"));
    assert!(eval_bool(&rt, "SELECT pg_try_advisory_lock(42)"));

    set_current_connection_id(502);
    assert!(!eval_bool(&rt, "SELECT pg_try_advisory_lock(42)"));

    set_current_connection_id(501);
    assert!(eval_bool(&rt, "SELECT pg_advisory_unlock(42)"));

    set_current_connection_id(502);
    assert!(eval_bool(&rt, "SELECT pg_try_advisory_lock(42)"));
    eval_bool(&rt, "SELECT pg_advisory_unlock(42)");

    clear_current_connection_id();
}

#[test]
fn unlock_by_non_owner_returns_false() {
    let rt = rt();

    set_current_connection_id(601);
    assert!(eval_bool(&rt, "SELECT pg_try_advisory_lock(7)"));

    set_current_connection_id(602);
    assert!(!eval_bool(&rt, "SELECT pg_advisory_unlock(7)"));

    set_current_connection_id(601);
    assert!(eval_bool(&rt, "SELECT pg_advisory_unlock(7)"));
    clear_current_connection_id();
}

#[test]
fn unlock_all_drops_every_held_lock() {
    let rt = rt();
    set_current_connection_id(701);
    assert!(eval_bool(&rt, "SELECT pg_try_advisory_lock(10)"));
    assert!(eval_bool(&rt, "SELECT pg_try_advisory_lock(20)"));
    assert!(eval_bool(&rt, "SELECT pg_try_advisory_lock(30)"));

    let result = rt.exec("SELECT pg_advisory_unlock_all()");
    match result.result.records[0].iter_fields().next().unwrap().1 {
        Value::Integer(n) => assert_eq!(*n, 3),
        other => panic!("{other:?}"),
    }
    set_current_connection_id(702);
    assert!(eval_bool(&rt, "SELECT pg_try_advisory_lock(10)"));
    assert!(eval_bool(&rt, "SELECT pg_try_advisory_lock(20)"));
    let _ = rt.exec("SELECT pg_advisory_unlock_all()");

    clear_current_connection_id();
}

#[test]
fn blocking_advisory_lock_waits_for_release() {
    let rt = rt();

    set_current_connection_id(801);
    assert!(eval_bool(&rt, "SELECT pg_try_advisory_lock(99)"));
    let rt_c = Arc::clone(&rt);
    let handle = thread::spawn(move || {
        set_current_connection_id(802);
        let _ = rt_c.exec("SELECT pg_advisory_lock(99)");
        let owned = rt_c.exec("SELECT pg_advisory_unlock(99)");
        let worker_owned = match owned.result.records[0].iter_fields().next().unwrap().1 {
            Value::Boolean(b) => *b,
            other => panic!("{other:?}"),
        };
        worker_owned
    });
    thread::sleep(Duration::from_millis(100));
    set_current_connection_id(801);
    assert!(eval_bool(&rt, "SELECT pg_advisory_unlock(99)"));

    let worker_owned = if handle.join().expect("") {
        true
    } else {
        false
    };
    assert!(worker_owned);

    clear_current_connection_id();
}
