use crate::runtime_ext::RuntimeTestExt;
use crate::runtime_ext::{exec_ok as exec, rt as open_runtime};

#[test]
fn select_acquires_intent_shared_locks() {
    let rt = open_runtime();
    exec(&rt, "CREATE TABLE orders (id INT, amount INT)");
    exec(
        &rt,
        "INSERT INTO orders (id, amount) VALUES (1, 100), (2, 200)",
    );

    let before = rt.lock_manager().stats();
    let _ = rt.exec("SELECT * FROM orders");
    let after = rt.lock_manager().stats();
    assert!(after.requests >= before.requests + 2);
    assert!(after.granted >= before.granted + 2);
}

#[test]
fn disabling_concurrency_locking_skips_acquires() {
    let rt = open_runtime();
    exec(&rt, "CREATE TABLE t (id INT)");
    exec(&rt, "SET CONFIG concurrency.locking.enabled = false");

    let before = rt.lock_manager().stats();
    let _ = rt.exec("SELECT * FROM t");
    let after = rt.lock_manager().stats();

    assert_eq!(after.requests, before.requests);
}

#[test]
fn admin_statements_do_not_acquire_locks() {
    let rt = open_runtime();
    let before = rt.lock_manager().stats();
    let _ = rt.exec("SHOW CONFIG durability.mode");
    let _ = rt.exec("SHOW TENANT");
    let after = rt.lock_manager().stats();
    assert_eq!(after.requests, before.requests);
}
