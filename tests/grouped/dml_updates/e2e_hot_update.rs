use crate::runtime_ext::RuntimeTestExt;
use crate::runtime_ext::{exec_ok as exec, rt as open_runtime};

#[test]
fn update_on_unindexed_table_works() {
    let rt = open_runtime();
    exec(&rt, "CREATE TABLE t (id INT, v INT)");
    exec(&rt, "INSERT INTO t (id, v) VALUES (1, 10), (2, 20)");

    exec(&rt, "UPDATE t SET v = 99 WHERE id = 1");

    let r = rt.exec("SELECT v FROM t");
    let dbg = format!("{:?}", r.result.records);
    assert!(dbg.contains("Integer(99)"), "updated value missing: {dbg}");
    assert!(dbg.contains("Integer(20)"), "untouched row missing: {dbg}");
}

#[test]
fn update_non_indexed_column_preserves_index_on_indexed_column() {
    let rt = open_runtime();
    exec(&rt, "CREATE TABLE users (id INT, email TEXT, score INT)");
    exec(&rt, "CREATE INDEX idx_email ON users (email) USING HASH");
    exec(
        &rt,
        "INSERT INTO users (id, email, score) VALUES \
         (1, 'a@x', 100), (2, 'b@x', 200)",
    );
    exec(&rt, "UPDATE users SET score = 999 WHERE id = 1");
    let r = rt.exec("SELECT id, score FROM users WHERE email = 'a@x'");
    let dbg = format!("{:?}", r.result.records);
    assert!(dbg.contains("Integer(999)"), "HOT update lost: {dbg}");
    assert!(dbg.contains("Integer(1)"), "row id mismatch: {dbg}");
}

#[test]
fn update_indexed_column_still_consistent() {
    let rt = open_runtime();
    exec(&rt, "CREATE TABLE users (id INT, email TEXT)");
    exec(&rt, "CREATE INDEX idx_email ON users (email) USING HASH");
    exec(
        &rt,
        "INSERT INTO users (id, email) VALUES (1, 'a@x'), (2, 'b@x')",
    );
    exec(&rt, "UPDATE users SET email = 'NEW@x' WHERE id = 1");
    let r = rt.exec("SELECT id FROM users WHERE email = 'a@x'");
    assert_eq!(
        r.result.records.len(),
        0,
        "old email still indexed: {:?}",
        r.result.records
    );
    let r = rt.exec("SELECT id FROM users WHERE email = 'NEW@x'");
    let dbg = format!("{:?}", r.result.records);
    assert!(dbg.contains("Integer(1)"), "new email not indexed: {dbg}");
}
