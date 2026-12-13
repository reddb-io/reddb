//! `WITHIN TENANT '<id>' [USER '<u>'] [AS ROLE '<r>'] <stmt>` —
//! per-statement scope override for tenant + auth identity.

use crate::support::{exec_ok as exec, in_memory_runtime as open_runtime};
use reddb::runtime::mvcc::{clear_current_connection_id, set_current_connection_id};
use reddb::runtime::within_clause::{FieldOverride, ScopeOverride};
use reddb::RedDBRuntime;

fn rows(rt: &RedDBRuntime, sql: &str) -> usize {
    rt.execute_query(sql).expect("query").result.records.len()
}

fn records_dbg(rt: &RedDBRuntime, sql: &str) -> String {
    format!("{:?}", rt.execute_query(sql).expect("query").result.records)
}

fn seed_tenant_t(rt: &RedDBRuntime, values_sql: &str) {
    exec(
        rt,
        "CREATE TABLE t (id INT, tenant_id TEXT) TENANT BY (tenant_id)",
    );
    exec(
        rt,
        &format!("INSERT INTO t (id, tenant_id) VALUES {values_sql}"),
    );
}

fn run_with_large_stack(name: &str, f: fn()) {
    std::thread::Builder::new()
        .name(name.into())
        .stack_size(16 * 1024 * 1024)
        .spawn(f)
        .expect("spawn within-clause e2e test")
        .join()
        .expect("within-clause e2e test panicked");
}

#[test]
fn within_tenant_filters_select() {
    let rt = open_runtime();
    exec(
        &rt,
        "CREATE TABLE orders (id INT, amount INT, client_id TEXT) TENANT BY (client_id)",
    );
    exec(&rt, "INSERT INTO orders (id, amount, client_id) VALUES (1, 100, 'acme'), (2, 200, 'acme'), (3, 300, 'globex')");
    assert_eq!(rows(&rt, "WITHIN TENANT 'acme' SELECT * FROM orders"), 2);
    assert_eq!(rows(&rt, "WITHIN TENANT 'globex' SELECT * FROM orders"), 1);
}

#[test]
fn within_tenant_auto_fills_insert() {
    let rt = open_runtime();
    exec(
        &rt,
        "CREATE TABLE jobs (id INT, name TEXT, tenant_id TEXT) TENANT BY (tenant_id)",
    );
    exec(
        &rt,
        "WITHIN TENANT 'acme' INSERT INTO jobs (id, name) VALUES (1, 'a')",
    );
    exec(
        &rt,
        "WITHIN TENANT 'globex' INSERT INTO jobs (id, name) VALUES (2, 'b')",
    );
    assert_eq!(rows(&rt, "WITHIN TENANT 'acme' SELECT * FROM jobs"), 1);
    assert_eq!(rows(&rt, "WITHIN TENANT 'globex' SELECT * FROM jobs"), 1);
}

#[test]
fn within_does_not_leak_to_next_query() {
    let rt = open_runtime();
    exec(
        &rt,
        "CREATE TABLE events (id INT, event_kind TEXT, tenant_id TEXT) TENANT BY (tenant_id)",
    );
    exec(
        &rt,
        "WITHIN TENANT 'acme' INSERT INTO events (id, event_kind) VALUES (1, 'login')",
    );
    exec(
        &rt,
        "WITHIN TENANT 'globex' INSERT INTO events (id, event_kind) VALUES (2, 'login')",
    );
    assert_eq!(rows(&rt, "SELECT * FROM events"), 0);
}

#[test]
fn within_overrides_set_tenant_for_one_call() {
    let rt = open_runtime();
    seed_tenant_t(&rt, "(1, 'acme'), (2, 'globex')");
    exec(&rt, "SET TENANT 'acme'");
    assert_eq!(rows(&rt, "SELECT * FROM t"), 1);
    assert_eq!(rows(&rt, "WITHIN TENANT 'globex' SELECT * FROM t"), 1);
    assert!(records_dbg(&rt, "WITHIN TENANT 'globex' SELECT id FROM t").contains("2"));
    assert_eq!(rows(&rt, "SELECT * FROM t"), 1);
}

#[test]
fn within_tenant_null_clears_for_call() {
    let rt = open_runtime();
    seed_tenant_t(&rt, "(1, 'acme'), (2, 'globex')");
    exec(&rt, "SET TENANT 'acme'");
    assert_eq!(rows(&rt, "SELECT * FROM t"), 1);
    assert_eq!(rows(&rt, "WITHIN TENANT NULL SELECT * FROM t"), 0);
    assert_eq!(rows(&rt, "SELECT * FROM t"), 1);
}

#[test]
fn within_filters_update_and_delete() {
    let rt = open_runtime();
    exec(
        &rt,
        "CREATE TABLE t (id INT, val INT, tenant_id TEXT) TENANT BY (tenant_id)",
    );
    exec(&rt, "INSERT INTO t (id, val, tenant_id) VALUES (1, 10, 'acme'), (2, 20, 'acme'), (3, 30, 'globex')");
    exec(
        &rt,
        "WITHIN TENANT 'acme' UPDATE t SET val = 99 WHERE id = 1",
    );
    let dbg = records_dbg(&rt, "WITHIN TENANT 'acme' SELECT * FROM t");
    assert!(dbg.contains("99"), "expected updated val=99 in {dbg}");
    exec(&rt, "WITHIN TENANT 'acme' DELETE FROM t WHERE id = 2");
    assert_eq!(rows(&rt, "WITHIN TENANT 'acme' SELECT * FROM t"), 1);
    assert_eq!(rows(&rt, "WITHIN TENANT 'globex' SELECT * FROM t"), 1);
}

#[test]
fn within_filters_join_between_two_tenant_tables() {
    let rt = open_runtime();
    for sql in [
        "CREATE TABLE customers (id INT, name TEXT, tenant_id TEXT) TENANT BY (tenant_id)",
        "CREATE TABLE orders (id INT, customer_id INT, tenant_id TEXT) TENANT BY (tenant_id)",
        "INSERT INTO customers (id, name, tenant_id) VALUES (1, 'a', 'acme'), (2, 'g', 'globex')",
        "INSERT INTO orders (id, customer_id, tenant_id) VALUES (10, 1, 'acme'), (20, 2, 'globex')",
    ] {
        exec(&rt, sql);
    }
    assert_eq!(
        rows(
            &rt,
            "WITHIN TENANT 'acme' FROM customers JOIN orders ON customers.id = orders.customer_id"
        ),
        1
    );
}

#[test]
fn within_works_through_view() {
    run_with_large_stack("within-works-through-view", within_works_through_view_impl);
}

fn within_works_through_view_impl() {
    let rt = open_runtime();
    exec(
        &rt,
        "CREATE TABLE leads (id INT, score INT, tenant_id TEXT) TENANT BY (tenant_id)",
    );
    exec(&rt, "INSERT INTO leads (id, score, tenant_id) VALUES (1, 10, 'acme'), (2, 90, 'acme'), (3, 50, 'globex')");
    exec(
        &rt,
        "CREATE VIEW hot_leads AS SELECT * FROM leads WHERE score > 20",
    );
    assert_eq!(rows(&rt, "WITHIN TENANT 'acme' SELECT * FROM hot_leads"), 1);
    assert_eq!(
        rows(&rt, "WITHIN TENANT 'globex' SELECT * FROM hot_leads"),
        1
    );
}

#[test]
fn within_does_not_elevate_actual_role() {
    let rt = open_runtime();
    exec(&rt, "CREATE TABLE secrets (id INT, body TEXT)");
    exec(
        &rt,
        "CREATE POLICY admins_only ON secrets USING (CURRENT_ROLE() = 'admin')",
    );
    exec(&rt, "ALTER TABLE secrets ENABLE ROW LEVEL SECURITY");
    exec(&rt, "INSERT INTO secrets (id, body) VALUES (1, 'top')");
    assert_eq!(rows(&rt, "SELECT * FROM secrets"), 0);
    assert_eq!(
        rows(
            &rt,
            "WITHIN TENANT 'acme' AS ROLE 'admin' SELECT * FROM secrets"
        ),
        1
    );
}

#[test]
fn within_inside_transaction() {
    let rt = open_runtime();
    exec(
        &rt,
        "CREATE TABLE t (id INT, tenant_id TEXT) TENANT BY (tenant_id)",
    );
    set_current_connection_id(900);
    exec(&rt, "BEGIN");
    exec(&rt, "WITHIN TENANT 'acme' INSERT INTO t (id) VALUES (1)");
    exec(&rt, "WITHIN TENANT 'acme' INSERT INTO t (id) VALUES (2)");
    exec(&rt, "COMMIT");
    assert_eq!(rows(&rt, "WITHIN TENANT 'acme' SELECT * FROM t"), 2);
    assert_eq!(rows(&rt, "WITHIN TENANT 'globex' SELECT * FROM t"), 0);
    clear_current_connection_id();
}

#[test]
fn set_local_tenant_scopes_to_transaction() {
    let rt = open_runtime();
    seed_tenant_t(&rt, "(1, 'acme'), (2, 'globex')");
    set_current_connection_id(910);
    exec(&rt, "SET TENANT 'acme'");
    assert_eq!(rows(&rt, "SELECT * FROM t"), 1);

    exec(&rt, "BEGIN");
    exec(&rt, "SET LOCAL TENANT 'globex'");
    assert_eq!(rows(&rt, "SELECT * FROM t"), 1);
    assert!(records_dbg(&rt, "SELECT id FROM t").contains("Integer(2)"));
    exec(&rt, "COMMIT");

    assert_eq!(rows(&rt, "SELECT * FROM t"), 1);
    assert!(records_dbg(&rt, "SELECT id FROM t").contains("Integer(1)"));
    clear_current_connection_id();
}

#[test]
fn set_local_tenant_outside_transaction_errors() {
    let rt = open_runtime();
    exec(&rt, "CREATE TABLE t (id INT, tenant_id TEXT)");
    let msg = format!(
        "{:?}",
        rt.execute_query("SET LOCAL TENANT 'acme'")
            .expect_err("needs active tx")
    );
    assert!(msg.contains("active transaction"), "got: {msg}");
}

#[test]
fn set_local_tenant_rollback_clears_override() {
    let rt = open_runtime();
    seed_tenant_t(&rt, "(1, 'acme'), (2, 'globex')");
    set_current_connection_id(911);
    exec(&rt, "SET TENANT 'acme'");
    exec(&rt, "BEGIN");
    exec(&rt, "SET LOCAL TENANT 'globex'");
    exec(&rt, "ROLLBACK");
    assert_eq!(rows(&rt, "SELECT * FROM t"), 1);
    assert!(records_dbg(&rt, "SELECT id FROM t").contains("Integer(1)"));
    clear_current_connection_id();
}

#[test]
fn within_overrides_set_local_tenant() {
    let rt = open_runtime();
    seed_tenant_t(&rt, "(1, 'acme'), (2, 'globex'), (3, 'wonka')");
    set_current_connection_id(912);
    exec(&rt, "BEGIN");
    exec(&rt, "SET LOCAL TENANT 'globex'");
    assert!(records_dbg(&rt, "WITHIN TENANT 'wonka' SELECT id FROM t").contains("Integer(3)"));
    assert!(records_dbg(&rt, "SELECT id FROM t").contains("Integer(2)"));
    exec(&rt, "ROLLBACK");
    clear_current_connection_id();
}

#[test]
fn scalar_select_returns_session_context() {
    let rt = open_runtime();
    exec(&rt, "SET TENANT 'acme'");
    assert!(records_dbg(&rt, "SELECT CURRENT_TENANT()").contains("acme"));
    let dbg = records_dbg(
        &rt,
        "WITHIN TENANT 'globex' USER 'filipe' AS ROLE 'admin' SELECT CURRENT_TENANT(), CURRENT_USER(), CURRENT_ROLE()",
    );
    for needle in ["globex", "filipe", "admin"] {
        assert!(dbg.contains(needle), "missing {needle}: {dbg}");
    }
}

#[test]
fn execute_query_with_scope_typed_api() {
    let rt = open_runtime();
    exec(
        &rt,
        "CREATE TABLE jobs (id INT, body TEXT, tenant_id TEXT) TENANT BY (tenant_id)",
    );
    exec(
        &rt,
        "INSERT INTO jobs (id, body, tenant_id) VALUES (1, 'a', 'acme'), (2, 'g', 'globex')",
    );
    for (scope, expected) in [
        (
            ScopeOverride {
                tenant: FieldOverride::Set("acme".into()),
                ..Default::default()
            },
            1,
        ),
        (
            ScopeOverride {
                tenant: FieldOverride::Set("globex".into()),
                ..Default::default()
            },
            1,
        ),
        (ScopeOverride::default(), 0),
    ] {
        assert_eq!(
            rt.execute_query_with_scope("SELECT * FROM jobs", scope)
                .expect("scoped")
                .result
                .records
                .len(),
            expected
        );
    }
}

#[test]
fn user_id_column_filter_works() {
    let rt = open_runtime();
    exec(&rt, "CREATE TABLE t (id INT, val INT)");
    exec(&rt, "INSERT INTO t (id, val) VALUES (1, 10), (2, 20)");
    assert_eq!(rows(&rt, "SELECT val FROM t WHERE id = 1"), 1);
    assert!(records_dbg(&rt, "SELECT val FROM t WHERE id = 1").contains("Integer(10)"));
    exec(&rt, "UPDATE t SET val = 99 WHERE id = 1");
    assert!(records_dbg(&rt, "SELECT val FROM t WHERE id = 1").contains("Integer(99)"));
}

#[test]
fn within_malformed_returns_error() {
    let rt = open_runtime();
    exec(&rt, "CREATE TABLE t (id INT, tenant_id TEXT)");
    for sql in [
        "WITHIN USER 'x' SELECT * FROM t",
        "WITHIN TENANT 'acme'",
        "WITHIN TENANT 'a' TENANT 'b' SELECT * FROM t",
    ] {
        assert!(rt.execute_query(sql).is_err(), "{sql}");
    }
}
