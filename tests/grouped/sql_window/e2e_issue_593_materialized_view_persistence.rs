use crate::runtime_ext::exec;
#[allow(dead_code)]
#[path = "../../support/mod.rs"]
mod support;

use reddb::{RedDBOptions, RedDBRuntime};

fn persistent_path(prefix: &str) -> support::TempDbFile {
    support::temp_db_file(prefix)
}

#[test]
fn materialized_view_survives_restart() {
    std::thread::Builder::new()
        .name("materialized-view-survives-restart".to_string())
        .stack_size(16 * 1024 * 1024)
        .spawn(materialized_view_survives_restart_impl)
        .expect("")
        .join()
        .expect("");
}

fn materialized_view_survives_restart_impl() {
    let path = persistent_path("mv_persist_survives");
    {
        let rt = RedDBRuntime::with_options(RedDBOptions::persistent(path.path())).expect("");
        exec(&rt, "CREATE TABLE orders (id INT, total INT, status TEXT)");
        exec(
            &rt,
            "INSERT INTO orders (id, total, status) VALUES \
               (1, 100, 'paid'), \
               (2, 200, 'paid'), \
               (3, 300, 'pending')",
        );
        exec(
            &rt,
            "CREATE MATERIALIZED VIEW paid_orders AS \
             SELECT * FROM orders WHERE status = 'paid'",
        );
        let names: Vec<String> = rt
            .materialized_view_metadata()
            .into_iter()
            .map(|m| m.name)
            .collect();
        assert!(names.iter().any(|n| n == "paid_orders"));
        rt.checkpoint().expect("");
    }
    {
        let rt = RedDBRuntime::with_options(RedDBOptions::persistent(path.path())).expect("");
        let names: Vec<String> = rt
            .materialized_view_metadata()
            .into_iter()
            .map(|m| m.name)
            .collect();
        assert!(names.iter().any(|n| n == "paid_orders"));
        let result = exec(&rt, "SELECT * FROM paid_orders");
        assert_eq!(result.result.records.len(), 0);
        let refreshed = exec(&rt, "REFRESH MATERIALIZED VIEW paid_orders");
        assert_eq!(refreshed.statement_type, "refresh_materialized_view");
    }
}

#[test]
fn drop_materialized_view_removes_persisted_descriptor() {
    let path = persistent_path("mv_persist_drop");
    {
        let rt = RedDBRuntime::with_options(RedDBOptions::persistent(path.path())).expect("");
        exec(&rt, "CREATE TABLE t (id INT)");
        exec(&rt, "CREATE MATERIALIZED VIEW v AS SELECT * FROM t");
        exec(&rt, "DROP MATERIALIZED VIEW v");
        rt.checkpoint().expect("");
    }
    {
        let rt = RedDBRuntime::with_options(RedDBOptions::persistent(path.path())).expect("");
        let names: Vec<String> = rt
            .materialized_view_metadata()
            .into_iter()
            .map(|m| m.name)
            .collect();
        assert!(!names.iter().any(|n| n == "v"));
    }
}
