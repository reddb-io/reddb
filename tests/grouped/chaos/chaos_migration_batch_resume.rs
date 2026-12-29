use crate::runtime_ext::RuntimeTestExt;
use reddb::RedDBRuntime;

fn rt() -> RedDBRuntime {
    RedDBRuntime::in_memory().expect("in-memory runtime")
}

fn affected_rows(rt: &RedDBRuntime, sql: &str) -> u64 {
    rt.exec(sql).affected_rows
}

fn count_with_predicate(rt: &RedDBRuntime, table: &str, where_clause: &str) -> u64 {
    let res = rt.exec(&format!("SELECT * FROM {table} WHERE {where_clause}"));
    res.result.records.len() as u64
}

#[test]
fn batched_migration_idempotent_where_clause_protects_against_replay() {
    let rt = rt();
    rt.exec("CREATE TABLE replay_targets (id BIGINT, status TEXT)");
    for i in 0..20u64 {
        rt.exec(&format!(
            "INSERT INTO replay_targets (id, status) VALUES ({i}, 'pending')"
        ));
    }
    let r1 = affected_rows(
        &rt,
        "UPDATE replay_targets SET status = 'done' WHERE status = 'pending'",
    );
    let r2 = affected_rows(
        &rt,
        "UPDATE replay_targets SET status = 'done' WHERE status = 'pending'",
    );
    let r3 = affected_rows(
        &rt,
        "UPDATE replay_targets SET status = 'done' WHERE status = 'pending'",
    );
    assert_eq!(r1, 20, "first run sets all 20 rows to 'done'");
    assert_eq!(r2, 0, "second run is a no-op (WHERE excludes them)");
    assert_eq!(r3, 0, "third run is a no-op");

    let done = count_with_predicate(&rt, "replay_targets", "status = 'done'");
    assert_eq!(done, 20, "every row is exactly 'done' after replay");
}

#[test]
fn update_limit_caps_affected_rows() {
    let rt = rt();
    rt.exec("CREATE TABLE limit_targets (id BIGINT, status TEXT)");
    for i in 0..50u64 {
        rt.exec(&format!(
            "INSERT INTO limit_targets (id, status) VALUES ({i}, 'pending')"
        ));
    }

    let r = affected_rows(
        &rt,
        "UPDATE limit_targets SET status = 'done' WHERE status = 'pending' LIMIT 7",
    );
    assert_eq!(r, 7, "LIMIT 7 should cap the UPDATE to 7 rows");

    let still_pending = count_with_predicate(&rt, "limit_targets", "status = 'pending'");
    assert_eq!(still_pending, 43, "43 rows still pending after first batch");
}

#[test]
fn apply_migration_batched_runs_to_completion_in_chunks() {
    let rt = rt();
    rt.exec("CREATE TABLE batch_targets (id BIGINT, status TEXT)");
    for i in 0..25u64 {
        rt.exec(&format!(
            "INSERT INTO batch_targets (id, status) VALUES ({i}, 'pending')"
        ));
    }

    rt.exec(
        "CREATE MIGRATION mark_pending_done \
         BATCH 7 ROWS AS \
         UPDATE batch_targets SET status = 'done' WHERE status = 'pending'",
    );

    rt.exec("APPLY MIGRATION mark_pending_done");

    let done = count_with_predicate(&rt, "batch_targets", "status = 'done'");
    assert_eq!(done, 25, "every row should be 'done' after batched apply");

    let pending = count_with_predicate(&rt, "batch_targets", "status = 'pending'");
    assert_eq!(pending, 0, "no row should be left 'pending'");
}
