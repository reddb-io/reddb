//! #1608 — concurrent claim runtime, end-to-end.

use crate::support::{exec, in_memory_runtime as runtime};
use reddb::runtime::mvcc::{
    clear_current_connection_id, clear_current_tenant, set_current_connection_id,
    set_current_tenant,
};
use reddb::runtime::RuntimeQueryResult;
use reddb::RedDBRuntime;
use reddb_types::Value;

fn ids(result: &RuntimeQueryResult) -> Vec<i64> {
    result
        .result
        .records
        .iter()
        .map(|r| match r.get("id") {
            Some(Value::Integer(v)) => *v,
            Some(Value::UnsignedInteger(v)) => i64::try_from(*v).expect("u64 id fits i64"),
            other => panic!("expected integer id, got {other:?} in {r:?}"),
        })
        .collect()
}

fn ids_with_status(rt: &RedDBRuntime, table: &str, status: &str) -> Vec<i64> {
    let mut found = ids(&exec(
        rt,
        &format!("SELECT id FROM {table} WHERE status = '{status}' ORDER BY id ASC"),
    ));
    found.sort_unstable();
    found
}

fn seed_ready_pool(rt: &RedDBRuntime, table: &str, count: i64) {
    exec(rt, &format!("CREATE TABLE {table} (id INT, status TEXT)"));
    let rows = (1..=count)
        .map(|id| format!("({id}, 'ready')"))
        .collect::<Vec<_>>()
        .join(", ");
    exec(
        rt,
        &format!("INSERT INTO {table} (id, status) VALUES {rows}"),
    );
}

fn claim_ready(rt: &RedDBRuntime, table: &str, claim_clause: &str) -> RuntimeQueryResult {
    exec(rt, &format!("UPDATE {table} SET status = 'claimed' WHERE status = 'ready' {claim_clause} ORDER BY id ASC RETURNING id"))
}

fn as_tenant<T>(tenant: &str, f: impl FnOnce() -> T) -> T {
    set_current_tenant(tenant.to_string());
    let out = f();
    clear_current_tenant();
    out
}

#[test]
fn partial_claim_takes_up_to_n_and_returns_claimed_ids() {
    let rt = runtime();
    seed_ready_pool(&rt, "partial_pool", 5);
    let claimed = claim_ready(&rt, "partial_pool", "CLAIM LIMIT 3");
    assert_eq!(claimed.affected_rows, 3);
    assert_eq!(ids(&claimed), vec![1, 2, 3]);
    assert_eq!(
        ids_with_status(&rt, "partial_pool", "claimed"),
        vec![1, 2, 3]
    );
    assert_eq!(ids_with_status(&rt, "partial_pool", "ready"), vec![4, 5]);
}

#[test]
fn partial_claim_limit_over_supply_claims_only_available() {
    let rt = runtime();
    seed_ready_pool(&rt, "partial_short", 2);
    let claimed = claim_ready(&rt, "partial_short", "CLAIM LIMIT 10");
    assert_eq!(claimed.affected_rows, 2);
    assert_eq!(ids(&claimed), vec![1, 2]);
    assert!(ids_with_status(&rt, "partial_short", "ready").is_empty());
}

#[test]
fn partial_claim_rollback_releases_locks_for_reclaim() {
    let rt = runtime();
    seed_ready_pool(&rt, "partial_rollback", 3);
    set_current_connection_id(160_801);
    exec(&rt, "BEGIN");
    let first = claim_ready(&rt, "partial_rollback", "CLAIM LIMIT 2");
    assert_eq!((first.affected_rows, ids(&first)), (2, vec![1, 2]));
    exec(&rt, "ROLLBACK");

    let second = claim_ready(&rt, "partial_rollback", "CLAIM LIMIT 2");
    clear_current_connection_id();
    assert_eq!((second.affected_rows, ids(&second)), (2, vec![1, 2]));
}

#[test]
fn exact_claim_succeeds_when_enough_are_claimable() {
    let rt = runtime();
    seed_ready_pool(&rt, "exact_ok", 5);
    let claimed = claim_ready(&rt, "exact_ok", "CLAIM EXACT 3");
    assert_eq!((claimed.affected_rows, ids(&claimed)), (3, vec![1, 2, 3]));
    assert_eq!(ids_with_status(&rt, "exact_ok", "ready"), vec![4, 5]);
}

#[test]
fn exact_claim_misses_and_writes_nothing_when_short() {
    let rt = runtime();
    seed_ready_pool(&rt, "exact_miss", 2);
    let claimed = claim_ready(&rt, "exact_miss", "CLAIM EXACT 3");
    assert_eq!(claimed.affected_rows, 0);
    assert!(claimed.result.records.is_empty());
    assert_eq!(ids_with_status(&rt, "exact_miss", "ready"), vec![1, 2]);
    assert!(ids_with_status(&rt, "exact_miss", "claimed").is_empty());
}

#[test]
fn exact_claim_in_explicit_transaction_commit_then_rollback() {
    let rt = runtime();
    seed_ready_pool(&rt, "exact_txn", 4);
    set_current_connection_id(160_802);
    exec(&rt, "BEGIN");
    assert_eq!(
        claim_ready(&rt, "exact_txn", "CLAIM EXACT 2").affected_rows,
        2
    );
    exec(&rt, "COMMIT");
    assert_eq!(ids_with_status(&rt, "exact_txn", "claimed"), vec![1, 2]);

    exec(&rt, "BEGIN");
    let rolled = claim_ready(&rt, "exact_txn", "CLAIM EXACT 2");
    assert_eq!((rolled.affected_rows, ids(&rolled)), (2, vec![3, 4]));
    exec(&rt, "ROLLBACK");
    clear_current_connection_id();

    assert_eq!(ids_with_status(&rt, "exact_txn", "ready"), vec![3, 4]);
    assert_eq!(ids_with_status(&rt, "exact_txn", "claimed"), vec![1, 2]);
}

#[test]
fn two_connections_claim_disjoint_sets_from_one_pool() {
    let rt = runtime();
    seed_ready_pool(&rt, "claim_pool", 4);

    set_current_connection_id(9001);
    exec(&rt, "BEGIN");
    let a = claim_ready(&rt, "claim_pool", "CLAIM LIMIT 2");
    assert_eq!((a.affected_rows, ids(&a)), (2, vec![1, 2]));
    let a_ids = ids(&a);

    set_current_connection_id(9002);
    exec(&rt, "BEGIN");
    let b = claim_ready(&rt, "claim_pool", "CLAIM LIMIT 2");
    assert_eq!((b.affected_rows, ids(&b)), (2, vec![3, 4]));
    let b_ids = ids(&b);

    assert!(a_ids.iter().all(|id| !b_ids.contains(id)));
    let mut union: Vec<i64> = a_ids.iter().chain(&b_ids).copied().collect();
    union.sort_unstable();
    union.dedup();
    assert_eq!(union, vec![1, 2, 3, 4]);

    exec(&rt, "COMMIT");
    set_current_connection_id(9001);
    exec(&rt, "COMMIT");
    clear_current_connection_id();
    assert_eq!(
        ids_with_status(&rt, "claim_pool", "claimed"),
        vec![1, 2, 3, 4]
    );
}

#[test]
fn claim_obeys_both_read_and_update_policy() {
    let rt = runtime();
    for sql in [
        "CREATE TABLE claim_rls (id INT, tenant_id TEXT, status TEXT)",
        "INSERT INTO claim_rls (id, tenant_id, status) VALUES (1, 'acme', 'ready'), (2, 'acme', 'ready'), (3, 'globex', 'ready'), (4, 'acme', 'done')",
        "CREATE POLICY rls_read ON claim_rls FOR SELECT USING (tenant_id = CURRENT_TENANT())",
        "CREATE POLICY rls_update ON claim_rls FOR UPDATE USING (status IN ('ready', 'claimed'))",
        "ALTER TABLE claim_rls ENABLE ROW LEVEL SECURITY",
    ] {
        exec(&rt, sql);
    }
    let claimed = as_tenant("acme", || claim_ready(&rt, "claim_rls", "CLAIM LIMIT 10"));
    assert_eq!((claimed.affected_rows, ids(&claimed)), (2, vec![1, 2]));
    assert_eq!(
        as_tenant("globex", || ids_with_status(&rt, "claim_rls", "ready")),
        vec![3]
    );
    assert_eq!(
        as_tenant("acme", || ids_with_status(&rt, "claim_rls", "done")),
        vec![4]
    );
}

#[test]
fn cross_tenant_claim_is_denied() {
    let rt = runtime();
    for sql in [
        "CREATE TABLE claim_tenants (id INT, tenant_id TEXT, status TEXT)",
        "INSERT INTO claim_tenants (id, tenant_id, status) VALUES (1, 'acme', 'ready'), (2, 'globex', 'ready'), (3, 'globex', 'ready')",
        "CREATE POLICY tenant_read ON claim_tenants FOR SELECT USING (tenant_id = CURRENT_TENANT())",
        "CREATE POLICY tenant_update ON claim_tenants FOR UPDATE USING (tenant_id = CURRENT_TENANT())",
        "ALTER TABLE claim_tenants ENABLE ROW LEVEL SECURITY",
    ] {
        exec(&rt, sql);
    }
    let cross = as_tenant("acme", || {
        exec(&rt, "UPDATE claim_tenants SET status = 'claimed' WHERE tenant_id = 'globex' CLAIM LIMIT 10 ORDER BY id ASC RETURNING id")
    });
    assert_eq!(cross.affected_rows, 0);
    assert!(cross.result.records.is_empty());

    let owned = as_tenant("globex", || {
        claim_ready(&rt, "claim_tenants", "CLAIM LIMIT 10")
    });
    assert_eq!(ids(&owned), vec![2, 3]);
}
