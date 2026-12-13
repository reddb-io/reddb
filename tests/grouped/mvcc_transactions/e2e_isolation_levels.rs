//! Transaction isolation level acceptance tests.
//!
//! reddb accepts PG isolation-level syntax and routes SERIALIZABLE to SSI.

use reddb::runtime::mvcc::{clear_current_connection_id, set_current_connection_id};
use reddb::runtime::RuntimeQueryResult;
use reddb::storage::query::unified::UnifiedRecord;
use reddb::{RedDBOptions, RedDBRuntime};
use reddb_types::Value;

fn rt() -> RedDBRuntime {
    RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("in-memory runtime")
}

fn query(rt: &RedDBRuntime, sql: &str) -> RuntimeQueryResult {
    rt.execute_query(sql)
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
}

fn exec_on(rt: &RedDBRuntime, conn: u64, sql: &str) {
    set_current_connection_id(conn);
    query(rt, sql);
}

fn select_count(rt: &RedDBRuntime, sql: &str) -> usize {
    query(rt, sql).result.records.len()
}

fn text_cell(row: &UnifiedRecord, column: &str) -> String {
    match row.get(column) {
        Some(Value::Text(v)) => v.to_string(),
        other => panic!("expected text in {column}, got {other:?}"),
    }
}

fn int_cell(row: &UnifiedRecord, column: &str) -> i64 {
    match row.get(column) {
        Some(Value::Integer(v)) => *v,
        Some(Value::UnsignedInteger(v)) => *v as i64,
        other => panic!("expected integer in {column}, got {other:?}"),
    }
}

fn rid_of(rt: &RedDBRuntime, table: &str, id: i64) -> u64 {
    match query(rt, &format!("SELECT rid FROM {table} WHERE id = {id}"))
        .result
        .records[0]
        .get("rid")
    {
        Some(Value::UnsignedInteger(id)) => *id,
        Some(Value::Integer(id)) => *id as u64,
        other => panic!("expected rid, got {other:?}"),
    }
}

fn assert_begin_accepts(conn: u64, begin_sql: &str) {
    let rt = rt();
    exec_on(&rt, conn, begin_sql);
    query(&rt, "COMMIT");
    clear_current_connection_id();
}

#[test]
fn begin_accepts_read_committed() {
    assert_begin_accepts(9901, "BEGIN TRANSACTION ISOLATION LEVEL READ COMMITTED");
}

#[test]
fn begin_accepts_repeatable_read() {
    assert_begin_accepts(9902, "BEGIN ISOLATION LEVEL REPEATABLE READ");
}

#[test]
fn begin_accepts_snapshot() {
    assert_begin_accepts(9903, "BEGIN TRANSACTION ISOLATION LEVEL SNAPSHOT");
}

#[test]
fn begin_accepts_serializable() {
    assert_begin_accepts(9904, "BEGIN TRANSACTION ISOLATION LEVEL SERIALIZABLE");
}

#[test]
fn start_transaction_isolation_level_is_accepted() {
    assert_begin_accepts(9905, "START TRANSACTION ISOLATION LEVEL READ UNCOMMITTED");
}

#[test]
fn begin_isolation_level_round_trips_to_transaction_status() {
    let rt = rt();
    let cases = [
        (
            "BEGIN ISOLATION LEVEL READ UNCOMMITTED",
            "read_uncommitted",
            "snapshot_isolation",
        ),
        (
            "BEGIN ISOLATION LEVEL READ COMMITTED",
            "read_committed",
            "read_committed",
        ),
        (
            "BEGIN ISOLATION LEVEL REPEATABLE READ",
            "snapshot_isolation",
            "snapshot_isolation",
        ),
        (
            "BEGIN ISOLATION LEVEL SNAPSHOT",
            "snapshot_isolation",
            "snapshot_isolation",
        ),
        (
            "BEGIN ISOLATION LEVEL SERIALIZABLE",
            "serializable",
            "serializable",
        ),
    ];
    for (offset, (sql, requested, effective)) in cases.into_iter().enumerate() {
        exec_on(&rt, 9960 + offset as u64, sql);
        let status = query(
            &rt,
            "SELECT isolation_level, effective_isolation_level FROM red.status",
        );
        assert_eq!(status.result.records.len(), 1, "one red.status row");
        let row = &status.result.records[0];
        assert_eq!(text_cell(row, "isolation_level"), requested, "{sql}");
        assert_eq!(
            text_cell(row, "effective_isolation_level"),
            effective,
            "{sql}"
        );
        query(&rt, "COMMIT");
    }
    clear_current_connection_id();
}

#[test]
fn read_committed_refreshes_snapshot_per_statement_but_snapshot_does_not() {
    let rt = rt();
    for (c1, c2, table, begin, expected_second) in [
        (
            9970,
            9971,
            "rc_statement_snap",
            "BEGIN ISOLATION LEVEL READ COMMITTED",
            2,
        ),
        (
            9972,
            9973,
            "snapshot_statement_snap",
            "BEGIN ISOLATION LEVEL SNAPSHOT",
            1,
        ),
    ] {
        exec_on(
            &rt,
            c1,
            &format!("CREATE TABLE {table} (id INT, label TEXT)"),
        );
        query(
            &rt,
            &format!("INSERT INTO {table} (id, label) VALUES (1, 'base')"),
        );
        query(&rt, begin);
        assert_eq!(select_count(&rt, &format!("SELECT * FROM {table}")), 1);

        exec_on(&rt, c2, "BEGIN");
        query(
            &rt,
            &format!("INSERT INTO {table} (id, label) VALUES (2, 'concurrent')"),
        );
        query(&rt, "COMMIT");

        set_current_connection_id(c1);
        assert_eq!(
            select_count(&rt, &format!("SELECT * FROM {table}")),
            expected_second
        );
        query(&rt, "COMMIT");
    }
    clear_current_connection_id();
}

#[test]
fn writer_sees_own_uncommitted_row() {
    let rt = rt();
    exec_on(&rt, 9910, "CREATE TABLE ryo (id INT, val TEXT)");
    query(&rt, "BEGIN");
    query(&rt, "INSERT INTO ryo (id, val) VALUES (1, 'self')");
    assert_eq!(select_count(&rt, "SELECT * FROM ryo WHERE id = 1"), 1);
    query(&rt, "ROLLBACK");
    assert_eq!(select_count(&rt, "SELECT * FROM ryo WHERE id = 1"), 0);
    clear_current_connection_id();
}

#[test]
fn read_committed_keeps_own_writes_visible_across_statement_snapshots() {
    let rt = rt();
    exec_on(&rt, 9980, "CREATE TABLE rc_own_writes (id INT, label TEXT)");
    query(&rt, "BEGIN ISOLATION LEVEL READ COMMITTED");
    query(
        &rt,
        "INSERT INTO rc_own_writes (id, label) VALUES (1, 'parent')",
    );
    let first = query(&rt, "SELECT id FROM rc_own_writes");
    assert_eq!(first.result.records.len(), 1);
    assert_eq!(int_cell(&first.result.records[0], "id"), 1);

    exec_on(&rt, 9981, "BEGIN");
    query(
        &rt,
        "INSERT INTO rc_own_writes (id, label) VALUES (2, 'other')",
    );
    query(&rt, "COMMIT");

    set_current_connection_id(9980);
    let mut ids: Vec<i64> = query(&rt, "SELECT id FROM rc_own_writes")
        .result
        .records
        .iter()
        .map(|row| int_cell(row, "id"))
        .collect();
    ids.sort_unstable();
    assert_eq!(ids, vec![1, 2]);
    query(&rt, "ROLLBACK");
    clear_current_connection_id();
}

#[test]
fn other_connection_does_not_see_uncommitted_row() {
    let rt = rt();
    exec_on(&rt, 9920, "CREATE TABLE iso_check (id INT, val TEXT)");
    query(&rt, "BEGIN");
    query(
        &rt,
        "INSERT INTO iso_check (id, val) VALUES (42, 'pending')",
    );
    assert_eq!(
        select_count(&rt, "SELECT * FROM iso_check WHERE id = 42"),
        1
    );

    set_current_connection_id(9921);
    assert_eq!(
        select_count(&rt, "SELECT * FROM iso_check WHERE id = 42"),
        0
    );

    exec_on(&rt, 9920, "COMMIT");
    set_current_connection_id(9921);
    assert_eq!(
        select_count(&rt, "SELECT * FROM iso_check WHERE id = 42"),
        1
    );
    clear_current_connection_id();
}

#[test]
fn autocommit_insert_stamps_xmin_greater_than_zero() {
    let rt = rt();
    query(&rt, "CREATE TABLE xmin_check (id INT, name TEXT)");
    query(&rt, "INSERT INTO xmin_check (id, name) VALUES (1, 'fresh')");
    let store = rt.db().store();
    let entities = store
        .get_collection("xmin_check")
        .expect("collection")
        .query_all(|_| true);
    assert_eq!(entities.len(), 1);
    assert!(
        entities[0].xmin > 0,
        "expected xmin > 0, got {}",
        entities[0].xmin
    );
}

#[test]
fn snapshot_isolation_blocks_read_skew() {
    let rt = rt();
    exec_on(&rt, 9940, "CREATE TABLE skew_check (id INT, v INT)");
    query(&rt, "INSERT INTO skew_check (id, v) VALUES (1, 10)");
    let rid = rid_of(&rt, "skew_check", 1);

    query(&rt, "BEGIN");
    let res1 = query(&rt, "SELECT v FROM skew_check WHERE id = 1");
    assert_eq!(res1.result.records.len(), 1);
    assert_eq!(res1.result.records[0].get("v"), Some(&Value::Integer(10)));

    exec_on(&rt, 9941, "UPDATE skew_check SET v = 99 WHERE id = 1");

    set_current_connection_id(9940);
    let res2 = query(&rt, "SELECT v FROM skew_check WHERE id = 1");
    assert_eq!(res2.result.records.len(), res1.result.records.len());
    assert_eq!(res2.result.records[0].get("v"), Some(&Value::Integer(10)));
    query(&rt, "COMMIT");

    let res3 = query(&rt, &format!("SELECT v FROM skew_check WHERE rid = {rid}"));
    assert_eq!(res3.result.records.len(), 1);
    assert_eq!(res3.result.records[0].get("v"), Some(&Value::Integer(99)));
    clear_current_connection_id();
}

#[test]
fn transaction_update_write_set_rolls_back_cleanly() {
    let rt = rt();
    exec_on(&rt, 9950, "CREATE TABLE tx_update_ws (id INT, v INT)");
    query(&rt, "INSERT INTO tx_update_ws (id, v) VALUES (1, 10)");
    let rid = rid_of(&rt, "tx_update_ws", 1);
    let read_v = |rt: &RedDBRuntime| {
        query(rt, &format!("SELECT v FROM tx_update_ws WHERE rid = {rid}"))
            .result
            .records[0]
            .get("v")
            .cloned()
    };

    query(&rt, "BEGIN");
    query(
        &rt,
        &format!("UPDATE tx_update_ws SET v = 20 WHERE rid = {rid}"),
    );
    assert_eq!(read_v(&rt), Some(Value::Integer(20)));

    set_current_connection_id(9951);
    assert_eq!(read_v(&rt), Some(Value::Integer(10)));

    exec_on(&rt, 9950, "ROLLBACK");
    assert_eq!(read_v(&rt), Some(Value::Integer(10)));

    query(&rt, "BEGIN");
    query(
        &rt,
        &format!("UPDATE tx_update_ws SET v = 30 WHERE rid = {rid}"),
    );
    query(&rt, "COMMIT");
    assert_eq!(read_v(&rt), Some(Value::Integer(30)));
    clear_current_connection_id();
}

#[test]
fn rolled_back_writer_row_stays_invisible_to_other_connection() {
    let rt = rt();
    exec_on(&rt, 9930, "CREATE TABLE rollback_check (id INT)");
    query(&rt, "BEGIN");
    query(&rt, "INSERT INTO rollback_check (id) VALUES (7)");
    query(&rt, "ROLLBACK");
    set_current_connection_id(9931);
    assert_eq!(
        select_count(&rt, "SELECT * FROM rollback_check WHERE id = 7"),
        0
    );
    clear_current_connection_id();
}
