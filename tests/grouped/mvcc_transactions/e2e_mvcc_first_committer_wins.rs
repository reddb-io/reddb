//! First-committer-wins conflicts for table-row logical identities.

use reddb::api::DurabilityMode;
use reddb::runtime::mvcc::{clear_current_connection_id, set_current_connection_id};
use reddb::storage::query::UnifiedRecord;
use reddb::{RedDBOptions, RedDBRuntime};
use reddb_types::Value;
use std::collections::HashSet;
use std::path::Path;
use std::sync::{Arc, Barrier};
use std::thread;

fn rt() -> RedDBRuntime {
    RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("in-memory runtime")
}

fn open_wal(path: &Path) -> RedDBRuntime {
    RedDBRuntime::with_options(
        RedDBOptions::persistent(path).with_durability_mode(DurabilityMode::WalDurableGrouped),
    )
    .expect("persistent runtime")
}

fn query(rt: &RedDBRuntime, sql: &str) -> reddb::runtime::RuntimeQueryResult {
    rt.execute_query(sql)
        .unwrap_or_else(|err| panic!("{sql}: {err:?}"))
}

fn exec(rt: &RedDBRuntime, sql: &str) {
    query(rt, sql);
}

fn exec_on(rt: &RedDBRuntime, conn: u64, sql: &str) {
    set_current_connection_id(conn);
    exec(rt, sql);
}

fn exec_err(rt: &RedDBRuntime, sql: &str) -> String {
    rt.execute_query(sql)
        .expect_err("query should fail")
        .to_string()
}

fn err_on(rt: &RedDBRuntime, conn: u64, sql: &str) -> String {
    set_current_connection_id(conn);
    exec_err(rt, sql)
}

fn rid(rt: &RedDBRuntime, table: &str, id: i64) -> u64 {
    let result = query(rt, &format!("SELECT rid FROM {table} WHERE id = {id}"));
    uint(&result.result.records[0], "rid")
}

fn seed_row(rt: &RedDBRuntime, conn: u64, table: &str) -> u64 {
    exec_on(
        rt,
        conn,
        &format!("CREATE TABLE {table} (id INT, label TEXT)"),
    );
    exec(
        rt,
        &format!("INSERT INTO {table} (id, label) VALUES (1, 'base')"),
    );
    rid(rt, table, 1)
}

fn label_for(rt: &RedDBRuntime, table: &str, rid: u64) -> Option<String> {
    let result = query(rt, &format!("SELECT label FROM {table} WHERE rid = {rid}"));
    result.result.records.first().map(|r| match r.get("label") {
        Some(Value::Text(v)) => v.to_string(),
        other => panic!("expected label or empty result, got {other:?}"),
    })
}

fn text(record: &UnifiedRecord, column: &str) -> String {
    match record.get(column) {
        Some(Value::Text(v)) => v.to_string(),
        Some(Value::UnsignedInteger(v)) => v.to_string(),
        other => panic!("expected text-like value for {column}, got {other:?}"),
    }
}

fn uint(record: &UnifiedRecord, column: &str) -> u64 {
    match record.get(column) {
        Some(Value::UnsignedInteger(v)) => *v,
        Some(Value::Integer(v)) if *v >= 0 => *v as u64,
        other => panic!("expected unsigned integer for {column}, got {other:?}"),
    }
}

fn assert_conflict(message: &str) {
    assert!(
        message.contains("serialization conflict"),
        "expected serialization conflict, got {message}"
    );
}

#[test]
fn simultaneous_commits_to_same_row_allow_one_writer() {
    let dir = tempfile::tempdir().expect("temporary directory");
    let path = dir.path().join("data.rdb");
    let rt = Arc::new(open_wal(&path));
    exec(
        &rt,
        "CREATE TABLE fcw_simultaneous (id TEXT PRIMARY KEY, revision INTEGER NOT NULL)",
    );

    for attempt in 0..12 {
        exec(
            &rt,
            &format!("INSERT INTO fcw_simultaneous (id, revision) VALUES ('case_{attempt}', 0)"),
        );
        let sessions = [439_500 + attempt * 2, 439_501 + attempt * 2];
        let begin = if attempt < 6 {
            "BEGIN"
        } else {
            "BEGIN ISOLATION LEVEL SERIALIZABLE"
        };
        let sql = format!(
            "UPDATE fcw_simultaneous SET revision = revision + 1 WHERE id = 'case_{attempt}'"
        );
        for session in sessions {
            exec_on(&rt, session, begin);
        }
        for session in sessions {
            set_current_connection_id(session);
            assert_eq!(query(&rt, &sql).affected_rows, 1);
        }
        clear_current_connection_id();

        let ready = Arc::new(Barrier::new(2));
        let writers: Vec<_> = sessions
            .into_iter()
            .map(|session| {
                let (rt, ready) = (Arc::clone(&rt), Arc::clone(&ready));
                thread::spawn(move || {
                    set_current_connection_id(session);
                    ready.wait();
                    let result = rt.execute_query("COMMIT").map_err(|e| e.to_string());
                    clear_current_connection_id();
                    result
                })
            })
            .collect();
        let outcomes: Vec<_> = writers
            .into_iter()
            .map(|w| w.join().expect("writer joined"))
            .collect();
        assert_eq!(outcomes.iter().filter(|o| o.is_ok()).count(), 1);
        assert_conflict(
            outcomes
                .iter()
                .find_map(|o| o.as_ref().err())
                .expect("second writer conflicts"),
        );

        let rows = query(
            &rt,
            &format!("SELECT id, revision, rid FROM fcw_simultaneous WHERE id = 'case_{attempt}'"),
        );
        assert_eq!(rows.result.records.len(), 1);
        assert_eq!(uint(&rows.result.records[0], "revision"), 1);
        assert_eq!(
            query(&rt, "SELECT id, revision, rid FROM fcw_simultaneous")
                .result
                .records
                .len(),
            (attempt + 1) as usize
        );
    }

    rt.checkpoint().expect("checkpoint committed rows");
    drop(rt);
    let reopened = open_wal(&path);
    let scanned = query(&reopened, "SELECT id, revision, rid FROM fcw_simultaneous");
    let ids: HashSet<_> = scanned
        .result
        .records
        .iter()
        .map(|row| {
            assert_eq!(uint(row, "revision"), 1);
            text(row, "id")
        })
        .collect();
    assert_eq!(
        ids,
        (0..12).map(|i| format!("case_{i}")).collect::<HashSet<_>>()
    );
    assert_eq!(scanned.result.records.len(), 12);
}

#[test]
fn autocommit_cannot_replace_a_row_with_a_pending_writer() {
    let dir = tempfile::tempdir().expect("temporary directory");
    let path = dir.path().join("data.rdb");
    let rt = open_wal(&path);
    exec(
        &rt,
        "CREATE TABLE fcw_mixed_writers (id INT PRIMARY KEY, rev INT)",
    );
    exec(&rt, "INSERT INTO fcw_mixed_writers (id, rev) VALUES (1, 0)");
    let original = rid(&rt, "fcw_mixed_writers", 1);
    let update = "UPDATE fcw_mixed_writers SET rev = rev + 1 WHERE id = 1";

    exec_on(&rt, 43971, "BEGIN");
    assert_eq!(query(&rt, update).affected_rows, 1);
    assert_conflict(&err_on(&rt, 43972, update));
    assert_conflict(&exec_err(&rt, "DELETE FROM fcw_mixed_writers WHERE id = 1"));
    exec_on(&rt, 43971, "COMMIT");
    exec_on(&rt, 43972, "BEGIN");
    exec(&rt, update);
    assert_conflict(&err_on(&rt, 43971, update));
    exec_on(&rt, 43972, "ROLLBACK");
    assert_eq!(query(&rt, update).affected_rows, 1);
    clear_current_connection_id();

    let verify = |rt: &RedDBRuntime| {
        for sql in [
            "SELECT id, rev, rid FROM fcw_mixed_writers",
            "SELECT id, rev, rid FROM fcw_mixed_writers WHERE id = 1",
        ] {
            let res = query(rt, sql);
            assert_eq!(res.result.records.len(), 1, "{sql}");
            assert_eq!(uint(&res.result.records[0], "rev"), 2);
            assert_eq!(uint(&res.result.records[0], "rid"), original);
        }
    };
    verify(&rt);
    rt.checkpoint().expect("checkpoint");
    drop(rt);
    verify(&open_wal(&path));
}

#[test]
fn concurrent_updates_same_logical_row_conflict_on_second_commit() {
    let rt = rt();
    let eid = seed_row(&rt, 43901, "fcw_update");

    exec_on(&rt, 43902, "BEGIN");
    exec_on(&rt, 43903, "BEGIN");
    exec_on(
        &rt,
        43902,
        &format!("UPDATE fcw_update SET label = 'first' WHERE rid = {eid}"),
    );
    exec_on(
        &rt,
        43903,
        &format!("UPDATE fcw_update SET label = 'second' WHERE rid = {eid}"),
    );
    for (session, expected) in [(43902, "first"), (43903, "second"), (43904, "base")] {
        set_current_connection_id(session);
        let visible = query(&rt, "SELECT label FROM fcw_update");
        assert_eq!(visible.result.records.len(), 1);
        assert_eq!(text(&visible.result.records[0], "label"), expected);
    }

    exec_on(&rt, 43902, "COMMIT");
    assert_conflict(&err_on(&rt, 43903, "COMMIT"));
    set_current_connection_id(43904);
    assert_eq!(label_for(&rt, "fcw_update", eid).as_deref(), Some("first"));
    clear_current_connection_id();
}

#[test]
fn concurrent_updates_different_logical_rows_both_commit() {
    let rt = rt();
    exec_on(&rt, 43911, "CREATE TABLE fcw_distinct (id INT, label TEXT)");
    exec(
        &rt,
        "INSERT INTO fcw_distinct (id, label) VALUES (1, 'one'), (2, 'two')",
    );
    let (eid1, eid2) = (rid(&rt, "fcw_distinct", 1), rid(&rt, "fcw_distinct", 2));

    exec_on(&rt, 43912, "BEGIN");
    exec_on(&rt, 43913, "BEGIN");
    exec_on(
        &rt,
        43912,
        &format!("UPDATE fcw_distinct SET label = 'first' WHERE rid = {eid1}"),
    );
    exec_on(
        &rt,
        43913,
        &format!("UPDATE fcw_distinct SET label = 'second' WHERE rid = {eid2}"),
    );
    exec_on(&rt, 43912, "COMMIT");
    exec_on(&rt, 43913, "COMMIT");

    set_current_connection_id(43914);
    assert_eq!(
        label_for(&rt, "fcw_distinct", eid1).as_deref(),
        Some("first")
    );
    assert_eq!(
        label_for(&rt, "fcw_distinct", eid2).as_deref(),
        Some("second")
    );
    clear_current_connection_id();
}

#[test]
fn update_then_delete_same_logical_row_conflicts() {
    let rt = rt();
    let eid = seed_row(&rt, 43921, "fcw_update_delete");
    exec_on(&rt, 43922, "BEGIN");
    exec_on(&rt, 43923, "BEGIN");
    exec_on(
        &rt,
        43922,
        &format!("UPDATE fcw_update_delete SET label = 'kept' WHERE rid = {eid}"),
    );
    exec_on(
        &rt,
        43923,
        &format!("DELETE FROM fcw_update_delete WHERE rid = {eid}"),
    );
    exec_on(&rt, 43922, "COMMIT");
    assert_conflict(&err_on(&rt, 43923, "COMMIT"));
    set_current_connection_id(43924);
    assert_eq!(
        label_for(&rt, "fcw_update_delete", eid).as_deref(),
        Some("kept")
    );
    clear_current_connection_id();
}

#[test]
fn delete_then_update_same_logical_row_conflicts() {
    let rt = rt();
    let eid = seed_row(&rt, 43931, "fcw_delete_update");
    exec_on(&rt, 43932, "BEGIN");
    exec_on(&rt, 43933, "BEGIN");
    exec_on(
        &rt,
        43932,
        &format!("DELETE FROM fcw_delete_update WHERE rid = {eid}"),
    );
    exec_on(
        &rt,
        43933,
        &format!("UPDATE fcw_delete_update SET label = 'stale' WHERE rid = {eid}"),
    );
    exec_on(&rt, 43932, "COMMIT");
    assert_conflict(&err_on(&rt, 43933, "COMMIT"));
    set_current_connection_id(43934);
    assert_eq!(label_for(&rt, "fcw_delete_update", eid), None);
    clear_current_connection_id();
}

#[test]
fn enclosing_rollback_discards_released_writes_on_reopen() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("released.rdb");
    let rt = open_wal(&path);
    exec(&rt, "CREATE TABLE released_writes (id INT, label TEXT)");
    exec(
        &rt,
        "INSERT INTO released_writes (id, label) VALUES (1,'base')",
    );
    let row = rid(&rt, "released_writes", 1);
    rt.checkpoint().expect("checkpoint");
    for sql in [
        "BEGIN",
        "SAVEPOINT prior",
        "UPDATE released_writes SET label='keep' WHERE id=1",
        "RELEASE SAVEPOINT prior",
        "SAVEPOINT enclosing",
        "SAVEPOINT nested",
        "UPDATE released_writes SET label='discard' WHERE id=1",
        "RELEASE SAVEPOINT nested",
        "ROLLBACK TO SAVEPOINT enclosing",
        "COMMIT",
    ] {
        exec(&rt, sql);
    }
    assert_eq!(
        label_for(&rt, "released_writes", row).as_deref(),
        Some("keep")
    );
    drop(rt);
    let reopened = open_wal(&path);
    let rows = query(&reopened, "SELECT id, label, rid FROM released_writes");
    assert_eq!(rows.result.records.len(), 1);
    assert_eq!(text(&rows.result.records[0], "label"), "keep");
    assert_eq!(uint(&rows.result.records[0], "rid"), row);
}

#[test]
fn stale_transaction_conflicts_with_autocommit_update() {
    let rt = rt();
    let eid = seed_row(&rt, 43941, "fcw_autocommit");
    exec_on(&rt, 43942, "BEGIN");
    exec_on(&rt, 43945, "BEGIN");
    exec_on(
        &rt,
        43943,
        &format!("UPDATE fcw_autocommit SET label = 'auto' WHERE rid = {eid}"),
    );

    exec_on(
        &rt,
        43942,
        &format!("UPDATE fcw_autocommit SET label = 'stale' WHERE rid = {eid}"),
    );
    for (conn, expected) in [(43942, "stale"), (43944, "auto")] {
        set_current_connection_id(conn);
        let rows = query(&rt, "SELECT label FROM fcw_autocommit");
        assert_eq!(rows.result.records.len(), 1);
        assert_eq!(text(&rows.result.records[0], "label"), expected);
    }
    assert_conflict(&err_on(&rt, 43942, "COMMIT"));

    exec_on(&rt, 43945, "SAVEPOINT before_delete");
    exec(&rt, "SAVEPOINT inner_delete");
    exec(
        &rt,
        &format!("DELETE FROM fcw_autocommit WHERE rid = {eid}"),
    );
    exec(&rt, "RELEASE SAVEPOINT inner_delete");
    assert!(query(&rt, "SELECT label FROM fcw_autocommit")
        .result
        .records
        .is_empty());
    set_current_connection_id(43944);
    let scanned = query(&rt, "SELECT label FROM fcw_autocommit");
    assert_eq!(scanned.result.records.len(), 1);
    assert_eq!(text(&scanned.result.records[0], "label"), "auto");

    exec_on(&rt, 43945, "ROLLBACK TO SAVEPOINT before_delete");
    assert_eq!(
        label_for(&rt, "fcw_autocommit", eid).as_deref(),
        Some("base")
    );
    exec(&rt, "COMMIT");
    set_current_connection_id(43944);
    assert_eq!(
        label_for(&rt, "fcw_autocommit", eid).as_deref(),
        Some("auto")
    );
    clear_current_connection_id();
}

#[test]
fn queue_push_dedup_key_is_first_committer_wins_under_transactions() {
    let rt = rt();
    exec_on(&rt, 43961, "CREATE QUEUE fcw_dedup DEDUP_WINDOW 1 s");

    exec_on(&rt, 43962, "BEGIN");
    let first_id = text(
        &query(&rt, "QUEUE PUSH fcw_dedup 'first' DEDUP 'producer-1'")
            .result
            .records[0],
        "message_id",
    );
    exec_on(&rt, 43963, "BEGIN");
    let second_id = text(
        &query(&rt, "QUEUE PUSH fcw_dedup 'second' DEDUP 'producer-1'")
            .result
            .records[0],
        "message_id",
    );
    assert_ne!(
        second_id, first_id,
        "concurrent transaction must not observe the uncommitted dedup outcome"
    );

    exec_on(&rt, 43962, "COMMIT");
    assert_conflict(&err_on(&rt, 43963, "COMMIT"));

    exec_on(&rt, 43964, "BEGIN");
    let retry = query(&rt, "QUEUE PUSH fcw_dedup 'retry' DEDUP 'producer-1'");
    assert_eq!(text(&retry.result.records[0], "message_id"), first_id);
    exec(&rt, "COMMIT");
    assert_eq!(
        uint(&query(&rt, "QUEUE LEN fcw_dedup").result.records[0], "len"),
        1
    );

    exec_on(&rt, 43965, "BEGIN");
    let rolled_back_id = text(
        &query(
            &rt,
            "QUEUE PUSH fcw_dedup 'rolled-back' DEDUP 'producer-rollback'",
        )
        .result
        .records[0],
        "message_id",
    );
    exec(&rt, "ROLLBACK");

    set_current_connection_id(43966);
    let after_rollback = query(
        &rt,
        "QUEUE PUSH fcw_dedup 'after-rollback' DEDUP 'producer-rollback'",
    );
    assert_ne!(
        text(&after_rollback.result.records[0], "message_id"),
        rolled_back_id,
        "rolled-back dedup outcome must not be reused"
    );
    assert_eq!(
        uint(&query(&rt, "QUEUE LEN fcw_dedup").result.records[0], "len"),
        2
    );
    clear_current_connection_id();
}

#[test]
fn read_committed_stale_update_conflicts_with_concurrent_commit() {
    let rt = rt();
    let eid = seed_row(&rt, 43951, "fcw_rc");

    exec_on(&rt, 43952, "BEGIN ISOLATION LEVEL READ COMMITTED");
    assert_eq!(label_for(&rt, "fcw_rc", eid).as_deref(), Some("base"));

    exec_on(&rt, 43953, "BEGIN");
    exec(
        &rt,
        &format!("UPDATE fcw_rc SET label = 'first' WHERE rid = {eid}"),
    );
    exec(&rt, "COMMIT");

    exec_on(
        &rt,
        43952,
        &format!("UPDATE fcw_rc SET label = 'stale' WHERE rid = {eid}"),
    );
    assert_conflict(&exec_err(&rt, "COMMIT"));
    set_current_connection_id(43954);
    assert_eq!(label_for(&rt, "fcw_rc", eid).as_deref(), Some("first"));
    clear_current_connection_id();
}
