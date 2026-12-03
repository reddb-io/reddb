//! First-committer-wins conflicts for table-row logical identities.

use reddb::api::DurabilityMode;
use reddb::runtime::mvcc::{clear_current_connection_id, set_current_connection_id};
use reddb::{RedDBOptions, RedDBRuntime};
use reddb_types::Value;
use std::collections::HashSet;
use std::sync::{Arc, Barrier};
use std::thread;

fn rt() -> RedDBRuntime {
    RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("in-memory runtime")
}

fn exec(rt: &RedDBRuntime, sql: &str) {
    rt.execute_query(sql)
        .unwrap_or_else(|err| panic!("{sql}: {err:?}"));
}

fn exec_err(rt: &RedDBRuntime, sql: &str) -> String {
    rt.execute_query(sql)
        .expect_err("query should fail")
        .to_string()
}

fn rid(rt: &RedDBRuntime, table: &str, id: i64) -> u64 {
    let result = rt
        .execute_query(&format!("SELECT rid FROM {table} WHERE id = {id}"))
        .expect("select rid");
    match result.result.records[0].get("rid") {
        Some(Value::UnsignedInteger(id)) => *id,
        Some(Value::Integer(id)) => *id as u64,
        other => panic!("expected rid, got {other:?}"),
    }
}

fn label_for(rt: &RedDBRuntime, table: &str, rid: u64) -> Option<String> {
    let result = rt
        .execute_query(&format!("SELECT label FROM {table} WHERE rid = {rid}"))
        .expect("select label");
    result
        .result
        .records
        .first()
        .map(|record| match record.get("label") {
            Some(Value::Text(value)) => value.to_string(),
            other => panic!("expected label or empty result, got {other:?}"),
        })
}

fn text(record: &reddb::storage::query::UnifiedRecord, column: &str) -> String {
    match record.get(column) {
        Some(Value::Text(value)) => value.to_string(),
        Some(Value::UnsignedInteger(value)) => value.to_string(),
        other => panic!("expected text-like value for {column}, got {other:?}"),
    }
}

fn uint(record: &reddb::storage::query::UnifiedRecord, column: &str) -> u64 {
    match record.get(column) {
        Some(Value::UnsignedInteger(value)) => *value,
        Some(Value::Integer(value)) if *value >= 0 => *value as u64,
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
    let open = || {
        RedDBRuntime::with_options(
            RedDBOptions::persistent(&path).with_durability_mode(DurabilityMode::WalDurableGrouped),
        )
        .expect("persistent runtime")
    };
    let rt = Arc::new(open());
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
        for session in sessions {
            set_current_connection_id(session);
            exec(&rt, begin);
        }
        let sql = format!(
            "UPDATE fcw_simultaneous SET revision = revision + 1 WHERE id = 'case_{attempt}'"
        );
        for session in sessions {
            set_current_connection_id(session);
            let update = rt.execute_query(&sql).expect("stage update");
            assert_eq!(update.affected_rows, 1);
        }
        clear_current_connection_id();

        let ready = Arc::new(Barrier::new(2));
        let mut writers = Vec::new();
        for session in sessions {
            let rt = Arc::clone(&rt);
            let ready = Arc::clone(&ready);
            writers.push(thread::spawn(move || {
                set_current_connection_id(session);
                ready.wait();
                let result = rt
                    .execute_query("COMMIT")
                    .map_err(|error| error.to_string());
                clear_current_connection_id();
                result
            }));
        }
        let outcomes = writers
            .into_iter()
            .map(|writer| writer.join().expect("writer joined"))
            .collect::<Vec<_>>();
        assert_eq!(outcomes.iter().filter(|outcome| outcome.is_ok()).count(), 1);
        assert_conflict(
            outcomes
                .iter()
                .find_map(|outcome| outcome.as_ref().err())
                .expect("second writer conflicts"),
        );

        let rows = rt
            .execute_query(&format!(
                "SELECT id, revision, rid FROM fcw_simultaneous WHERE id = 'case_{attempt}'"
            ))
            .expect("indexed read");
        assert_eq!(rows.result.records.len(), 1);
        assert_eq!(uint(&rows.result.records[0], "revision"), 1);
        let scanned = rt
            .execute_query("SELECT id, revision, rid FROM fcw_simultaneous")
            .expect("full scan");
        assert_eq!(scanned.result.records.len(), (attempt + 1) as usize);
    }

    rt.checkpoint().expect("checkpoint committed rows");
    drop(rt);
    let reopened = open();
    let scanned = reopened
        .execute_query("SELECT id, revision, rid FROM fcw_simultaneous")
        .expect("full scan after reopen");
    let ids = scanned
        .result
        .records
        .iter()
        .map(|row| {
            assert_eq!(uint(row, "revision"), 1);
            text(row, "id")
        })
        .collect::<HashSet<_>>();
    let expected = (0..12).map(|attempt| format!("case_{attempt}")).collect();
    assert_eq!(ids, expected);
    assert_eq!(scanned.result.records.len(), 12);
}

#[test]
fn autocommit_cannot_replace_a_row_with_a_pending_writer() {
    let dir = tempfile::tempdir().expect("temporary directory");
    let path = dir.path().join("data.rdb");
    let open = || {
        RedDBRuntime::with_options(
            RedDBOptions::persistent(&path).with_durability_mode(DurabilityMode::WalDurableGrouped),
        )
        .expect("persistent runtime")
    };
    let rt = open();
    exec(
        &rt,
        "CREATE TABLE fcw_mixed_writers (id INT PRIMARY KEY, rev INT)",
    );
    exec(&rt, "INSERT INTO fcw_mixed_writers (id, rev) VALUES (1, 0)");
    let original = rid(&rt, "fcw_mixed_writers", 1);
    let update = "UPDATE fcw_mixed_writers SET rev = rev + 1 WHERE id = 1";

    set_current_connection_id(43971);
    exec(&rt, "BEGIN");
    assert_eq!(
        rt.execute_query(update)
            .expect("stage increment")
            .affected_rows,
        1
    );
    set_current_connection_id(43972);
    assert_conflict(&exec_err(&rt, update));
    assert_conflict(&exec_err(&rt, "DELETE FROM fcw_mixed_writers WHERE id = 1"));
    set_current_connection_id(43971);
    exec(&rt, "COMMIT");
    set_current_connection_id(43972);
    exec(&rt, "BEGIN");
    exec(&rt, update);
    set_current_connection_id(43971);
    assert_conflict(&exec_err(&rt, update));
    set_current_connection_id(43972);
    exec(&rt, "ROLLBACK");
    assert_eq!(
        rt.execute_query(update)
            .expect("retry increment")
            .affected_rows,
        1
    );
    clear_current_connection_id();

    let verify = |rt: &RedDBRuntime| {
        for query in [
            "SELECT id, rev, rid FROM fcw_mixed_writers",
            "SELECT id, rev, rid FROM fcw_mixed_writers WHERE id = 1",
        ] {
            let result = rt.execute_query(query).expect("read committed row");
            assert_eq!(result.result.records.len(), 1, "{query}");
            assert_eq!(uint(&result.result.records[0], "rev"), 2);
            assert_eq!(uint(&result.result.records[0], "rid"), original);
        }
    };
    verify(&rt);
    rt.checkpoint().expect("checkpoint");
    drop(rt);
    verify(&open());
}

#[test]
fn concurrent_updates_same_logical_row_conflict_on_second_commit() {
    let rt = rt();
    set_current_connection_id(43901);
    exec(&rt, "CREATE TABLE fcw_update (id INT, label TEXT)");
    exec(&rt, "INSERT INTO fcw_update (id, label) VALUES (1, 'base')");
    let eid = rid(&rt, "fcw_update", 1);

    set_current_connection_id(43902);
    exec(&rt, "BEGIN");
    set_current_connection_id(43903);
    exec(&rt, "BEGIN");

    set_current_connection_id(43902);
    exec(
        &rt,
        &format!("UPDATE fcw_update SET label = 'first' WHERE rid = {eid}"),
    );
    set_current_connection_id(43903);
    exec(
        &rt,
        &format!("UPDATE fcw_update SET label = 'second' WHERE rid = {eid}"),
    );
    for (session, expected) in [(43902, "first"), (43903, "second"), (43904, "base")] {
        set_current_connection_id(session);
        let visible = rt
            .execute_query("SELECT label FROM fcw_update")
            .expect("staged views");
        assert_eq!(visible.result.records.len(), 1);
        assert_eq!(text(&visible.result.records[0], "label"), expected);
    }

    set_current_connection_id(43902);
    exec(&rt, "COMMIT");
    set_current_connection_id(43903);
    assert_conflict(&exec_err(&rt, "COMMIT"));

    set_current_connection_id(43904);
    assert_eq!(label_for(&rt, "fcw_update", eid).as_deref(), Some("first"));
    clear_current_connection_id();
}

#[test]
fn concurrent_updates_different_logical_rows_both_commit() {
    let rt = rt();
    set_current_connection_id(43911);
    exec(&rt, "CREATE TABLE fcw_distinct (id INT, label TEXT)");
    exec(
        &rt,
        "INSERT INTO fcw_distinct (id, label) VALUES (1, 'one'), (2, 'two')",
    );
    let eid1 = rid(&rt, "fcw_distinct", 1);
    let eid2 = rid(&rt, "fcw_distinct", 2);

    set_current_connection_id(43912);
    exec(&rt, "BEGIN");
    set_current_connection_id(43913);
    exec(&rt, "BEGIN");

    set_current_connection_id(43912);
    exec(
        &rt,
        &format!("UPDATE fcw_distinct SET label = 'first' WHERE rid = {eid1}"),
    );
    set_current_connection_id(43913);
    exec(
        &rt,
        &format!("UPDATE fcw_distinct SET label = 'second' WHERE rid = {eid2}"),
    );

    set_current_connection_id(43912);
    exec(&rt, "COMMIT");
    set_current_connection_id(43913);
    exec(&rt, "COMMIT");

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
    set_current_connection_id(43921);
    exec(&rt, "CREATE TABLE fcw_update_delete (id INT, label TEXT)");
    exec(
        &rt,
        "INSERT INTO fcw_update_delete (id, label) VALUES (1, 'base')",
    );
    let eid = rid(&rt, "fcw_update_delete", 1);

    set_current_connection_id(43922);
    exec(&rt, "BEGIN");
    set_current_connection_id(43923);
    exec(&rt, "BEGIN");

    set_current_connection_id(43922);
    exec(
        &rt,
        &format!("UPDATE fcw_update_delete SET label = 'kept' WHERE rid = {eid}"),
    );
    set_current_connection_id(43923);
    exec(
        &rt,
        &format!("DELETE FROM fcw_update_delete WHERE rid = {eid}"),
    );

    set_current_connection_id(43922);
    exec(&rt, "COMMIT");
    set_current_connection_id(43923);
    assert_conflict(&exec_err(&rt, "COMMIT"));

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
    set_current_connection_id(43931);
    exec(&rt, "CREATE TABLE fcw_delete_update (id INT, label TEXT)");
    exec(
        &rt,
        "INSERT INTO fcw_delete_update (id, label) VALUES (1, 'base')",
    );
    let eid = rid(&rt, "fcw_delete_update", 1);

    set_current_connection_id(43932);
    exec(&rt, "BEGIN");
    set_current_connection_id(43933);
    exec(&rt, "BEGIN");

    set_current_connection_id(43932);
    exec(
        &rt,
        &format!("DELETE FROM fcw_delete_update WHERE rid = {eid}"),
    );
    set_current_connection_id(43933);
    exec(
        &rt,
        &format!("UPDATE fcw_delete_update SET label = 'stale' WHERE rid = {eid}"),
    );

    set_current_connection_id(43932);
    exec(&rt, "COMMIT");
    set_current_connection_id(43933);
    assert_conflict(&exec_err(&rt, "COMMIT"));

    set_current_connection_id(43934);
    assert_eq!(label_for(&rt, "fcw_delete_update", eid), None);
    clear_current_connection_id();
}

#[test]
fn enclosing_rollback_discards_released_writes_on_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("released.rdb");
    let open = || {
        RedDBRuntime::with_options(
            RedDBOptions::persistent(&path).with_durability_mode(DurabilityMode::WalDurableGrouped),
        )
        .unwrap()
    };
    let rt = open();
    exec(&rt, "CREATE TABLE released_writes (id INT, label TEXT)");
    exec(
        &rt,
        "INSERT INTO released_writes (id, label) VALUES (1,'base')",
    );
    let row = rid(&rt, "released_writes", 1);
    rt.checkpoint().unwrap();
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
    let reopened = open();
    let rows = reopened
        .execute_query("SELECT id, label, rid FROM released_writes")
        .unwrap();
    assert_eq!(rows.result.records.len(), 1);
    assert_eq!(text(&rows.result.records[0], "label"), "keep");
    assert_eq!(uint(&rows.result.records[0], "rid"), row);
}

#[test]
fn stale_transaction_conflicts_with_autocommit_update() {
    let rt = rt();
    set_current_connection_id(43941);
    exec(&rt, "CREATE TABLE fcw_autocommit (id INT, label TEXT)");
    exec(
        &rt,
        "INSERT INTO fcw_autocommit (id, label) VALUES (1, 'base')",
    );
    let eid = rid(&rt, "fcw_autocommit", 1);

    set_current_connection_id(43942);
    exec(&rt, "BEGIN");
    set_current_connection_id(43945);
    exec(&rt, "BEGIN");

    set_current_connection_id(43943);
    exec(
        &rt,
        &format!("UPDATE fcw_autocommit SET label = 'auto' WHERE rid = {eid}"),
    );

    set_current_connection_id(43942);
    exec(
        &rt,
        &format!("UPDATE fcw_autocommit SET label = 'stale' WHERE rid = {eid}"),
    );
    let own = rt
        .execute_query("SELECT label FROM fcw_autocommit")
        .expect("own staged row");
    assert_eq!(own.result.records.len(), 1);
    assert_eq!(text(&own.result.records[0], "label"), "stale");
    set_current_connection_id(43944);
    let scanned = rt
        .execute_query("SELECT label FROM fcw_autocommit")
        .expect("fresh reader");
    assert_eq!(scanned.result.records.len(), 1);
    assert_eq!(text(&scanned.result.records[0], "label"), "auto");
    set_current_connection_id(43942);
    assert_conflict(&exec_err(&rt, "COMMIT"));

    set_current_connection_id(43945);
    exec(&rt, "SAVEPOINT before_delete");
    exec(&rt, "SAVEPOINT inner_delete");
    exec(
        &rt,
        &format!("DELETE FROM fcw_autocommit WHERE rid = {eid}"),
    );
    exec(&rt, "RELEASE SAVEPOINT inner_delete");
    let own = rt
        .execute_query("SELECT label FROM fcw_autocommit")
        .expect("own deletion");
    assert!(own.result.records.is_empty());
    set_current_connection_id(43944);
    let scanned = rt
        .execute_query("SELECT label FROM fcw_autocommit")
        .expect("fresh reader during delete");
    assert_eq!(scanned.result.records.len(), 1);
    assert_eq!(text(&scanned.result.records[0], "label"), "auto");
    set_current_connection_id(43945);
    exec(&rt, "ROLLBACK TO SAVEPOINT before_delete");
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
    set_current_connection_id(43961);
    exec(&rt, "CREATE QUEUE fcw_dedup DEDUP_WINDOW 1 s");

    set_current_connection_id(43962);
    exec(&rt, "BEGIN");
    let first = rt
        .execute_query("QUEUE PUSH fcw_dedup 'first' DEDUP 'producer-1'")
        .expect("first transactional dedup push");
    let first_id = text(&first.result.records[0], "message_id");

    set_current_connection_id(43963);
    exec(&rt, "BEGIN");
    let second = rt
        .execute_query("QUEUE PUSH fcw_dedup 'second' DEDUP 'producer-1'")
        .expect("second transactional dedup push");
    let second_id = text(&second.result.records[0], "message_id");
    assert_ne!(
        second_id, first_id,
        "concurrent transaction must not observe the uncommitted dedup outcome"
    );

    set_current_connection_id(43962);
    exec(&rt, "COMMIT");
    set_current_connection_id(43963);
    assert_conflict(&exec_err(&rt, "COMMIT"));

    set_current_connection_id(43964);
    exec(&rt, "BEGIN");
    let retry = rt
        .execute_query("QUEUE PUSH fcw_dedup 'retry' DEDUP 'producer-1'")
        .expect("retry observes committed dedup outcome");
    assert_eq!(text(&retry.result.records[0], "message_id"), first_id);
    exec(&rt, "COMMIT");

    let len = rt
        .execute_query("QUEUE LEN fcw_dedup")
        .expect("queue len after retry");
    assert_eq!(uint(&len.result.records[0], "len"), 1);

    set_current_connection_id(43965);
    exec(&rt, "BEGIN");
    let rolled_back = rt
        .execute_query("QUEUE PUSH fcw_dedup 'rolled-back' DEDUP 'producer-rollback'")
        .expect("rolled-back dedup push");
    let rolled_back_id = text(&rolled_back.result.records[0], "message_id");
    exec(&rt, "ROLLBACK");

    set_current_connection_id(43966);
    let after_rollback = rt
        .execute_query("QUEUE PUSH fcw_dedup 'after-rollback' DEDUP 'producer-rollback'")
        .expect("dedup key should be reusable after rollback");
    assert_ne!(
        text(&after_rollback.result.records[0], "message_id"),
        rolled_back_id,
        "rolled-back dedup outcome must not be reused"
    );
    let len = rt
        .execute_query("QUEUE LEN fcw_dedup")
        .expect("queue len after rollback reuse");
    assert_eq!(uint(&len.result.records[0], "len"), 2);

    clear_current_connection_id();
}

#[test]
fn read_committed_stale_update_conflicts_with_concurrent_commit() {
    let rt = rt();
    set_current_connection_id(43951);
    exec(&rt, "CREATE TABLE fcw_rc (id INT, label TEXT)");
    exec(&rt, "INSERT INTO fcw_rc (id, label) VALUES (1, 'base')");
    let eid = rid(&rt, "fcw_rc", 1);

    set_current_connection_id(43952);
    exec(&rt, "BEGIN ISOLATION LEVEL READ COMMITTED");
    assert_eq!(label_for(&rt, "fcw_rc", eid).as_deref(), Some("base"));

    set_current_connection_id(43953);
    exec(&rt, "BEGIN");
    exec(
        &rt,
        &format!("UPDATE fcw_rc SET label = 'first' WHERE rid = {eid}"),
    );
    exec(&rt, "COMMIT");

    set_current_connection_id(43952);
    exec(
        &rt,
        &format!("UPDATE fcw_rc SET label = 'stale' WHERE rid = {eid}"),
    );
    assert_conflict(&exec_err(&rt, "COMMIT"));

    set_current_connection_id(43954);
    assert_eq!(label_for(&rt, "fcw_rc", eid).as_deref(), Some("first"));
    clear_current_connection_id();
}
