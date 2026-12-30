use std::collections::{BTreeSet, HashSet};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use reddb_server::runtime::mvcc::{clear_current_connection_id, set_current_connection_id};
use reddb_server::storage::query::UnifiedRecord;
use reddb_server::wire::redwire::start_redwire_listener_on;
use reddb_server::{RedDBError, RedDBOptions, RedDBRuntime, RuntimeQueryResult};
use reddb_types::Value;
use reddb_wire::redwire::{
    build_auth_response_anonymous_payload, build_client_hello_frame, build_query_frame,
    build_request_frame, build_stream_frame, decode_stream_append_ok,
    decode_stream_commit_offset_ok, decode_stream_event_push_batch, decode_stream_fetch_response,
    encode_stream_append, encode_stream_commit_offset, encode_stream_fetch,
    encode_stream_subscribe, read_frame_async, write_frame_async, BinaryStreamPayload, MessageKind,
    StreamAppendEntryWire, StreamAppendRequest, StreamCommitOffsetRequest, StreamFetchRequest,
    StreamStartPosition, StreamSubscribeRequest, FEATURE_DURABLE_STREAM, REDWIRE_MAGIC,
};
use tokio::io::AsyncWriteExt;
use tokio::net::{TcpListener, TcpStream};

fn rt() -> RedDBRuntime {
    RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("in-memory runtime boots")
}

fn exec(rt: &RedDBRuntime, sql: &str) -> RuntimeQueryResult {
    rt.execute_query(sql)
        .unwrap_or_else(|err| panic!("SQL failed:\n  {sql}\nerror: {err}"))
}

fn exec_on_conn(
    rt: &RedDBRuntime,
    conn_id: u64,
    sql: &str,
) -> Result<RuntimeQueryResult, RedDBError> {
    set_current_connection_id(conn_id);
    let res = rt.execute_query(sql);
    clear_current_connection_id();
    res
}

fn u64_col(row: &UnifiedRecord, col: &str) -> u64 {
    match row.get(col) {
        Some(Value::UnsignedInteger(v)) => *v,
        Some(Value::Integer(v)) => u64::try_from(*v).expect("non-negative integer"),
        other => panic!("expected integer column '{col}', got {other:?}"),
    }
}

fn text_col(row: &UnifiedRecord, col: &str) -> String {
    match row.get(col) {
        Some(Value::Text(s)) => s.to_string(),
        other => panic!("expected text column '{col}', got {other:?}"),
    }
}

fn bool_col(row: &UnifiedRecord, col: &str) -> bool {
    match row.get(col) {
        Some(Value::Boolean(b)) => *b,
        other => panic!("expected bool column '{col}', got {other:?}"),
    }
}

#[test]
fn ddl_lifecycle_and_polymorphic_stream_equivalence() {
    let rt = rt();

    exec(
        &rt,
        "CREATE STREAM orders_s PARTITIONS 4 RETENTION 7 d MAX_EVENTS 5000 CLEANUP COMPACT_DELETE DEDUP_WINDOW 2 m DESCRIPTION 'orders log'",
    );
    exec(&rt, "CREATE STREAM IF NOT EXISTS orders_s PARTITIONS 2");
    exec(&rt, "CREATE COLLECTION poly_s KIND stream");
    let shown = exec(&rt, "SHOW STREAMS");
    let names: BTreeSet<String> = shown
        .result
        .records
        .iter()
        .map(|r| text_col(r, "name"))
        .collect();
    assert!(names.contains("orders_s"), "missing orders_s: {names:?}");
    assert!(names.contains("poly_s"), "missing poly_s: {names:?}");
    exec(
        &rt,
        "ALTER STREAM orders_s SET PARTITIONS 8 MAX_EVENTS 10000",
    );
    let shrink_err = rt.execute_query("ALTER STREAM orders_s SET PARTITIONS 2");
    assert!(
        shrink_err.is_err(),
        "decreasing partition count must be rejected"
    );
    exec(&rt, "STREAM APPEND orders_s KEY 'k1' 'v1'");
    assert!(
        rt.execute_query("UPDATE orders_s SET payload = 'mutated'")
            .is_err(),
        "UPDATE on stream must fail"
    );
    assert!(
        rt.execute_query("DELETE FROM orders_s").is_err(),
        "DELETE on stream must fail"
    );
    assert!(
        rt.execute_query("ALTER TABLE orders_s SET APPEND_ONLY = false")
            .is_err(),
        "disabling append_only on stream must fail"
    );
    exec(&rt, "TRUNCATE STREAM orders_s");
    let after_trunc = exec(&rt, "STREAM READ orders_s FROM 1 LIMIT 10");
    assert!(after_trunc.result.records.is_empty());

    exec(&rt, "DROP STREAM orders_s");
    exec(&rt, "DROP STREAM IF EXISTS orders_s");
    assert!(rt.execute_query("STREAM LEN orders_s").is_err());
}

#[test]
fn universal_payloads_vectors_blobs_rows_and_strings() {
    let rt = rt();
    exec(&rt, "CREATE STREAM vec_stream PARTITIONS 2");
    exec(
        &rt,
        "STREAM APPEND vec_stream KEY 'd1' VECTOR(0.25, -0.5, 1.5)",
    );
    exec(&rt, "STREAM APPEND vec_stream KEY 'd1' VECTOR([2.0, 3.0])");
    let vec_rows = exec(&rt, "STREAM READ vec_stream FROM 1 LIMIT 10");
    assert_eq!(vec_rows.result.records.len(), 2);
    assert_eq!(
        vec_rows.result.records[0].get("payload"),
        Some(&Value::Vector(vec![0.25, -0.5, 1.5]))
    );
    assert_eq!(
        vec_rows.result.records[1].get("payload"),
        Some(&Value::Vector(vec![2.0, 3.0]))
    );
    exec(&rt, "CREATE STREAM bin_stream");
    exec(&rt, "STREAM APPEND bin_stream X'DEADBEEF'");
    exec(&rt, "STREAM APPEND bin_stream BLOB('01020304')");
    let bin_rows = exec(&rt, "STREAM READ bin_stream FROM 1 LIMIT 10");
    assert_eq!(bin_rows.result.records.len(), 2);
    assert_eq!(
        bin_rows.result.records[0].get("payload"),
        Some(&Value::Blob(vec![0xDE, 0xAD, 0xBE, 0xEF]))
    );
    assert_eq!(
        bin_rows.result.records[1].get("payload"),
        Some(&Value::Blob(vec![1, 2, 3, 4]))
    );
    exec(&rt, "CREATE STREAM row_stream PARTITIONS 2");
    exec(
        &rt,
        "INSERT INTO row_stream (key, order_id, total) VALUES ('cust-1', 1001, 49.5)",
    );
    exec(
        &rt,
        "INSERT INTO row_stream (key, order_id, total) VALUES ('cust-1', 1002, 75.0)",
    );
    let read_rows = exec(&rt, "STREAM READ row_stream FROM 1 LIMIT 10");
    assert_eq!(read_rows.result.records.len(), 2);
    assert_eq!(u64_col(&read_rows.result.records[0], "offset"), 1);
    assert_eq!(u64_col(&read_rows.result.records[1], "offset"), 2);
    assert_eq!(
        u64_col(&read_rows.result.records[0], "partition"),
        u64_col(&read_rows.result.records[1], "partition"),
        "same key in SQL INSERT must route to same partition"
    );
    assert_eq!(text_col(&read_rows.result.records[0], "key"), "cust-1");
    assert!(matches!(
        read_rows.result.records[0].get("payload"),
        Some(Value::Json(_))
    ));
    let sql_rows = exec(
        &rt,
        "SELECT order_id, total FROM row_stream ORDER BY order_id ASC",
    );
    assert_eq!(sql_rows.result.records.len(), 2);
    assert_eq!(u64_col(&sql_rows.result.records[0], "order_id"), 1001);
    assert_eq!(u64_col(&sql_rows.result.records[1], "order_id"), 1002);
    exec(&rt, "CREATE STREAM mixed_stream");
    exec(
        &rt,
        "STREAM APPEND BATCH mixed_stream ('plain string', {event: 'click', count: 3}, 42, true)",
    );
    let mixed = exec(&rt, "STREAM READ mixed_stream FROM 1 LIMIT 10");
    assert_eq!(mixed.result.records.len(), 4);
    assert_eq!(
        text_col(&mixed.result.records[0], "payload"),
        "plain string"
    );
    assert!(matches!(
        mixed.result.records[1].get("payload"),
        Some(Value::Json(_))
    ));
    assert_eq!(
        mixed.result.records[2].get("payload"),
        Some(&Value::Integer(42))
    );
    assert_eq!(
        mixed.result.records[3].get("payload"),
        Some(&Value::Boolean(true))
    );
}

#[test]
fn durability_persists_events_offsets_groups_and_dedup_across_reopen() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("durable_streams.rdb");

    {
        let rt = RedDBRuntime::with_options(RedDBOptions::persistent(&path)).expect("open 1");
        exec(
            &rt,
            "CREATE STREAM persist_s PARTITIONS 2 MAX_EVENTS 1000 CLEANUP COMPACT_DELETE DEDUP_WINDOW 10 m",
        );
        let r1 = exec(
            &rt,
            "STREAM APPEND persist_s PARTITION 0 DEDUP 'msg-1' 'alpha'",
        );
        assert_eq!(u64_col(&r1.result.records[0], "offset"), 1);
        assert!(!bool_col(&r1.result.records[0], "deduplicated"));

        let r2 = exec(
            &rt,
            "STREAM APPEND persist_s PARTITION 0 DEDUP 'msg-2' 'beta'",
        );
        assert_eq!(u64_col(&r2.result.records[0], "offset"), 2);

        exec(&rt, "STREAM GROUP CREATE persist_s billing FROM EARLIEST");
        exec(
            &rt,
            "STREAM COMMIT OFFSET persist_s GROUP billing PARTITION 0 OFFSET 1",
        );
        rt.checkpoint().expect("checkpoint");
    }
    {
        let rt = RedDBRuntime::with_options(RedDBOptions::persistent(&path)).expect("open 2");
        let streams = exec(
            &rt,
            "SELECT name, partitions, cleanup_policy FROM red.streams",
        );
        assert_eq!(streams.result.records.len(), 1);
        assert_eq!(text_col(&streams.result.records[0], "name"), "persist_s");
        assert_eq!(u64_col(&streams.result.records[0], "partitions"), 2);
        assert_eq!(
            text_col(&streams.result.records[0], "cleanup_policy"),
            "compact_delete"
        );
        let resumed = exec(
            &rt,
            "STREAM READ persist_s GROUP billing PARTITION 0 LIMIT 10",
        );
        assert_eq!(resumed.result.records.len(), 1);
        assert_eq!(u64_col(&resumed.result.records[0], "offset"), 2);
        assert_eq!(text_col(&resumed.result.records[0], "payload"), "beta");
        let dup = exec(
            &rt,
            "STREAM APPEND persist_s PARTITION 0 DEDUP 'msg-1' 'alpha'",
        );
        assert_eq!(u64_col(&dup.result.records[0], "offset"), 1);
        assert!(bool_col(&dup.result.records[0], "deduplicated"));
        let r3 = exec(&rt, "STREAM APPEND persist_s PARTITION 0 'gamma'");
        assert_eq!(u64_col(&r3.result.records[0], "offset"), 3);
        assert!(!bool_col(&r3.result.records[0], "deduplicated"));
    }
}

#[test]
fn pinned_issue_2344_visibility_order_under_tx_and_concurrency() {
    let rt = Arc::new(rt());
    exec(&rt, "CREATE STREAM vis_s PARTITIONS 1");
    exec_on_conn(&rt, 101, "BEGIN").expect("begin tx 1");
    let tx1_append = exec_on_conn(&rt, 101, "STREAM APPEND vis_s PARTITION 0 'tx1-committed'")
        .expect("tx1 append");
    assert_eq!(u64_col(&tx1_append.result.records[0], "offset"), 1);
    let c2_append =
        exec_on_conn(&rt, 102, "STREAM APPEND vis_s PARTITION 0 'auto-2'").expect("c2 append");
    assert_eq!(u64_col(&c2_append.result.records[0], "offset"), 2);
    let before_commit = exec_on_conn(&rt, 103, "STREAM READ vis_s PARTITION 0 FROM 1 LIMIT 10")
        .expect("read before commit");
    assert!(
        before_commit.result.records.is_empty(),
        "issue #2344 violation: reader observed offset 2 while offset 1 was uncommitted: {:?}",
        before_commit.result.records
    );
    exec_on_conn(&rt, 101, "COMMIT").expect("commit tx 1");
    let after_commit = exec_on_conn(&rt, 103, "STREAM READ vis_s PARTITION 0 FROM 1 LIMIT 10")
        .expect("read after commit");
    let offsets: Vec<u64> = after_commit
        .result
        .records
        .iter()
        .map(|r| u64_col(r, "offset"))
        .collect();
    assert_eq!(offsets, vec![1, 2]);
    exec_on_conn(&rt, 101, "BEGIN").expect("begin tx 2");
    let tx2_append = exec_on_conn(&rt, 101, "STREAM APPEND vis_s PARTITION 0 'tx2-aborted'")
        .expect("tx2 append");
    assert_eq!(u64_col(&tx2_append.result.records[0], "offset"), 3);

    let c2_append_4 =
        exec_on_conn(&rt, 102, "STREAM APPEND vis_s PARTITION 0 'auto-4'").expect("c2 append 4");
    assert_eq!(u64_col(&c2_append_4.result.records[0], "offset"), 4);

    let during_tx2 = exec_on_conn(&rt, 103, "STREAM READ vis_s PARTITION 0 FROM 3 LIMIT 10")
        .expect("read during tx2");
    assert!(
        during_tx2.result.records.is_empty(),
        "reader observed offset 4 while offset 3 was still in-flight"
    );
    exec_on_conn(&rt, 101, "ROLLBACK").expect("rollback tx 2");
    let after_rollback = exec_on_conn(&rt, 103, "STREAM READ vis_s PARTITION 0 FROM 3 LIMIT 10")
        .expect("read after rollback");
    assert_eq!(after_rollback.result.records.len(), 1);
    assert_eq!(u64_col(&after_rollback.result.records[0], "offset"), 4);
    assert_eq!(
        text_col(&after_rollback.result.records[0], "payload"),
        "auto-4"
    );
    exec(&rt, "CREATE STREAM conc_s PARTITIONS 1");
    let writers = 4usize;
    let per_writer = 25usize;
    let expected_total = (writers * per_writer) as u64;

    let mut handles = Vec::new();
    for w in 0..writers {
        let rt_w = Arc::clone(&rt);
        handles.push(thread::spawn(move || {
            for i in 0..per_writer {
                let sql = format!("STREAM APPEND conc_s PARTITION 0 'w{w}-m{i}'");
                exec(&rt_w, &sql);
            }
        }));
    }

    let mut next_expected = 1u64;
    let deadline = Instant::now() + Duration::from_secs(15);
    while next_expected <= expected_total {
        assert!(
            Instant::now() < deadline,
            "timed out waiting for concurrent stream visibility at offset {next_expected}"
        );
        let res = exec(
            &rt,
            &format!("STREAM READ conc_s PARTITION 0 FROM {next_expected} LIMIT 50"),
        );
        for rec in &res.result.records {
            let off = u64_col(rec, "offset");
            assert_eq!(
                off, next_expected,
                "visibility-order gap/out-of-order: expected offset {next_expected}, got {off}"
            );
            next_expected += 1;
        }
        if res.result.records.is_empty() {
            thread::sleep(Duration::from_millis(2));
        }
    }
    for h in handles {
        h.join().expect("writer thread joined");
    }
}

#[test]
fn partitioning_cooperative_consumer_groups_monotonic_commit_and_seek() {
    let rt = rt();
    exec(&rt, "CREATE STREAM pstream PARTITIONS 4");
    let mut key_partitions = HashSet::new();
    for i in 1..=10 {
        let res = exec(
            &rt,
            &format!(
                "STREAM APPEND pstream KEY 'acct-alpha' TIMESTAMP {} 'ev-{i}'",
                10_000 + i * 100
            ),
        );
        key_partitions.insert(u64_col(&res.result.records[0], "partition"));
    }
    assert_eq!(
        key_partitions.len(),
        1,
        "all events with the same key must land on one partition"
    );
    for p in 0..4 {
        exec(
            &rt,
            &format!(
                "STREAM APPEND pstream PARTITION {p} TIMESTAMP {} 'p{p}-a'",
                20_000 + p * 100
            ),
        );
        exec(
            &rt,
            &format!(
                "STREAM APPEND pstream PARTITION {p} TIMESTAMP {} 'p{p}-b'",
                30_000 + p * 100
            ),
        );
    }

    exec(&rt, "STREAM GROUP CREATE pstream workers FROM EARLIEST");
    let w1_solo = exec(
        &rt,
        "STREAM READ pstream GROUP workers CONSUMER w1 LIMIT 100",
    );
    let p1_solo: BTreeSet<u64> = w1_solo
        .result
        .records
        .iter()
        .map(|r| u64_col(r, "partition"))
        .collect();
    assert_eq!(p1_solo, BTreeSet::from([0, 1, 2, 3]));
    let w2 = exec(
        &rt,
        "STREAM READ pstream GROUP workers CONSUMER w2 LIMIT 100",
    );
    let w1 = exec(
        &rt,
        "STREAM READ pstream GROUP workers CONSUMER w1 LIMIT 100",
    );
    let p1: BTreeSet<u64> = w1
        .result
        .records
        .iter()
        .map(|r| u64_col(r, "partition"))
        .collect();
    let p2: BTreeSet<u64> = w2
        .result
        .records
        .iter()
        .map(|r| u64_col(r, "partition"))
        .collect();
    assert!(!p1.is_empty() && !p2.is_empty());
    assert!(
        p1.is_disjoint(&p2),
        "cooperative consumers must own disjoint partitions: w1={p1:?}, w2={p2:?}"
    );
    let union: BTreeSet<u64> = p1.union(&p2).copied().collect();
    assert_eq!(union, BTreeSet::from([0, 1, 2, 3]));
    let c1 = exec(
        &rt,
        "STREAM COMMIT OFFSET pstream GROUP workers PARTITION 0 OFFSET 2",
    );
    assert_eq!(u64_col(&c1.result.records[0], "committed_offset"), 2);
    assert!(bool_col(&c1.result.records[0], "advanced"));

    let stale = exec(&rt, "STREAM SAVE OFFSET pstream workers PARTITION 0 1");
    assert_eq!(u64_col(&stale.result.records[0], "committed_offset"), 2);
    assert!(!bool_col(&stale.result.records[0], "advanced"));
    exec(
        &rt,
        "STREAM SEEK pstream GROUP workers PARTITION 1 TO OFFSET 2",
    );
    let got_off = exec(&rt, "STREAM GET OFFSET pstream GROUP workers PARTITION 1");
    assert_eq!(u64_col(&got_off.result.records[0], "committed_offset"), 1);

    exec(
        &rt,
        "STREAM SEEK pstream GROUP workers PARTITION 2 TO TIMESTAMP 25000",
    );
    let after_ts = exec(
        &rt,
        "STREAM READ pstream GROUP workers PARTITION 2 LIMIT 10 AUTO_COMMIT",
    );
    assert_eq!(after_ts.result.records.len(), 1);
    assert_eq!(text_col(&after_ts.result.records[0], "payload"), "p2-b");
    let after_auto = exec(
        &rt,
        "STREAM READ pstream GROUP workers PARTITION 2 LIMIT 10",
    );
    assert!(after_auto.result.records.is_empty());

    exec(&rt, "STREAM GROUP DROP pstream workers");
}

#[test]
fn live_tailing_wait_wakes_on_commit_and_enforces_guards() {
    let rt = Arc::new(rt());
    exec(&rt, "CREATE STREAM live_s PARTITIONS 1");
    let start = Instant::now();
    let empty = exec(&rt, "STREAM READ live_s PARTITION 0 FROM 1 WAIT 60 ms");
    assert!(empty.result.records.is_empty());
    assert!(start.elapsed() >= Duration::from_millis(40));
    let rt_writer = Arc::clone(&rt);
    let writer = thread::spawn(move || {
        thread::sleep(Duration::from_millis(50));
        exec(&rt_writer, "STREAM APPEND live_s PARTITION 0 'woke-up'");
    });
    let wake_start = Instant::now();
    let woken = exec(&rt, "STREAM READ live_s PARTITION 0 FROM 1 WAIT 3 s");
    writer.join().expect("writer joined");
    assert_eq!(woken.result.records.len(), 1);
    assert_eq!(text_col(&woken.result.records[0], "payload"), "woke-up");
    assert!(
        wake_start.elapsed() < Duration::from_secs(2),
        "WAIT should wake immediately upon commit, took {:?}",
        wake_start.elapsed()
    );
    let rt_sql_writer = Arc::clone(&rt);
    let sql_writer = thread::spawn(move || {
        thread::sleep(Duration::from_millis(50));
        exec(
            &rt_sql_writer,
            "INSERT INTO live_s (item, qty) VALUES ('widget', 7)",
        );
    });
    let woken_sql = exec(&rt, "STREAM READ live_s PARTITION 0 FROM 2 WAIT 3 s");
    sql_writer.join().expect("sql writer joined");
    assert_eq!(woken_sql.result.records.len(), 1);
    assert_eq!(u64_col(&woken_sql.result.records[0], "offset"), 2);
    exec_on_conn(&rt, 201, "BEGIN").expect("begin");
    let tx_wait_err = exec_on_conn(&rt, 201, "STREAM READ live_s PARTITION 0 FROM 3 WAIT 1 s");
    assert!(
        tx_wait_err.is_err(),
        "STREAM READ WAIT must be refused inside an explicit transaction"
    );
    exec_on_conn(&rt, 201, "ROLLBACK").expect("rollback");
    let cap_err = rt.execute_query("STREAM READ live_s PARTITION 0 FROM 3 WAIT 120 s");
    assert!(
        cap_err.is_err(),
        "WAIT above default 60s stream.max_wait_ms cap must be rejected"
    );
}

#[test]
fn retention_compaction_introspection_views_and_expired_gap() {
    let rt = rt();
    exec(&rt, "CREATE STREAM comp_s PARTITIONS 1 CLEANUP COMPACT");
    exec(&rt, "STREAM GROUP CREATE comp_s slow_group FROM EARLIEST");
    exec(&rt, "STREAM APPEND comp_s PARTITION 0 KEY 'u1' 'v1'");
    exec(&rt, "STREAM APPEND comp_s PARTITION 0 KEY 'u2' 'v1'");
    exec(&rt, "STREAM APPEND comp_s PARTITION 0 KEY 'u1' 'v2'");
    exec(&rt, "STREAM APPEND comp_s PARTITION 0 'keyless'");
    exec(&rt, "STREAM APPEND comp_s PARTITION 0 KEY 'u2' 'v2'");
    let compacted = exec(&rt, "STREAM TRIM comp_s PARTITION 0 COMPACT");
    assert_eq!(u64_col(&compacted.result.records[0], "trimmed_events"), 2);

    let after_compact = exec(&rt, "STREAM READ comp_s PARTITION 0 FROM 1 LIMIT 10");
    let surviving: Vec<(u64, String)> = after_compact
        .result
        .records
        .iter()
        .map(|r| (u64_col(r, "offset"), text_col(r, "payload")))
        .collect();
    assert_eq!(
        surviving,
        vec![
            (3, "v2".to_string()),
            (4, "keyless".to_string()),
            (5, "v2".to_string()),
        ]
    );
    let groups_view = exec(
        &rt,
        "SELECT stream, group_name, partition, committed_offset, head_offset, tail_offset, lag, expired_gap FROM red.stream_groups WHERE stream = 'comp_s'",
    );
    assert_eq!(groups_view.result.records.len(), 1);
    let g = &groups_view.result.records[0];
    assert_eq!(text_col(g, "group_name"), "slow_group");
    assert_eq!(u64_col(g, "committed_offset"), 0);
    assert_eq!(u64_col(g, "head_offset"), 3);
    assert_eq!(u64_col(g, "tail_offset"), 5);
    assert_eq!(u64_col(g, "lag"), 5);
    assert_eq!(u64_col(g, "expired_gap"), 2);
    let part_view = exec(
        &rt,
        "SELECT stream, partition, head_offset, tail_offset, last_stable_offset, event_count FROM red.stream_partitions WHERE stream = 'comp_s'",
    );
    assert_eq!(part_view.result.records.len(), 1);
    assert_eq!(u64_col(&part_view.result.records[0], "event_count"), 3);
    assert_eq!(
        u64_col(&part_view.result.records[0], "last_stable_offset"),
        5
    );
    exec(&rt, "ALTER STREAM comp_s SET MAX_EVENTS 2");
    exec(&rt, "STREAM APPEND comp_s PARTITION 0 'newest'");
    let len_res = exec(&rt, "STREAM LEN comp_s PARTITION 0");
    assert_eq!(u64_col(&len_res.result.records[0], "event_count"), 2);
    assert_eq!(u64_col(&len_res.result.records[0], "head_offset"), 5);
    assert_eq!(u64_col(&len_res.result.records[0], "tail_offset"), 6);
}

#[test]
fn atomic_transactional_cdc_target_stream() {
    let rt = rt();
    exec(
        &rt,
        "CREATE TABLE cdc_orders (id INT PRIMARY KEY, status TEXT) WITH EVENTS (INSERT, UPDATE, DELETE) TARGET STREAM cdc_orders_stream",
    );
    exec_on_conn(&rt, 301, "BEGIN").expect("begin");
    exec_on_conn(
        &rt,
        301,
        "INSERT INTO cdc_orders (id, status) VALUES (1, 'rolled_back')",
    )
    .expect("insert in tx");
    exec_on_conn(&rt, 301, "ROLLBACK").expect("rollback");

    let empty_cdc = exec(&rt, "STREAM READ cdc_orders_stream FROM 1 LIMIT 10");
    assert!(
        empty_cdc.result.records.is_empty(),
        "rolled-back mutation must not emit visible CDC stream record"
    );
    exec_on_conn(&rt, 301, "BEGIN").expect("begin");
    exec_on_conn(
        &rt,
        301,
        "INSERT INTO cdc_orders (id, status) VALUES (2, 'placed')",
    )
    .expect("insert");
    exec_on_conn(
        &rt,
        301,
        "UPDATE cdc_orders SET status = 'paid' WHERE id = 2",
    )
    .expect("update");
    exec_on_conn(&rt, 301, "DELETE FROM cdc_orders WHERE id = 2").expect("delete");
    exec_on_conn(&rt, 301, "COMMIT").expect("commit");

    let cdc_rows = exec(&rt, "STREAM READ cdc_orders_stream FROM 1 LIMIT 10");
    assert_eq!(cdc_rows.result.records.len(), 3);
    let ops: Vec<String> = cdc_rows
        .result
        .records
        .iter()
        .map(|rec| {
            let Some(Value::Json(bytes)) = rec.get("payload") else {
                panic!("expected JSON CDC payload, got {:?}", rec.get("payload"));
            };
            let v: reddb_types::json::Value =
                reddb_types::json::from_slice(bytes).expect("valid CDC json");
            v.get("op")
                .and_then(|o| o.as_str())
                .expect("op field")
                .to_string()
        })
        .collect();
    assert_eq!(ops, vec!["insert", "update", "delete"]);
}

async fn connect_redwire_anonymous(addr: std::net::SocketAddr) -> TcpStream {
    let mut s = TcpStream::connect(addr).await.expect("connect");
    s.write_all(&[REDWIRE_MAGIC, 0x01]).await.expect("magic");
    let hello =
        build_client_hello_frame(1, ["anonymous"], FEATURE_DURABLE_STREAM, None).expect("hello");
    write_frame_async(&mut s, &hello).await.expect("send hello");
    let ack = read_frame_async(&mut s).await.expect("hello ack");
    assert_eq!(ack.kind, MessageKind::HelloAck);
    let ack_json: reddb_types::json::Value =
        reddb_types::json::from_slice(&ack.payload).expect("hello ack json");
    let features = ack_json
        .get("features")
        .and_then(|f| f.as_u64())
        .unwrap_or(0) as u32;
    assert_ne!(
        features & FEATURE_DURABLE_STREAM,
        0,
        "server HelloAck must advertise FEATURE_DURABLE_STREAM"
    );

    let auth = build_request_frame(
        2,
        MessageKind::AuthResponse,
        build_auth_response_anonymous_payload(),
    )
    .expect("auth");
    write_frame_async(&mut s, &auth).await.expect("send auth");
    let auth_ok = read_frame_async(&mut s).await.expect("auth ok");
    assert_eq!(auth_ok.kind, MessageKind::AuthOk);
    s
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn redwire_express_binary_append_fetch_commit_and_push_subscribe() {
    let rt = Arc::new(rt());
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let rt_srv = Arc::clone(&rt);
    let server = tokio::spawn(async move {
        let _ = start_redwire_listener_on(listener, rt_srv).await;
    });

    let mut client = connect_redwire_anonymous(addr).await;
    for (cid, sql) in [
        (10, "CREATE STREAM rw_stream PARTITIONS 1"),
        (
            11,
            "STREAM GROUP CREATE rw_stream bin_workers FROM EARLIEST",
        ),
    ] {
        let f = build_query_frame(cid, sql).expect("query");
        write_frame_async(&mut client, &f).await.expect("write");
        let r = read_frame_async(&mut client).await.expect("reply");
        assert_eq!(r.kind, MessageKind::Result, "sql failed: {sql}");
    }
    let append_req = StreamAppendRequest {
        stream: "rw_stream".to_string(),
        entries: vec![
            StreamAppendEntryWire {
                partition: Some(0),
                key: Some("vec-key".to_string()),
                headers: Some(br#"{"kind":"embedding"}"#.to_vec()),
                dedup_key: Some("d-1".to_string()),
                timestamp_ms: None,
                payload: BinaryStreamPayload::Vector(vec![0.5, -1.0, 2.25]),
            },
            StreamAppendEntryWire {
                partition: Some(0),
                key: Some("bin-key".to_string()),
                headers: None,
                dedup_key: None,
                timestamp_ms: None,
                payload: BinaryStreamPayload::Bytes(vec![0xCA, 0xFE, 0xBA, 0xBE]),
            },
            StreamAppendEntryWire {
                partition: Some(0),
                key: None,
                headers: None,
                dedup_key: None,
                timestamp_ms: None,
                payload: BinaryStreamPayload::Json(br#"{"row":3}"#.to_vec()),
            },
            StreamAppendEntryWire {
                partition: Some(0),
                key: None,
                headers: None,
                dedup_key: None,
                timestamp_ms: None,
                payload: BinaryStreamPayload::Text("hello-stream".to_string()),
            },
        ],
    };
    let append_frame = build_request_frame(
        12,
        MessageKind::StreamAppend,
        encode_stream_append(&append_req).expect("encode append"),
    )
    .expect("append frame");
    write_frame_async(&mut client, &append_frame)
        .await
        .expect("send append");
    let append_ok = read_frame_async(&mut client).await.expect("append ok");
    assert_eq!(append_ok.kind, MessageKind::BulkOk);
    let receipts = decode_stream_append_ok(&append_ok.payload).expect("decode receipts");
    assert_eq!(receipts.len(), 4);
    assert_eq!(
        receipts.iter().map(|r| r.offset).collect::<Vec<_>>(),
        vec![1, 2, 3, 4]
    );
    let fetch_frame = build_request_frame(
        13,
        MessageKind::StreamFetch,
        encode_stream_fetch(&StreamFetchRequest {
            stream: "rw_stream".to_string(),
            partition: Some(0),
            start: StreamStartPosition::Offset(1),
            group: None,
            consumer: None,
            limit: 10,
            max_bytes: None,
            wait_ms: None,
            auto_commit: false,
        })
        .expect("encode fetch"),
    )
    .expect("fetch frame");
    write_frame_async(&mut client, &fetch_frame)
        .await
        .expect("send fetch");
    let fetch_ok = read_frame_async(&mut client).await.expect("fetch ok");
    assert_eq!(fetch_ok.kind, MessageKind::Result);
    let fetched = decode_stream_fetch_response(&fetch_ok.payload).expect("decode fetch");
    assert_eq!(fetched.events.len(), 4);
    assert_eq!(
        fetched.events[0].payload,
        BinaryStreamPayload::Vector(vec![0.5, -1.0, 2.25])
    );
    assert_eq!(
        fetched.events[1].payload,
        BinaryStreamPayload::Bytes(vec![0xCA, 0xFE, 0xBA, 0xBE])
    );
    assert_eq!(
        fetched.events[2].payload,
        BinaryStreamPayload::Json(br#"{"row":3}"#.to_vec())
    );
    assert_eq!(
        fetched.events[3].payload,
        BinaryStreamPayload::Text("hello-stream".to_string())
    );
    assert_eq!(fetched.high_watermarks, vec![(0, 4)]);
    let sub_frame = build_stream_frame(
        14,
        9,
        MessageKind::StreamSubscribe,
        encode_stream_subscribe(&StreamSubscribeRequest {
            stream: "rw_stream".to_string(),
            partition: Some(0),
            start: StreamStartPosition::GroupCommitted,
            group: Some("bin_workers".to_string()),
            consumer: Some("c0".to_string()),
            prefetch_credits: 2,
            max_batch: 2,
            max_bytes: None,
            auto_commit: false,
        })
        .expect("encode sub"),
    )
    .expect("sub frame");
    write_frame_async(&mut client, &sub_frame)
        .await
        .expect("send sub");

    let open_ack = read_frame_async(&mut client).await.expect("open ack");
    assert_eq!(open_ack.kind, MessageKind::OpenAck);
    assert_eq!(open_ack.stream_id, 9);
    let push1 = read_frame_async(&mut client).await.expect("push 1");
    assert_eq!(push1.kind, MessageKind::StreamEventPush);
    assert_eq!(push1.stream_id, 9);
    let b1 = decode_stream_event_push_batch(&push1.payload).expect("decode b1");
    assert_eq!(
        b1.events.iter().map(|e| e.offset).collect::<Vec<_>>(),
        vec![1, 2]
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(80), read_frame_async(&mut client))
            .await
            .is_err(),
        "StreamSubscribe must honor zero prefetch credits"
    );
    let commit_frame = build_stream_frame(
        15,
        9,
        MessageKind::StreamCommitOffset,
        encode_stream_commit_offset(&StreamCommitOffsetRequest {
            stream: "rw_stream".to_string(),
            group: "bin_workers".to_string(),
            partition: 0,
            offset: 2,
            refill_credits: 4,
        })
        .expect("encode commit"),
    )
    .expect("commit frame");
    write_frame_async(&mut client, &commit_frame)
        .await
        .expect("send commit");

    let mut saw_commit_ok = false;
    let mut b2_offsets = Vec::new();
    for _ in 0..2 {
        let f = tokio::time::timeout(Duration::from_secs(3), read_frame_async(&mut client))
            .await
            .expect("timely commit/push")
            .expect("frame");
        match f.kind {
            MessageKind::BulkOk => {
                let ok = decode_stream_commit_offset_ok(&f.payload).expect("commit ok");
                assert_eq!(ok.committed_offset, 2);
                assert!(ok.advanced);
                saw_commit_ok = true;
            }
            MessageKind::StreamEventPush => {
                let b2 = decode_stream_event_push_batch(&f.payload).expect("decode b2");
                b2_offsets.extend(b2.events.iter().map(|e| e.offset));
            }
            other => panic!("unexpected frame {other:?}"),
        }
    }
    assert!(saw_commit_ok);
    assert_eq!(b2_offsets, vec![3, 4]);
    exec(&rt, "STREAM APPEND rw_stream PARTITION 0 'live-5'");
    let push3 = tokio::time::timeout(Duration::from_secs(3), read_frame_async(&mut client))
        .await
        .expect("live push arrives promptly")
        .expect("push 3 frame");
    assert_eq!(push3.kind, MessageKind::StreamEventPush);
    let b3 = decode_stream_event_push_batch(&push3.payload).expect("decode b3");
    assert_eq!(b3.events.len(), 1);
    assert_eq!(b3.events[0].offset, 5);
    assert_eq!(
        b3.events[0].payload,
        BinaryStreamPayload::Text("live-5".to_string())
    );
    let cancel_frame =
        build_stream_frame(16, 9, MessageKind::StreamCancel, b"{}".to_vec()).expect("cancel");
    write_frame_async(&mut client, &cancel_frame)
        .await
        .expect("send cancel");
    let end = tokio::time::timeout(Duration::from_secs(3), read_frame_async(&mut client))
        .await
        .expect("stream end")
        .expect("end frame");
    assert_eq!(end.kind, MessageKind::StreamEnd);
    assert_eq!(end.stream_id, 9);

    server.abort();
}

#[test]
fn ordinary_table_insert_outside_streams_is_unaffected() {
    let rt = rt();
    exec(
        &rt,
        "CREATE TABLE regular_orders (id INT PRIMARY KEY, order_key TEXT, total FLOAT)",
    );
    exec(
        &rt,
        "INSERT INTO regular_orders (id, order_key, total) VALUES (1, 'ord-1', 10.5)",
    );
    exec(
        &rt,
        "INSERT INTO regular_orders (id, order_key, total) VALUES (2, 'ord-2', 20.0), (3, 'ord-3', 30.25)",
    );
    let rows = exec(
        &rt,
        "SELECT id, order_key, total FROM regular_orders ORDER BY id ASC",
    );
    assert_eq!(rows.result.records.len(), 3);
    assert_eq!(u64_col(&rows.result.records[0], "id"), 1);
    assert_eq!(text_col(&rows.result.records[0], "order_key"), "ord-1");
    assert_eq!(u64_col(&rows.result.records[1], "id"), 2);
    assert_eq!(text_col(&rows.result.records[1], "order_key"), "ord-2");
    assert_eq!(u64_col(&rows.result.records[2], "id"), 3);
    assert_eq!(text_col(&rows.result.records[2], "order_key"), "ord-3");
    assert!(rows.result.records[0].get("offset").is_none());
    assert!(rows.result.records[0].get("partition").is_none());
    assert!(rt
        .execute_query("STREAM READ regular_orders FROM 1 LIMIT 10")
        .is_err());
    exec(
        &rt,
        "CREATE TABLE join_customers (id INT PRIMARY KEY, email TEXT)",
    );
    exec(
        &rt,
        "INSERT INTO join_customers (id, email) VALUES (1, 'a@example.com'), (2, 'b@example.com')",
    );
    exec(&rt, "CREATE STREAM join_email_events PARTITIONS 2");
    exec(
        &rt,
        "INSERT INTO join_email_events (customer_id, status) VALUES (1, 'queued')",
    );
    let missing = exec(
        &rt,
        "SELECT c.id AS id, c.email AS email FROM join_customers c LEFT JOIN join_email_events e ON c.id = e.customer_id WHERE e.customer_id IS NULL",
    );
    assert_eq!(missing.result.records.len(), 1);
    assert_eq!(u64_col(&missing.result.records[0], "id"), 2);
    assert_eq!(
        text_col(&missing.result.records[0], "email"),
        "b@example.com"
    );
}

#[test]
fn bounded_resident_stream_evicts_cold_offsets_and_replays_losslessly() {
    let dir = tempfile::tempdir().expect("tempdir");
    let db_path = dir.path().join("bounded_stream.rdb");
    let opts = RedDBOptions::persistent(&db_path)
        .with_memory_budget(64 * 1024 * 1024)
        .with_bounded_disk_residency(true);

    const TOTAL_PER_PART: u64 = 1_500;
    const BATCH_SIZE: u64 = 100;
    let payload_pad = "x".repeat(512);

    {
        let rt = RedDBRuntime::with_options(opts.clone()).expect("open bounded runtime");
        exec(&rt, "CREATE STREAM cold_stream PARTITIONS 2");
        exec(&rt, "STREAM GROUP CREATE cold_stream readers FROM EARLIEST");

        for partition in 0..2u32 {
            let mut next = 1u64;
            while next <= TOTAL_PER_PART {
                let mut entries = Vec::with_capacity(BATCH_SIZE as usize);
                for _ in 0..BATCH_SIZE {
                    if next > TOTAL_PER_PART {
                        break;
                    }
                    entries.push(format!(
                        "KEY 'k-{partition}-{}' 'p{partition}-o{next}-{payload_pad}'",
                        next % 16
                    ));
                    next += 1;
                }
                let sql = format!(
                    "STREAM APPEND BATCH cold_stream PARTITION {partition} ({})",
                    entries.join(", ")
                );
                exec(&rt, &sql);
            }
        }

        // Flush checkpoint so segments hand off to paged B-Tree + OFFSET_INDEX_NAME
        // and cold segments evict cleanly from resident RAM.
        rt.flush().expect("checkpoint bounded stream");

        // Append a hot post-checkpoint tail on each partition to exercise the
        // cold disk secondary index + hot resident offset_index merge path!
        for partition in 0..2u32 {
            exec(
                &rt,
                &format!("STREAM APPEND cold_stream PARTITION {partition} 'hot-tail-p{partition}'"),
            );
        }

        let expected_per_part = TOTAL_PER_PART + 1;
        for partition in 0..2u32 {
            let mut next_offset = 1u64;
            let mut total_read = 0u64;
            while next_offset <= expected_per_part {
                let page = exec(
                    &rt,
                    &format!(
                        "STREAM READ cold_stream PARTITION {partition} FROM {next_offset} LIMIT 250"
                    ),
                );
                assert!(
                    !page.result.records.is_empty(),
                    "unexpected empty page at p={partition} offset={next_offset}"
                );
                for rec in &page.result.records {
                    let off = u64_col(rec, "offset");
                    assert_eq!(
                        off, next_offset,
                        "offset gap or out-of-order replay on p={partition}"
                    );
                    if off == expected_per_part {
                        assert_eq!(text_col(rec, "payload"), format!("hot-tail-p{partition}"));
                    }
                    next_offset += 1;
                    total_read += 1;
                }
            }
            assert_eq!(total_read, expected_per_part);
        }
    }

    // Reopen cold from disk and verify full lossless replay from OFFSET_INDEX_NAME.
    let reopened = RedDBRuntime::with_options(opts).expect("reopen bounded runtime");
    let expected_per_part = TOTAL_PER_PART + 1;
    for partition in 0..2u32 {
        let head = exec(
            &reopened,
            &format!("STREAM READ cold_stream PARTITION {partition} FROM 1 LIMIT 5"),
        );
        assert_eq!(head.result.records.len(), 5);
        assert_eq!(u64_col(&head.result.records[0], "offset"), 1);

        let tail = exec(
            &reopened,
            &format!(
                "STREAM READ cold_stream PARTITION {partition} FROM {expected_per_part} LIMIT 5"
            ),
        );
        assert_eq!(tail.result.records.len(), 1);
        assert_eq!(
            u64_col(&tail.result.records[0], "offset"),
            expected_per_part
        );
        assert_eq!(
            text_col(&tail.result.records[0], "payload"),
            format!("hot-tail-p{partition}")
        );
    }
}
