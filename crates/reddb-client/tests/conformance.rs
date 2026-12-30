#![cfg(feature = "embedded")]

use reddb_client::{ErrorCode, JsonValue, ListOptions, QueuePushOptions, Reddb, ValueOut};

fn field<'a>(row: &'a [(String, ValueOut)], name: &str) -> &'a ValueOut {
    row.iter()
        .find(|(column, _)| column == name)
        .map(|(_, value)| value)
        .unwrap_or_else(|| panic!("{name} {row:?}"))
}

async fn case_generic_query_quoted_identifiers(db: &Reddb) {
    db.query(r#"CREATE TABLE "select" ("key name" INT, "text value" TEXT)"#)
        .await
        .expect("");
    db.execute_with(
        r#"INSERT INTO "select" ("key name", "text value") VALUES ($1,$2)"#,
        (1i64, "hello"),
    )
    .await
    .expect("");
    let result = db
        .query_with(
            r#"SELECT "text value" FROM "select" WHERE "key name"=$1"#,
            (1i64,),
        )
        .await
        .expect("");
    assert_eq!(
        field(&result.rows[0], "text value"),
        &ValueOut::String("hello".into())
    );
}

async fn case_generic_query_no_params(db: &Reddb) {
    db.query("CREATE TABLE generic_q (id INTEGER, name TEXT)")
        .await
        .expect("");
    db.query("INSERT INTO generic_q (id, name) VALUES (1, 'a')")
        .await
        .expect("");
    let r = db.query("SELECT id, name FROM generic_q").await.expect("");
    assert_eq!(r.rows.len(), 1);
    assert_eq!(field(&r.rows[0], "name"), &ValueOut::String("a".into()));
}

async fn case_generic_query_with_params(db: &Reddb) {
    db.query("CREATE TABLE generic_p (id INTEGER, name TEXT)")
        .await
        .expect("");
    db.execute_with(
        "INSERT INTO generic_p (id, name) VALUES ($1, $2)",
        (42i64, "alice"),
    )
    .await
    .expect("");
    let r = db
        .query_with("SELECT name FROM generic_p WHERE id = $1", (42i64,))
        .await
        .expect("");
    assert_eq!(r.rows.len(), 1);
    assert_eq!(field(&r.rows[0], "name"), &ValueOut::String("alice".into()));
}

async fn case_generic_insert_rid(db: &Reddb) {
    let r = db
        .insert(
            "generic_ins",
            &JsonValue::object([("name", JsonValue::string("eve"))]),
        )
        .await
        .expect("");
    assert_eq!(r.affected, 1);
    let rid = r.rid.expect("");
    assert!(!rid.is_empty());
}

async fn case_generic_bulk_insert_rids(db: &Reddb) {
    let empty = db.bulk_insert("generic_bulk", &[]).await.expect("");
    assert_eq!(empty.affected, 0);
    assert!(empty.rids.is_empty());

    bulk_insert_three_rows(db).await;
}

async fn bulk_insert_three_rows(db: &Reddb) {
    let payloads = vec![
        JsonValue::object([("idx", JsonValue::number(0.0))]),
        JsonValue::object([("idx", JsonValue::number(1.0))]),
        JsonValue::object([("idx", JsonValue::number(2.0))]),
    ];
    let r = db.bulk_insert("generic_bulk", &payloads).await.expect("");
    assert_eq!(r.affected, 3);
    assert_eq!(r.rids.len(), 3);
    let mut s = r.rids.clone();
    s.sort();
    s.dedup();
    assert_eq!(s.len(), 3);
}

async fn case_generic_delete(db: &Reddb) {
    let ins = db
        .insert(
            "generic_del",
            &JsonValue::object([("name", JsonValue::string("k"))]),
        )
        .await
        .expect("");
    let rid = ins.rid.expect("");
    let n = db.delete("generic_del", &rid).await.expect("");
    assert_eq!(n, 1);
}

async fn case_documents_crud_nested_patch(db: &Reddb) {
    let docs = db.documents();

    let inserted = docs
        .insert(
            "events",
            &JsonValue::object([
                ("event_type", JsonValue::string("login")),
                ("attempts", JsonValue::number(2.0)),
                ("success", JsonValue::bool(true)),
            ]),
        )
        .await
        .expect("");
    assert!(!inserted.rid.is_empty());

    let fetched = docs.get("events", &inserted.rid).await.expect("");
    assert_eq!(fetched.rid, inserted.rid);
    assert_eq!(
        field(&fetched.fields, "event_type"),
        &ValueOut::String("login".into())
    );

    let listed = docs.list("events", ListOptions::new()).await.expect("");
    assert!(!listed.items.is_empty());

    let patched = docs
        .patch(
            "events",
            &inserted.rid,
            &JsonValue::object([("attempts", JsonValue::number(3.0))]),
        )
        .await
        .expect("");
    assert_eq!(
        field(&patched.fields, "event_type"),
        &ValueOut::String("login".into())
    );

    let del = docs.delete("events", &inserted.rid).await.expect("");
    assert_eq!(del.affected, 1);
    assert!(del.deleted);
}

async fn case_documents_delete_missing_no_error(db: &Reddb) {
    let ins = db
        .documents()
        .insert(
            "events_missing",
            &JsonValue::object([("k", JsonValue::string("v"))]),
        )
        .await
        .expect("");
    db.documents()
        .delete("events_missing", &ins.rid)
        .await
        .expect("");
    let r = db
        .documents()
        .delete("events_missing", "rid_that_does_not_exist")
        .await
        .expect("");
    assert_eq!(r.affected, 0);
    assert!(!r.deleted);
}

async fn case_documents_patch_empty_rejects(db: &Reddb) {
    let ins = db
        .documents()
        .insert(
            "events_patch",
            &JsonValue::object([("k", JsonValue::string("v"))]),
        )
        .await
        .expect("");
    let err = db
        .documents()
        .patch(
            "events_patch",
            &ins.rid,
            &JsonValue::object(Vec::<(&str, JsonValue)>::new()),
        )
        .await
        .expect_err("empty patch must reject");
    assert_eq!(err.code, ErrorCode::InvalidArgument);
}

async fn case_kv_exact_key_round_trip(db: &Reddb) {
    let kv = db.kv_collection("conf_kv");
    let key = "characters:hansel";

    kv.set(key, JsonValue::string("witch")).await.expect("");
    let got = kv.get(key).await.expect("").expect("");
    assert_eq!(got.key, key);
    assert_eq!(got.value, ValueOut::String("witch".into()));
}

async fn case_kv_missing_get_returns_none(db: &Reddb) {
    let kv = db.kv_collection("conf_kv_missing");
    kv.set("seed", JsonValue::string("v")).await.expect("");
    let got = kv.get("never:set").await.expect("");
    assert!(got.is_none());
}

async fn case_kv_delete_returns_envelope(db: &Reddb) {
    let kv = db.kv_collection("conf_kv_del");
    kv.set("k", JsonValue::string("v")).await.expect("");
    let r = kv.delete("k").await.expect("");
    assert_eq!(r.affected, 1);
    assert!(r.deleted);
    let r2 = kv.delete("k").await.expect("");
    assert_eq!(r2.affected, 0);
    assert!(!r2.deleted);
}

async fn case_queues_fifo_peek_pop_len(db: &Reddb) {
    let q = db.queue();
    q.create("conf_q").await.expect("");
    q.push(
        "conf_q",
        &JsonValue::object([("n", JsonValue::number(1.0))]),
        QueuePushOptions::new(),
    )
    .await
    .expect("");
    q.push(
        "conf_q",
        &JsonValue::object([("n", JsonValue::number(2.0))]),
        QueuePushOptions::new(),
    )
    .await
    .expect("");

    assert_eq!(q.len("conf_q").await.expect(""), 2);

    let peeked = q.peek("conf_q", Some(1)).await.expect("");
    assert_eq!(peeked.items.len(), 1);
    assert_eq!(q.len("conf_q").await.expect(""), 2);

    let popped = q.pop("conf_q").await.expect("");
    assert_eq!(popped.items.len(), 1);
    assert_eq!(q.len("conf_q").await.expect(""), 1);
}

async fn case_queues_empty_pop_returns_empty(db: &Reddb) {
    let q = db.queue();
    q.create("conf_q_empty").await.expect("");
    let r = q.pop("conf_q_empty").await.expect("");
    assert!(r.items.is_empty());
}

async fn case_queues_purge_resets_len(db: &Reddb) {
    let q = db.queue();
    q.create("conf_q_purge").await.expect("");
    for i in 0..3 {
        q.push(
            "conf_q_purge",
            &JsonValue::object([("i", JsonValue::number(i as f64))]),
            QueuePushOptions::new(),
        )
        .await
        .expect("");
    }
    assert_eq!(q.len("conf_q_purge").await.expect(""), 3);
    q.purge("conf_q_purge").await.expect("");
    assert_eq!(q.len("conf_q_purge").await.expect(""), 0);
}

async fn case_queues_push_key_dedup_and_combined(db: &Reddb) {
    let q = db.queue();
    q.create("conf_q_push_ids").await.expect("");

    q.push(
        "conf_q_push_ids",
        &JsonValue::string("keyed"),
        QueuePushOptions::new().key("account-a"),
    )
    .await
    .expect("");
    let keyed = db
        .query("SELECT payload, key FROM QUEUE conf_q_push_ids")
        .await
        .expect("");
    assert_eq!(
        field(&keyed.rows[0], "payload"),
        &ValueOut::String("keyed".into())
    );
    assert_eq!(
        field(&keyed.rows[0], "key"),
        &ValueOut::String("account-a".into())
    );

    q.create("conf_q_push_dedup").await.expect("");
    db.query("ALTER QUEUE conf_q_push_dedup SET DEDUP_WINDOW 1 min")
        .await
        .expect("");
    let first = q
        .push(
            "conf_q_push_dedup",
            &JsonValue::string("first"),
            QueuePushOptions::new().dedup("retry-1"),
        )
        .await
        .expect("");
    let duplicate = q
        .push(
            "conf_q_push_dedup",
            &JsonValue::string("duplicate"),
            QueuePushOptions::new().dedup("retry-1"),
        )
        .await
        .expect("");
    assert_eq!(
        field(&first.rows[0], "message_id"),
        field(&duplicate.rows[0], "message_id")
    );
    assert_eq!(q.len("conf_q_push_dedup").await.expect(""), 1);

    q.push(
        "conf_q_push_ids",
        &JsonValue::string("combined"),
        QueuePushOptions::new().key("account-b").dedup("retry-2"),
    )
    .await
    .expect("");
    let combined = db
        .query("SELECT payload, key FROM QUEUE conf_q_push_ids WHERE payload = 'combined'")
        .await
        .expect("");
    assert_eq!(
        field(&combined.rows[0], "key"),
        &ValueOut::String("account-b".into())
    );
}

async fn case_queues_push_key_rejects_delay(db: &Reddb) {
    let q = db.queue();
    q.create("conf_q_push_key_delay").await.expect("");
    let err = q
        .push(
            "conf_q_push_key_delay",
            &JsonValue::string("delayed"),
            QueuePushOptions::new().key("account-a").delay("1s"),
        )
        .await
        .expect_err("key plus delay must fail client-side");
    assert_eq!(err.code, ErrorCode::InvalidArgument);
    assert!(err
        .message
        .contains("QUEUE PUSH KEY cannot be combined with DELAY / AVAILABLE AT"));
}

async fn case_tx_commit_persists(db: &Reddb) {
    db.query("CREATE TABLE conf_tx_commit (name TEXT)")
        .await
        .expect("");
    db.begin().await.expect("");
    db.query("INSERT INTO conf_tx_commit (name) VALUES ('keep')")
        .await
        .expect("");
    db.commit().await.expect("");
    let r = db
        .query("SELECT name FROM conf_tx_commit WHERE name = 'keep'")
        .await
        .expect("");
    assert_eq!(r.rows.len(), 1);
}

async fn case_tx_rollback_discards(db: &Reddb) {
    db.query("CREATE TABLE conf_tx_rb (name TEXT)")
        .await
        .expect("");
    db.begin().await.expect("");
    db.query("INSERT INTO conf_tx_rb (name) VALUES ('drop')")
        .await
        .expect("");
    db.rollback().await.expect("");
    let r = db
        .query("SELECT name FROM conf_tx_rb WHERE name = 'drop'")
        .await
        .expect("");
    assert!(r.rows.is_empty());
}

async fn case_errors_invalid_argument_empty_sql(db: &Reddb) {
    let err = db.query("").await.expect_err("empty SQL must reject");
    assert_eq!(err.code, ErrorCode::InvalidArgument);
    let err_ws = db
        .query("   \n\t ")
        .await
        .expect_err("whitespace-only SQL must reject");
    assert_eq!(err_ws.code, ErrorCode::InvalidArgument);
}

async fn case_errors_not_found_document_get(db: &Reddb) {
    let ins = db
        .documents()
        .insert(
            "errors_nf",
            &JsonValue::object([("k", JsonValue::string("v"))]),
        )
        .await
        .expect("");
    db.documents()
        .delete("errors_nf", &ins.rid)
        .await
        .expect("");
    let err = db
        .documents()
        .get("errors_nf", "rid_definitely_missing")
        .await
        .expect_err("get of missing rid must error");
    assert_eq!(err.code, ErrorCode::NotFound);
}

async fn case_wire_vectors_sql_round_trip(db: &Reddb) {
    db.query("INSERT INTO conf_vec VECTOR (dense, content) VALUES ([1.0, 0.0], 'match-a')")
        .await
        .expect("");
    db.query("INSERT INTO conf_vec VECTOR (dense, content) VALUES ([0.0, 1.0], 'match-b')")
        .await
        .expect("");
    let r = db
        .query("VECTOR SEARCH conf_vec SIMILAR TO [1.0, 0.0] LIMIT 1")
        .await
        .expect("");
    assert_eq!(r.rows.len(), 1);
    assert_eq!(
        field(&r.rows[0], "content"),
        &ValueOut::String("match-a".into())
    );
}

async fn case_wire_graph_sql_round_trip(db: &Reddb) {
    db.query("INSERT INTO conf_graph NODE (label, name) VALUES ('alice', 'Alice')")
        .await
        .expect("");
    db.query("INSERT INTO conf_graph NODE (label, name) VALUES ('bob', 'Bob')")
        .await
        .expect("");
    db.query(
        "INSERT INTO conf_graph EDGE (label, from_rid, to_rid) VALUES ('knows', 'alice', 'bob')",
    )
    .await
    .expect("");
    let r = db
        .query("SELECT * FROM conf_graph WHERE label = 'alice' WITH EXPAND GRAPH DEPTH 1")
        .await
        .expect("");
    assert!(!r.rows.is_empty());
}

async fn case_wire_timeseries_sql_round_trip(db: &Reddb) {
    db.query("CREATE TIMESERIES conf_ts RETENTION 7 d")
        .await
        .expect("");
    db.query(
        "INSERT INTO conf_ts (metric, value, tags, timestamp) \
         VALUES ('cpu.idle', 94.8, {host: 'srv1'}, 1704067200000000000)",
    )
    .await
    .expect("");
    let r = db
        .query("SELECT metric, value, timestamp FROM conf_ts WHERE metric = 'cpu.idle'")
        .await
        .expect("");
    assert_eq!(r.rows.len(), 1);
    assert_eq!(
        field(&r.rows[0], "metric"),
        &ValueOut::String("cpu.idle".into())
    );
}

async fn case_wire_probabilistic_hll_round_trip(db: &Reddb) {
    db.query("CREATE HLL conf_visitors").await.expect("");
    db.query("HLL ADD conf_visitors 'alice' 'bob' 'alice'")
        .await
        .expect("");
    let r = db.query("HLL COUNT conf_visitors").await.expect("");
    assert!(!r.rows.is_empty());
    let count_col = r.rows[0]
        .iter()
        .find(|(c, _)| c == "count" || c == "cardinality")
        .map(|(_, v)| v)
        .expect("");
    match count_col {
        ValueOut::Integer(n) => assert!(*n >= 1),
        ValueOut::Float(n) => assert!(*n >= 1.0),
        other => panic!("{other:?}"),
    }
}

macro_rules! conformance_cases {
    ($case:ident) => {
        $case!(case_generic_query_quoted_identifiers);
        $case!(case_generic_query_no_params);
        $case!(case_generic_query_with_params);
        $case!(case_generic_insert_rid);
        $case!(case_generic_bulk_insert_rids);
        $case!(case_generic_delete);
        $case!(case_documents_crud_nested_patch);
        $case!(case_documents_delete_missing_no_error);
        $case!(case_documents_patch_empty_rejects);
        $case!(case_kv_exact_key_round_trip);
        $case!(case_kv_missing_get_returns_none);
        $case!(case_kv_delete_returns_envelope);
        $case!(case_queues_fifo_peek_pop_len);
        $case!(case_queues_empty_pop_returns_empty);
        $case!(case_queues_purge_resets_len);
        $case!(case_queues_push_key_dedup_and_combined);
        $case!(case_queues_push_key_rejects_delay);
        $case!(case_tx_commit_persists);
        $case!(case_tx_rollback_discards);
        $case!(case_errors_invalid_argument_empty_sql);
        $case!(case_errors_not_found_document_get);
        $case!(case_wire_vectors_sql_round_trip);
        $case!(case_wire_graph_sql_round_trip);
        $case!(case_wire_timeseries_sql_round_trip);
        $case!(case_wire_probabilistic_hll_round_trip);
    };
}

macro_rules! embedded_case {
    ($name:ident) => {
        #[tokio::test]
        async fn $name() {
            let db = Reddb::connect("memory://").await.expect("");
            super::$name(&db).await;
        }
    };
}

mod embedded {
    use super::Reddb;

    conformance_cases!(embedded_case);
}

#[cfg(feature = "redwire")]
#[path = "../../../tests/support/free_port.rs"]
mod free_port;

#[cfg(feature = "redwire")]
mod redwire {
    use super::free_port::free_port;
    use super::*;
    use std::path::PathBuf;
    use std::process::{Command, Stdio};
    use std::time::{Duration, Instant};

    macro_rules! redwire_case {
        ($name:ident) => {
            #[tokio::test]
            async fn $name() {
                let fixture = RedWireFixture::start().await;
                super::$name(&fixture.db).await;
                fixture.close().await;
            }
        };
    }

    conformance_cases!(redwire_case);

    #[cfg(feature = "http")]
    #[tokio::test]
    async fn insert_calls_over_http() {
        insert_calls("http", "--http-bind").await;
    }

    #[cfg(feature = "grpc")]
    #[tokio::test]
    async fn insert_calls_over_grpc() {
        insert_calls("grpc", "--grpc-bind").await;
    }

    #[cfg(any(feature = "http", feature = "grpc"))]
    async fn insert_calls(scheme: &str, bind: &str) {
        let fixture = RedWireFixture::start_over(scheme, bind).await;
        super::case_generic_insert_rid(&fixture.db).await;
        super::bulk_insert_three_rows(&fixture.db).await;
        for (sql, count) in [
            ("SELECT name FROM generic_ins WHERE name = 'eve'", 1),
            ("SELECT idx FROM generic_bulk WHERE idx < 3", 3),
        ] {
            let stored = fixture.db.query(sql).await.expect(sql);
            assert_eq!(stored.rows.len(), count);
        }
        fixture.close().await;
    }

    struct RedWireFixture {
        db: Reddb,
        server: std::process::Child,
        _data_dir: tempfile::TempDir,
    }

    impl RedWireFixture {
        async fn start() -> Self {
            Self::start_over("red", "--wire-bind").await
        }

        async fn start_over(scheme: &str, bind: &str) -> Self {
            let bin = red_bin();
            assert!(bin.is_file());

            let port = free_port();
            let data_dir = tempfile::Builder::new()
                .prefix("reddb-test-rust-conformance-")
                .tempdir()
                .expect("");
            let mut server = Command::new(&bin)
                .arg("server")
                .arg(bind)
                .arg(format!("127.0.0.1:{port}"))
                .arg("--path")
                .arg(data_dir.path().join("data.db"))
                .stdout(Stdio::null())
                .stderr(Stdio::inherit())
                .spawn()
                .expect("");
            let db = match wait_for_connection(scheme, port, &mut server).await {
                Ok(db) => db,
                Err(error) => {
                    let _ = server.kill();
                    let _ = server.wait();
                    panic!("{error}");
                }
            };

            Self {
                db,
                server,
                _data_dir: data_dir,
            }
        }

        async fn close(self) {
            let _ = self.db.close().await;
        }
    }

    impl Drop for RedWireFixture {
        fn drop(&mut self) {
            let _ = self.server.kill();
            let _ = self.server.wait();
        }
    }

    fn red_bin() -> PathBuf {
        if let Some(path) = std::env::var_os("RED_BIN") {
            return PathBuf::from(path);
        }

        let test_binary = std::env::current_exe().expect("");
        let profile_dir = test_binary
            .parent()
            .and_then(|deps| deps.parent())
            .expect("");
        profile_dir.join(format!("red{}", std::env::consts::EXE_SUFFIX))
    }

    async fn wait_for_connection(
        scheme: &str,
        port: u16,
        server: &mut std::process::Child,
    ) -> Result<Reddb, Box<dyn std::error::Error>> {
        let uri = format!("{scheme}://127.0.0.1:{port}");
        let deadline = Instant::now() + Duration::from_secs(60);
        let mut last_error = None;
        while Instant::now() < deadline {
            if let Some(status) = server.try_wait()? {
                return Err(
                    format!("RedWire server for {uri} exited during startup: {status}").into(),
                );
            }
            match Reddb::connect(&uri).await {
                Ok(db) => match db.query("SELECT 1").await {
                    Ok(_) => return Ok(db),
                    Err(err) => {
                        last_error = Some(err.to_string());
                        let _ = db.close().await;
                    }
                },
                Err(err) => last_error = Some(err.to_string()),
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        Err(format!(
            "server did not accept RedWire connections on {uri}: {}",
            last_error.unwrap_or_else(|| "timed out".into())
        )
        .into())
    }
}
