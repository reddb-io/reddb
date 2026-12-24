#![cfg(feature = "embedded")]

//! SDK Helper Spec — conformance harness.
//!
//! Spec: `docs/spec/sdk-helpers.md` (v1.0).
//!
//! Each test corresponds to one case ID in §12 of the spec. The case body
//! lives in a `case_*` function that takes a `&Reddb`, so the *same* assertions
//! run against **both** transports the issue requires:
//!
//! - **Embedded** (`memory://`) — always on.
//! - **RedWire** (`red://`) — always on when the `redwire` feature is enabled.
//!   Each case starts a `red server` process and runs the same case body over
//!   the wire. `RED_BIN` can override the server path; otherwise the harness
//!   expects the `red` binary beside the current test profile.
//! - **HTTP** and **gRPC** — the calls that send rows without SQL, when these
//!   features are enabled too.
//!
//! The shared case list generates one `#[tokio::test]` per case and transport,
//! named after the case ID (dots → underscores) so CI exposes every wire-path
//! assertion instead of hiding them behind one aggregate smoke test.
//!
//! Other-language drivers MUST port the same case IDs verbatim.

use reddb_client::{ErrorCode, JsonValue, ListOptions, QueuePushOptions, Reddb, ValueOut};

fn field<'a>(row: &'a [(String, ValueOut)], name: &str) -> &'a ValueOut {
    row.iter()
        .find(|(column, _)| column == name)
        .map(|(_, value)| value)
        .unwrap_or_else(|| panic!("missing column {name}: {row:?}"))
}

// ============================================================================
// Case bodies — transport-agnostic. Each takes a connected `Reddb` and asserts
// the spec §12 contract. Collection / table / key names are unique per case so
// the suite can replay every case against one shared client-transport server.
// ============================================================================

// ---------------------------------------------------------------- generic.*

async fn case_generic_query_quoted_identifiers(db: &Reddb) {
    db.query(r#"CREATE TABLE "select" ("key name" INT, "text value" TEXT)"#)
        .await
        .expect("quoted schema");
    db.execute_with(
        r#"INSERT INTO "select" ("key name", "text value") VALUES ($1,$2)"#,
        (1i64, "hello"),
    )
    .await
    .expect("bound values");
    let result = db
        .query_with(
            r#"SELECT "text value" FROM "select" WHERE "key name"=$1"#,
            (1i64,),
        )
        .await
        .expect("quoted query");
    assert_eq!(
        field(&result.rows[0], "text value"),
        &ValueOut::String("hello".into())
    );
}

async fn case_generic_query_no_params(db: &Reddb) {
    db.query("CREATE TABLE generic_q (id INTEGER, name TEXT)")
        .await
        .expect("create");
    db.query("INSERT INTO generic_q (id, name) VALUES (1, 'a')")
        .await
        .expect("insert");
    let r = db
        .query("SELECT id, name FROM generic_q")
        .await
        .expect("select");
    assert_eq!(r.rows.len(), 1);
    assert_eq!(field(&r.rows[0], "name"), &ValueOut::String("a".into()));
}

async fn case_generic_query_with_params(db: &Reddb) {
    db.query("CREATE TABLE generic_p (id INTEGER, name TEXT)")
        .await
        .expect("create");
    db.execute_with(
        "INSERT INTO generic_p (id, name) VALUES ($1, $2)",
        (42i64, "alice"),
    )
    .await
    .expect("insert with");
    let r = db
        .query_with("SELECT name FROM generic_p WHERE id = $1", (42i64,))
        .await
        .expect("select with");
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
        .expect("insert");
    assert_eq!(r.affected, 1, "InsertResult.affected must be 1");
    let rid = r.rid.expect("InsertResult.rid must be present");
    assert!(!rid.is_empty(), "InsertResult.rid must be non-empty");
}

async fn case_generic_bulk_insert_rids(db: &Reddb) {
    // Empty is a no-op (spec §3.4 v1.0).
    let empty = db.bulk_insert("generic_bulk", &[]).await.expect("empty");
    assert_eq!(empty.affected, 0);
    assert!(empty.rids.is_empty());

    bulk_insert_three_rows(db).await;
}

async fn bulk_insert_three_rows(db: &Reddb) {
    // Non-empty preserves order and length.
    let payloads = vec![
        JsonValue::object([("idx", JsonValue::number(0.0))]),
        JsonValue::object([("idx", JsonValue::number(1.0))]),
        JsonValue::object([("idx", JsonValue::number(2.0))]),
    ];
    let r = db
        .bulk_insert("generic_bulk", &payloads)
        .await
        .expect("bulk");
    assert_eq!(r.affected, 3);
    assert_eq!(r.rids.len(), 3);
    // Rids are unique.
    let mut s = r.rids.clone();
    s.sort();
    s.dedup();
    assert_eq!(s.len(), 3, "rids must be unique");
}

async fn case_generic_delete(db: &Reddb) {
    let ins = db
        .insert(
            "generic_del",
            &JsonValue::object([("name", JsonValue::string("k"))]),
        )
        .await
        .expect("insert");
    let rid = ins.rid.expect("rid present");
    let n = db.delete("generic_del", &rid).await.expect("delete");
    assert_eq!(n, 1, "delete must report 1 affected for an existing rid");
}

// -------------------------------------------------------------- documents.*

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
        .expect("insert");
    assert!(!inserted.rid.is_empty());

    let fetched = docs.get("events", &inserted.rid).await.expect("get");
    assert_eq!(fetched.rid, inserted.rid);
    assert_eq!(
        field(&fetched.fields, "event_type"),
        &ValueOut::String("login".into())
    );

    let listed = docs.list("events", ListOptions::new()).await.expect("list");
    assert!(!listed.items.is_empty());

    let patched = docs
        .patch(
            "events",
            &inserted.rid,
            &JsonValue::object([("attempts", JsonValue::number(3.0))]),
        )
        .await
        .expect("patch");
    // Unrelated fields must survive a top-level merge patch.
    assert_eq!(
        field(&patched.fields, "event_type"),
        &ValueOut::String("login".into()),
        "patch must preserve unrelated fields"
    );

    let del = docs.delete("events", &inserted.rid).await.expect("delete");
    assert_eq!(del.affected, 1);
    assert!(del.deleted);
}

async fn case_documents_delete_missing_no_error(db: &Reddb) {
    // Force the collection to exist by inserting + deleting first.
    let ins = db
        .documents()
        .insert(
            "events_missing",
            &JsonValue::object([("k", JsonValue::string("v"))]),
        )
        .await
        .expect("insert");
    db.documents()
        .delete("events_missing", &ins.rid)
        .await
        .expect("first delete");
    // Now delete a definitely-absent rid: must NOT error.
    let r = db
        .documents()
        .delete("events_missing", "rid_that_does_not_exist")
        .await
        .expect("delete missing must not error");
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
        .expect("insert");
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

// --------------------------------------------------------------------- kv.*

async fn case_kv_exact_key_round_trip(db: &Reddb) {
    let kv = db.kv_collection("conf_kv");
    let key = "characters:hansel";

    kv.set(key, JsonValue::string("witch")).await.expect("set");
    let got = kv.get(key).await.expect("get").expect("present");
    assert_eq!(got.key, key, "key must round trip without normalisation");
    assert_eq!(got.value, ValueOut::String("witch".into()));
}

async fn case_kv_missing_get_returns_none(db: &Reddb) {
    let kv = db.kv_collection("conf_kv_missing");
    // Touch the collection so it exists.
    kv.set("seed", JsonValue::string("v")).await.expect("seed");
    let got = kv
        .get("never:set")
        .await
        .expect("missing get must not error");
    assert!(
        got.is_none(),
        "kv.get on missing key must return None, not NOT_FOUND"
    );
}

async fn case_kv_delete_returns_envelope(db: &Reddb) {
    let kv = db.kv_collection("conf_kv_del");
    kv.set("k", JsonValue::string("v")).await.expect("set");
    let r = kv.delete("k").await.expect("delete");
    assert_eq!(r.affected, 1);
    assert!(r.deleted);
    // Second delete of the same key is not an error.
    let r2 = kv.delete("k").await.expect("delete missing must not error");
    assert_eq!(r2.affected, 0);
    assert!(!r2.deleted);
}

// ----------------------------------------------------------------- queues.*

async fn case_queues_fifo_peek_pop_len(db: &Reddb) {
    let q = db.queue();
    q.create("conf_q").await.expect("create");
    q.push(
        "conf_q",
        &JsonValue::object([("n", JsonValue::number(1.0))]),
        QueuePushOptions::new(),
    )
    .await
    .expect("push 1");
    q.push(
        "conf_q",
        &JsonValue::object([("n", JsonValue::number(2.0))]),
        QueuePushOptions::new(),
    )
    .await
    .expect("push 2");

    assert_eq!(q.len("conf_q").await.expect("len"), 2);

    let peeked = q.peek("conf_q", Some(1)).await.expect("peek");
    assert_eq!(peeked.items.len(), 1, "peek 1 must return one item");
    // peek must not decrement length.
    assert_eq!(q.len("conf_q").await.expect("len after peek"), 2);

    let popped = q.pop("conf_q").await.expect("pop");
    assert_eq!(popped.items.len(), 1);
    assert_eq!(q.len("conf_q").await.expect("len after pop"), 1);
}

async fn case_queues_empty_pop_returns_empty(db: &Reddb) {
    let q = db.queue();
    q.create("conf_q_empty").await.expect("create");
    let r = q
        .pop("conf_q_empty")
        .await
        .expect("pop on empty must not error");
    assert!(
        r.items.is_empty(),
        "empty pop must return empty items, NOT raise"
    );
}

async fn case_queues_purge_resets_len(db: &Reddb) {
    let q = db.queue();
    q.create("conf_q_purge").await.expect("create");
    for i in 0..3 {
        q.push(
            "conf_q_purge",
            &JsonValue::object([("i", JsonValue::number(i as f64))]),
            QueuePushOptions::new(),
        )
        .await
        .expect("push");
    }
    assert_eq!(q.len("conf_q_purge").await.expect("len"), 3);
    q.purge("conf_q_purge").await.expect("purge");
    assert_eq!(q.len("conf_q_purge").await.expect("len after purge"), 0);
}

async fn case_queues_push_key_dedup_and_combined(db: &Reddb) {
    let q = db.queue();
    q.create("conf_q_push_ids").await.expect("create");

    q.push(
        "conf_q_push_ids",
        &JsonValue::string("keyed"),
        QueuePushOptions::new().key("account-a"),
    )
    .await
    .expect("keyed push");
    let keyed = db
        .query("SELECT payload, key FROM QUEUE conf_q_push_ids")
        .await
        .expect("inspect keyed push");
    assert_eq!(
        field(&keyed.rows[0], "payload"),
        &ValueOut::String("keyed".into())
    );
    assert_eq!(
        field(&keyed.rows[0], "key"),
        &ValueOut::String("account-a".into())
    );

    q.create("conf_q_push_dedup").await.expect("create dedup");
    db.query("ALTER QUEUE conf_q_push_dedup SET DEDUP_WINDOW 1 min")
        .await
        .expect("set dedup window");
    let first = q
        .push(
            "conf_q_push_dedup",
            &JsonValue::string("first"),
            QueuePushOptions::new().dedup("retry-1"),
        )
        .await
        .expect("first dedup push");
    let duplicate = q
        .push(
            "conf_q_push_dedup",
            &JsonValue::string("duplicate"),
            QueuePushOptions::new().dedup("retry-1"),
        )
        .await
        .expect("duplicate dedup push");
    assert_eq!(
        field(&first.rows[0], "message_id"),
        field(&duplicate.rows[0], "message_id")
    );
    assert_eq!(q.len("conf_q_push_dedup").await.expect("dedup len"), 1);

    q.push(
        "conf_q_push_ids",
        &JsonValue::string("combined"),
        QueuePushOptions::new().key("account-b").dedup("retry-2"),
    )
    .await
    .expect("combined push");
    let combined = db
        .query("SELECT payload, key FROM QUEUE conf_q_push_ids WHERE payload = 'combined'")
        .await
        .expect("inspect combined push");
    assert_eq!(
        field(&combined.rows[0], "key"),
        &ValueOut::String("account-b".into())
    );
}

async fn case_queues_push_key_rejects_delay(db: &Reddb) {
    let q = db.queue();
    q.create("conf_q_push_key_delay").await.expect("create");
    let err = q
        .push(
            "conf_q_push_key_delay",
            &JsonValue::string("delayed"),
            QueuePushOptions::new().key("account-a").delay("1s"),
        )
        .await
        .expect_err("key plus delay must fail client-side");
    assert_eq!(err.code, ErrorCode::InvalidArgument);
    assert!(
        err.message
            .contains("QUEUE PUSH KEY cannot be combined with DELAY / AVAILABLE AT"),
        "unexpected error: {err:?}"
    );
}

// --------------------------------------------------------------------- tx.*

async fn case_tx_commit_persists(db: &Reddb) {
    db.query("CREATE TABLE conf_tx_commit (name TEXT)")
        .await
        .expect("create");
    db.begin().await.expect("begin");
    db.query("INSERT INTO conf_tx_commit (name) VALUES ('keep')")
        .await
        .expect("insert");
    db.commit().await.expect("commit");
    let r = db
        .query("SELECT name FROM conf_tx_commit WHERE name = 'keep'")
        .await
        .expect("select");
    assert_eq!(r.rows.len(), 1, "commit must persist the row");
}

async fn case_tx_rollback_discards(db: &Reddb) {
    db.query("CREATE TABLE conf_tx_rb (name TEXT)")
        .await
        .expect("create");
    db.begin().await.expect("begin");
    db.query("INSERT INTO conf_tx_rb (name) VALUES ('drop')")
        .await
        .expect("insert");
    db.rollback().await.expect("rollback");
    let r = db
        .query("SELECT name FROM conf_tx_rb WHERE name = 'drop'")
        .await
        .expect("select");
    assert!(r.rows.is_empty(), "rollback must discard the row");
}

// ----------------------------------------------------------------- errors.*

async fn case_errors_invalid_argument_empty_sql(db: &Reddb) {
    // Spec §3.1 — empty SQL must reject with INVALID_ARGUMENT before the
    // request is sent. The guard lives on `Reddb::query`, so it fires for
    // every transport identically.
    let err = db.query("").await.expect_err("empty SQL must reject");
    assert_eq!(err.code, ErrorCode::InvalidArgument);
    let err_ws = db
        .query("   \n\t ")
        .await
        .expect_err("whitespace-only SQL must reject");
    assert_eq!(err_ws.code, ErrorCode::InvalidArgument);
}

async fn case_errors_not_found_document_get(db: &Reddb) {
    // Touch the collection so the SELECT doesn't fail with QueryError on a
    // missing table — we want to isolate the NOT_FOUND on a missing rid.
    let ins = db
        .documents()
        .insert(
            "errors_nf",
            &JsonValue::object([("k", JsonValue::string("v"))]),
        )
        .await
        .expect("insert");
    db.documents()
        .delete("errors_nf", &ins.rid)
        .await
        .expect("delete to clear");
    let err = db
        .documents()
        .get("errors_nf", "rid_definitely_missing")
        .await
        .expect_err("get of missing rid must error");
    assert_eq!(err.code, ErrorCode::NotFound);
}

// ------------------------- wire.* (provisional: SQL-only namespaces) -------
//
// Spec §§8–11: vectors / graph / time-series / probabilistic have no
// first-class helpers in v1.0. These cases pin the wire-level SQL surface
// every driver MUST be able to reach via `db.query()`. The exact SQL nouns
// are owned by the engine (the spec's snippets are illustrative); the case
// asserts the round trip reaches the engine and returns a usable envelope.

async fn case_wire_vectors_sql_round_trip(db: &Reddb) {
    // Insert auto-creates the vector collection; literal-vector search needs
    // no embedding provider, so this runs offline.
    db.query("INSERT INTO conf_vec VECTOR (dense, content) VALUES ([1.0, 0.0], 'match-a')")
        .await
        .expect("insert vector a");
    db.query("INSERT INTO conf_vec VECTOR (dense, content) VALUES ([0.0, 1.0], 'match-b')")
        .await
        .expect("insert vector b");
    let r = db
        .query("VECTOR SEARCH conf_vec SIMILAR TO [1.0, 0.0] LIMIT 1")
        .await
        .expect("vector search");
    assert_eq!(r.rows.len(), 1, "top-1 vector search must return one row");
    assert_eq!(
        field(&r.rows[0], "content"),
        &ValueOut::String("match-a".into()),
        "nearest vector must be the co-linear one"
    );
}

async fn case_wire_graph_sql_round_trip(db: &Reddb) {
    db.query("INSERT INTO conf_graph NODE (label, name) VALUES ('alice', 'Alice')")
        .await
        .expect("insert node alice");
    db.query("INSERT INTO conf_graph NODE (label, name) VALUES ('bob', 'Bob')")
        .await
        .expect("insert node bob");
    db.query(
        "INSERT INTO conf_graph EDGE (label, from_rid, to_rid) VALUES ('knows', 'alice', 'bob')",
    )
    .await
    .expect("insert edge");
    // `WITH EXPAND GRAPH` must reach the engine and return the base row plus
    // any expanded neighbours without a parse error.
    let r = db
        .query("SELECT * FROM conf_graph WHERE label = 'alice' WITH EXPAND GRAPH DEPTH 1")
        .await
        .expect("expand graph");
    assert!(
        !r.rows.is_empty(),
        "WITH EXPAND GRAPH must return at least the anchor row"
    );
}

async fn case_wire_timeseries_sql_round_trip(db: &Reddb) {
    db.query("CREATE TIMESERIES conf_ts RETENTION 7 d")
        .await
        .expect("create timeseries");
    db.query(
        "INSERT INTO conf_ts (metric, value, tags, timestamp) \
         VALUES ('cpu.idle', 94.8, {host: 'srv1'}, 1704067200000000000)",
    )
    .await
    .expect("insert point");
    let r = db
        .query("SELECT metric, value, timestamp FROM conf_ts WHERE metric = 'cpu.idle'")
        .await
        .expect("select point");
    assert_eq!(r.rows.len(), 1, "time-series point must round trip");
    assert_eq!(
        field(&r.rows[0], "metric"),
        &ValueOut::String("cpu.idle".into())
    );
}

async fn case_wire_probabilistic_hll_round_trip(db: &Reddb) {
    db.query("CREATE HLL conf_visitors")
        .await
        .expect("create hll");
    db.query("HLL ADD conf_visitors 'alice' 'bob' 'alice'")
        .await
        .expect("hll add");
    let r = db
        .query("HLL COUNT conf_visitors")
        .await
        .expect("hll count");
    assert!(!r.rows.is_empty(), "HLL COUNT must return a row");
    // Engine column is `count` today; some drivers project to `cardinality`.
    // Accept either so the harness pins the value contract, not the column
    // name (which the wire SQL surface owns).
    let count_col = r.rows[0]
        .iter()
        .find(|(c, _)| c == "count" || c == "cardinality")
        .map(|(_, v)| v)
        .expect("HLL COUNT must return a count/cardinality column");
    match count_col {
        ValueOut::Integer(n) => assert!(*n >= 1, "count must be at least 1"),
        ValueOut::Float(n) => assert!(*n >= 1.0, "count must be at least 1"),
        other => panic!("HLL COUNT must be numeric, got {other:?}"),
    }
}

// ============================================================================
// One canonical case list, expanded once per transport below.
// ============================================================================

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

// ============================================================================
// Embedded transport — `memory://`. One test per spec §12 case ID.
// ============================================================================

macro_rules! embedded_case {
    ($name:ident) => {
        #[tokio::test]
        async fn $name() {
            let db = Reddb::connect("memory://")
                .await
                .expect("connect memory://");
            super::$name(&db).await;
        }
    };
}

mod embedded {
    use super::Reddb;

    conformance_cases!(embedded_case);
}

// ============================================================================
// RedWire transport — `red://`. One live-server test per spec §12 case ID.
// ============================================================================

#[cfg(feature = "redwire")]
mod redwire {
    use super::*;
    use std::net::TcpListener;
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

    /// The calls that send rows in their own request format, without SQL.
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
            assert_eq!(stored.rows.len(), count, "{sql}");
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
            assert!(
                bin.is_file(),
                "RedWire conformance requires the red binary at {}; run cargo build --bin red or set RED_BIN",
                bin.display()
            );

            let port = pick_free_port().expect("pick port");
            let data_dir = tempfile::Builder::new()
                .prefix("reddb-test-rust-conformance-")
                .tempdir()
                .expect("scratch dir");
            let mut server = Command::new(&bin)
                .arg("server")
                .arg(bind)
                .arg(format!("127.0.0.1:{port}"))
                .arg("--path")
                .arg(data_dir.path().join("data.db"))
                .stdout(Stdio::null())
                .stderr(Stdio::inherit())
                .spawn()
                .expect("spawn red server");
            let db = match wait_for_connection(scheme, port, &mut server).await {
                Ok(db) => db,
                Err(error) => {
                    let _ = server.kill();
                    let _ = server.wait();
                    panic!("connect to RedWire conformance server: {error}");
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

        let test_binary = std::env::current_exe().expect("resolve conformance test binary");
        // How deep the test is below `target/<profile>` depends on the Cargo version.
        let name = format!("red{}", std::env::consts::EXE_SUFFIX);
        test_binary
            .ancestors()
            .skip(1)
            .map(|folder| folder.join(&name))
            .find(|path| path.is_file())
            .unwrap_or_else(|| PathBuf::from(name))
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

    fn pick_free_port() -> std::io::Result<u16> {
        let listener = TcpListener::bind("127.0.0.1:0")?;
        let port = listener.local_addr()?.port();
        drop(listener);
        Ok(port)
    }
}
