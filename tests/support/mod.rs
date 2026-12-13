use std::collections::BTreeMap;
use std::ops::Deref;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use tempfile::TempDir;

// ---------------------------------------------------------------------------
// Auto-cleaning temp helpers
// ---------------------------------------------------------------------------

/// An auto-cleaning temporary directory guard.  Derefs to `&Path`.  Removed on
/// drop, including on panic.  The directory already exists when returned.
pub struct TempDataDir {
    inner: TempDir,
}

impl TempDataDir {
    pub fn path(&self) -> &Path {
        self.inner.path()
    }

    pub fn join<P: AsRef<Path>>(&self, child: P) -> PathBuf {
        self.inner.path().join(child)
    }
}

impl Deref for TempDataDir {
    type Target = Path;
    fn deref(&self) -> &Path {
        self.inner.path()
    }
}

impl AsRef<Path> for TempDataDir {
    fn as_ref(&self) -> &Path {
        self.inner.path()
    }
}

// Lets `&TempDataDir` satisfy `Into<PathBuf>` (via the std blanket
// `From<&T> for PathBuf where T: AsRef<OsStr>`) and `Command::arg`.
impl AsRef<std::ffi::OsStr> for TempDataDir {
    fn as_ref(&self) -> &std::ffi::OsStr {
        self.inner.path().as_os_str()
    }
}

/// An auto-cleaning `.rdb` file path guard inside a private temp directory.
/// Derefs to `&Path`.  The parent directory (and the path itself if created)
/// are removed on drop.
pub struct TempDbFile {
    _dir: TempDir,
    path: PathBuf,
}

impl TempDbFile {
    pub fn path(&self) -> &Path {
        &self.path
    }
}

impl Deref for TempDbFile {
    type Target = Path;
    fn deref(&self) -> &Path {
        &self.path
    }
}

impl AsRef<Path> for TempDbFile {
    fn as_ref(&self) -> &Path {
        &self.path
    }
}

// Lets `&TempDbFile` satisfy `Into<PathBuf>` (via the std blanket
// `From<&T> for PathBuf where T: AsRef<OsStr>`) and `Command::arg`, so
// `RedDBOptions::persistent(&db_file)` and CLI subprocess args work.
impl AsRef<std::ffi::OsStr> for TempDbFile {
    fn as_ref(&self) -> &std::ffi::OsStr {
        self.path.as_os_str()
    }
}

/// Return an auto-cleaning temporary directory.  The directory already exists.
pub fn temp_data_dir(tag: &str) -> TempDataDir {
    let inner = tempfile::Builder::new()
        .prefix(&format!("reddb-{tag}-"))
        .tempdir()
        .unwrap_or_else(|err| panic!("failed to create temp dir for tag '{tag}': {err}"));
    TempDataDir { inner }
}

/// Return an auto-cleaning `.rdb` file path inside a private temp directory.
pub fn temp_db_file(tag: &str) -> TempDbFile {
    let dir = tempfile::Builder::new()
        .prefix(&format!("reddb-{tag}-"))
        .tempdir()
        .unwrap_or_else(|err| panic!("failed to create temp dir for tag '{tag}': {err}"));
    let path = dir.path().join("data.rdb");
    TempDbFile { _dir: dir, path }
}

/// Return an auto-cleaning persistent runtime and the guard that owns its
/// parent temp directory.
pub fn persistent_runtime(tag: &str) -> (TempDbFile, RedDBRuntime) {
    let path = temp_db_file(tag);
    let runtime = RedDBRuntime::with_options(RedDBOptions::persistent(path.path()))
        .unwrap_or_else(|err| panic!("failed to open persistent runtime for '{tag}': {err:?}"));
    (path, runtime)
}

/// Persistent test runtime that keeps the temp-db guard alive for as long as
/// the runtime is in scope.
pub struct PersistentRuntime {
    _db: TempDbFile,
    runtime: RedDBRuntime,
}

impl PersistentRuntime {
    pub fn runtime(&self) -> &RedDBRuntime {
        &self.runtime
    }

    pub fn clone_runtime(&self) -> RedDBRuntime {
        self.runtime.clone()
    }
}

impl Deref for PersistentRuntime {
    type Target = RedDBRuntime;

    fn deref(&self) -> &RedDBRuntime {
        &self.runtime
    }
}

pub fn persistent_test_runtime(tag: &str) -> PersistentRuntime {
    let (_db, runtime) = persistent_runtime(tag);
    PersistentRuntime { _db, runtime }
}

pub mod mock_ai_provider;
pub mod prometheus;

use reddb::api::REDDB_FORMAT_VERSION;
use reddb::application::{
    CreateDocumentInput, CreateEdgeInput, CreateKvInput, CreateNodeInput, CreateRowInput,
    CreateTableColumnInput, CreateTableInput, CreateTimeSeriesInput, CreateTimeSeriesPointInput,
    CreateVectorInput, EntityUseCases, ExecuteQueryInput, NativeUseCases, SchemaUseCases,
};
use reddb::json::{from_slice as json_from_slice, json, Value as JsonValue};
use reddb::replication::cdc::{change_record_from_entity, ChangeOperation, ChangeRecord};
use reddb::storage::query::UnifiedRecord;
use reddb::storage::{
    EntityData, EntityId, EntityKind, RowData, StorageDeployPreset, UnifiedEntity,
};
use reddb::{HealthState, RedDBOptions, RedDBRuntime};
use reddb_types::Value;

const ACCOUNTS_TTL_MS: u64 = 86_400_000;
const METRICS_RETENTION_MS: u64 = 7 * 86_400_000;
const FIVE_MINUTES_NS: u64 = 300_000_000_000;

#[derive(Debug)]
pub struct TestDb {
    dir: TempDir,
    path: PathBuf,
}

impl TestDb {
    pub fn new() -> Self {
        let dir = tempfile::Builder::new()
            .prefix("reddb-test-db-")
            .tempdir()
            .expect("temp test db dir");
        let path = dir.path().join("data.rdb");
        Self { dir, path }
    }

    pub fn dir(&self) -> &Path {
        self.dir.path()
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn open_runtime(&self) -> RedDBRuntime {
        RedDBRuntime::with_options(RedDBOptions::persistent(&self.path)).unwrap_or_else(|err| {
            panic!(
                "failed to open persistent runtime at {}: {err:?}",
                self.path.display()
            )
        })
    }

    pub fn into_parts(self) -> (TempDir, PathBuf) {
        (self.dir, self.path)
    }
}

impl Default for TestDb {
    fn default() -> Self {
        Self::new()
    }
}

pub fn temp_db() -> (TempDir, PathBuf) {
    TestDb::new().into_parts()
}

/// A persistent `.rdb` path inside a private auto-cleaning temp directory.
///
/// The directory (and every engine artifact written beside `data.rdb`:
/// `data.rdb.red/`, `-uwal`, lease, manifest, …) is removed when the guard
/// drops, including on panic — so a failing test can never leak temp residue.
#[derive(Debug)]
pub struct PersistentDbPath {
    _dir: TempDir,
    base: PathBuf,
}

impl PersistentDbPath {
    pub fn new(prefix: &str) -> Self {
        let dir = tempfile::Builder::new()
            .prefix(&format!("reddb-{prefix}-"))
            .tempdir()
            .unwrap_or_else(|err| panic!("failed to create temp dir for '{prefix}': {err}"));
        let base = dir.path().join("data.rdb");
        Self { _dir: dir, base }
    }

    pub fn open_runtime(&self) -> RedDBRuntime {
        let path = self.path_string();
        let options = RedDBOptions::persistent(&path)
            .with_storage_profile(StorageDeployPreset::Serverless.selection())
            .unwrap_or_else(|err| panic!("serverless storage profile should be valid: {err}"));
        RedDBRuntime::with_options(options)
            .unwrap_or_else(|err| panic!("failed to open persistent runtime at {path}: {err:?}"))
    }

    fn path_string(&self) -> String {
        self.base.to_string_lossy().to_string()
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct LogicalSnapshot {
    pub accounts: Vec<BTreeMap<String, String>>,
    pub docs: Vec<String>,
    pub settings: Vec<(String, String)>,
    pub graph_nodes: Vec<GraphNodeSnapshot>,
    pub graph_edges: Vec<GraphEdgeSnapshot>,
    pub vectors: Vec<VectorSnapshot>,
    pub metrics: Vec<TimeSeriesPointSnapshot>,
    pub queue_messages: Vec<QueueMessageSnapshot>,
    pub queue_meta: Vec<BTreeMap<String, String>>,
    pub timeseries_meta: Vec<BTreeMap<String, String>>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct GraphNodeSnapshot {
    pub label: String,
    pub node_type: String,
    pub properties: BTreeMap<String, String>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct GraphEdgeSnapshot {
    pub label: String,
    pub from_label: String,
    pub to_label: String,
    pub weight: f64,
    pub properties: BTreeMap<String, String>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct VectorSnapshot {
    pub content: Option<String>,
    pub dense: Vec<f32>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct TimeSeriesPointSnapshot {
    pub metric: String,
    pub timestamp_ns: u64,
    pub value: f64,
    pub tags: BTreeMap<String, String>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct QueueMessageSnapshot {
    pub queue: String,
    pub position: u64,
    pub payload: String,
    pub priority: Option<i32>,
    pub attempts: u32,
    pub max_attempts: u32,
    pub acked: bool,
}

pub fn build_sql_fixture(rt: &RedDBRuntime) {
    for sql in [
        "CREATE TABLE accounts (id TEXT PRIMARY KEY, username TEXT UNIQUE, status TEXT NOT NULL DEFAULT = 'active', tier TEXT DEFAULT = 'basic', score FLOAT) WITH TTL 24 h WITH CONTEXT INDEX ON (username, status) WITH timestamps = true",
        "INSERT INTO accounts (id, username, status, score) VALUES ('u1', 'alice', 'active', 91.5)",
        "INSERT INTO accounts (id, username, status, tier, score) VALUES ('u2', 'bob', 'suspended', 'enterprise', 72.0)",
        "INSERT INTO accounts (id, username, status, tier, score) VALUES ('u3', 'carol', 'active', 'pro', 88.25)",
        "INSERT INTO docs DOCUMENT VALUES ({\"category\":\"ops\",\"slug\":\"guide\",\"title\":\"Guide\"})",
        "INSERT INTO docs DOCUMENT VALUES ({\"category\":\"db\",\"slug\":\"runbook\",\"title\":\"Runbook\"})",
        "INSERT INTO settings KV (key, value) VALUES ('feature_flag', true)",
        "INSERT INTO settings KV (key, value) VALUES ('max_retries', 3)",
        "CREATE QUEUE tasks WITH DLQ failed_tasks MAX_ATTEMPTS 3",
        "QUEUE GROUP CREATE tasks workers",
        "QUEUE PUSH tasks 'job-1'",
        "QUEUE PUSH tasks 'job-2'",
        "INSERT INTO network NODE (label, node_type, role) VALUES ('gateway', 'Host', 'gateway')",
        "INSERT INTO network NODE (label, node_type, role) VALUES ('app', 'Host', 'application')",
        "INSERT INTO network NODE (label, node_type, role) VALUES ('db', 'Host', 'database')",
    ] {
        exec(rt, sql);
    }

    let gateway = graph_node_id(rt, "network", "gateway");
    let app = graph_node_id(rt, "network", "app");
    let db = graph_node_id(rt, "network", "db");
    for (from, to, weight) in [
        (&gateway, &app, 1.0),
        (&app, &db, 1.0),
        (&gateway, &db, 5.0),
    ] {
        exec(
            rt,
            &format!("INSERT INTO network EDGE (label, from, to, weight) VALUES ('connects', {from}, {to}, {weight:.1})"),
        );
    }

    for sql in [
        "INSERT INTO embeddings VECTOR (dense, content) VALUES ([1.0, 0.0], 'gateway guide')",
        "INSERT INTO embeddings VECTOR (dense, content) VALUES ([0.0, 1.0], 'database manual')",
        "INSERT INTO embeddings VECTOR (dense, content) VALUES ([0.5, 0.5], 'shared note')",
        "CREATE TIMESERIES metrics RETENTION 7 d CHUNK_SIZE 64 DOWNSAMPLE 1h:5m:avg",
        "INSERT INTO metrics (metric, value, tags, timestamp) VALUES ('cpu.usage', 10.0, '{\"host\":\"srv-a\",\"region\":\"sa\"}', 0)",
        "INSERT INTO metrics (metric, value, tags, timestamp) VALUES ('cpu.usage', 20.0, '{\"host\":\"srv-a\",\"region\":\"sa\"}', 60000000000)",
        "INSERT INTO metrics (metric, value, tags, timestamp) VALUES ('cpu.usage', 30.0, '{\"host\":\"srv-b\",\"region\":\"sa\"}', 300000000000)",
        "CREATE TABLE auth_accounts (username TEXT PRIMARY KEY, pw PASSWORD)",
        "INSERT INTO auth_accounts (username, pw) VALUES ('alice', PASSWORD('MyP@ss123'))",
    ] {
        exec(rt, sql);
    }
}

pub fn logical_insert_record(
    collection: &str,
    lsn: u64,
    timestamp: u64,
    payload: &[u8],
) -> ChangeRecord {
    let mut entity = UnifiedEntity::new(
        EntityId::new(lsn),
        EntityKind::TableRow {
            table: Arc::from(collection),
            row_id: lsn,
        },
        EntityData::Row(RowData::with_names(
            vec![Value::UnsignedInteger(lsn), Value::Blob(payload.to_vec())],
            vec!["id".to_string(), "payload".to_string()],
        )),
    );
    entity.created_at = timestamp;
    entity.updated_at = timestamp;
    entity.sequence_id = lsn;
    change_record_from_entity(
        lsn,
        timestamp,
        ChangeOperation::Insert,
        collection,
        "row",
        &entity,
        REDDB_FORMAT_VERSION,
        None,
    )
}

pub fn build_api_fixture(rt: &RedDBRuntime) {
    let schema = SchemaUseCases::new(rt);
    let entity = EntityUseCases::new(rt);
    let col =
        |name: &str, data_type: &str, primary_key, unique, not_null, default: Option<&str>| {
            CreateTableColumnInput {
                name: name.into(),
                data_type: data_type.into(),
                not_null,
                default: default.map(Into::into),
                compress: None,
                unique,
                primary_key,
                enum_variants: Vec::new(),
                array_element: None,
                decimal_precision: None,
            }
        };

    schema
        .create_table(CreateTableInput {
            name: "accounts".into(),
            columns: vec![
                col("id", "TEXT", true, false, false, None),
                col("username", "TEXT", false, true, false, None),
                col("status", "TEXT", false, false, true, Some("active")),
                col("tier", "TEXT", false, false, false, Some("basic")),
                col("score", "FLOAT", false, false, false, None),
            ],
            if_not_exists: false,
            default_ttl_ms: Some(ACCOUNTS_TTL_MS),
            context_index_fields: vec!["username".into(), "status".into()],
            timestamps: true,
            partition_by: None,
            tenant_by: None,
            append_only: false,
        })
        .expect("api create_table accounts should succeed");

    for (label, fields) in [
        (
            "alice",
            vec![
                ("id", Value::text("u1")),
                ("username", Value::text("alice")),
                ("status", Value::text("active")),
                ("score", Value::Float(91.5)),
            ],
        ),
        (
            "bob",
            vec![
                ("id", Value::text("u2")),
                ("username", Value::text("bob")),
                ("status", Value::text("suspended")),
                ("tier", Value::text("enterprise")),
                ("score", Value::Float(72.0)),
            ],
        ),
        (
            "carol",
            vec![
                ("id", Value::text("u3")),
                ("username", Value::text("carol")),
                ("status", Value::text("active")),
                ("tier", Value::text("pro")),
                ("score", Value::Float(88.25)),
            ],
        ),
    ] {
        entity
            .create_row(CreateRowInput {
                collection: "accounts".into(),
                fields: fields.into_iter().map(|(k, v)| (k.into(), v)).collect(),
                metadata: vec![],
                node_links: vec![],
                vector_links: vec![],
            })
            .unwrap_or_else(|e| panic!("api row {label} should succeed: {e:?}"));
    }

    for (category, slug, title) in [("ops", "guide", "Guide"), ("db", "runbook", "Runbook")] {
        entity
            .create_document(CreateDocumentInput {
                collection: "docs".into(),
                body: json!({ "category": category, "slug": slug, "title": title }),
                metadata: vec![],
                node_links: vec![],
                vector_links: vec![],
            })
            .unwrap_or_else(|e| panic!("api document {slug} should succeed: {e:?}"));
    }

    for (key, value) in [
        ("feature_flag", Value::Boolean(true)),
        ("max_retries", Value::Integer(3)),
    ] {
        entity
            .create_kv(CreateKvInput {
                collection: "settings".into(),
                key: key.into(),
                value,
                metadata: vec![],
            })
            .unwrap_or_else(|e| panic!("api kv {key} should succeed: {e:?}"));
    }

    for sql in [
        "CREATE QUEUE tasks WITH DLQ failed_tasks MAX_ATTEMPTS 3",
        "QUEUE GROUP CREATE tasks workers",
        "QUEUE PUSH tasks 'job-1'",
        "QUEUE PUSH tasks 'job-2'",
    ] {
        exec(rt, sql);
    }

    let mk_node = |label: &str, role: &str| {
        entity
            .create_node(CreateNodeInput {
                collection: "network".into(),
                label: label.into(),
                node_type: Some("Host".into()),
                properties: vec![("role".into(), Value::text(role))],
                metadata: vec![],
                embeddings: vec![],
                table_links: vec![],
                node_links: vec![],
            })
            .unwrap_or_else(|e| panic!("api graph node {label} should succeed: {e:?}"))
    };
    let gateway = mk_node("gateway", "gateway");
    let app = mk_node("app", "application");
    let db = mk_node("db", "database");

    for (from, to, weight) in [
        (gateway.id, app.id, 1.0),
        (app.id, db.id, 1.0),
        (gateway.id, db.id, 5.0),
    ] {
        entity
            .create_edge(CreateEdgeInput {
                collection: "network".into(),
                label: "connects".into(),
                from,
                to,
                weight: Some(weight),
                properties: vec![],
                metadata: vec![],
            })
            .expect("api graph edge should succeed");
    }

    for (dense, content) in [
        (vec![1.0, 0.0], "gateway guide"),
        (vec![0.0, 1.0], "database manual"),
        (vec![0.5, 0.5], "shared note"),
    ] {
        entity
            .create_vector(CreateVectorInput {
                collection: "embeddings".into(),
                dense,
                content: Some(content.into()),
                metadata: vec![],
                link_row: None,
                link_node: None,
            })
            .expect("api vector should succeed");
    }

    schema
        .create_timeseries(CreateTimeSeriesInput {
            name: "metrics".into(),
            retention_ms: Some(METRICS_RETENTION_MS),
            chunk_size: Some(64),
            downsample_policies: vec!["1h:5m:avg".into()],
            if_not_exists: false,
        })
        .expect("api create_timeseries should succeed");

    for (value, timestamp_ns, host) in [
        (10.0, 0, "srv-a"),
        (20.0, 60_000_000_000, "srv-a"),
        (30.0, FIVE_MINUTES_NS, "srv-b"),
    ] {
        entity
            .create_timeseries_point(CreateTimeSeriesPointInput {
                collection: "metrics".into(),
                metric: "cpu.usage".into(),
                value,
                timestamp_ns: Some(timestamp_ns),
                tags: vec![("host".into(), host.into()), ("region".into(), "sa".into())],
                metadata: vec![],
            })
            .expect("api timeseries point should succeed");
    }
}

pub fn checkpoint_and_reopen(path: &PersistentDbPath, rt: RedDBRuntime) -> RedDBRuntime {
    let native = NativeUseCases::new(&rt);
    native
        .create_snapshot()
        .expect("create_snapshot should succeed before reopen");
    native
        .checkpoint()
        .expect("checkpoint should succeed before reopen");
    drop(rt);
    std::thread::sleep(Duration::from_millis(50));
    path.open_runtime()
}

pub fn logical_snapshot(rt: &RedDBRuntime) -> LogicalSnapshot {
    if std::env::var_os("REDDB_DEBUG_PERSISTENT").is_some() {
        eprintln!("store.format_version={}", rt.db().store().format_version());
        for collection in ["embeddings", "metrics"] {
            let entities = collection_entities(rt, collection);
            eprintln!("collection={collection} entity_count={}", entities.len());
            for entity in entities {
                eprintln!("  kind={:?} data={:?}", entity.kind, entity.data);
                let from_store = rt.db().store().get(collection, entity.id);
                eprintln!("  btree={from_store:?}");
            }
        }
    }

    LogicalSnapshot {
        accounts: normalized_row_collection(rt, "accounts", &["created_at", "updated_at"]),
        docs: normalized_document_collection(rt, "docs"),
        settings: normalized_kv_collection(rt, "settings"),
        graph_nodes: normalized_graph_nodes(rt, "network"),
        graph_edges: normalized_graph_edges(rt, "network"),
        vectors: normalized_vector_collection(rt, "embeddings"),
        metrics: normalized_timeseries_collection(rt, "metrics"),
        queue_messages: normalized_queue_collection(rt, "tasks"),
        queue_meta: normalized_row_collection(rt, "red.queue.meta", &["created_at_ns"]),
        timeseries_meta: normalized_row_collection(rt, "red.timeseries.meta", &[]),
    }
}

pub fn assert_shared_query_behavior(rt: &RedDBRuntime) {
    let query = rt;

    let accounts = exec(
        &query,
        "SELECT username, tier FROM accounts WHERE status = 'active' ORDER BY username ASC",
    );
    let rows: Vec<(String, String)> = accounts
        .result
        .records
        .iter()
        .map(|record| (text(record, "username"), text(record, "tier")))
        .collect();
    assert_eq!(
        rows,
        vec![
            ("alice".to_string(), "basic".to_string()),
            ("carol".to_string(), "pro".to_string()),
        ]
    );

    let paged = exec(
        &query,
        "SELECT username FROM accounts ORDER BY username ASC LIMIT 1 OFFSET 1",
    );
    assert_eq!(text(&paged.result.records[0], "username"), "bob");

    let docs = exec(
        &query,
        "SELECT slug, title FROM docs WHERE slug = 'guide' ORDER BY slug ASC",
    );
    assert_eq!(docs.result.records.len(), 1);
    assert_eq!(text(&docs.result.records[0], "title"), "Guide");

    let settings = exec(&query, "SELECT key, value FROM settings ORDER BY key ASC");
    let settings_rows: Vec<(String, String)> = settings
        .result
        .records
        .iter()
        .map(|record| {
            (
                text(record, "key"),
                value_repr(record.get("value").unwrap()),
            )
        })
        .collect();
    assert_eq!(
        settings_rows,
        vec![
            ("feature_flag".to_string(), "true".to_string()),
            ("max_retries".to_string(), "3".to_string()),
        ]
    );

    let queue_len = exec(&query, "QUEUE LEN tasks");
    assert_eq!(uint(&queue_len.result.records[0], "len"), 2);

    let queue_peek = exec(&query, "QUEUE PEEK tasks");
    let payloads = queue_peek
        .result
        .records
        .iter()
        .map(|record| text(record, "payload"))
        .collect::<Vec<_>>();
    assert_eq!(payloads, vec!["job-1".to_string()]);

    let buckets = exec(
        &query,
        "SELECT time_bucket(5m) AS bucket, avg(value) AS avg_value, count(*) AS samples FROM metrics WHERE metric = 'cpu.usage' GROUP BY time_bucket(5m)",
    );
    let mut rows: Vec<(u64, f64, u64)> = buckets
        .result
        .records
        .iter()
        .map(|record| {
            (
                uint(record, "bucket"),
                float(record, "avg_value"),
                uint(record, "samples"),
            )
        })
        .collect();
    rows.sort_by_key(|(bucket, _, _)| *bucket);
    assert_eq!(rows, vec![(0, 15.0, 2), (FIVE_MINUTES_NS, 30.0, 1)]);

    let gateway = graph_node_id(rt, "network", "gateway");
    let db = graph_node_id(rt, "network", "db");

    let shortest = exec(
        &query,
        &format!(
            "GRAPH SHORTEST_PATH '{}' TO '{}' ALGORITHM dijkstra",
            gateway, db
        ),
    );
    assert_eq!(uint(&shortest.result.records[0], "hop_count"), 2);
    assert_eq!(float(&shortest.result.records[0], "total_weight"), 2.0);

    let neighborhood = exec(&query, &format!("GRAPH NEIGHBORHOOD '{}' DEPTH 2", gateway));
    let mut seen = neighborhood
        .result
        .records
        .iter()
        .map(|record| text(record, "label"))
        .collect::<Vec<_>>();
    seen.sort();
    assert!(seen.contains(&"app".to_string()));
    assert!(seen.contains(&"db".to_string()));

    let vectors = exec(
        &query,
        "VECTOR SEARCH embeddings SIMILAR TO [1.0, 0.0] LIMIT 1",
    );
    assert_eq!(vectors.result.records.len(), 1);
    assert_eq!(text(&vectors.result.records[0], "content"), "gateway guide");

    let meta = exec(
        &query,
        "SELECT series, retention_ms, chunk_size FROM red.timeseries.meta WHERE series = 'metrics'",
    );
    assert_eq!(meta.result.records.len(), 1);
    assert_eq!(text(&meta.result.records[0], "series"), "metrics");
    assert_eq!(
        uint(&meta.result.records[0], "retention_ms"),
        METRICS_RETENTION_MS
    );
    assert_eq!(uint(&meta.result.records[0], "chunk_size"), 64);
}

pub fn apply_end_to_end_mutations(rt: &RedDBRuntime) {
    for sql in [
        "UPDATE accounts SET tier = 'team' WHERE username = 'alice'",
        "UPDATE accounts SET status = 'active', tier = 'enterprise', score = 80.0 WHERE username = 'bob'",
        "DELETE FROM accounts WHERE username = 'carol'",
        "INSERT INTO accounts (id, username, status, tier, score) VALUES ('u4', 'dora', 'suspended', 'basic', 66.0)",
        "DELETE FROM docs WHERE slug = 'runbook'",
        "INSERT INTO docs DOCUMENT VALUES ({\"category\":\"ops\",\"slug\":\"faq\",\"title\":\"FAQ\"})",
        "DELETE FROM settings WHERE key = 'feature_flag'",
        "INSERT INTO settings KV (key, value) VALUES ('feature_flag', false)",
        "DELETE FROM settings WHERE key = 'max_retries'",
        "INSERT INTO settings KV (key, value) VALUES ('max_retries', 5)",
        "CREATE QUEUE workflow WITH DLQ workflow_failed MAX_ATTEMPTS 3 LOCK_DEADLINE_MS 1",
        "QUEUE GROUP CREATE workflow workers",
        "QUEUE PUSH workflow 'task-a'",
    ] {
        exec(rt, sql);
    }

    let delivered = exec(
        rt,
        "QUEUE READ workflow GROUP workers CONSUMER worker1 COUNT 1",
    );
    let rec = &delivered.result.records[0];
    let message_id = text(rec, "message_id");
    assert_eq!(
        text(rec, "payload"),
        "task-a",
        "workflow read should deliver the inserted payload"
    );
    assert_eq!(
        text(rec, "consumer"),
        "worker1",
        "workflow read should bind the first consumer"
    );

    std::thread::sleep(Duration::from_millis(5));
    let claimed = exec(
        rt,
        "QUEUE CLAIM workflow GROUP workers CONSUMER worker2 MIN_IDLE 0",
    );
    let crec = &claimed.result.records[0];
    assert_eq!(
        text(crec, "message_id"),
        message_id,
        "workflow claim should keep the same message id"
    );
    assert_eq!(
        text(crec, "consumer"),
        "worker2",
        "workflow claim should transfer the pending message"
    );

    exec(
        rt,
        &format!("QUEUE ACK workflow GROUP workers '{message_id}'"),
    );
    exec(
        rt,
        "INSERT INTO network NODE (label, node_type, role) VALUES ('cache', 'Host', 'cache')",
    );
    let app = graph_node_id(rt, "network", "app");
    let cache = graph_node_id(rt, "network", "cache");
    exec(rt, &format!("INSERT INTO network EDGE (label, from, to, weight) VALUES ('connects', {app}, {cache}, 0.5)"));
    for sql in [
        "INSERT INTO embeddings VECTOR (dense, content) VALUES ([0.9, 0.1], 'gateway followup')",
        "INSERT INTO metrics (metric, value, tags, timestamp) VALUES ('cpu.usage', 50.0, '{\"host\":\"srv-a\",\"region\":\"sa\"}', 600000000000)",
        "INSERT INTO metrics (metric, value, tags, timestamp) VALUES ('mem.usage', 70.0, '{\"host\":\"srv-a\",\"region\":\"sa\"}', 0)",
    ] {
        exec(rt, sql);
    }
}

pub fn assert_end_to_end_query_behavior(rt: &RedDBRuntime) {
    let query = rt;

    let active_high_score = exec(
        &query,
        "SELECT username FROM accounts WHERE status = 'active' AND score >= 80 ORDER BY username ASC",
    );
    let active_names = active_high_score
        .result
        .records
        .iter()
        .map(|record| text(record, "username"))
        .collect::<Vec<_>>();
    assert_eq!(
        active_names,
        vec!["alice".to_string(), "bob".to_string()],
        "post-mutation filtered account query should match expected rows"
    );

    let accounts = exec(
        &query,
        "SELECT username, status, tier FROM accounts ORDER BY username ASC",
    );
    let account_rows = accounts
        .result
        .records
        .iter()
        .map(|record| {
            (
                text(record, "username"),
                text(record, "status"),
                text(record, "tier"),
            )
        })
        .collect::<Vec<_>>();
    assert_eq!(
        account_rows,
        vec![
            (
                "alice".to_string(),
                "active".to_string(),
                "team".to_string(),
            ),
            (
                "bob".to_string(),
                "active".to_string(),
                "enterprise".to_string(),
            ),
            (
                "dora".to_string(),
                "suspended".to_string(),
                "basic".to_string(),
            ),
        ],
        "account rows should reflect insert/update/delete mutations"
    );

    let grouped_accounts = exec(
        &query,
        "SELECT status, count(*) AS total FROM accounts GROUP BY status ORDER BY status ASC",
    );
    let grouped_rows = grouped_accounts
        .result
        .records
        .iter()
        .map(|record| (text(record, "status"), uint(record, "total")))
        .collect::<Vec<_>>();
    assert_eq!(
        grouped_rows,
        vec![("active".to_string(), 2), ("suspended".to_string(), 1)],
        "GROUP BY over accounts should reflect the final state"
    );

    let docs = exec(&query, "SELECT slug, title FROM docs ORDER BY slug ASC");
    let doc_rows = docs
        .result
        .records
        .iter()
        .map(|record| (text(record, "slug"), text(record, "title")))
        .collect::<Vec<_>>();
    assert_eq!(
        doc_rows,
        vec![
            ("faq".to_string(), "FAQ".to_string()),
            ("guide".to_string(), "Guide".to_string()),
        ],
        "document collection should reflect delete + insert mutations"
    );

    let settings = exec(&query, "SELECT key, value FROM settings ORDER BY key ASC");
    let setting_rows = settings
        .result
        .records
        .iter()
        .map(|record| {
            (
                text(record, "key"),
                value_repr(record.get("value").expect("setting should have value")),
            )
        })
        .collect::<Vec<_>>();
    assert_eq!(
        setting_rows,
        vec![
            ("feature_flag".to_string(), "false".to_string()),
            ("max_retries".to_string(), "5".to_string()),
        ],
        "KV collection should reflect the final values"
    );

    let queue_len = exec(&query, "QUEUE LEN workflow");
    assert_eq!(
        uint(&queue_len.result.records[0], "len"),
        0,
        "workflow queue should be empty after the claimed message is acked"
    );

    let queue_pending = exec(&query, "QUEUE PENDING workflow GROUP workers");
    assert!(
        queue_pending.result.records.is_empty(),
        "workflow pending list should be empty after ack"
    );

    let metrics = exec(
        &query,
        "SELECT metric, time_bucket(5m) AS bucket, avg(value) AS avg_value, count(*) AS samples FROM metrics GROUP BY metric, time_bucket(5m) ORDER BY metric ASC, bucket ASC",
    );
    let metric_rows = metrics
        .result
        .records
        .iter()
        .map(|record| {
            (
                text(record, "metric"),
                uint(record, "bucket"),
                float(record, "avg_value"),
                uint(record, "samples"),
            )
        })
        .collect::<Vec<_>>();
    assert_eq!(
        metric_rows,
        vec![
            ("cpu.usage".to_string(), 0, 15.0, 2),
            ("cpu.usage".to_string(), FIVE_MINUTES_NS, 30.0, 1),
            ("cpu.usage".to_string(), 600_000_000_000, 50.0, 1),
            ("mem.usage".to_string(), 0, 70.0, 1),
        ],
        "time-series aggregation should reflect inserted points"
    );

    let gateway = graph_node_id(rt, "network", "gateway");
    let app = graph_node_id(rt, "network", "app");
    let cache = graph_node_id(rt, "network", "cache");

    let shortest = exec(
        &query,
        &format!(
            "GRAPH SHORTEST_PATH '{}' TO '{}' ALGORITHM dijkstra",
            gateway, cache
        ),
    );
    assert_eq!(
        uint(&shortest.result.records[0], "hop_count"),
        2,
        "gateway -> cache should resolve through the app node"
    );
    assert_eq!(
        float(&shortest.result.records[0], "total_weight"),
        1.5,
        "gateway -> app -> cache should weigh 1.5 total"
    );

    let neighborhood = exec(&query, &format!("GRAPH NEIGHBORHOOD '{}' DEPTH 1", app));
    let mut seen = neighborhood
        .result
        .records
        .iter()
        .map(|record| text(record, "label"))
        .collect::<Vec<_>>();
    seen.sort();
    assert!(
        seen.contains(&"cache".to_string()),
        "graph neighborhood should include the inserted cache node"
    );
    assert!(
        seen.contains(&"db".to_string()),
        "graph neighborhood should still include the original db node"
    );

    let vectors = exec(
        &query,
        "VECTOR SEARCH embeddings SIMILAR TO [1.0, 0.0] LIMIT 2",
    );
    assert_eq!(
        vectors.result.records.len(),
        2,
        "vector search should return the top two matches"
    );
    let vector_contents = vectors
        .result
        .records
        .iter()
        .map(|record| text(record, "content"))
        .collect::<Vec<_>>();
    assert_eq!(
        vector_contents.first().map(String::as_str),
        Some("gateway guide"),
        "the exact vector should remain the top result"
    );
    assert!(
        vector_contents.contains(&"gateway followup".to_string()),
        "the inserted near-neighbor vector should rank in the top two"
    );
}

pub fn assert_sql_function_queries(rt: &RedDBRuntime) {
    let query = rt;

    let ok = exec(
        &query,
        "SELECT VERIFY_PASSWORD(pw, 'MyP@ss123') AS ok FROM auth_accounts WHERE username = 'alice'",
    );
    assert!(boolean(&ok.result.records[0], "ok"));

    let bad = exec(
        &query,
        "SELECT VERIFY_PASSWORD(pw, 'wrong') AS ok FROM auth_accounts WHERE username = 'alice'",
    );
    assert!(!boolean(&bad.result.records[0], "ok"));
}

pub fn assert_native_consistency(rt: &RedDBRuntime) {
    let native = NativeUseCases::new(rt);
    let catalog = rt;

    let health = native.health();
    assert!(
        health.state != HealthState::Unhealthy,
        "runtime health should not be unhealthy after reopen: {:?}",
        health
    );
    // `native_bootstrap.ready` means "native pages alone can reconstruct the
    // sidecar without any external file."  That flag is false when any section
    // (e.g. indexes) has more entries than the per-page SAMPLE_LIMIT — a large
    // fixture easily exceeds the limit.  What we actually want to verify is
    // that (a) all three native-page sections were written (non-zero page IDs)
    // and (b) they are in sync with the sidecar (`native_header.matches_metadata`).
    // Operational readiness (`readiness_for_write`, `readiness_for_repair`) is
    // checked below and is independent of the bootstrap-complete flag because
    // the non-serverless path gates those on `sidecar_loaded_from.is_some()`.
    for key in [
        "native_header.registry_page",
        "native_header.recovery_page",
        "native_header.catalog_page",
    ] {
        assert_ne!(
            health.diagnostics.get(key).map(String::as_str),
            Some("0"),
            "{key} must be non-zero (native page was not written)",
        );
        assert!(
            health.diagnostics.get(key).is_some(),
            "{key} must be present in diagnostics",
        );
    }
    assert_eq!(
        health
            .diagnostics
            .get("native_header.matches_metadata")
            .map(String::as_str),
        Some("true"),
        "native header should match physical metadata after reopen"
    );
    assert_eq!(
        health
            .diagnostics
            .get("readiness_for_write")
            .map(String::as_str),
        Some("true"),
        "runtime should remain writable after reopen"
    );
    assert_eq!(
        health
            .diagnostics
            .get("readiness_for_repair")
            .map(String::as_str),
        Some("true"),
        "runtime should remain repairable after reopen"
    );

    let report = catalog.catalog_consistency_report();
    assert!(report.missing_operational_indexes.is_empty());
    assert!(report.undeclared_operational_indexes.is_empty());
    assert!(report.missing_operational_graph_projections.is_empty());
    assert!(report.undeclared_operational_graph_projections.is_empty());
    assert!(report.missing_operational_analytics_jobs.is_empty());
    assert!(report.undeclared_operational_analytics_jobs.is_empty());

    let physical = native
        .physical_metadata()
        .expect("physical metadata should be readable");
    assert!(
        physical
            .collection_contracts
            .iter()
            .any(|contract| contract.name == "accounts"),
        "physical metadata should include accounts contract"
    );
    assert!(
        physical
            .collection_contracts
            .iter()
            .any(|contract| contract.name == "metrics"),
        "physical metadata should include metrics contract"
    );
    assert_eq!(
        physical.collection_ttl_defaults_ms.get("accounts").copied(),
        Some(ACCOUNTS_TTL_MS)
    );
    assert_eq!(
        physical.collection_ttl_defaults_ms.get("metrics").copied(),
        Some(METRICS_RETENTION_MS)
    );
    assert!(
        !physical.snapshots.is_empty(),
        "physical metadata should retain at least one snapshot"
    );
    assert!(
        !physical.manifest_events.is_empty(),
        "physical metadata should retain manifest events"
    );

    let snapshots = native
        .snapshots()
        .expect("native snapshots should be readable");
    assert!(
        !snapshots.is_empty(),
        "native snapshots should be present after create_snapshot + checkpoint"
    );

    let native_state = native
        .native_physical_state()
        .expect("native physical state should be readable");
    assert!(
        !native_state.collection_roots.is_empty(),
        "native physical state should expose persisted collection roots"
    );
    assert!(
        native_state.header.sequence > 0,
        "native physical header sequence should advance after checkpoint"
    );
}

pub fn exec(query: &RedDBRuntime, sql: &str) -> reddb::runtime::RuntimeQueryResult {
    query
        .execute(ExecuteQueryInput {
            query: sql.to_string(),
        })
        .unwrap_or_else(|err| panic!("query should succeed: {sql}\nerror: {err:?}"))
}

pub fn exec_ok(query: &RedDBRuntime, sql: &str) {
    let _ = exec(query, sql);
}

pub fn in_memory_runtime() -> RedDBRuntime {
    RedDBRuntime::in_memory().expect("failed to create in-memory runtime")
}

pub fn only_record(result: &reddb::runtime::RuntimeQueryResult) -> &UnifiedRecord {
    assert_eq!(
        result.result.records.len(),
        1,
        "expected one row for query `{}`, got {}",
        result.query,
        result.result.records.len(),
    );
    &result.result.records[0]
}

pub fn graph_node_id(rt: &RedDBRuntime, collection: &str, label: &str) -> String {
    collection_entities(rt, collection)
        .into_iter()
        .find_map(|entity| match &entity.kind {
            EntityKind::GraphNode(node) if node.label == label => Some(entity.id.raw().to_string()),
            _ => None,
        })
        .unwrap_or_else(|| panic!("graph node '{label}' not found in collection '{collection}'"))
}

fn collection_entities(rt: &RedDBRuntime, collection: &str) -> Vec<reddb::storage::UnifiedEntity> {
    rt.db()
        .store()
        .get_collection(collection)
        .unwrap_or_else(|| panic!("collection '{collection}' should exist"))
        .query_all(|_| true)
}

fn row_fields(entity: &reddb::storage::UnifiedEntity) -> BTreeMap<String, Value> {
    match &entity.data {
        EntityData::Row(row) => {
            if let Some(named) = &row.named {
                named
                    .iter()
                    .map(|(key, value)| (key.clone(), value.clone()))
                    .collect()
            } else {
                row.schema
                    .as_ref()
                    .expect("row schema should exist for columnar rows")
                    .iter()
                    .cloned()
                    .zip(row.columns.iter().cloned())
                    .collect()
            }
        }
        other => panic!("expected row entity, got {other:?}"),
    }
}

fn normalized_row_collection(
    rt: &RedDBRuntime,
    collection: &str,
    skip_fields: &[&str],
) -> Vec<BTreeMap<String, String>> {
    let mut rows = collection_entities(rt, collection)
        .into_iter()
        .map(|entity| {
            let mut fields = row_fields(&entity);
            for key in skip_fields {
                fields.remove(*key);
            }
            fields
                .into_iter()
                .map(|(key, value)| (key, value_repr(&value)))
                .collect::<BTreeMap<_, _>>()
        })
        .collect::<Vec<_>>();
    rows.sort_by(|left, right| {
        let left_key = left
            .get("id")
            .or_else(|| left.get("key"))
            .or_else(|| left.get("series"));
        let right_key = right
            .get("id")
            .or_else(|| right.get("key"))
            .or_else(|| right.get("series"));
        left_key
            .cmp(&right_key)
            .then_with(|| format!("{left:?}").cmp(&format!("{right:?}")))
    });
    rows
}

fn normalized_document_collection(rt: &RedDBRuntime, collection: &str) -> Vec<String> {
    let mut docs = collection_entities(rt, collection)
        .into_iter()
        .map(|entity| {
            let fields = row_fields(&entity);
            let body = fields
                .get("body")
                .unwrap_or_else(|| panic!("document in '{collection}' should have body"));
            match body {
                Value::Json(bytes) => canonical_json_bytes(bytes),
                other => panic!("document body should be JSON, got {other:?}"),
            }
        })
        .collect::<Vec<_>>();
    docs.sort();
    docs
}

fn normalized_kv_collection(rt: &RedDBRuntime, collection: &str) -> Vec<(String, String)> {
    let mut items = collection_entities(rt, collection)
        .into_iter()
        .map(|entity| {
            let fields = row_fields(&entity);
            let key = match fields.get("key") {
                Some(Value::Text(value)) => value.to_string(),
                other => panic!("kv key should be text, got {other:?}"),
            };
            let value = value_repr(
                fields
                    .get("value")
                    .unwrap_or_else(|| panic!("kv row in '{collection}' missing value")),
            );
            (key, value)
        })
        .collect::<Vec<_>>();
    items.sort();
    items
}

fn normalized_graph_nodes(rt: &RedDBRuntime, collection: &str) -> Vec<GraphNodeSnapshot> {
    let mut nodes = collection_entities(rt, collection)
        .into_iter()
        .filter_map(|entity| match (&entity.kind, &entity.data) {
            (EntityKind::GraphNode(kind), EntityData::Node(node)) => Some(GraphNodeSnapshot {
                label: kind.label.clone(),
                node_type: kind.node_type.clone(),
                properties: node
                    .properties
                    .iter()
                    .map(|(key, value)| (key.clone(), value_repr(value)))
                    .collect(),
            }),
            _ => None,
        })
        .collect::<Vec<_>>();
    nodes.sort_by(|left, right| left.label.cmp(&right.label));
    nodes
}

fn normalized_graph_edges(rt: &RedDBRuntime, collection: &str) -> Vec<GraphEdgeSnapshot> {
    let entities = collection_entities(rt, collection);
    let label_by_id: BTreeMap<String, String> = entities
        .iter()
        .filter_map(|entity| match &entity.kind {
            EntityKind::GraphNode(kind) => Some((entity.id.raw().to_string(), kind.label.clone())),
            _ => None,
        })
        .collect();

    let mut edges = entities
        .into_iter()
        .filter_map(|entity| match (&entity.kind, &entity.data) {
            (EntityKind::GraphEdge(kind), EntityData::Edge(edge)) => Some(GraphEdgeSnapshot {
                label: kind.label.clone(),
                from_label: label_by_id
                    .get(&kind.from_node)
                    .cloned()
                    .unwrap_or_else(|| kind.from_node.clone()),
                to_label: label_by_id
                    .get(&kind.to_node)
                    .cloned()
                    .unwrap_or_else(|| kind.to_node.clone()),
                weight: edge.weight as f64,
                properties: edge
                    .properties
                    .iter()
                    .map(|(key, value)| (key.clone(), value_repr(value)))
                    .collect(),
            }),
            _ => None,
        })
        .collect::<Vec<_>>();
    edges.sort_by(|left, right| {
        (
            left.from_label.as_str(),
            left.to_label.as_str(),
            left.label.as_str(),
        )
            .cmp(&(
                right.from_label.as_str(),
                right.to_label.as_str(),
                right.label.as_str(),
            ))
    });
    edges
}

fn normalized_vector_collection(rt: &RedDBRuntime, collection: &str) -> Vec<VectorSnapshot> {
    let mut vectors = collection_entities(rt, collection)
        .into_iter()
        .filter_map(|entity| match entity.data {
            EntityData::Vector(vector) => Some(VectorSnapshot {
                content: vector.content,
                dense: vector.dense,
            }),
            _ => None,
        })
        .collect::<Vec<_>>();
    vectors.sort_by(|left, right| left.content.cmp(&right.content));
    vectors
}

fn normalized_timeseries_collection(
    rt: &RedDBRuntime,
    collection: &str,
) -> Vec<TimeSeriesPointSnapshot> {
    let mut points = collection_entities(rt, collection)
        .into_iter()
        .filter_map(|entity| match entity.data {
            EntityData::TimeSeries(point) => Some(TimeSeriesPointSnapshot {
                metric: point.metric,
                timestamp_ns: point.timestamp_ns,
                value: point.value,
                tags: point.tags.into_iter().collect(),
            }),
            _ => None,
        })
        .collect::<Vec<_>>();
    points.sort_by(|left, right| {
        (left.metric.as_str(), left.timestamp_ns).cmp(&(right.metric.as_str(), right.timestamp_ns))
    });
    points
}

fn normalized_queue_collection(rt: &RedDBRuntime, collection: &str) -> Vec<QueueMessageSnapshot> {
    let mut messages = collection_entities(rt, collection)
        .into_iter()
        .filter_map(|entity| match (entity.kind, entity.data) {
            (EntityKind::QueueMessage { queue, position }, EntityData::QueueMessage(message)) => {
                Some(QueueMessageSnapshot {
                    queue,
                    position,
                    payload: value_repr(&message.payload),
                    priority: message.priority,
                    attempts: message.attempts,
                    max_attempts: message.max_attempts,
                    acked: message.acked,
                })
            }
            _ => None,
        })
        .collect::<Vec<_>>();
    messages.sort_by_key(|message| (message.queue.clone(), message.position));
    messages
}

fn canonical_json_bytes(bytes: &[u8]) -> String {
    json_from_slice::<JsonValue>(bytes)
        .map(|value| value.to_string())
        .unwrap_or_else(|_| String::from_utf8_lossy(bytes).to_string())
}

fn value_repr(value: &Value) -> String {
    match value {
        Value::Array(values) => {
            let rendered = values.iter().map(value_repr).collect::<Vec<_>>().join(", ");
            format!("[{rendered}]")
        }
        Value::Json(bytes) => canonical_json_bytes(bytes),
        Value::Password(_) => "<password>".to_string(),
        Value::Secret(_) => "<secret>".to_string(),
        _ => value.to_string(),
    }
}

pub fn text(record: &UnifiedRecord, column: &str) -> String {
    match record.get(column) {
        Some(Value::Text(value)) => value.to_string(),
        Some(Value::UnsignedInteger(value)) => value.to_string(),
        Some(Value::Integer(value)) => value.to_string(),
        other => panic!("expected text-like value for {column}, got {other:?}"),
    }
}

pub fn text_ref<'a>(record: &'a UnifiedRecord, column: &str) -> &'a str {
    match record.get(column) {
        Some(Value::Text(value)) => value.as_ref(),
        other => panic!("expected text value for {column}, got {other:?}"),
    }
}

pub fn uint(record: &UnifiedRecord, column: &str) -> u64 {
    match record.get(column) {
        Some(Value::UnsignedInteger(value)) => *value,
        Some(Value::Integer(value)) if *value >= 0 => *value as u64,
        other => panic!("expected unsigned integer for {column}, got {other:?}"),
    }
}

pub fn float(record: &UnifiedRecord, column: &str) -> f64 {
    match record.get(column) {
        Some(Value::Float(value)) => *value,
        Some(Value::Integer(value)) => *value as f64,
        Some(Value::UnsignedInteger(value)) => *value as f64,
        other => panic!("expected numeric value for {column}, got {other:?}"),
    }
}

pub fn boolean(record: &UnifiedRecord, column: &str) -> bool {
    match record.get(column) {
        Some(Value::Boolean(value)) => *value,
        other => panic!("expected boolean for {column}, got {other:?}"),
    }
}

pub fn pick_port() -> u16 {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind ephemeral port");
    let port = listener.local_addr().expect("local_addr").port();
    drop(listener);
    port
}

pub async fn wait_for_port(port: u16, max_ms: u64) {
    let deadline = std::time::Instant::now() + Duration::from_millis(max_ms);
    while std::time::Instant::now() < deadline {
        if std::net::TcpStream::connect(("127.0.0.1", port)).is_ok() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("server never came up on port {port}");
}

pub fn as_user<T>(name: &str, role: reddb::auth::Role, f: impl FnOnce() -> T) -> T {
    reddb::runtime::mvcc::set_current_auth_identity(name.to_string(), role);
    let out = f();
    reddb::runtime::mvcc::clear_current_auth_identity();
    out
}

pub fn attach_alice_policy(store: &reddb::auth::AuthStore, id: &str, statements: &str) {
    let policy = format!(r#"{{"id":"{id}","version":1,"statements":{statements}}}"#);
    store
        .put_policy(
            reddb::auth::policies::Policy::from_json_str(&policy).expect("valid policy json"),
        )
        .expect("put policy");
    store
        .attach_policy(
            reddb::auth::store::PrincipalRef::User(reddb::auth::UserId::platform("alice")),
            id,
        )
        .expect("attach policy");
}

pub fn open_runtime_with_vault(
    path: &Path,
    certificate: &str,
) -> (RedDBRuntime, Arc<reddb::auth::AuthStore>) {
    let options = RedDBOptions::persistent(path)
        .with_storage_profile(StorageDeployPreset::Serverless.selection())
        .expect("serverless storage profile should expose pager");
    let rt = RedDBRuntime::with_options(options).expect("runtime should open");
    let pager = Arc::clone(
        rt.db()
            .store()
            .pager()
            .expect("persistent runtime should expose pager"),
    );
    let auth = Arc::new(
        reddb::auth::AuthStore::with_vault_certificate(
            reddb::auth::AuthConfig::default(),
            pager,
            certificate,
        )
        .expect("vault should open"),
    );
    rt.set_auth_store(Arc::clone(&auth));
    (rt, auth)
}

pub fn spawn_http_server_for(rt: RedDBRuntime) -> String {
    let server = reddb::server::RedDBServer::new(rt);
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind");
    let addr = listener.local_addr().expect("local addr");
    server.serve_in_background_on(listener);
    addr.to_string()
}

pub fn spawn_persistent_http_server(tag: &str) -> (TempDbFile, RedDBRuntime, String) {
    let (db, rt) = persistent_runtime(tag);
    let addr = spawn_http_server_for(rt.clone());
    (db, rt, addr)
}

pub fn http_request_str(addr: &str, method: &str, path: &str, body: Option<&str>) -> (u16, String) {
    use std::io::{Read, Write};
    let mut request =
        format!("{method} {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n");
    if let Some(body) = body {
        request.push_str(&format!(
            "Content-Type: application/json\r\nContent-Length: {}\r\n\r\n{}",
            body.len(),
            body
        ));
    } else {
        request.push_str("\r\n");
    }
    let mut stream = std::net::TcpStream::connect(addr).expect("connect");
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .expect("set read timeout");
    stream
        .set_write_timeout(Some(Duration::from_secs(10)))
        .expect("set write timeout");
    stream.write_all(request.as_bytes()).expect("write request");
    stream.flush().expect("flush request");
    let mut buf = Vec::new();
    let _ = stream.read_to_end(&mut buf);
    let response = String::from_utf8_lossy(&buf).into_owned();
    let status = response
        .split_whitespace()
        .nth(1)
        .and_then(|part| part.parse::<u16>().ok())
        .unwrap_or(0);
    let body = response
        .split_once("\r\n\r\n")
        .map(|(_, body)| body.to_string())
        .unwrap_or_default();
    (status, body)
}

pub fn http_request_json(
    addr: &str,
    method: &str,
    path: &str,
    body: Option<::serde_json::Value>,
) -> (u16, ::serde_json::Value) {
    let body_text = body.map(|b| b.to_string());
    let (status, raw) = http_request_str(addr, method, path, body_text.as_deref());
    let parsed =
        ::serde_json::from_str(&raw).unwrap_or_else(|_| ::serde_json::json!({ "raw": raw }));
    (status, parsed)
}

pub fn http_get_json(addr: &str, path: &str) -> (u16, ::serde_json::Value) {
    http_request_json(addr, "GET", path, None)
}

pub fn post_query_json(addr: &str, query: &str) -> ::serde_json::Value {
    let payload = ::serde_json::json!({ "query": query });
    let (status, parsed) = http_request_json(addr, "POST", "/query", Some(payload));
    assert_eq!(
        status, 200,
        "expected 200 for query {query:?}, got {parsed}"
    );
    assert_eq!(
        parsed.get("ok").and_then(::serde_json::Value::as_bool),
        Some(true),
        "expected ok=true for query {query:?}, got {parsed}"
    );
    parsed
}

pub fn now_secs() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

pub fn b64url(bytes: &[u8]) -> String {
    const ALPHA: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
    let mut out = String::with_capacity((bytes.len() * 4).div_ceil(3));
    for chunk in bytes.chunks(3) {
        let n = ((chunk[0] as u32) << 16)
            | ((*chunk.get(1).unwrap_or(&0) as u32) << 8)
            | (*chunk.get(2).unwrap_or(&0) as u32);
        out.push(ALPHA[((n >> 18) & 0x3f) as usize] as char);
        out.push(ALPHA[((n >> 12) & 0x3f) as usize] as char);
        if chunk.len() > 1 {
            out.push(ALPHA[((n >> 6) & 0x3f) as usize] as char);
        }
        if chunk.len() > 2 {
            out.push(ALPHA[(n & 0x3f) as usize] as char);
        }
    }
    out
}
