//! Runtime-backed virtual `red.*` schema tables.

use std::collections::BTreeMap;
use std::fs;
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use crate::support::{
    boolean as bool_field, exec, only_record, text_ref as text, uint as uint_field,
};
use reddb::auth::policies::{EvalContext, Policy};
use reddb::auth::registry::{ConfigRegistryDraft, EvidenceRequirement, Mutability, Sensitivity};
use reddb::auth::{AuthConfig, AuthStore, Role, UserId};
use reddb::runtime::mvcc::{
    clear_current_auth_identity, clear_current_connection_id, clear_current_tenant,
    set_current_auth_identity, set_current_connection_id, set_current_tenant,
};
use reddb::storage::query::unified::UnifiedRecord;
use reddb::storage::StorageDeployPreset;
use reddb::{RedDBOptions, RedDBRuntime};
use reddb_types::Value;

const COLLECTION_COLUMNS: [&str; 17] = [
    "name",
    "model",
    "schema_mode",
    "entities",
    "segments",
    "indices",
    "in_memory_bytes",
    "on_disk_bytes",
    "internal",
    "tenant_id",
    "queue_mode",
    "dimension",
    "metric",
    "session_key",
    "session_gap_ms",
    "description",
    "description_generated",
];
const COLUMN_COLUMNS: [&str; 9] = [
    "collection",
    "name",
    "type",
    "nullable",
    "default_value",
    "is_primary_key",
    "is_unique",
    "description",
    "description_generated",
];
const INDEX_COLUMNS: [&str; 10] = [
    "collection",
    "name",
    "kind",
    "declared",
    "operational",
    "enabled",
    "build_state",
    "in_sync",
    "queryable",
    "requires_rebuild",
];
const SHOW_INDEX_COLUMNS: [&str; 6] = [
    "name",
    "table",
    "columns",
    "kind",
    "unique",
    "entries_indexed",
];
const POLICY_COLUMNS: [&str; 8] = [
    "name",
    "collection",
    "kind",
    "effect",
    "actions",
    "principals",
    "predicate",
    "enabled",
];
const STATS_COLUMNS: [&str; 4] = ["collection", "entity", "metric", "value"];
const REGISTRY_COLUMNS: [&str; 12] = [
    "id",
    "version",
    "resource_type",
    "schema",
    "mutability",
    "sensitivity",
    "managed",
    "required_action",
    "required_resource",
    "evidence_requirement",
    "updated_by",
    "updated_at",
];
const REGISTRY_HISTORY_COLUMNS: [&str; 15] = [
    "id",
    "version",
    "resource_type",
    "schema",
    "mutability",
    "sensitivity",
    "managed",
    "required_action",
    "required_resource",
    "evidence_requirement",
    "updated_by",
    "updated_at",
    "superseded_by",
    "superseded_at",
    "change_reason",
];
const MANAGED_POLICY_COLUMNS: [&str; 9] = [
    "policy_id",
    "registry_id",
    "version",
    "schema",
    "required_action",
    "required_resource",
    "evidence_requirement",
    "updated_by",
    "updated_at",
];
const CONTROL_EVENT_COLUMNS: [&str; 14] = [
    "id",
    "ts",
    "kind",
    "outcome",
    "actor_kind",
    "actor_user_id",
    "scope",
    "action",
    "resource",
    "reason",
    "matched_policy_id",
    "request_id",
    "trace_id",
    "fields_json",
];
const USER_EVIDENCE_COLUMNS: [&str; 7] = [
    "username",
    "tenant_id",
    "role",
    "enabled",
    "created_at",
    "updated_at",
    "api_key_count",
];
const API_KEY_EVIDENCE_COLUMNS: [&str; 6] = [
    "owner",
    "tenant_id",
    "name",
    "role",
    "created_at",
    "key_fingerprint",
];
const CONTROL_CAPABILITY_COLUMNS: [&str; 4] = ["action", "resource_kind", "scope", "description"];
const POLICY_ACTION_COLUMNS: [&str; 6] = [
    "name",
    "category",
    "lifecycle_state",
    "replacement",
    "since_version",
    "gates_description",
];
const FORK_COLUMNS: [&str; 8] = [
    "name",
    "parent_store",
    "fork_lsn",
    "hydration_state",
    "collections_total",
    "shared_by_reference",
    "hydrating",
    "hydrated",
];
const SCRUB_COLUMNS: [&str; 15] = [
    "row_kind",
    "zone_kind",
    "physical_identity",
    "collection",
    "expected_checksum",
    "actual_checksum",
    "fault_class",
    "objects_verified",
    "superblock_verified",
    "manifest_verified",
    "wal_verified",
    "page_verified",
    "segment_chunk_verified",
    "bytes_read",
    "duration_ms",
];
const MEMORY_BUDGET_COLLECTION: &str = "red.memory_budget";
const MEMORY_BUDGET_SOURCES: [&str; 5] = [
    "config",
    "profile-default",
    "cgroup-v2",
    "cgroup-v1",
    "physical-fraction",
];
const MEMORY_POOL_NAMES: [&str; 6] = [
    "page_cache",
    "blob_cache_l1",
    "segment_arena",
    "index_memory",
    "wal_buffers",
    "query_buffers",
];
const CONSOLIDATION_COLLECTION: &str = "red.consolidation";
const CONSOLIDATION_COUNTERS: [&str; 5] = [
    "consolidation_runs_started",
    "consolidation_runs_completed",
    "consolidation_segments_merged",
    "consolidation_tombstones_reclaimed",
    "consolidation_bytes_reclaimed",
];

struct ScopeGuard;
impl ScopeGuard {
    fn new() -> Self {
        cleanup_scope();
        Self
    }
}
impl Drop for ScopeGuard {
    fn drop(&mut self) {
        cleanup_scope();
    }
}

fn cleanup_scope() {
    clear_current_auth_identity();
    clear_current_tenant();
    clear_current_connection_id();
}

fn runtime() -> RedDBRuntime {
    RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime")
}

fn persistent_runtime_at(path: &Path) -> RedDBRuntime {
    RedDBRuntime::with_options(RedDBOptions::persistent(path)).expect("persistent runtime")
}

fn exec_all(rt: &RedDBRuntime, stmts: &[&str]) {
    for sql in stmts {
        exec(rt, sql);
    }
}

fn cols<const N: usize>(arr: [&str; N]) -> Vec<String> {
    arr.into_iter().map(str::to_string).collect()
}

fn find_row<'a>(records: &'a [UnifiedRecord], col: &str, expected: &str) -> &'a UnifiedRecord {
    records
        .iter()
        .find(|row| text(row, col) == expected)
        .unwrap_or_else(|| panic!("missing row with {col}={expected} in {records:?}"))
}

fn query_snapshot(rt: &RedDBRuntime, sql: &str) -> (Vec<String>, Vec<Vec<Value>>) {
    let result = exec(rt, sql).result;
    let rows = result
        .records
        .iter()
        .map(|record| {
            result
                .columns
                .iter()
                .map(|c| record.get(c).cloned().unwrap_or(Value::Null))
                .collect()
        })
        .collect();
    (result.columns, rows)
}

fn stat_value(rt: &RedDBRuntime, collection: &str, entity: Value, metric: &str) -> Value {
    let (_, rows) = query_snapshot(
        rt,
        &format!(
            "SELECT * FROM red.stats WHERE collection = '{collection}' AND metric = '{metric}'"
        ),
    );
    rows.iter().find(|row| row[1] == entity).unwrap_or_else(|| {
        panic!("missing stat collection={collection} entity={entity:?} metric={metric}: {rows:?}")
    })[3]
        .clone()
}

fn assert_stats(rt: &RedDBRuntime, collection: &str, expected: &[(Value, &str, Value)]) {
    for (entity, metric, val) in expected {
        assert_eq!(
            stat_value(rt, collection, entity.clone(), metric),
            *val,
            "collection={collection} entity={entity:?} metric={metric}"
        );
    }
}

fn file_snapshot(root: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    fn visit(base: &Path, dir: &Path, out: &mut BTreeMap<PathBuf, Vec<u8>>) {
        for entry in fs::read_dir(dir).expect("read store dir") {
            let entry = entry.expect("store entry");
            let path = entry.path();
            let meta = entry.metadata().expect("store metadata");
            if meta.is_dir() {
                visit(base, &path, out);
            } else if meta.is_file() {
                let rel = path
                    .strip_prefix(base)
                    .expect("relative path")
                    .to_path_buf();
                out.insert(rel, fs::read(&path).expect("read store file"));
            }
        }
    }
    let mut out = BTreeMap::new();
    visit(root, root, &mut out);
    out
}

fn seed_stable_introspection_fixture(rt: &RedDBRuntime) {
    exec_all(rt, &[
        "CREATE TABLE users (id INTEGER PRIMARY KEY, email TEXT UNIQUE, active BOOLEAN NOT NULL)",
        "CREATE TABLE projects (id INT, owner TEXT)",
        "CREATE INDEX users_email_idx ON users (email) USING HASH",
        "INSERT INTO users (id, email, active) VALUES (1, 'a@example.com', true)",
        "INSERT INTO projects (id, owner) VALUES (1, 'alice')",
        "CREATE POLICY active_users ON users FOR SELECT TO reader USING (active = true)",
        "ALTER TABLE users ENABLE ROW LEVEL SECURITY",
    ]);
}

fn registry_admin_ctx() -> EvalContext {
    EvalContext {
        principal_tenant: None,
        current_tenant: None,
        peer_ip: None,
        mfa_present: false,
        now_ms: 1_700_000_000_000,
        principal_is_admin_role: true,
        principal_is_platform_scoped: true,
    }
}

fn allow_policy(id: &str, action: &str, resource: &str) -> Policy {
    Policy::from_json_str(&format!(
        r#"{{"id":"{id}","version":1,"statements":[{{"effect":"allow","actions":["{action}"],"resources":["{resource}"]}}]}}"#
    ))
    .expect("valid policy")
}

fn registry_draft(id: &str, schema: &str, managed: bool) -> ConfigRegistryDraft {
    ConfigRegistryDraft {
        id: id.to_string(),
        resource_type: "policy".to_string(),
        schema: schema.to_string(),
        mutability: Mutability::MutableViaGovernance,
        sensitivity: Sensitivity::Internal,
        managed,
        required_action: "policy:put".to_string(),
        required_resource: format!("policy:{id}"),
        evidence_requirement: EvidenceRequirement::Metadata,
    }
}

fn text_array_field(record: &UnifiedRecord, field: &str) -> Vec<String> {
    match record.get(field) {
        Some(Value::Array(values)) => values
            .iter()
            .map(|v| match v {
                Value::Text(t) => t.to_string(),
                other => panic!("expected text array item in {field}, got {other:?}"),
            })
            .collect(),
        other => panic!("expected array field {field}, got {other:?}"),
    }
}

fn budget_metric(rt: &RedDBRuntime, metric: &str) -> Value {
    let res = exec(rt, &format!(
        "SELECT * FROM red.stats WHERE collection = '{MEMORY_BUDGET_COLLECTION}' AND metric = '{metric}'"
    ));
    let row = res
        .result
        .records
        .first()
        .unwrap_or_else(|| panic!("budget metric {metric} present"));
    assert_eq!(row.get("entity"), Some(&Value::Null));
    row.get("value").cloned().expect("budget metric value")
}

fn budget_unsigned(rt: &RedDBRuntime, metric: &str) -> u64 {
    match budget_metric(rt, metric) {
        Value::UnsignedInteger(bytes) => bytes,
        other => panic!("{metric} should be unsigned integer, got {other:?}"),
    }
}

fn pool_metric(rt: &RedDBRuntime, pool: &str, metric: &str) -> u64 {
    let res = exec(rt, &format!(
        "SELECT * FROM red.stats WHERE collection = '{MEMORY_BUDGET_COLLECTION}' AND entity = '{pool}' AND metric = '{metric}'"
    ));
    let row = res
        .result
        .records
        .first()
        .unwrap_or_else(|| panic!("pool {pool} metric {metric} present"));
    uint_field(row, "value")
}

fn assert_budget_pool_sum_identity(rt: &RedDBRuntime) -> BTreeMap<String, u64> {
    let section = exec(
        rt,
        &format!("SELECT * FROM red.stats WHERE collection = '{MEMORY_BUDGET_COLLECTION}'"),
    );
    let used_of = |entity: &Value, metric: &str| -> u64 {
        section
            .result
            .records
            .iter()
            .find(|r| {
                r.get("entity") == Some(entity) && r.get("metric") == Some(&Value::text(metric))
            })
            .and_then(|r| match r.get("value") {
                Some(Value::UnsignedInteger(b)) => Some(*b),
                _ => None,
            })
            .unwrap_or_else(|| panic!("missing unsigned {metric} for {entity:?}"))
    };
    let total_used = used_of(&Value::Null, "total_used_bytes");
    let mut by_pool = BTreeMap::new();
    let mut summed = 0u64;
    for pool in MEMORY_POOL_NAMES {
        let u = used_of(&Value::text(pool), "used_bytes");
        by_pool.insert(pool.to_string(), u);
        summed += u;
    }
    assert_eq!(summed, total_used);
    by_pool
}

#[test]
fn red_forks_surfaces_parent_lsn_and_hydration_progress() {
    let _g = ScopeGuard::new();
    let dir = tempfile::tempdir().expect("tempdir");
    let db_path = dir.path().join("forks.rdb");
    let rt = persistent_runtime_at(&db_path);

    let manifest = reddb_file::OperationalManifest::for_db_path(&db_path);
    manifest
        .recover_or_bootstrap(&["users".to_string(), "orders".to_string()])
        .expect("bootstrap");
    manifest
        .create_fork("migration-test", 42)
        .expect("create fork");

    let res = exec(&rt, "SELECT * FROM red.forks");
    assert_eq!(res.result.columns, cols(FORK_COLUMNS));
    let row = only_record(&res);
    assert_eq!(text(row, "name"), "migration-test");
    assert_eq!(text(row, "parent_store"), manifest.store_identity());
    assert_eq!(uint_field(row, "fork_lsn"), 42);
    assert_eq!(uint_field(row, "collections_total"), 2);

    let assert_state = |state: &str, shared: u64, hydrating: u64, hydrated: u64| {
        let q = exec(
            &rt,
            "SELECT hydration_state, shared_by_reference, hydrating, hydrated FROM red.forks",
        );
        let r = only_record(&q);
        assert_eq!(text(r, "hydration_state"), state);
        assert_eq!(
            (
                uint_field(r, "shared_by_reference"),
                uint_field(r, "hydrating"),
                uint_field(r, "hydrated")
            ),
            (shared, hydrating, hydrated)
        );
    };
    assert_state("shared_by_reference", 2, 0, 0);
    let fork = manifest.fork_handle("migration-test");
    fs::write(fork.collection_path_for_test("users"), b"partial copy").expect("partial hydration");
    assert_state("hydrating", 1, 1, 0);
    fork.hydrate_collection("users").expect("hydrate users");
    assert_state("shared_by_reference", 1, 0, 1);
    fork.hydrate_collection("orders").expect("hydrate orders");
    assert_state("hydrated", 0, 0, 2);
}

#[test]
fn select_from_red_collections_materializes_catalog_rows() {
    let _g = ScopeGuard::new();
    let rt = runtime();
    exec_all(
        &rt,
        &[
            "CREATE TABLE users (id INT, name TEXT)",
            "INSERT INTO users (id, name) VALUES (1, 'alice')",
        ],
    );
    let res = exec(&rt, "SELECT * FROM red.collections WHERE name = 'users'");
    assert_eq!(res.result.columns, cols(COLLECTION_COLUMNS));
    let row = only_record(&res);
    assert_eq!(row.get("name"), Some(&Value::text("users")));
    assert_eq!(row.get("model"), Some(&Value::text("table")));
    assert_eq!(
        row.get("schema_mode"),
        Some(&Value::text("semi_structured"))
    );
    assert_eq!(row.get("entities"), Some(&Value::UnsignedInteger(1)));
    assert!(matches!(
        row.get("indices"),
        Some(Value::UnsignedInteger(_))
    ));
    assert!(matches!(
        row.get("in_memory_bytes"),
        Some(Value::UnsignedInteger(_))
    ));
    assert_eq!(row.get("on_disk_bytes"), Some(&Value::Null));
    assert_eq!(row.get("internal"), Some(&Value::Boolean(false)));
}

#[test]
fn red_collections_reports_persistent_collection_on_disk_bytes() {
    let _g = ScopeGuard::new();
    let dir = tempfile::Builder::new()
        .prefix("reddb-red-collections-disk-bytes-")
        .tempdir()
        .expect("tempdir");
    let path = dir.path().join("data.rdb");
    let opts = RedDBOptions::persistent(&path)
        .with_storage_profile(StorageDeployPreset::Serverless.selection())
        .expect("serverless profile");
    let rt = RedDBRuntime::with_options(opts).expect("open persistent");
    exec_all(
        &rt,
        &[
            "CREATE TABLE users (id INT, name TEXT)",
            "INSERT INTO users (id, name) VALUES (1, 'alice')",
        ],
    );
    rt.checkpoint().expect("checkpoint");

    let res = exec(
        &rt,
        "SELECT name, on_disk_bytes FROM red.collections WHERE name = 'users'",
    );
    let on_disk = uint_field(only_record(&res), "on_disk_bytes");
    let db_size = fs::metadata(&path).expect("db file").len();
    assert!(
        on_disk > 0 && on_disk <= db_size,
        "on_disk={on_disk} db_size={db_size}"
    );
}

#[test]
fn red_schema_introspection_is_stable_across_virtual_tables() {
    let _g = ScopeGuard::new();
    let rt = runtime();
    seed_stable_introspection_fixture(&rt);

    for (sql, expected) in [
        (
            "SELECT * FROM red.collections WHERE name IN ('projects', 'users') ORDER BY name",
            cols(COLLECTION_COLUMNS),
        ),
        (
            "SELECT * FROM red.columns WHERE collection = 'users' ORDER BY name",
            cols(COLUMN_COLUMNS),
        ),
        (
            "SELECT * FROM red.indices WHERE collection = 'users' ORDER BY name",
            cols(INDEX_COLUMNS),
        ),
        (
            "SELECT * FROM red.policies WHERE collection = 'users' ORDER BY name",
            cols(POLICY_COLUMNS),
        ),
        (
            "SELECT * FROM red.stats WHERE collection IN ('projects', 'users') ORDER BY collection",
            cols(STATS_COLUMNS),
        ),
    ] {
        let first = query_snapshot(&rt, sql);
        let second = query_snapshot(&rt, sql);
        assert_eq!(first.0, expected, "{sql}");
        assert_eq!(first, second, "{sql} changed between reads");
        assert!(!first.1.is_empty(), "{sql} returned no rows");
    }
}

#[test]
fn show_stats_row_table_returns_long_format_metric_set() {
    let _g = ScopeGuard::new();
    let rt = runtime();
    exec_all(
        &rt,
        &[
            "CREATE TABLE users (id INTEGER PRIMARY KEY, email TEXT, active BOOLEAN)",
            "INSERT INTO users (id, email, active) VALUES (1, 'a@example.com', true)",
            "INSERT INTO users (id, email, active) VALUES (2, 'b@example.com', true)",
            "INSERT INTO users (id, email, active) VALUES (3, NULL, false)",
        ],
    );
    let (columns, rows) = query_snapshot(&rt, "SHOW STATS users");
    assert_eq!(columns, cols(STATS_COLUMNS));
    assert!(rows.iter().all(|r| r[0] == Value::text("users")));
    assert_stats(
        &rt,
        "users",
        &[
            (Value::Null, "row_count", Value::UnsignedInteger(3)),
            (
                Value::text("email"),
                "null_count",
                Value::UnsignedInteger(1),
            ),
            (
                Value::text("email"),
                "distinct_count",
                Value::UnsignedInteger(2),
            ),
        ],
    );
    assert!(rows.iter().any(|r| {
        r[1] == Value::text("email")
            && r[2] == Value::text("most_common_values")
            && matches!(r[3], Value::Array(_))
    }));
    let (_, filtered) = query_snapshot(
        &rt,
        "SELECT * FROM red.stats WHERE collection = 'users' AND metric = 'distinct_count'",
    );
    assert!(
        !filtered.is_empty()
            && filtered
                .iter()
                .all(|r| r[2] == Value::text("distinct_count"))
    );
}

#[test]
fn show_stats_document_collection_returns_promoted_and_body_key_metrics() {
    let _g = ScopeGuard::new();
    let rt = runtime();
    exec_all(
        &rt,
        &[
            "CREATE DOCUMENT docs",
            r#"INSERT INTO docs DOCUMENT VALUES ({"title":"alpha","Title":"caps","published":true,"nested":{"rank":1},"tags":["red","db"]})"#,
            r#"INSERT INTO docs DOCUMENT VALUES ({"title":"beta","published":false,"nested":{"rank":2},"tags":["rust"],"views":10})"#,
            r#"INSERT INTO docs DOCUMENT VALUES ({"Title":"only-caps","published":null,"views":20})"#,
        ],
    );
    let (columns, rows) = query_snapshot(&rt, "SHOW STATS docs");
    assert_eq!(columns, cols(STATS_COLUMNS));
    assert!(rows.iter().all(|r| r[0] == Value::text("docs")));
    assert_stats(
        &rt,
        "docs",
        &[
            (Value::Null, "row_count", Value::UnsignedInteger(3)),
            (Value::text("title"), "coverage", Value::Float(2.0 / 3.0)),
            (Value::text("Title"), "coverage", Value::Float(2.0 / 3.0)),
            (
                Value::text("nested"),
                "type_count:object",
                Value::UnsignedInteger(2),
            ),
            (
                Value::text("tags"),
                "type_count:array",
                Value::UnsignedInteger(2),
            ),
            (
                Value::text("published"),
                "type_count:null",
                Value::UnsignedInteger(1),
            ),
            (
                Value::text("title"),
                "distinct_count",
                Value::UnsignedInteger(2),
            ),
            (
                Value::text("Title"),
                "distinct_count",
                Value::UnsignedInteger(2),
            ),
        ],
    );
    assert!(
        rows.iter().all(|r| r[1] != Value::text("rank")),
        "nested fields must not descend"
    );
}

#[test]
fn show_stats_returns_model_specific_metric_sets() {
    let _g = ScopeGuard::new();
    let rt = runtime();
    exec_all(&rt, &[
        "CREATE KV counters",
        "INSERT INTO counters KV (key, value) VALUES ('hits', 10)",
        "INSERT INTO counters KV (key, value) VALUES ('label', 'blue')",
        "CREATE GRAPH graph_stats",
        "INSERT INTO graph_stats NODE (label, node_type, name) VALUES ('alpha', 'Service', 'Alpha')",
        "INSERT INTO graph_stats NODE (label, node_type, name) VALUES ('beta', 'Database', 'Beta')",
        "INSERT INTO graph_stats EDGE (label, from_rid, to_rid, weight) VALUES ('CONNECTS', 'alpha', 'beta', 1.0)",
        "CREATE VECTOR embeddings DIM 2 METRIC cosine",
        "INSERT INTO embeddings VECTOR (dense, content) VALUES ([1.0, 0.0], 'a')",
        "INSERT INTO embeddings VECTOR (dense, content) VALUES ([0.0, 1.0], 'b')",
        "CREATE QUEUE jobs",
        "QUEUE PUSH jobs 'one'",
        "QUEUE PUSH jobs 'two'",
        "QUEUE READ jobs CONSUMER worker1 COUNT 1",
        "CREATE TIMESERIES cpu_metrics RETENTION 7 d",
        "INSERT INTO cpu_metrics (metric, value, tags, timestamp) VALUES ('cpu.idle', 94.8, {host: 'srv1'}, 1704067200000000000)",
        "INSERT INTO cpu_metrics (metric, value, tags, timestamp) VALUES ('cpu.busy', 5.2, {host: 'srv1'}, 1704067201000000000)",
    ]);

    let (_, all_stats) = query_snapshot(&rt, "SHOW STATS");
    for col in [
        "counters",
        "graph_stats",
        "embeddings",
        "jobs",
        "cpu_metrics",
    ] {
        assert!(
            all_stats.iter().any(|r| r[0] == Value::text(col)),
            "missing {col}"
        );
    }
    assert_stats(
        &rt,
        "counters",
        &[
            (Value::Null, "entry_count", Value::UnsignedInteger(2)),
            (
                Value::text("integer"),
                "value_type_count",
                Value::UnsignedInteger(1),
            ),
            (Value::Null, "total_value_bytes", Value::UnsignedInteger(6)),
        ],
    );
    assert_stats(
        &rt,
        "graph_stats",
        &[
            (Value::Null, "node_count", Value::UnsignedInteger(2)),
            (Value::Null, "edge_count", Value::UnsignedInteger(1)),
            (
                Value::text("CONNECTS"),
                "edge_label_count",
                Value::UnsignedInteger(1),
            ),
            (Value::Null, "max_degree", Value::UnsignedInteger(1)),
        ],
    );
    assert_stats(
        &rt,
        "embeddings",
        &[
            (Value::Null, "vector_count", Value::UnsignedInteger(2)),
            (Value::Null, "dimension", Value::UnsignedInteger(2)),
        ],
    );
    assert_stats(
        &rt,
        "jobs",
        &[
            (Value::Null, "message_count", Value::UnsignedInteger(2)),
            (Value::Null, "pending_count", Value::UnsignedInteger(1)),
            (Value::Null, "delivered_count", Value::UnsignedInteger(1)),
        ],
    );
    assert_stats(
        &rt,
        "cpu_metrics",
        &[
            (Value::Null, "point_count", Value::UnsignedInteger(2)),
            (Value::Null, "series_count", Value::UnsignedInteger(2)),
            (
                Value::Null,
                "oldest_timestamp_ns",
                Value::UnsignedInteger(1_704_067_200_000_000_000),
            ),
            (
                Value::text("cpu.busy"),
                "metric_point_count",
                Value::UnsignedInteger(1),
            ),
        ],
    );
}

#[test]
fn show_stats_requires_tenant_for_non_admin_identity() {
    let _g = ScopeGuard::new();
    let rt = runtime();
    exec(&rt, "CREATE TABLE users (id INT)");
    set_current_connection_id(24403);
    set_current_auth_identity("alice".to_string(), Role::Read);

    let err = rt
        .execute_query("SHOW STATS")
        .expect_err("tenant-less non-admin rejected")
        .to_string();
    assert!(err.contains("active tenant"), "error was: {err}");

    set_current_tenant("acme".to_string());
    let scoped = exec(
        &rt,
        "SELECT * FROM red.stats WHERE collection = 'users' AND metric = 'row_count'",
    );
    assert!(scoped
        .result
        .records
        .iter()
        .all(|r| r.get("collection") == Some(&Value::text("users"))));
}

#[test]
fn governance_and_evidence_views_are_queryable_and_minimize_secret_material() {
    let _g = ScopeGuard::new();
    let rt = runtime();
    let auth = Arc::new(AuthStore::new(AuthConfig::default()));
    auth.create_user("ops", "ops-password", Role::Admin)
        .expect("ops");
    auth.create_user_in_tenant(Some("acme"), "alice", "alice-password", Role::Write)
        .expect("alice");
    let alice_key = auth
        .create_api_key_in_tenant(Some("acme"), "alice", "deploy", Role::Write)
        .expect("key");
    auth.put_policy(allow_policy(
        "registry-admin",
        "red.registry:*",
        "registry:*",
    ))
    .expect("put reg");
    auth.put_policy(allow_policy("alice-red-schema-read", "select", "table:*"))
        .expect("put read");
    for (uid, pid) in [
        (UserId::platform("ops"), "registry-admin"),
        (UserId::platform("alice"), "alice-red-schema-read"),
        (UserId::scoped("acme", "alice"), "alice-red-schema-read"),
    ] {
        auth.attach_policy(reddb::auth::store::PrincipalRef::User(uid), pid)
            .expect("attach");
    }
    rt.set_auth_store(Arc::clone(&auth));

    let registry = rt.config_registry();
    let actor = UserId::platform("ops");
    registry
        .register(
            auth.as_ref(),
            &actor,
            &registry_admin_ctx(),
            registry_draft("checkout_guardrail", "v1", true),
            1_700_000_000_001,
        )
        .expect("register");
    registry
        .supersede(
            auth.as_ref(),
            &actor,
            &registry_admin_ctx(),
            registry_draft("checkout_guardrail", "v2", true),
            "tighten approval evidence",
            1_700_000_000_002,
        )
        .expect("supersede");

    exec(&rt, "CREATE TABLE audit_docs (id INT)");
    set_current_auth_identity("alice".to_string(), Role::Read);
    let denied = rt
        .execute_query("CREATE TABLE denied_audit_docs (id INT)")
        .expect_err("denied");
    clear_current_auth_identity();
    assert!(denied.to_string().contains("permission denied"));

    let reg = exec(
        &rt,
        "SELECT * FROM red.registry WHERE id = 'checkout_guardrail'",
    );
    assert_eq!(reg.result.columns, cols(REGISTRY_COLUMNS));
    let reg_row = only_record(&reg);
    assert_eq!(reg_row.get("version"), Some(&Value::UnsignedInteger(2)));
    assert_eq!(reg_row.get("managed"), Some(&Value::Boolean(true)));
    assert_eq!(reg_row.get("schema"), Some(&Value::text("v2")));

    let hist = exec(
        &rt,
        "SELECT * FROM red.registry_history WHERE id = 'checkout_guardrail'",
    );
    assert_eq!(hist.result.columns, cols(REGISTRY_HISTORY_COLUMNS));
    assert_eq!(
        only_record(&hist).get("change_reason"),
        Some(&Value::text("tighten approval evidence"))
    );

    let managed = exec(
        &rt,
        "SELECT * FROM red.managed_policies WHERE policy_id = 'checkout_guardrail'",
    );
    assert_eq!(managed.result.columns, cols(MANAGED_POLICY_COLUMNS));
    assert_eq!(managed.result.records.len(), 1);

    let allowed = exec(&rt, "SELECT actor_user_id, scope, action, resource, outcome FROM red.control_events WHERE kind = 'schema.ddl' AND outcome = 'allowed'");
    assert!(allowed.result.records.iter().any(|r| {
        r.get("action") == Some(&Value::text("create_table"))
            && r.get("resource") == Some(&Value::text("table:audit_docs"))
    }));
    let denied_ev = exec(&rt, "SELECT actor_user_id, scope, action, resource, outcome FROM red.control_events WHERE actor_user_id = 'alice' AND outcome = 'denied'");
    assert_eq!(
        only_record(&denied_ev).get("action"),
        Some(&Value::text("create_table"))
    );
    assert_eq!(
        exec(
            &rt,
            "SELECT * FROM red.control_events WHERE outcome = 'denied'"
        )
        .result
        .columns,
        cols(CONTROL_EVENT_COLUMNS)
    );

    set_current_auth_identity("alice".to_string(), Role::Read);
    set_current_tenant("acme".to_string());
    assert_eq!(
        exec(
            &rt,
            "SELECT * FROM red.control_events WHERE actor_user_id = 'alice'"
        )
        .result
        .records
        .len(),
        0
    );
    cleanup_scope();

    let users = exec(&rt, "SELECT * FROM red.users WHERE username = 'alice'");
    assert_eq!(users.result.columns, cols(USER_EVIDENCE_COLUMNS));
    assert_eq!(
        only_record(&users).get("tenant_id"),
        Some(&Value::text("acme"))
    );
    assert!(!users.result.columns.iter().any(|c| c == "password_hash"));
    assert!(!format!("{:?}", users.result).contains("alice-password"));

    let keys = exec(&rt, "SELECT * FROM red.api_keys WHERE owner = 'acme/alice'");
    assert_eq!(keys.result.columns, cols(API_KEY_EVIDENCE_COLUMNS));
    assert_eq!(only_record(&keys).get("name"), Some(&Value::text("deploy")));
    assert!(!keys.result.columns.iter().any(|c| c == "key"));
    assert!(!format!("{:?}", keys.result).contains(&alice_key.key));

    let caps = exec(
        &rt,
        "SELECT * FROM red.control_capabilities WHERE action = 'red.registry:register'",
    );
    assert_eq!(caps.result.columns, cols(CONTROL_CAPABILITY_COLUMNS));
    assert_eq!(
        only_record(&caps).get("resource_kind"),
        Some(&Value::text("registry"))
    );
}

#[test]
fn red_policy_actions_virtual_table_surfaces_catalog() {
    let _g = ScopeGuard::new();
    let rt = runtime();
    let res = exec(&rt, "SELECT * FROM red.policy.actions ORDER BY name").result;
    assert_eq!(res.columns, cols(POLICY_ACTION_COLUMNS));
    assert_eq!(
        res.records.len(),
        reddb::auth::action_catalog::ACTIONS.len()
    );
    for rec in &res.records {
        for c in ["name", "category", "lifecycle_state", "gates_description"] {
            assert!(matches!(rec.get(c), Some(Value::Text(_))));
        }
    }

    let vault = exec(
        &rt,
        "SELECT * FROM red.policy.actions WHERE category = 'vault'",
    )
    .result;
    assert!(
        !vault.records.is_empty()
            && vault
                .records
                .iter()
                .all(|r| r.get("category") == Some(&Value::text("vault")))
    );

    let dep = exec(
        &rt,
        "SELECT * FROM red.policy.actions WHERE name = 'vault:unseal_history'",
    );
    let row = only_record(&dep);
    assert_eq!(row.get("lifecycle_state"), Some(&Value::text("deprecated")));
    assert_eq!(
        row.get("replacement"),
        Some(&Value::text("vault:reveal_history"))
    );
    assert_eq!(row.get("since_version"), Some(&Value::text("0.5.0")));

    let active = exec(
        &rt,
        "SELECT * FROM red.policy.actions WHERE name = 'policy:put'",
    );
    let row = only_record(&active);
    assert_eq!(row.get("lifecycle_state"), Some(&Value::text("active")));
    assert_eq!(row.get("replacement"), Some(&Value::Null));
    assert_eq!(row.get("since_version"), Some(&Value::Null));
}

#[test]
fn lint_policy_json_returns_diagnostic_rows() {
    let _g = ScopeGuard::new();
    let rt = runtime();
    let res = exec(
        &rt,
        "LINT POLICY JSON '{\"id\":\"p\",\"version\":1,\"statements\":[{\"effect\":\"allow\",\"actions\":[\"definitely-not-an-action\",\"vault:unseal_history\"],\"resources\":[\"*\"]}]}'",
    )
    .result;
    assert_eq!(
        res.columns,
        cols(["severity", "code", "message", "suggested_fix", "location"])
    );
    assert_eq!(res.records.len(), 3, "rows={:?}", res.records);
    assert_eq!(text(&res.records[0], "severity"), "error");
    assert_eq!(text(&res.records[0], "code"), "unknown_action");
    let dep = find_row(&res.records, "code", "deprecated_action");
    assert_eq!(text(dep, "suggested_fix"), "vault:reveal_history");
}

#[test]
fn lint_policy_by_id_matches_lint_policy_json() {
    let _g = ScopeGuard::new();
    let rt = runtime();
    let auth = Arc::new(AuthStore::new(AuthConfig::default()));
    let policy_json = r#"{"id":"shadowed","version":1,"statements":[{"effect":"allow","actions":["select"],"resources":["table:foo"]},{"effect":"deny","actions":["select"],"resources":["table:foo"]}]}"#;
    auth.put_policy(Policy::from_json_str(policy_json).expect("policy parse"))
        .expect("put");
    rt.set_auth_store(auth);

    let by_id = exec(&rt, "LINT POLICY 'shadowed'").result;
    let by_json = exec(
        &rt,
        &format!("LINT POLICY JSON '{}'", policy_json.replace('\'', "''")),
    )
    .result;
    assert!(!by_id.records.is_empty());
    assert_eq!(by_id.records.len(), by_json.records.len());
    for (a, b) in by_id.records.iter().zip(&by_json.records) {
        assert_eq!(
            (a.get("code"), a.get("severity")),
            (b.get("code"), b.get("severity"))
        );
    }
    assert!(by_id
        .records
        .iter()
        .any(|r| text(r, "code") == "no_effect_statements"));
}

#[test]
fn lint_policy_unknown_id_errors() {
    let _g = ScopeGuard::new();
    let rt = runtime();
    rt.set_auth_store(Arc::new(AuthStore::new(AuthConfig::default())));
    let err = rt
        .execute_query("LINT POLICY 'missing'")
        .expect_err("missing must error");
    assert!(format!("{err:?}").contains("missing"));
}

#[test]
fn lint_policy_clean_policy_returns_zero_rows() {
    let _g = ScopeGuard::new();
    let rt = runtime();
    let res = exec(
        &rt,
        "LINT POLICY JSON '{\"id\":\"p\",\"version\":1,\"statements\":[{\"effect\":\"allow\",\"actions\":[\"select\"],\"resources\":[\"table:public.orders\"]}]}'",
    )
    .result;
    assert!(res.records.is_empty(), "rows={:?}", res.records);
}

#[test]
fn show_commands_match_red_schema_queries_for_stable_introspection() {
    let _g = ScopeGuard::new();
    let rt = runtime();
    seed_stable_introspection_fixture(&rt);
    for (show_sql, select_sql) in [
        ("SHOW COLLECTIONS WHERE name IN ('projects', 'users') ORDER BY name", "SELECT * FROM red.collections WHERE name IN ('projects', 'users') AND internal = false ORDER BY name"),
        ("SHOW TABLES WHERE name IN ('projects', 'users') ORDER BY name", "SELECT * FROM red.collections WHERE model = 'table' AND name IN ('projects', 'users') ORDER BY name"),
        ("SHOW SCHEMA users", "SELECT * FROM red.columns WHERE collection = 'users'"),
        ("SHOW POLICIES ON users ORDER BY name", "SELECT * FROM red.policies WHERE collection = 'users' ORDER BY name"),
        ("SHOW STATS users", "SELECT * FROM red.stats WHERE collection = 'users'"),
    ] {
        assert_eq!(query_snapshot(&rt, show_sql), query_snapshot(&rt, select_sql), "{show_sql}");
    }
}

#[test]
fn select_from_red_columns_materializes_table_schema() {
    let _g = ScopeGuard::new();
    let rt = runtime();
    exec(&rt, "CREATE TABLE users (id INTEGER PRIMARY KEY, email TEXT UNIQUE, name TEXT DEFAULT = 'unknown', active BOOLEAN NOT NULL)");
    let res = exec(&rt, "SELECT * FROM red.columns WHERE collection = 'users'").result;
    assert_eq!(res.columns, cols(COLUMN_COLUMNS));
    assert_eq!(res.records.len(), 4);

    let id = find_row(&res.records, "name", "id");
    assert_eq!(
        (text(id, "collection"), text(id, "type")),
        ("users", "INTEGER")
    );
    assert!(
        (!bool_field(id, "nullable"))
            && bool_field(id, "is_primary_key")
            && bool_field(id, "is_unique")
    );

    let email = find_row(&res.records, "name", "email");
    assert!(bool_field(email, "nullable") && bool_field(email, "is_unique"));

    let active = find_row(&res.records, "name", "active");
    assert_eq!(text(active, "type"), "BOOLEAN");
    assert!(!bool_field(active, "nullable"));
}

#[test]
fn select_from_red_indices_materializes_index_status_rows() {
    let _g = ScopeGuard::new();
    let rt = runtime();
    exec_all(
        &rt,
        &[
            "CREATE TABLE users (id INT, email TEXT)",
            "CREATE INDEX users_email_idx ON users (email) USING HASH",
        ],
    );
    let res = exec(&rt, "SELECT * FROM red.indices WHERE collection = 'users'").result;
    assert_eq!(res.columns, cols(INDEX_COLUMNS));
    let row = find_row(&res.records, "name", "users_email_idx");
    assert_eq!(row.get("collection"), Some(&Value::text("users")));
    assert_eq!(row.get("kind"), Some(&Value::text("hash")));
    assert_eq!(row.get("enabled"), Some(&Value::Boolean(true)));
    assert_eq!(row.get("build_state"), Some(&Value::text("ready")));
    assert_eq!(row.get("queryable"), Some(&Value::Boolean(true)));
    assert_eq!(row.get("requires_rebuild"), Some(&Value::Boolean(false)));
}

#[test]
fn select_from_red_stats_materializes_long_format_profiling_rows() {
    let _g = ScopeGuard::new();
    let rt = runtime();
    exec_all(
        &rt,
        &[
            "CREATE TABLE users (id INT, name TEXT)",
            "INSERT INTO users (id, name) VALUES (1, 'alice')",
        ],
    );
    let res = exec(&rt, "SELECT * FROM red.stats WHERE collection = 'users'").result;
    assert_eq!(res.columns, cols(STATS_COLUMNS));
    assert!(
        !res.records.is_empty()
            && res
                .records
                .iter()
                .all(|r| r.get("collection") == Some(&Value::text("users")))
    );
    let rc = find_row(&res.records, "metric", "row_count");
    assert_eq!(
        (rc.get("entity"), rc.get("value")),
        (Some(&Value::Null), Some(&Value::UnsignedInteger(1)))
    );
    assert!(res
        .records
        .iter()
        .any(|r| r.get("entity") == Some(&Value::text("name"))
            && r.get("metric") == Some(&Value::text("distinct_count"))));
}

#[test]
fn red_stats_reports_retained_request_result_ownership_through_clones() {
    use reddb::runtime::query_request::{PreparedRegistry, QueryRequest, QueryRequestExecutor};
    let _g = ScopeGuard::new();
    let rt =
        RedDBRuntime::with_options(RedDBOptions::in_memory().with_memory_budget(4 * 1024 * 1024))
            .expect("runtime");
    exec(&rt, "CREATE TABLE result_usage (payload TEXT)");
    rt.execute_query_with_params(
        "INSERT INTO result_usage (payload) VALUES ($1)",
        &[Value::text("x".repeat(8192))],
    )
    .expect("seed");
    let prepared = PreparedRegistry::new();
    let result = QueryRequestExecutor::new(&rt, &prepared)
        .execute(QueryRequest::sql(
            "SELECT payload FROM result_usage",
            Vec::new(),
        ))
        .expect("read");
    let held = pool_metric(&rt, "query_buffers", "used_bytes");
    assert!(held >= 8192);
    let copy = result.clone();
    assert_eq!(pool_metric(&rt, "query_buffers", "used_bytes"), held);
    drop(result);
    assert_eq!(pool_metric(&rt, "query_buffers", "used_bytes"), held);
    drop(copy);
    assert_eq!(pool_metric(&rt, "query_buffers", "used_bytes"), 0);
}

#[test]
fn red_stats_exposes_the_memory_budget_section_with_per_pool_shares_and_usage() {
    let _g = ScopeGuard::new();
    let dir = tempfile::tempdir().expect("tempdir");
    let rt = persistent_runtime_at(&dir.path().join("data.rdb"));

    let res = exec(
        &rt,
        &format!("SELECT * FROM red.stats WHERE collection = '{MEMORY_BUDGET_COLLECTION}'"),
    )
    .result;
    assert_eq!(res.columns, cols(STATS_COLUMNS));

    let metrics: Vec<&str> = res
        .records
        .iter()
        .filter_map(|r| match r.get("metric") {
            Some(Value::Text(m)) => Some(m.as_ref()),
            _ => None,
        })
        .collect();
    let mut expected_metrics = vec!["resolved_bytes", "source"];
    for _ in MEMORY_POOL_NAMES {
        expected_metrics.extend(["share_bytes", "used_bytes"]);
    }
    expected_metrics.extend([
        "total_share_bytes",
        "total_used_bytes",
        "admissions_denied",
        "pressure_reclamations_triggered",
        "pressure_bytes_reclaimed",
        "high_water_bytes",
    ]);
    assert_eq!(metrics, expected_metrics);

    let pools: Vec<String> = res
        .records
        .iter()
        .filter_map(|r| match r.get("entity") {
            Some(Value::Text(p)) => Some(p.to_string()),
            _ => None,
        })
        .collect();
    let expected_pools: Vec<String> = MEMORY_POOL_NAMES
        .iter()
        .flat_map(|p| [p.to_string(), p.to_string()])
        .collect();
    assert_eq!(pools, expected_pools);

    let resolved = budget_unsigned(&rt, "resolved_bytes");
    assert!(resolved > 0);
    match budget_metric(&rt, "source") {
        Value::Text(s) => assert!(
            MEMORY_BUDGET_SOURCES.contains(&s.as_ref()) && s.as_ref() != "config",
            "source={s}"
        ),
        other => panic!("expected text source, got {other:?}"),
    }

    let total_share = budget_unsigned(&rt, "total_share_bytes");
    let summed_shares: u64 = MEMORY_POOL_NAMES
        .iter()
        .map(|p| pool_metric(&rt, p, "share_bytes"))
        .sum();
    assert_eq!(summed_shares, total_share);
    assert!(total_share > 0 && total_share <= resolved);

    exec(&rt, "CREATE TABLE budget_probe (id INT, body TEXT)");
    for id in 0..32 {
        exec(
            &rt,
            &format!("INSERT INTO budget_probe (id, body) VALUES ({id}, 'payload-{id}')"),
        );
    }
    let by_pool = assert_budget_pool_sum_identity(&rt);
    assert!(by_pool["segment_arena"] > 0);
    assert_eq!(by_pool["wal_buffers"], 0);

    let (_, all_stats) = query_snapshot(&rt, "SHOW STATS");
    assert!(all_stats
        .iter()
        .any(|r| r[0] == Value::text(MEMORY_BUDGET_COLLECTION)));
}

#[test]
fn scrub_healthy_store_returns_summary_and_does_not_mutate_files() {
    let _g = ScopeGuard::new();
    let dir = tempfile::tempdir().expect("tempdir");
    let rt = persistent_runtime_at(&dir.path().join("data.rdb"));
    exec_all(
        &rt,
        &[
            "CREATE TABLE events (id INT, name TEXT)",
            "INSERT INTO events (id, name) VALUES (1, 'created')",
            "INSERT INTO events (id, name) VALUES (2, 'updated')",
        ],
    );
    rt.checkpoint().expect("checkpoint");

    let before = file_snapshot(dir.path());
    let scrub = exec(&rt, "SCRUB");
    let after = file_snapshot(dir.path());

    assert_eq!(scrub.result.columns, cols(SCRUB_COLUMNS));
    let summary = only_record(&scrub);
    assert_eq!(summary.get("row_kind"), Some(&Value::text("summary")));
    assert_eq!(summary.get("zone_kind"), Some(&Value::text("summary")));
    for c in [
        "objects_verified",
        "superblock_verified",
        "manifest_verified",
        "wal_verified",
        "page_verified",
        "bytes_read",
    ] {
        assert!(uint_field(summary, c) > 0, "{c} should be > 0");
    }
    assert_eq!(before, after, "SCRUB must not mutate store bytes");
    assert_eq!(
        stat_value(&rt, "red.scrub", Value::Null, "last_findings_count"),
        Value::UnsignedInteger(0)
    );
    assert!(
        matches!(stat_value(&rt, "red.scrub", Value::Null, "last_run_unix_ms"), Value::UnsignedInteger(v) if v > 0)
    );
}

#[test]
fn doubling_the_configured_budget_doubles_every_pool_share() {
    let _g = ScopeGuard::new();
    let small = RedDBRuntime::with_options(RedDBOptions::in_memory().with_memory_budget(512 << 20))
        .expect("512MiB");
    let large = RedDBRuntime::with_options(RedDBOptions::in_memory().with_memory_budget(1 << 30))
        .expect("1GiB");
    for pool in MEMORY_POOL_NAMES {
        let base = pool_metric(&small, pool, "share_bytes");
        assert!(
            base > 0 && pool_metric(&large, pool, "share_bytes") == base * 2,
            "{pool}"
        );
    }
    assert_eq!(
        budget_unsigned(&large, "total_share_bytes"),
        budget_unsigned(&small, "total_share_bytes") * 2
    );
}

#[test]
fn scrub_reports_corrupt_manifest_finding_without_repairing_store() {
    let _g = ScopeGuard::new();
    let dir = tempfile::tempdir().expect("tempdir");
    let db_path = dir.path().join("data.rdb");
    {
        let rt = persistent_runtime_at(&db_path);
        exec_all(
            &rt,
            &[
                "CREATE TABLE events (id INT, name TEXT)",
                "INSERT INTO events (id, name) VALUES (1, 'created')",
            ],
        );
        rt.checkpoint().expect("checkpoint");
    }

    let mut file = fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(&db_path)
        .expect("open store");
    for offset in [
        reddb_file::EMBEDDED_RDB_MANIFEST_0_OFFSET + 20,
        reddb_file::EMBEDDED_RDB_MANIFEST_1_OFFSET + 20,
    ] {
        file.seek(SeekFrom::Start(offset)).expect("seek");
        let mut byte = [0u8; 1];
        file.read_exact(&mut byte).expect("read");
        file.seek(SeekFrom::Start(offset)).expect("seek rewrite");
        file.write_all(&[byte[0] ^ 0x01]).expect("corrupt");
    }
    file.sync_all().expect("sync");
    drop(file);

    let rendered = format!(
        "{:?}",
        RedDBRuntime::with_options(RedDBOptions::persistent(&db_path))
            .err()
            .expect("must fail open")
    );
    assert!(
        rendered.contains("unrecoverable") && rendered.contains("verified backup"),
        "{rendered}"
    );

    let before = file_snapshot(dir.path());
    let report = reddb_file::scrub_embedded_store(&db_path, 0, usize::MAX).expect("offline scrub");
    let after = file_snapshot(dir.path());
    let finding = report
        .findings
        .iter()
        .find(|f| f.zone_kind == "manifest")
        .expect("manifest finding");
    assert!(finding.physical_identity.contains("manifest"));
    assert_ne!(finding.expected_checksum, finding.actual_checksum);
    assert_eq!(before, after);
}

#[test]
fn scrub_background_tick_is_bounded_and_visible_in_red_stats() {
    let _g = ScopeGuard::new();
    let dir = tempfile::tempdir().expect("tempdir");
    let rt = persistent_runtime_at(&dir.path().join("data.rdb"));
    exec(&rt, "CREATE TABLE events (id INT, name TEXT)");
    for id in 0..8 {
        exec(
            &rt,
            &format!("INSERT INTO events (id, name) VALUES ({id}, 'event-{id}')"),
        );
    }
    rt.checkpoint().expect("checkpoint");

    let tick = exec(&rt, "SCRUB BACKGROUND BUDGET 1");
    let summary = tick.result.records.first().expect("summary");
    assert_eq!(summary.get("row_kind"), Some(&Value::text("summary")));
    assert_eq!(uint_field(summary, "objects_verified"), 1);
    assert_stats(
        &rt,
        "red.scrub",
        &[
            (Value::Null, "background_status", Value::text("running")),
            (
                Value::Null,
                "background_verified_objects",
                Value::UnsignedInteger(1),
            ),
        ],
    );
    let Value::UnsignedInteger(total) =
        stat_value(&rt, "red.scrub", Value::Null, "background_total_objects")
    else {
        panic!("unexpected background total");
    };
    assert!(total > 1);

    let mut ticks = 0;
    while stat_value(&rt, "red.scrub", Value::Null, "background_status") != Value::text("complete")
    {
        ticks += 1;
        assert!(
            ticks <= total,
            "still running after {ticks} ticks over {total} objects"
        );
        exec(&rt, "SCRUB BACKGROUND BUDGET 2");
    }
    assert_stats(
        &rt,
        "red.scrub",
        &[
            (Value::Null, "background_status", Value::text("complete")),
            (
                Value::Null,
                "last_findings_count",
                Value::UnsignedInteger(0),
            ),
        ],
    );
}

#[test]
fn segment_and_index_usage_move_under_load() {
    let _g = ScopeGuard::new();
    let rt = runtime();
    let baseline_seg = pool_metric(&rt, "segment_arena", "used_bytes");
    let baseline_idx = pool_metric(&rt, "index_memory", "used_bytes");

    exec(&rt, "CREATE TABLE hosts (id INT, region TEXT)");
    for id in 1..=200 {
        exec(
            &rt,
            &format!("INSERT INTO hosts (id, region) VALUES ({id}, 'eu-west-{id}')"),
        );
    }
    let loaded_seg = pool_metric(&rt, "segment_arena", "used_bytes");
    assert!(loaded_seg > baseline_seg);

    exec(&rt, "CREATE INDEX hosts_region ON hosts (region)");
    let indexed = pool_metric(&rt, "index_memory", "used_bytes");
    assert!(indexed > baseline_idx);

    exec(&rt, "DELETE FROM hosts WHERE id > 0");
    assert!(pool_metric(&rt, "index_memory", "used_bytes") < indexed);
    assert!(pool_metric(&rt, "segment_arena", "used_bytes") >= loaded_seg);
    let _ = assert_budget_pool_sum_identity(&rt);
}

#[test]
fn red_stats_echoes_an_explicitly_configured_memory_budget() {
    let _g = ScopeGuard::new();
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory().with_memory_budget(512 << 20))
        .expect("runtime");
    assert_eq!(
        budget_metric(&rt, "resolved_bytes"),
        Value::UnsignedInteger(512 << 20)
    );
    assert_eq!(budget_metric(&rt, "source"), Value::text("config"));
}

#[test]
fn small_budget_denies_live_entity_growth_didactically_and_keeps_serving() {
    let _g = ScopeGuard::new();
    let budget = 64 * 1024;
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory().with_memory_budget(budget))
        .expect("runtime");
    exec(&rt, "CREATE TABLE budget_gate (id INT, body TEXT)");

    let mut denied = None;
    let mut inserted = 0;
    let pad = "x".repeat(512);
    for id in 0..1_000 {
        if let Err(err) = rt.execute_query(&format!(
            "INSERT INTO budget_gate (id, body) VALUES ({id}, '{pad}')"
        )) {
            denied = Some(err.to_string());
            break;
        }
        inserted += 1;
    }
    assert!(inserted > 0);
    let err = denied.expect("small budget eventually denies");
    for needle in [
        "operation needs ~",
        &format!("bytes over budget {budget}"),
        "largest consumers:",
        "segments",
        "page-cache",
        "indexes",
        "raise the budget or reclaim (see red.stats budget)",
    ] {
        assert!(err.contains(needle), "missing {needle:?} in {err}");
    }

    let readback = exec(&rt, "SELECT COUNT(*) AS n FROM budget_gate");
    assert_eq!(
        only_record(&readback).get("n"),
        Some(&Value::Integer(inserted))
    );
    drop(readback);
    assert_eq!(budget_unsigned(&rt, "admissions_denied"), 1);
    exec(&rt, "CREATE TABLE still_writable (id INT)");
}

#[test]
fn pressure_reclamation_runs_consolidation_before_refusing_growth() {
    let _g = ScopeGuard::new();
    let budget = 168 * 1024;
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory().with_memory_budget(budget))
        .expect("runtime");
    exec(&rt, "CREATE TABLE reclaim_gate (id INT, body TEXT)");

    let pad = "x".repeat(96);
    for first_id in (0..160).step_by(40) {
        let rows = (first_id..first_id + 40)
            .map(|id| format!("({id}, '{pad}')"))
            .collect::<Vec<_>>()
            .join(", ");
        exec(
            &rt,
            &format!("INSERT INTO reclaim_gate (id, body) VALUES {rows}"),
        );
    }
    assert!(budget_unsigned(&rt, "total_used_bytes") <= budget);
    rt.db()
        .store()
        .get_collection("reclaim_gate")
        .expect("collection")
        .force_seal()
        .expect("force seal");

    let before_reclamations = budget_unsigned(&rt, "pressure_reclamations_triggered");
    if let Err(error) = rt.execute_query("DELETE FROM reclaim_gate WHERE id < 159") {
        assert!(error.to_string().contains("bytes over budget"), "{error}");
        for first_id in (0..160).step_by(8) {
            let rows = exec(
                &rt,
                &format!(
                    "SELECT id FROM reclaim_gate WHERE id >= {first_id} AND id < {} ORDER BY id",
                    first_id + 8
                ),
            );
            assert_eq!(rows.result.records.len(), 8);
            for (rec, id) in rows.result.records.iter().zip(first_id..first_id + 8) {
                assert_eq!(rec.get("id"), Some(&Value::Integer(id)));
            }
        }
        for first_id in (0..159).step_by(8) {
            exec(
                &rt,
                &format!(
                    "DELETE FROM reclaim_gate WHERE id >= {first_id} AND id < {}",
                    (first_id + 8).min(159)
                ),
            );
        }
    }
    assert!(rt.db().store().reclaimable_segment_bytes() > 0);

    let pressure_rows = (10_000..10_048)
        .map(|id| format!("({id}, 'pressure')"))
        .collect::<Vec<_>>()
        .join(", ");
    exec(
        &rt,
        &format!("INSERT INTO reclaim_gate (id, body) VALUES {pressure_rows}"),
    );
    assert!(budget_unsigned(&rt, "pressure_reclamations_triggered") > before_reclamations);
    assert!(budget_unsigned(&rt, "pressure_bytes_reclaimed") > 0);
    assert!(budget_unsigned(&rt, "total_used_bytes") <= budget);

    let rows = exec(&rt, "SELECT id FROM reclaim_gate ORDER BY id");
    assert_eq!(rows.result.records.len(), 49);
    for (rec, id) in rows
        .result
        .records
        .iter()
        .zip(std::iter::once(159).chain(10_000..10_048))
    {
        assert_eq!(rec.get("id"), Some(&Value::Integer(id)));
    }
}

#[test]
fn a_zero_memory_budget_is_rejected_at_boot_never_silently_replaced() {
    let _g = ScopeGuard::new();
    let err = RedDBRuntime::with_options(RedDBOptions::in_memory().with_memory_budget(0))
        .err()
        .expect("zero budget must fail boot")
        .to_string();
    for needle in [
        "invalid memory budget `0`",
        "expected a positive byte count",
        "no unlimited mode",
    ] {
        assert!(err.contains(needle), "missing {needle:?} in {err}");
    }
}

#[test]
fn red_stats_scoped_to_a_collection_omits_the_process_budget_section() {
    let _g = ScopeGuard::new();
    let rt = runtime();
    exec_all(
        &rt,
        &[
            "CREATE TABLE users (id INT)",
            "INSERT INTO users (id) VALUES (1)",
        ],
    );
    let scoped = exec(&rt, "SHOW STATS users");
    assert!(scoped
        .result
        .records
        .iter()
        .all(|r| r.get("collection") == Some(&Value::text("users"))));
}

#[test]
fn red_stats_exposes_checkpoint_projection_lag() {
    let _g = ScopeGuard::new();
    let rt = runtime();
    exec_all(
        &rt,
        &[
            "CREATE TABLE events (id INT, name TEXT)",
            "INSERT INTO events (id, name) VALUES (1, 'created')",
        ],
    );
    rt.checkpoint().expect("checkpoint");

    let recs = exec(&rt, "SELECT * FROM red.stats WHERE collection = 'events' AND metric IN ('last_materialized_lsn', 'projection_lag')").result.records;
    assert!(uint_field(find_row(&recs, "metric", "last_materialized_lsn"), "value") > 0);
    assert_eq!(
        uint_field(find_row(&recs, "metric", "projection_lag"), "value"),
        0
    );

    exec(&rt, "INSERT INTO events (id, name) VALUES (2, 'updated')");
    let after = exec(
        &rt,
        "SELECT * FROM red.stats WHERE collection = 'events' AND metric = 'projection_lag'",
    );
    assert!(uint_field(after.result.records.first().expect("lag row"), "value") > 0);
}

#[test]
fn show_schema_desugars_to_red_columns_collection_filter() {
    let _g = ScopeGuard::new();
    let rt = runtime();
    exec(
        &rt,
        "CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT)",
    );
    let via_select = exec(
        &rt,
        "SELECT name, type FROM red.columns WHERE collection = 'users'",
    );
    let via_show = exec(&rt, "SHOW SCHEMA users");
    assert_eq!(via_show.result.columns, cols(COLUMN_COLUMNS));
    let pairs = |r: &reddb::runtime::RuntimeQueryResult| -> Vec<(String, String)> {
        r.result
            .records
            .iter()
            .map(|row| (text(row, "name").to_string(), text(row, "type").to_string()))
            .collect()
    };
    assert_eq!(pairs(&via_show), pairs(&via_select));
}

#[test]
fn red_columns_infers_document_top_level_fields_as_nullable_schema() {
    let _g = ScopeGuard::new();
    let rt = runtime();
    exec_all(
        &rt,
        &[
            r#"INSERT INTO logs DOCUMENT VALUES ({"level":"warn","ip":"10.0.0.1"})"#,
            r#"INSERT INTO logs DOCUMENT VALUES ({"level":"info","msg":"login"})"#,
        ],
    );
    let res = exec(&rt, "SELECT * FROM red.columns WHERE collection = 'logs'").result;
    let names: Vec<&str> = res.records.iter().map(|r| text(r, "name")).collect();
    for expected in ["body", "level", "ip", "msg"] {
        assert!(names.contains(&expected), "names = {names:?}");
    }
    let level = find_row(&res.records, "name", "level");
    assert_eq!(text(level, "type"), "TEXT");
    assert!(!bool_field(level, "nullable"));
    assert!(bool_field(find_row(&res.records, "name", "ip"), "nullable"));
}

#[test]
fn show_indices_lists_all_and_show_indices_on_filters_collection() {
    let _g = ScopeGuard::new();
    let rt = runtime();
    exec_all(
        &rt,
        &[
            "CREATE TABLE users (id INT, email TEXT)",
            "CREATE TABLE orders (id INT, total INT)",
            "INSERT INTO users (id, email) VALUES (1, 'a@example.com')",
            "INSERT INTO users (id, email) VALUES (2, 'b@example.com')",
            "INSERT INTO orders (id, total) VALUES (1, 10)",
            "INSERT INTO orders (id, total) VALUES (2, 20)",
            "CREATE INDEX users_email_idx ON users (email) USING HASH",
            "CREATE UNIQUE INDEX orders_total_idx ON orders (total) USING BTREE",
        ],
    );

    let all = exec(&rt, "SHOW INDEXES");
    assert_eq!(all.result.columns, cols(SHOW_INDEX_COLUMNS));
    let aliases = exec(&rt, "SHOW INDICES");
    assert_eq!(
        query_snapshot(&rt, "SHOW INDEXES ORDER BY name"),
        query_snapshot(&rt, "SHOW INDICES ORDER BY name")
    );

    for (records, name, table, col, kind, unique) in [
        (
            &all.result.records,
            "users_email_idx",
            "users",
            "email",
            "HASH",
            false,
        ),
        (
            &aliases.result.records,
            "orders_total_idx",
            "orders",
            "total",
            "BTREE",
            true,
        ),
    ] {
        let row = find_row(records, "name", name);
        assert_eq!((text(row, "table"), text(row, "kind")), (table, kind));
        assert_eq!(text_array_field(row, "columns"), vec![col.to_string()]);
        assert_eq!(bool_field(row, "unique"), unique);
        assert_eq!(uint_field(row, "entries_indexed"), 2);
    }

    let filtered = exec(&rt, "SHOW INDEXES ON users");
    assert_eq!(filtered.result.columns, cols(SHOW_INDEX_COLUMNS));
    assert!(filtered
        .result
        .records
        .iter()
        .any(|r| text(r, "name") == "users_email_idx"));
    assert!(filtered
        .result
        .records
        .iter()
        .all(|r| text(r, "table") == "users"));
    assert_eq!(
        query_snapshot(&rt, "SHOW INDEXES ON users ORDER BY name"),
        query_snapshot(
            &rt,
            "SELECT * FROM red.show_indexes WHERE table = 'users' ORDER BY name"
        )
    );

    let plan_text = exec(
        &rt,
        "EXPLAIN SELECT * FROM users WHERE email = 'a@example.com'",
    )
    .result
    .records
    .iter()
    .filter_map(|r| match r.get("op") {
        Some(Value::Text(op)) => Some(op.to_string()),
        _ => None,
    })
    .collect::<Vec<_>>()
    .join(",");
    assert!(
        plan_text.contains("index_seek") || plan_text.contains("hash_index"),
        "plan={plan_text}"
    );
}

#[test]
fn show_stats_desugars_to_red_stats() {
    let _g = ScopeGuard::new();
    let rt = runtime();
    exec_all(
        &rt,
        &[
            "CREATE TABLE users (id INT)",
            "CREATE TABLE projects (id INT)",
            "INSERT INTO users (id) VALUES (1)",
        ],
    );
    let single = exec(&rt, "SHOW STATS users").result;
    assert!(single
        .records
        .iter()
        .all(|r| r.get("collection") == Some(&Value::text("users"))));
    let rc = find_row(&single.records, "metric", "row_count");
    assert_eq!(
        (rc.get("entity"), rc.get("value")),
        (Some(&Value::Null), Some(&Value::UnsignedInteger(1)))
    );

    let all = exec(&rt, "SHOW STATS").result;
    let collections: Vec<&str> = all
        .records
        .iter()
        .filter_map(|r| match r.get("collection") {
            Some(Value::Text(n)) => Some(n.as_ref()),
            _ => None,
        })
        .collect();
    assert!(collections.contains(&"users") && collections.contains(&"projects"));
}

#[test]
fn red_columns_returns_empty_for_schemaless_table_contract() {
    let _g = ScopeGuard::new();
    let rt = runtime();
    exec(&rt, "INSERT INTO scratch (id, note) VALUES (1, 'loose')");
    assert_eq!(
        exec(
            &rt,
            "SELECT * FROM red.columns WHERE collection = 'scratch'"
        )
        .result
        .records
        .len(),
        0
    );
}

#[test]
fn red_collections_requires_tenant_for_non_admin_identity() {
    let _g = ScopeGuard::new();
    let rt = runtime();
    exec(&rt, "CREATE TABLE events (id INT)");
    set_current_connection_id(24401);
    set_current_auth_identity("alice".to_string(), Role::Read);
    assert!(rt
        .execute_query("SELECT * FROM red.collections")
        .expect_err("rejected")
        .to_string()
        .contains("active tenant"));

    set_current_tenant("acme".to_string());
    let res = exec(
        &rt,
        "SELECT tenant_id FROM red.collections WHERE name = 'events'",
    );
    assert_eq!(
        only_record(&res).get("tenant_id"),
        Some(&Value::text("acme"))
    );
}

#[test]
fn red_collections_admin_identity_bypasses_tenant_requirement() {
    let _g = ScopeGuard::new();
    let rt = runtime();
    exec(&rt, "CREATE TABLE admin_visible (id INT)");
    set_current_connection_id(24402);
    set_current_auth_identity("root".to_string(), Role::Admin);
    let res = exec(
        &rt,
        "SELECT tenant_id FROM red.collections WHERE name = 'admin_visible'",
    );
    assert_eq!(only_record(&res).get("tenant_id"), Some(&Value::Null));
}

#[test]
fn red_schema_dml_is_read_only() {
    let _g = ScopeGuard::new();
    let rt = runtime();
    for sql in [
        "INSERT INTO red.collections (name) VALUES ('x')",
        "UPDATE red.collections SET name = 'x'",
        "DELETE FROM red.collections WHERE name = 'x'",
    ] {
        let err = rt.execute_query(sql).expect_err(sql).to_string();
        assert!(err.contains("system schema is read-only"), "{sql}: {err}");
    }
}

#[test]
fn red_stats_exposes_the_process_consolidation_thresholds() {
    let _g = ScopeGuard::new();
    let rt = runtime();
    let res = exec(
        &rt,
        &format!("SELECT * FROM red.stats WHERE collection = '{CONSOLIDATION_COLLECTION}'"),
    )
    .result;
    assert_eq!(res.columns, cols(STATS_COLUMNS));
    let metrics: Vec<&str> = res.records.iter().map(|r| text(r, "metric")).collect();
    assert_eq!(
        metrics,
        vec![
            "tombstone_ratio_threshold",
            "fragmentation_ratio_threshold",
            "entities_per_tick"
        ]
    );
    assert!(res
        .records
        .iter()
        .all(|r| r.get("entity") == Some(&Value::Null)));

    for metric in ["tombstone_ratio_threshold", "fragmentation_ratio_threshold"] {
        match find_row(&res.records, "metric", metric).get("value") {
            Some(Value::Float(r)) => assert!(*r > 0.0 && *r < 1.0, "{metric}={r}"),
            other => panic!("{metric} should be float, got {other:?}"),
        }
    }
    assert!(
        uint_field(
            find_row(&res.records, "metric", "entities_per_tick"),
            "value"
        ) > 0
    );
}

#[test]
fn red_stats_exposes_per_collection_consolidation_counters() {
    let _g = ScopeGuard::new();
    let rt = runtime();
    exec_all(
        &rt,
        &[
            "CREATE TABLE users (id INT, name TEXT)",
            "INSERT INTO users (id, name) VALUES (1, 'alice')",
        ],
    );
    let res = exec(&rt, "SELECT * FROM red.stats WHERE collection = 'users'").result;
    for metric in CONSOLIDATION_COUNTERS {
        let row = find_row(&res.records, "metric", metric);
        assert_eq!(
            (row.get("entity"), row.get("value")),
            (Some(&Value::Null), Some(&Value::UnsignedInteger(0)))
        );
    }
    assert!(!res
        .records
        .iter()
        .any(|r| r.get("metric") == Some(&Value::text("compact_ops"))));
}

#[test]
fn red_stats_scoped_to_a_collection_omits_the_process_consolidation_thresholds() {
    let _g = ScopeGuard::new();
    let rt = runtime();
    exec_all(
        &rt,
        &[
            "CREATE TABLE users (id INT)",
            "INSERT INTO users (id) VALUES (1)",
        ],
    );
    let scoped = exec(&rt, "SHOW STATS users");
    assert!(scoped
        .result
        .records
        .iter()
        .all(|r| r.get("collection") == Some(&Value::text("users"))));
}
