//! Comprehensive end-to-end ADR 0087 (Canonical Collection Taxonomy & Contract v2)
//! integration test suite covering all four architectural layers:
//!
//! - Layer 1: All 8 Core Models + Profiles + `red.collections` (`model`, `profile`, `traits`),
//!   `SHOW KV` / `SHOW CONFIGS` / `SHOW VAULTS` profile filtering, legacy decode compatibility,
//!   fail-closed `Mixed`/probabilistic model rejection, and `blockchain`/`vector.turbo`
//!   contract persistence without `red.config` pollution across checkpoint + reopen.
//! - Layer 2: Universal TTL / Retention matrix across Table, Document, KV, Vector, Queue,
//!   TimeSeries/Hypertable (O(1) chunk drop), and Stream (ordered retention sweep), plus
//!   Ledger immutability guard, Graph node-to-edge TTL cascade, and Cluster Range-Owner-Only
//!   sweep invariant.
//! - Layer 3: Tier B SQL Statistical Analytics (`APPROX_COUNT_DISTINCT`, `APPROX_PERCENTILE`,
//!   `APPROX_TOP_K`, and composable multi-tier `HLL_STATE`/`HLL_MERGE`/`HLL_COUNT` and
//!   `TDIGEST_STATE`/`TDIGEST_MERGE`/`TDIGEST_QUANTILE` rollups).
//! - Layer 4: `red.sketches` auxiliary service lifecycle, strict isolation from
//!   `red.collections` / `SHOW COLLECTIONS` / `red.config`, DML rejection against live
//!   sketches, and durability across persistent checkpoint + reopen.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use reddb_engine::catalog::codec::{
    collection_contract_from_json, collection_contract_to_json, collection_model_from_persisted,
    collection_model_from_str, collection_model_to_persisted,
};
use reddb_file::{DurableControlPlaneKind, FileControlPlaneLog};
use reddb_server::auth::{AuthConfig, AuthStore};
use reddb_server::cluster::slot::PRODUCTION_HASH_SLOT_COUNT;
use reddb_server::cluster::{
    ClusterCatalogEvent, ClusterConfig, ClusterPeerInfo, LiveClusterCoordinator, WireRangeOwnership,
};
use reddb_server::replication::supervisor::{SupervisorConfig, SupervisorMode, SupervisorNode};
use reddb_server::replication::FailoverProfile;
use reddb_server::storage::{EntityData, EntityKind, SegmentManager, StorageDeployPreset};
use reddb_server::{RedDBError, RedDBOptions, RedDBRuntime, RuntimeQueryResult};
use reddb_types::catalog::{
    CollectionModel, GraphProfile, KvProfile, TableProfile, TimeSeriesProfile, VectorIndexStrategy,
};
use reddb_types::Value;

const TEST_VAULT_CERT: &str = "000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f";

fn rt() -> RedDBRuntime {
    RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("in-memory runtime boots")
}

fn rt_with_vault() -> (tempfile::TempDir, RedDBRuntime) {
    let dir = tempfile::tempdir().expect("vault tempdir");
    let path = dir.path().join("vault_taxonomy.rdb");
    let opts = RedDBOptions::persistent(&path)
        .with_storage_profile(StorageDeployPreset::Serverless.selection())
        .expect("serverless paged profile");
    let runtime = RedDBRuntime::with_options(opts).expect("vault runtime boots");
    let pager = runtime.db().store().pager().cloned().expect("pager");
    let auth = Arc::new(
        AuthStore::with_vault_certificate(AuthConfig::default(), pager, TEST_VAULT_CERT)
            .expect("vault auth store"),
    );
    auth.ensure_vault_secret_key();
    runtime.set_auth_store(auth);
    (dir, runtime)
}

fn visible_entity_count(rt: &RedDBRuntime, collection: &str) -> usize {
    let Some(manager) = rt.db().store().get_collection(collection) else {
        return 0;
    };
    manager
        .query_all(|e| SegmentManager::scan_entity_visible(None, e))
        .len()
}

fn exec(rt: &RedDBRuntime, sql: &str) -> RuntimeQueryResult {
    rt.execute_query(sql)
        .unwrap_or_else(|err| panic!("query failed: {sql}\n{err:?}"))
}

fn now_unix_ms() -> u64 {
    u64::try_from(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("system clock after epoch")
            .as_millis(),
    )
    .expect("unix millis fit u64")
}

fn text_col(row: &reddb_server::storage::query::UnifiedRecord, col: &str) -> String {
    match row.get(col) {
        Some(Value::Text(s)) => s.to_string(),
        other => panic!("expected text column '{col}', got {other:?}"),
    }
}

fn int_col(row: &reddb_server::storage::query::UnifiedRecord, col: &str) -> i64 {
    match row.get(col) {
        Some(Value::Integer(v)) => *v,
        Some(Value::UnsignedInteger(v)) => i64::try_from(*v).expect("u64 fits i64"),
        other => panic!("expected integer column '{col}', got {other:?}"),
    }
}

fn uint_col(row: &reddb_server::storage::query::UnifiedRecord, col: &str) -> u64 {
    match row.get(col) {
        Some(Value::UnsignedInteger(v)) => *v,
        Some(Value::Integer(v)) if *v >= 0 => *v as u64,
        other => panic!("expected unsigned integer column '{col}', got {other:?}"),
    }
}

fn float_col(row: &reddb_server::storage::query::UnifiedRecord, col: &str) -> f64 {
    match row.get(col) {
        Some(Value::Float(v)) => *v,
        Some(Value::Integer(v)) => *v as f64,
        Some(Value::UnsignedInteger(v)) => *v as f64,
        other => panic!("expected float column '{col}', got {other:?}"),
    }
}

fn bool_col(row: &reddb_server::storage::query::UnifiedRecord, col: &str) -> bool {
    match row.get(col) {
        Some(Value::Boolean(v)) => *v,
        other => panic!("expected bool column '{col}', got {other:?}"),
    }
}

fn string_array_col(row: &reddb_server::storage::query::UnifiedRecord, col: &str) -> Vec<String> {
    match row.get(col) {
        Some(Value::Array(items)) => items
            .iter()
            .map(|item| match item {
                Value::Text(s) => s.to_string(),
                other => panic!("expected text element in '{col}', got {other:?}"),
            })
            .collect(),
        other => panic!("expected array column '{col}', got {other:?}"),
    }
}

fn red_config_keys_matching(rt: &RedDBRuntime, predicate: impl Fn(&str) -> bool) -> Vec<String> {
    let Some(manager) = rt.db().store().get_collection("red.config") else {
        return Vec::new();
    };
    manager
        .query_all(|_| true)
        .into_iter()
        .filter_map(|entity| {
            let EntityData::Row(row) = entity.data else {
                return None;
            };
            let named = row.named?;
            let Value::Text(key) = named.get("key")? else {
                return None;
            };
            predicate(key.as_ref()).then(|| key.to_string())
        })
        .collect()
}

// ============================================================================
// Layer 1 — All 8 Core Models, Profiles, red.collections, Codec & Persistence
// ============================================================================

#[test]
fn layer1_all_eight_core_models_profiles_and_red_collections_metadata() {
    let (_dir, rt) = rt_with_vault();

    // 1. Table(Standard) + TTL trait
    exec(
        &rt,
        "CREATE TABLE orders (id INT, total DOUBLE) WITH TTL 60s",
    );
    // 2. Table(Ledger) via KIND blockchain
    exec(&rt, "CREATE COLLECTION audit_ledger KIND blockchain");
    // 3. Document
    exec(&rt, "CREATE DOCUMENT articles");
    // 4. Kv(Standard)
    exec(&rt, "CREATE KV sessions");
    // 5. Kv(Config)
    exec(&rt, "CREATE CONFIG app_settings");
    // 6. Kv(Vault)
    exec(&rt, "CREATE VAULT api_secrets");
    // 7. Graph(Standard)
    exec(&rt, "CREATE GRAPH social_net");
    // 8. Vector (Standard)
    exec(&rt, "CREATE VECTOR embeddings_std DIM 4 METRIC cosine");
    // 9. Vector (Turbo strategy trait)
    exec(
        &rt,
        "CREATE COLLECTION embeddings_turbo KIND vector.turbo DIM 4 METRIC cosine",
    );
    // 10. TimeSeries(Standard) + retention trait
    exec(&rt, "CREATE TIMESERIES sensor_ts RETENTION 7 d");
    // 11. TimeSeries(Metrics) + retention trait
    exec(&rt, "CREATE METRICS service_metrics RETENTION 30 m");
    // 12. Queue + TTL trait
    exec(&rt, "CREATE QUEUE work_jobs WITH TTL 30s");
    // 13. Stream + append_only trait
    exec(&rt, "CREATE COLLECTION event_stream KIND stream");

    let catalog = exec(
        &rt,
        "SELECT name, model, profile, traits FROM red.collections WHERE internal = false",
    );

    let mut by_name: BTreeMap<String, (String, String, Vec<String>)> = BTreeMap::new();
    for row in &catalog.result.records {
        let name = text_col(row, "name");
        let model = text_col(row, "model");
        let profile = text_col(row, "profile");
        let traits = string_array_col(row, "traits");
        by_name.insert(name, (model, profile, traits));
    }

    let expected: [(&str, &str, &str, &[&str]); 13] = [
        ("orders", "table", "standard", &["ttl"]),
        ("audit_ledger", "table", "ledger", &["append_only"]),
        ("articles", "document", "standard", &[]),
        ("sessions", "kv", "standard", &[]),
        ("app_settings", "kv", "config", &[]),
        ("api_secrets", "kv", "vault", &[]),
        ("social_net", "graph", "standard", &[]),
        ("embeddings_std", "vector", "standard", &["turbo"]),
        ("embeddings_turbo", "vector", "standard", &["turbo"]),
        (
            "sensor_ts",
            "time_series",
            "standard",
            &["append_only", "columnar", "hypertable", "ttl"],
        ),
        ("service_metrics", "time_series", "metrics", &["retention"]),
        ("work_jobs", "queue", "standard", &["ttl"]),
        ("event_stream", "stream", "standard", &["append_only"]),
    ];

    for (name, exp_model, exp_profile, exp_traits) in expected {
        let (model, profile, traits) = by_name
            .get(name)
            .unwrap_or_else(|| panic!("missing collection '{name}' in red.collections"));
        assert_eq!(model, exp_model, "wrong model for '{name}'");
        assert_eq!(profile, exp_profile, "wrong profile for '{name}'");
        for required_trait in exp_traits {
            assert!(
                traits.iter().any(|t| t == required_trait),
                "expected trait '{required_trait}' on '{name}', got {traits:?}"
            );
        }
        if exp_traits.is_empty() {
            assert!(
                traits.is_empty(),
                "expected empty traits on '{name}', got {traits:?}"
            );
        }
    }

    // Verify all 8 distinct core models are represented in the catalog.
    let distinct_models: BTreeSet<&str> = by_name.values().map(|(m, _, _)| m.as_str()).collect();
    assert_eq!(
        distinct_models,
        BTreeSet::from([
            "document",
            "graph",
            "kv",
            "queue",
            "stream",
            "table",
            "time_series",
            "vector",
        ])
    );
}

#[test]
fn layer1_show_kv_configs_vaults_filter_by_kv_profile() {
    let (_dir, rt) = rt_with_vault();

    exec(&rt, "CREATE KV kv_cache");
    exec(&rt, "CREATE KV kv_sessions");
    exec(&rt, "CREATE CONFIG cfg_flags");
    exec(&rt, "CREATE CONFIG cfg_limits");
    exec(&rt, "CREATE VAULT vault_keys");
    exec(&rt, "CREATE VAULT vault_tokens");
    exec(&rt, "CREATE TABLE unrelated_tbl (id INT)");

    let names_of = |sql: &str| -> BTreeSet<String> {
        exec(&rt, sql)
            .result
            .records
            .iter()
            .filter(|row| !matches!(row.get("internal"), Some(Value::Boolean(true))))
            .map(|row| text_col(row, "name"))
            .collect()
    };

    let kv_names = names_of("SHOW KV");
    assert_eq!(
        kv_names,
        BTreeSet::from(["kv_cache".to_string(), "kv_sessions".to_string()]),
        "SHOW KV must return only KvProfile::Standard collections"
    );
    assert_eq!(names_of("SHOW KVS"), kv_names);

    let config_names = names_of("SHOW CONFIGS");
    assert_eq!(
        config_names,
        BTreeSet::from(["cfg_flags".to_string(), "cfg_limits".to_string()]),
        "SHOW CONFIGS must return only KvProfile::Config collections"
    );

    let vault_names = names_of("SHOW VAULTS");
    assert_eq!(
        vault_names,
        BTreeSet::from(["vault_keys".to_string(), "vault_tokens".to_string()]),
        "SHOW VAULTS must return only KvProfile::Vault collections"
    );
}

#[test]
fn layer1_legacy_decode_compat_and_mixed_fail_closed_rejection() {
    // 1. Legacy flat profile strings still decode into canonical nested Model(Profile) ADTs.
    assert_eq!(
        collection_model_from_str("config").expect("legacy config"),
        CollectionModel::Kv(KvProfile::Config)
    );
    assert_eq!(
        collection_model_from_str("vault").expect("legacy vault"),
        CollectionModel::Kv(KvProfile::Vault)
    );
    assert_eq!(
        collection_model_from_str("metrics").expect("legacy metrics"),
        CollectionModel::TimeSeries(TimeSeriesProfile::Metrics)
    );
    assert_eq!(
        collection_model_from_str("time_series").expect("legacy time_series"),
        CollectionModel::TimeSeries(TimeSeriesProfile::Standard)
    );

    // 2. Canonical (model, profile) pairs round-trip cleanly across all 8 models & profiles.
    let canonical_models = [
        CollectionModel::Table(TableProfile::Standard),
        CollectionModel::Table(TableProfile::Ledger),
        CollectionModel::Document,
        CollectionModel::Kv(KvProfile::Standard),
        CollectionModel::Kv(KvProfile::Config),
        CollectionModel::Kv(KvProfile::Vault),
        CollectionModel::Graph(GraphProfile::Standard),
        CollectionModel::Graph(GraphProfile::Tree),
        CollectionModel::Vector,
        CollectionModel::TimeSeries(TimeSeriesProfile::Standard),
        CollectionModel::TimeSeries(TimeSeriesProfile::Metrics),
        CollectionModel::Queue,
        CollectionModel::Stream,
    ];
    for model in canonical_models {
        let (wire_model, wire_profile) = collection_model_to_persisted(model);
        let decoded = collection_model_from_persisted(wire_model, wire_profile)
            .unwrap_or_else(|e| panic!("round-trip failed for {model:?}: {e}"));
        assert_eq!(decoded, model);
    }

    // 3. Cross-model profile mismatches fail closed.
    for (model, bad_profile) in [
        ("table", "vault"),
        ("kv", "ledger"),
        ("document", "ledger"),
        ("graph", "metrics"),
        ("timeseries", "tree"),
        ("stream", "ledger"),
    ] {
        assert!(
            collection_model_from_persisted(model, Some(bad_profile)).is_err(),
            "expected mismatched ({model}, {bad_profile}) to fail closed"
        );
    }

    // 4. CollectionModel::Mixed fails closed on direct decode AND contract JSON decode.
    let mixed_err = collection_model_from_str("mixed").expect_err("mixed must fail closed");
    assert!(
        mixed_err.to_string().contains("retired") && mixed_err.to_string().contains("0087"),
        "unexpected mixed decode error: {mixed_err}"
    );

    let sample_rt = rt();
    exec(&sample_rt, "CREATE TABLE legacy_mixed (id INT)");
    let base_contract = sample_rt
        .db()
        .collection_contract("legacy_mixed")
        .expect("contract exists");
    let mut contract_json = collection_contract_to_json(&base_contract);
    contract_json["declared_model"] = reddb_types::json::Value::String("mixed".to_string());
    let json_err = collection_contract_from_json(&contract_json)
        .expect_err("contract JSON with declared_model='mixed' must fail closed");
    assert!(
        json_err.to_string().contains("mixed"),
        "unexpected contract JSON mixed error: {json_err}"
    );

    // 5. Retired standalone probabilistic models fail closed with red.sketches guidance.
    for retired in ["hll", "sketch", "filter"] {
        let err = collection_model_from_str(retired)
            .expect_err("retired probabilistic model must fail closed");
        assert!(
            err.to_string().contains("red.sketches"),
            "expected red.sketches message for {retired}, got {err}"
        );
    }
}

#[test]
fn layer1_blockchain_and_vector_turbo_persist_on_contract_without_red_config_pollution() {
    let dir = tempfile::tempdir().expect("tempdir");
    let db_path = dir.path().join("adr0087_contract.rdb");

    {
        let rt = RedDBRuntime::with_options(RedDBOptions::persistent(&db_path))
            .expect("open persistent runtime");
        exec(&rt, "CREATE COLLECTION ledger_persist KIND blockchain");
        exec(
            &rt,
            "INSERT INTO ledger_persist (actor, action) VALUES ('alice', 'deploy')",
        );
        exec(
            &rt,
            "CREATE COLLECTION turbo_persist KIND vector.turbo DIM 4 METRIC cosine",
        );
        exec(
            &rt,
            "INSERT INTO turbo_persist VECTOR (dense, content) VALUES ([1.0, 0.0, 0.0, 0.0], 'doc-a')",
        );

        // Zero legacy `collection.<name>.kind` markers in red.config.
        let kind_markers = red_config_keys_matching(&rt, |k| {
            k.starts_with("collection.") && k.ends_with(".kind")
        });
        assert!(
            kind_markers.is_empty(),
            "unexpected collection.<name>.kind pollution in red.config: {kind_markers:?}"
        );

        let ledger_contract = rt
            .db()
            .collection_contract("ledger_persist")
            .expect("ledger contract");
        assert_eq!(ledger_contract.declared_model, CollectionModel::LEDGER);
        assert!(ledger_contract.is_ledger());

        let turbo_contract = rt
            .db()
            .collection_contract("turbo_persist")
            .expect("turbo contract");
        assert_eq!(turbo_contract.declared_model, CollectionModel::Vector);
        assert_eq!(
            turbo_contract.vector_index_strategy,
            VectorIndexStrategy::Turbo
        );
        assert!(turbo_contract.is_vector_turbo());

        rt.checkpoint().expect("checkpoint persistent db");
    }

    // Reopen from disk and verify contracts, traits, data, and zero config pollution survive.
    let reopened = RedDBRuntime::with_options(RedDBOptions::persistent(&db_path))
        .expect("reopen persistent runtime");

    let kind_markers = red_config_keys_matching(&reopened, |k| {
        k.starts_with("collection.") && k.ends_with(".kind")
    });
    assert!(
        kind_markers.is_empty(),
        "unexpected red.config kind pollution after reopen: {kind_markers:?}"
    );

    let ledger_contract = reopened
        .db()
        .collection_contract("ledger_persist")
        .expect("ledger contract after reopen");
    assert_eq!(ledger_contract.declared_model, CollectionModel::LEDGER);

    let turbo_contract = reopened
        .db()
        .collection_contract("turbo_persist")
        .expect("turbo contract after reopen");
    assert_eq!(
        turbo_contract.vector_index_strategy,
        VectorIndexStrategy::Turbo
    );

    let catalog = exec(
        &reopened,
        "SELECT name, model, profile, traits FROM red.collections WHERE internal = false",
    );
    let mut found = BTreeMap::new();
    for row in &catalog.result.records {
        found.insert(
            text_col(row, "name"),
            (
                text_col(row, "model"),
                text_col(row, "profile"),
                string_array_col(row, "traits"),
            ),
        );
    }
    let (lm, lp, lt) = found.get("ledger_persist").expect("ledger in catalog");
    assert_eq!((lm.as_str(), lp.as_str()), ("table", "ledger"));
    assert!(lt.contains(&"append_only".to_string()), "{lt:?}");

    let (tm, tp, tt) = found.get("turbo_persist").expect("turbo in catalog");
    assert_eq!((tm.as_str(), tp.as_str()), ("vector", "standard"));
    assert!(tt.contains(&"turbo".to_string()), "{tt:?}");

    // Ledger immutability and rows survive reopen (genesis + 1 inserted row = 2 rows).
    let rows = exec(&reopened, "SELECT * FROM ledger_persist");
    assert_eq!(rows.result.records.len(), 2);
    let update_err = reopened
        .execute_query("UPDATE ledger_persist SET actor = 'mallory' WHERE actor = 'alice'")
        .expect_err("reopened ledger must remain immutable");
    assert!(
        matches!(update_err, RedDBError::InvalidOperation(_)),
        "unexpected update error: {update_err:?}"
    );

    // Vector row survives reopen.
    let vec_rows = exec(&reopened, "SELECT * FROM turbo_persist");
    assert_eq!(vec_rows.result.records.len(), 1);
}

// ============================================================================
// Layer 2 — Universal TTL / Retention Matrix & Cluster Ownership Guard
// ============================================================================

#[test]
fn layer2_universal_ttl_expiration_across_table_document_kv_vector_and_queue() {
    let rt = rt();
    let now = now_unix_ms();
    let past = now.saturating_sub(30_000);
    let future = now.saturating_add(3_600_000);

    // 1. Table
    exec(&rt, "CREATE TABLE ttl_tbl (id INT, label TEXT)");
    exec(
        &rt,
        &format!("INSERT INTO ttl_tbl (id, label) VALUES (1, 'expired') WITH EXPIRES AT {past}"),
    );
    exec(
        &rt,
        &format!("INSERT INTO ttl_tbl (id, label) VALUES (2, 'live') WITH EXPIRES AT {future}"),
    );

    // 2. Document
    exec(&rt, "CREATE DOCUMENT ttl_docs");
    exec(
        &rt,
        &format!(
            r#"INSERT INTO ttl_docs DOCUMENT VALUES ({{"tag":"expired"}}) WITH EXPIRES AT {past}"#
        ),
    );
    exec(
        &rt,
        &format!(
            r#"INSERT INTO ttl_docs DOCUMENT VALUES ({{"tag":"live"}}) WITH EXPIRES AT {future}"#
        ),
    );

    // 3. KV
    exec(&rt, "CREATE KV ttl_kv");
    exec(
        &rt,
        &format!(
            "INSERT INTO ttl_kv KV (key, value) VALUES ('k_expired', 'gone') WITH EXPIRES AT {past}"
        ),
    );
    exec(
        &rt,
        &format!(
            "INSERT INTO ttl_kv KV (key, value) VALUES ('k_live', 'stay') WITH EXPIRES AT {future}"
        ),
    );

    // 4. Vector
    exec(&rt, "CREATE VECTOR ttl_vecs DIM 3 METRIC cosine");
    exec(
        &rt,
        &format!(
            "INSERT INTO ttl_vecs VECTOR (dense, content) VALUES ([1.0, 0.0, 0.0], 'expired') WITH EXPIRES AT {past}"
        ),
    );
    exec(
        &rt,
        &format!(
            "INSERT INTO ttl_vecs VECTOR (dense, content) VALUES ([0.0, 1.0, 0.0], 'live') WITH EXPIRES AT {future}"
        ),
    );

    // 5. Queue (default TTL on queue + durable non-TTL queue for control)
    exec(&rt, "CREATE QUEUE ttl_q_exp WITH TTL 1ms");
    exec(&rt, "QUEUE PUSH ttl_q_exp 'short-lived'");
    exec(&rt, "CREATE QUEUE ttl_q_keep");
    exec(&rt, "QUEUE PUSH ttl_q_keep 'persistent-job'");
    std::thread::sleep(Duration::from_millis(25));

    // Trigger explicit TTL sweeps (idempotent even if background maintenance
    // already swept some collections before this tick).
    let _ = rt.sweep_individual_ttl_tick(128);
    let _ = rt.sweep_individual_ttl_tick(128);

    let tbl_rows = exec(&rt, "SELECT label FROM ttl_tbl").result.records;
    assert_eq!(tbl_rows.len(), 1);
    assert_eq!(text_col(&tbl_rows[0], "label"), "live");
    assert_eq!(
        visible_entity_count(&rt, "ttl_tbl"),
        1,
        "expired table row must be physically swept"
    );

    assert_eq!(
        visible_entity_count(&rt, "ttl_docs"),
        1,
        "expired document must be physically swept"
    );

    let kv_expired = exec(&rt, "KV GET ttl_kv.k_expired");
    assert!(
        kv_expired.result.records.is_empty()
            || matches!(kv_expired.result.records[0].get("value"), Some(Value::Null)),
        "expired KV key should be gone: {:?}",
        kv_expired.result.records
    );
    let kv_live = exec(&rt, "KV GET ttl_kv.k_live");
    assert_eq!(kv_live.result.records.len(), 1);
    assert_eq!(text_col(&kv_live.result.records[0], "value"), "stay");
    assert_eq!(
        visible_entity_count(&rt, "ttl_kv"),
        1,
        "expired KV entry must be physically swept"
    );

    let vec_rows = exec(&rt, "SELECT content FROM ttl_vecs").result.records;
    assert_eq!(vec_rows.len(), 1);
    assert_eq!(text_col(&vec_rows[0], "content"), "live");
    assert_eq!(
        visible_entity_count(&rt, "ttl_vecs"),
        1,
        "expired vector must be physically swept"
    );

    assert_eq!(
        visible_entity_count(&rt, "ttl_q_exp"),
        0,
        "expired queue message must be physically swept"
    );
    assert_eq!(
        visible_entity_count(&rt, "ttl_q_keep"),
        1,
        "non-expiring queue message must survive"
    );
}

#[test]
fn layer2_timeseries_hypertable_o1_chunk_drop_and_stream_ordered_retention_sweep() {
    let rt = rt();
    let now = now_unix_ms();

    // 1. Hypertable O(1) chunk drop
    exec(
        &rt,
        "CREATE HYPERTABLE ts_o1 TIME_COLUMN ts CHUNK_INTERVAL '1s' TTL '5s'",
    );
    let old_chunk_ns = now.saturating_sub(120_000).saturating_mul(1_000_000);
    let fresh_chunk_ns = now.saturating_mul(1_000_000);
    rt.db()
        .hypertables()
        .route("ts_o1", old_chunk_ns)
        .expect("old chunk");
    rt.db()
        .hypertables()
        .route("ts_o1", fresh_chunk_ns)
        .expect("fresh chunk");
    assert_eq!(rt.db().hypertables().show_chunks("ts_o1").len(), 2);

    // 2. Append-only ordered Stream with retention policy
    exec(&rt, "CREATE COLLECTION audit_stream KIND stream");
    let old_1 = now.saturating_sub(60_000);
    let old_2 = now.saturating_sub(30_000);
    let fresh_1 = now.saturating_sub(500);
    let fresh_2 = now;
    for (ts, payload) in [
        (old_1, "old-1"),
        (old_2, "old-2"),
        (fresh_1, "fresh-1"),
        (fresh_2, "fresh-2"),
    ] {
        exec(
            &rt,
            &format!("INSERT INTO audit_stream (created_at, payload) VALUES ({ts}, '{payload}')"),
        );
    }
    exec(&rt, "ALTER COLLECTION audit_stream SET RETENTION 5 s");

    // Run retention sweep tick.
    rt.sweep_retention_tick(64);

    // Hypertable old chunk dropped in O(1); fresh chunk survives.
    assert_eq!(
        rt.db().hypertables().show_chunks("ts_o1").len(),
        1,
        "expected the expired chunk without rows to leave the list"
    );

    // Stream expired prefix swept in order; fresh tail survives.
    let stream_rows = exec(
        &rt,
        "SELECT payload FROM audit_stream ORDER BY created_at ASC",
    );
    let payloads: Vec<String> = stream_rows
        .result
        .records
        .iter()
        .map(|r| text_col(r, "payload"))
        .collect();
    assert_eq!(payloads, vec!["fresh-1", "fresh-2"]);
}

#[test]
fn layer2_ledger_immutability_guard_rejects_ttl_and_retention() {
    let rt = rt();
    exec(&rt, "CREATE COLLECTION ledger_guard KIND blockchain");

    let ttl_err = rt
        .execute_query("INSERT INTO ledger_guard (event) VALUES ('a') WITH TTL 60s")
        .expect_err("ledger must reject per-row WITH TTL");
    assert!(
        matches!(ttl_err, RedDBError::InvalidOperation(ref m) if m.contains("hash chain")),
        "unexpected WITH TTL error: {ttl_err:?}"
    );

    let exp_err = rt
        .execute_query(
            "INSERT INTO ledger_guard (event) VALUES ('a') WITH EXPIRES AT 9999999999000",
        )
        .expect_err("ledger must reject per-row WITH EXPIRES AT");
    assert!(
        matches!(exp_err, RedDBError::InvalidOperation(ref m) if m.contains("hash chain")),
        "unexpected WITH EXPIRES AT error: {exp_err:?}"
    );

    let ret_err = rt
        .execute_query("ALTER COLLECTION ledger_guard SET RETENTION 7 d")
        .expect_err("ledger must reject ALTER ... SET RETENTION");
    assert!(
        matches!(ret_err, RedDBError::InvalidOperation(ref m) if m.contains("hash chain")),
        "unexpected SET RETENTION error: {ret_err:?}"
    );

    // Valid append without TTL/retention still succeeds and chains onto genesis.
    exec(&rt, "INSERT INTO ledger_guard (event) VALUES ('valid')");
    let rows = exec(&rt, "SELECT * FROM ledger_guard");
    assert_eq!(rows.result.records.len(), 2, "genesis + 1 valid block");
}

#[test]
fn layer2_graph_node_ttl_expiry_cascades_both_outgoing_and_incoming_incident_edges() {
    let rt = rt();
    let past = now_unix_ms().saturating_sub(20_000);

    exec(&rt, "CREATE GRAPH dep_graph");
    exec(
        &rt,
        &format!(
            "INSERT INTO dep_graph NODE (label, node_type) VALUES ('ephemeral', 'Service') WITH EXPIRES AT {past}"
        ),
    );
    exec(
        &rt,
        "INSERT INTO dep_graph NODE (label, node_type) VALUES ('core_a', 'Service')",
    );
    exec(
        &rt,
        "INSERT INTO dep_graph NODE (label, node_type) VALUES ('core_b', 'Service')",
    );

    // Outgoing incident edge, incoming incident edge, and unrelated live edge.
    exec(
        &rt,
        "INSERT INTO dep_graph EDGE (from, to, label) VALUES ('ephemeral', 'core_a', 'CALLS')",
    );
    exec(
        &rt,
        "INSERT INTO dep_graph EDGE (from, to, label) VALUES ('core_b', 'ephemeral', 'DEPENDS_ON')",
    );
    exec(
        &rt,
        "INSERT INTO dep_graph EDGE (from, to, label) VALUES ('core_a', 'core_b', 'LINKS')",
    );

    let _ = rt.sweep_individual_ttl_tick(64);

    let manager = rt
        .db()
        .store()
        .get_collection("dep_graph")
        .expect("dep_graph exists");
    let mut node_id_to_label = BTreeMap::new();
    let mut nodes = Vec::new();
    let mut edges = Vec::new();
    for entity in manager.query_all(|e| SegmentManager::scan_entity_visible(None, e)) {
        match &entity.kind {
            EntityKind::GraphNode(n) => {
                node_id_to_label.insert(entity.id.raw().to_string(), n.label.clone());
                nodes.push(n.label.clone());
            }
            EntityKind::GraphEdge(e) => edges.push((e.from_node.clone(), e.to_node.clone())),
            _ => {}
        }
    }
    nodes.sort();
    assert_eq!(nodes, vec!["core_a", "core_b"]);
    let resolved_edges: Vec<(String, String)> = edges
        .into_iter()
        .map(|(from, to)| {
            (
                node_id_to_label.get(&from).cloned().unwrap_or(from),
                node_id_to_label.get(&to).cloned().unwrap_or(to),
            )
        })
        .collect();
    assert_eq!(
        resolved_edges,
        vec![("core_a".to_string(), "core_b".to_string())],
        "no dangling edges may remain after node expiry"
    );
}

fn full_slot_wire_range(
    collection: &str,
    range_id: u64,
    owner_id: &str,
    mirror_id: &str,
    epoch: u64,
) -> WireRangeOwnership {
    WireRangeOwnership {
        collection: collection.to_string(),
        range_id,
        shard_key_mode: "hash".to_string(),
        slot_start: 0,
        slot_end: PRODUCTION_HASH_SLOT_COUNT,
        owner_id: owner_id.to_string(),
        hot_mirror_replicas: vec![mirror_id.to_string()],
        replication_factor: 2,
        ownership_epoch: epoch,
        catalog_version: epoch,
    }
}

fn commit_catalog_events(cp_log: &FileControlPlaneLog, term: u64, events: &[ClusterCatalogEvent]) {
    let mut last = None;
    for event in events {
        let payload = serde_json::to_vec(event).expect("serialize cluster catalog event");
        last = Some(
            cp_log
                .append(term, DurableControlPlaneKind::OwnershipTransition, payload)
                .expect("append control plane event"),
        );
    }
    if let Some(entry) = last {
        cp_log
            .commit_entry(&entry)
            .expect("commit control plane entries");
    }
}

fn attach_two_node_coordinator(
    rt: &RedDBRuntime,
    handle: tokio::runtime::Handle,
) -> (Arc<SupervisorNode>, Arc<LiveClusterCoordinator>) {
    let peers = vec![
        ClusterPeerInfo::data(
            "node-1",
            "http://127.0.0.1:19101",
            "http://127.0.0.1:19201",
            "",
        ),
        ClusterPeerInfo::data(
            "node-2",
            "http://127.0.0.1:19102",
            "http://127.0.0.1:19202",
            "",
        ),
    ];
    let sup_peers: Vec<_> = peers
        .iter()
        .map(ClusterPeerInfo::to_supervisor_peer)
        .collect();
    let sup_cfg = SupervisorConfig::from_failover_profile(
        "node-1",
        "http://127.0.0.1:19101",
        sup_peers,
        FailoverProfile::AGGRESSIVE,
    )
    .with_mode(SupervisorMode::ShardedCluster);
    let supervisor = SupervisorNode::new_data(rt.clone(), sup_cfg);
    let cluster_cfg = ClusterConfig::new(
        "adr0087-guard-cluster",
        "node-1",
        "http://127.0.0.1:19101",
        "http://127.0.0.1:19201",
        "",
        peers,
    )
    .with_replication_factor(2)
    .with_ranges_per_collection(1);
    let coordinator = LiveClusterCoordinator::new(cluster_cfg, Arc::clone(&supervisor));
    coordinator
        .attach_runtime(rt.clone(), handle)
        .expect("attach coordinator");
    (supervisor, coordinator)
}

#[test]
fn layer2_cluster_range_owner_only_sweep_guard_skips_mirrors_and_runs_on_owner() {
    let dir = tempfile::tempdir().expect("cluster guard tempdir");
    let db_path = dir.path().join("node1.rdb");
    let cp_path = dir.path().join("control_plane.log");

    let tokio_rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("tokio runtime");

    let rt = RedDBRuntime::with_options(RedDBOptions::persistent(&db_path)).expect("open runtime");
    let (supervisor, coordinator) = attach_two_node_coordinator(&rt, tokio_rt.handle().clone());

    // The background sweeper starts with the runtime. Until placement is
    // known, this node owns the unassigned ranges and can expire the seed data.
    // Phase A: node-2 owns BOTH collections; node-1 is strictly a hot mirror.
    let cp_log = FileControlPlaneLog::new(&cp_path);
    commit_catalog_events(
        &cp_log,
        1,
        &[
            ClusterCatalogEvent::EstablishCollection {
                collection: "ttl_guarded".to_string(),
                shard_column: "id".to_string(),
                shard_key_mode: "hash".to_string(),
                ranges: vec![full_slot_wire_range(
                    "ttl_guarded",
                    1,
                    "node-2",
                    "node-1",
                    1,
                )],
                time_bucket_ns: None,
            },
            ClusterCatalogEvent::EstablishCollection {
                collection: "ht_guarded".to_string(),
                shard_column: "ts".to_string(),
                shard_key_mode: "hash".to_string(),
                ranges: vec![full_slot_wire_range("ht_guarded", 2, "node-2", "node-1", 1)],
                time_bucket_ns: None,
            },
        ],
    );
    coordinator.sync_from_control_log(&cp_log);

    // Seed expired TTL row + expired hypertable chunk on node-1.
    let now = now_unix_ms();
    let past = now.saturating_sub(30_000);
    exec(&rt, "CREATE TABLE ttl_guarded (id INT, note TEXT)");
    exec(
        &rt,
        &format!(
            "INSERT INTO ttl_guarded (id, note) VALUES (1, 'mirror-row') WITH EXPIRES AT {past}"
        ),
    );

    exec(
        &rt,
        "CREATE HYPERTABLE ht_guarded TIME_COLUMN ts CHUNK_INTERVAL '1s' TTL '5s'",
    );
    // Enable expiry just before checking the mirror sweep.
    rt.db().hypertables().set_default_ttl_ns("ht_guarded", None);
    let old = now.saturating_sub(120_000).saturating_mul(1_000_000);
    // An hour ahead: it doesn't expire while the test runs.
    let fresh = now.saturating_add(3_600_000).saturating_mul(1_000_000);
    exec(
        &rt,
        &format!("INSERT INTO ht_guarded (ts, v) VALUES ({old}, 1), ({fresh}, 2)"),
    );
    assert_eq!(rt.db().hypertables().show_chunks("ht_guarded").len(), 2);

    assert!(
        !coordinator.local_node_owns_collection_range("ttl_guarded", None),
        "node-1 must be a hot mirror for ttl_guarded"
    );
    assert!(
        !coordinator.local_node_owns_collection_range("ht_guarded", None),
        "node-1 must be a hot mirror for ht_guarded"
    );
    let sample_entity = rt
        .db()
        .store()
        .get_collection("ttl_guarded")
        .expect("ttl_guarded collection exists")
        .query_all(|_| true)
        .into_iter()
        .next()
        .expect("row present");
    assert!(
        !coordinator.local_node_owns_entity("ttl_guarded", &sample_entity),
        "hot mirror must not claim entity ownership"
    );

    // Sweeping on a non-owner / hot mirror must perform ZERO local deletes or chunk drops.
    let mirror_swept = rt.sweep_individual_ttl_tick(64);
    assert_eq!(
        mirror_swept, 0,
        "hot mirror must never locally sweep expired TTL rows"
    );
    assert_eq!(
        visible_entity_count(&rt, "ttl_guarded"),
        1,
        "mirror row must remain physically untouched until owner replicates delete"
    );

    rt.db()
        .hypertables()
        .set_default_ttl_ns("ht_guarded", Some(5_000_000_000));
    assert_eq!(
        rt.db().hypertables().show_chunks("ht_guarded").len(),
        2,
        "both chunks must still be present before the manual sweep"
    );
    for _ in 0..20 {
        rt.sweep_retention_tick(64);
        std::thread::sleep(std::time::Duration::from_millis(5));
    }
    assert_eq!(visible_entity_count(&rt, "ht_guarded"), 2);
    assert_eq!(
        rt.db().hypertables().show_chunks("ht_guarded").len(),
        2,
        "hot mirror must never locally drop expired hypertable chunks"
    );

    // Phase B: Transfer range ownership to node-1 (epoch 2).
    commit_catalog_events(
        &cp_log,
        2,
        &[
            ClusterCatalogEvent::UpdateRange {
                range: full_slot_wire_range("ttl_guarded", 1, "node-1", "node-2", 2),
            },
            ClusterCatalogEvent::UpdateRange {
                range: full_slot_wire_range("ht_guarded", 2, "node-1", "node-2", 2),
            },
        ],
    );
    coordinator.sync_from_control_log(&cp_log);

    assert!(coordinator.local_node_owns_collection_range("ttl_guarded", None));
    assert!(coordinator.local_node_owns_entity("ttl_guarded", &sample_entity));
    assert!(coordinator.local_node_owns_collection_range("ht_guarded", None));

    // Now that node-1 owns the ranges, both sweeps delete.
    let _ = rt.sweep_individual_ttl_tick(64);
    assert_eq!(
        visible_entity_count(&rt, "ttl_guarded"),
        0,
        "expired row must be physically deleted on owner after sweep"
    );

    let started = std::time::Instant::now();
    while rt.db().hypertables().show_chunks("ht_guarded").len() > 1 {
        assert!(started.elapsed().as_secs() < 20, "the chunk stays");
        rt.sweep_retention_tick(64);
        std::thread::sleep(std::time::Duration::from_millis(5));
    }
    assert_eq!(rt.db().hypertables().show_chunks("ht_guarded").len(), 1);
    assert_eq!(visible_entity_count(&rt, "ht_guarded"), 1);

    supervisor.stop();
}

// ============================================================================
// Layer 3 — Tier B SQL Statistical Analytics (End-to-End SQL)
// ============================================================================

#[test]
fn layer3_approx_count_distinct_empty_nulls_group_by_and_high_cardinality() {
    let rt = rt();
    exec(&rt, "CREATE TABLE visits (region TEXT, user_id TEXT)");

    // Empty set -> 0
    let empty = exec(
        &rt,
        "SELECT APPROX_COUNT_DISTINCT(user_id) AS uv FROM visits",
    );
    assert_eq!(empty.result.records.len(), 1);
    assert_eq!(int_col(&empty.result.records[0], "uv"), 0);

    // NULLs + duplicates across two groups (region 'eu': 200 distinct + NULLs; 'us': 1800 distinct + duplicates)
    for i in 0..200u64 {
        exec(
            &rt,
            &format!("INSERT INTO visits (region, user_id) VALUES ('eu', 'eu-user-{i}')"),
        );
        if i % 4 == 0 {
            // Duplicate
            exec(
                &rt,
                &format!("INSERT INTO visits (region, user_id) VALUES ('eu', 'eu-user-{i}')"),
            );
        }
    }
    for _ in 0..25 {
        exec(
            &rt,
            "INSERT INTO visits (region, user_id) VALUES ('eu', NULL)",
        );
    }

    for i in 0..1_800u64 {
        exec(
            &rt,
            &format!("INSERT INTO visits (region, user_id) VALUES ('us', 'us-user-{i}')"),
        );
    }
    // Add 300 duplicates to 'us'
    for i in 0..300u64 {
        exec(
            &rt,
            &format!("INSERT INTO visits (region, user_id) VALUES ('us', 'us-user-{i}')"),
        );
    }

    // Grouped check
    let grouped = exec(
        &rt,
        "SELECT region, APPROX_COUNT_DISTINCT(user_id) AS uv \
         FROM visits GROUP BY region ORDER BY region ASC",
    );
    assert_eq!(grouped.result.records.len(), 2);
    assert_eq!(text_col(&grouped.result.records[0], "region"), "eu");
    let eu_uv = int_col(&grouped.result.records[0], "uv");
    assert!(
        (190..=210).contains(&eu_uv),
        "expected ~200 distinct EU users (NULLs & dupes ignored), got {eu_uv}"
    );

    assert_eq!(text_col(&grouped.result.records[1], "region"), "us");
    let us_uv = int_col(&grouped.result.records[1], "uv");
    assert!(
        (1_730..=1_870).contains(&us_uv),
        "expected ~1800 distinct US users within HLL error bounds, got {us_uv}"
    );

    // Global high-cardinality check (2,000 exact distinct users)
    let global = exec(
        &rt,
        "SELECT APPROX_COUNT_DISTINCT(user_id) AS total_uv FROM visits",
    );
    let total_uv = int_col(&global.result.records[0], "total_uv");
    assert!(
        (1_920..=2_080).contains(&total_uv),
        "expected ~2000 total distinct users within ±4%, got {total_uv}"
    );
}

#[test]
fn layer3_approx_percentile_empty_nulls_group_by_skewed_and_quantile_bounds() {
    let rt = rt();
    exec(&rt, "CREATE TABLE latencies (tier TEXT, ms DOUBLE)");

    // Empty set -> NULL
    let empty = exec(
        &rt,
        "SELECT APPROX_PERCENTILE(ms, 0.95) AS p95 FROM latencies",
    );
    assert_eq!(empty.result.records.len(), 1);
    assert_eq!(empty.result.records[0].get("p95"), Some(&Value::Null));

    // All-NULL group
    exec(
        &rt,
        "INSERT INTO latencies (tier, ms) VALUES ('null_only', NULL)",
    );

    // Skewed 'fast' tier: 95 samples in 1..=95, 5 tail spikes in 500..=504
    for i in 1..=95u64 {
        exec(
            &rt,
            &format!("INSERT INTO latencies (tier, ms) VALUES ('fast', {i}.0)"),
        );
    }
    for spike in 500..=504u64 {
        exec(
            &rt,
            &format!("INSERT INTO latencies (tier, ms) VALUES ('fast', {spike}.0)"),
        );
    }
    exec(
        &rt,
        "INSERT INTO latencies (tier, ms) VALUES ('fast', NULL)",
    );

    // 'slow' tier: uniform 1001..=1200
    for i in 1001..=1200u64 {
        exec(
            &rt,
            &format!("INSERT INTO latencies (tier, ms) VALUES ('slow', {i}.0)"),
        );
    }

    let grouped = exec(
        &rt,
        "SELECT tier, \
                APPROX_PERCENTILE(ms, 0.50) AS p50, \
                APPROX_PERCENTILE(ms, 0.95) AS p95, \
                APPROX_PERCENTILE(ms, 0.99) AS p99 \
         FROM latencies GROUP BY tier ORDER BY tier ASC",
    );
    assert_eq!(grouped.result.records.len(), 3);

    // 'fast'
    let fast = &grouped.result.records[0];
    assert_eq!(text_col(fast, "tier"), "fast");
    let fast_p50 = float_col(fast, "p50");
    let fast_p99 = float_col(fast, "p99");
    assert!((40.0..=60.0).contains(&fast_p50), "fast p50={fast_p50}");
    assert!(
        (480.0..=504.0).contains(&fast_p99),
        "fast p99 should reflect heavy tail spike, got {fast_p99}"
    );

    // 'null_only' -> all quantiles NULL
    let null_only = &grouped.result.records[1];
    assert_eq!(text_col(null_only, "tier"), "null_only");
    assert_eq!(null_only.get("p50"), Some(&Value::Null));
    assert_eq!(null_only.get("p95"), Some(&Value::Null));
    assert_eq!(null_only.get("p99"), Some(&Value::Null));

    // 'slow'
    let slow = &grouped.result.records[2];
    assert_eq!(text_col(slow, "tier"), "slow");
    let slow_p50 = float_col(slow, "p50");
    let slow_p95 = float_col(slow, "p95");
    assert!((1090.0..=1110.0).contains(&slow_p50), "slow p50={slow_p50}");
    assert!((1180.0..=1200.0).contains(&slow_p95), "slow p95={slow_p95}");

    // Extreme & out-of-range quantile arguments clamp cleanly to [min, max] without error/NaN.
    let bounds = exec(
        &rt,
        "SELECT APPROX_PERCENTILE(ms, 0.0) AS q0, \
                APPROX_PERCENTILE(ms, 1.0) AS q1, \
                APPROX_PERCENTILE(ms, -0.5) AS q_low, \
                APPROX_PERCENTILE(ms, 1.5) AS q_high \
         FROM latencies WHERE tier = 'slow'",
    );
    let brow = &bounds.result.records[0];
    assert_eq!(float_col(brow, "q0"), 1001.0);
    assert_eq!(float_col(brow, "q1"), 1200.0);
    assert_eq!(float_col(brow, "q_low"), 1001.0);
    assert_eq!(float_col(brow, "q_high"), 1200.0);
}

#[test]
fn layer3_approx_top_k_heavy_hitters_ties_group_by_and_nulls() {
    let rt = rt();
    exec(&rt, "CREATE TABLE clicks (region TEXT, page TEXT)");

    // Empty table -> empty array
    let empty = exec(&rt, "SELECT APPROX_TOP_K(page, 3) AS top_pages FROM clicks");
    assert_eq!(empty.result.records.len(), 1);
    assert!(string_array_col(&empty.result.records[0], "top_pages").is_empty());

    // Region 'amer': clear heavy hitters + NULLs ignored
    for _ in 0..30 {
        exec(
            &rt,
            "INSERT INTO clicks (region, page) VALUES ('amer', '/home')",
        );
    }
    for _ in 0..18 {
        exec(
            &rt,
            "INSERT INTO clicks (region, page) VALUES ('amer', '/pricing')",
        );
    }
    for _ in 0..5 {
        exec(
            &rt,
            "INSERT INTO clicks (region, page) VALUES ('amer', '/docs')",
        );
    }
    for _ in 0..50 {
        exec(
            &rt,
            "INSERT INTO clicks (region, page) VALUES ('amer', NULL)",
        );
    }

    // Region 'emea': exact tie (10 each) -> deterministic lexicographical order
    for page in ["/zeta", "/alpha", "/mid"] {
        for _ in 0..10 {
            exec(
                &rt,
                &format!("INSERT INTO clicks (region, page) VALUES ('emea', '{page}')"),
            );
        }
    }

    let res = exec(
        &rt,
        "SELECT region, APPROX_TOP_K(page, 2) AS top2 FROM clicks GROUP BY region ORDER BY region ASC",
    );
    assert_eq!(res.result.records.len(), 2);

    assert_eq!(text_col(&res.result.records[0], "region"), "amer");
    assert_eq!(
        string_array_col(&res.result.records[0], "top2"),
        vec!["/home", "/pricing"]
    );

    assert_eq!(text_col(&res.result.records[1], "region"), "emea");
    assert_eq!(
        string_array_col(&res.result.records[1], "top2"),
        vec!["/alpha", "/mid"]
    );
}

#[test]
fn layer3_composable_multi_tier_hll_and_tdigest_rollups_match_direct_raw_scan() {
    let rt = rt();
    exec(
        &rt,
        "CREATE TABLE raw_metrics (day TEXT, hour INT, user_id TEXT, latency_ms DOUBLE)",
    );
    exec(
        &rt,
        "CREATE TABLE hourly_sketches (day TEXT, hour INT, user_hll BLOB, lat_td BLOB)",
    );
    exec(
        &rt,
        "CREATE TABLE daily_sketches (day TEXT, user_hll BLOB, lat_td BLOB)",
    );

    // 4 hourly buckets across 2 days, with overlapping users and progressive latencies.
    // Day 1 hour 0: users 0..150, latency 1..=150
    // Day 1 hour 1: users 75..225, latency 151..=300
    // Day 2 hour 0: users 150..300, latency 301..=450
    // Day 2 hour 1: users 225..375, latency 451..=600
    let buckets = [
        ("2026-12-18", 0, 0u64..150, 1u64),
        ("2026-12-18", 1, 75u64..225, 151u64),
        ("2026-12-19", 0, 150u64..300, 301u64),
        ("2026-12-19", 1, 225u64..375, 451u64),
    ];
    for (day, hour, user_range, lat_base) in buckets {
        for (offset, u) in user_range.enumerate() {
            let lat = lat_base + offset as u64;
            exec(
                &rt,
                &format!(
                    "INSERT INTO raw_metrics (day, hour, user_id, latency_ms) \
                     VALUES ('{day}', {hour}, 'usr-{u}', {lat}.0)"
                ),
            );
        }
    }

    // Direct raw scan baseline over all 600 events (375 distinct users, latencies 1..=600).
    let direct = exec(
        &rt,
        "SELECT APPROX_COUNT_DISTINCT(user_id) AS uv, \
                APPROX_PERCENTILE(latency_ms, 0.50) AS p50, \
                APPROX_PERCENTILE(latency_ms, 0.95) AS p95, \
                APPROX_PERCENTILE(latency_ms, 0.99) AS p99 \
         FROM raw_metrics",
    );
    let direct_uv = int_col(&direct.result.records[0], "uv");
    let direct_p50 = float_col(&direct.result.records[0], "p50");
    let direct_p95 = float_col(&direct.result.records[0], "p95");
    let direct_p99 = float_col(&direct.result.records[0], "p99");

    // Tier 1: raw -> hourly materialized sketches
    exec(
        &rt,
        "INSERT INTO hourly_sketches (day, hour, user_hll, lat_td) \
         SELECT day, hour, HLL_STATE(user_id), TDIGEST_STATE(latency_ms) \
         FROM raw_metrics GROUP BY day, hour",
    );

    // Tier 2: hourly -> daily merged sketches
    exec(
        &rt,
        "INSERT INTO daily_sketches (day, user_hll, lat_td) \
         SELECT day, HLL_MERGE(user_hll), TDIGEST_MERGE(lat_td) \
         FROM hourly_sketches GROUP BY day",
    );

    // Drop raw_metrics to prove Tier 3 global query only merges daily sketch states.
    exec(&rt, "DROP TABLE raw_metrics");

    // Tier 3: daily -> global merged rollup
    let rolled = exec(
        &rt,
        "SELECT HLL_COUNT(HLL_MERGE(user_hll)) AS uv, \
                TDIGEST_QUANTILE(TDIGEST_MERGE(lat_td), 0.50) AS p50, \
                TDIGEST_QUANTILE(TDIGEST_MERGE(lat_td), 0.95) AS p95, \
                TDIGEST_QUANTILE(TDIGEST_MERGE(lat_td), 0.99) AS p99 \
         FROM daily_sketches",
    );
    let rolled_uv = int_col(&rolled.result.records[0], "uv");
    let rolled_p50 = float_col(&rolled.result.records[0], "p50");
    let rolled_p95 = float_col(&rolled.result.records[0], "p95");
    let rolled_p99 = float_col(&rolled.result.records[0], "p99");

    // HLL merge is exact register-wise max, so rolled-up UV equals direct raw UV identically!
    assert_eq!(
        rolled_uv, direct_uv,
        "multi-tier HLL rollup must exactly match direct raw HLL scan"
    );
    assert!((355..=395).contains(&rolled_uv), "rolled_uv={rolled_uv}");
    assert!(
        (rolled_p50 - direct_p50).abs() <= 15.0,
        "rolled p50 ({rolled_p50}) vs direct ({direct_p50})"
    );
    assert!(
        (rolled_p95 - direct_p95).abs() <= 15.0,
        "rolled p95 ({rolled_p95}) vs direct ({direct_p95})"
    );
    assert!(
        (rolled_p99 - direct_p99).abs() <= 10.0,
        "rolled p99 ({rolled_p99}) vs direct ({direct_p99})"
    );
}

// ============================================================================
// Layer 4 — red.sketches Auxiliary Service, Isolation & Persistence
// ============================================================================

#[test]
fn layer4_red_sketches_lifecycle_isolation_and_dml_rejection() {
    let rt = rt();
    let baseline_config_keys: BTreeSet<String> = red_config_keys_matching(&rt, |_| true)
        .into_iter()
        .collect();

    exec(&rt, "CREATE HLL uv_sketch PRECISION 12");
    exec(&rt, "CREATE SKETCH freq_sketch WIDTH 512 DEPTH 4");
    exec(&rt, "CREATE FILTER seen_filter CAPACITY 1024");

    // Mutate & query each sketch via native commands.
    exec(&rt, "HLL ADD uv_sketch 'u1' 'u2' 'u3' 'u1'");
    let hll_count = exec(&rt, "HLL COUNT uv_sketch");
    assert_eq!(uint_col(&hll_count.result.records[0], "count"), 3);

    exec(&rt, "SKETCH ADD freq_sketch 'checkout' 7");
    exec(&rt, "SKETCH ADD freq_sketch 'login' 2");
    let sketch_count = exec(&rt, "SKETCH COUNT freq_sketch 'checkout'");
    assert_eq!(uint_col(&sketch_count.result.records[0], "estimate"), 7);

    exec(&rt, "FILTER ADD seen_filter 'tok-1'");
    exec(&rt, "FILTER ADD seen_filter 'tok-2'");
    let filter_hit = exec(&rt, "FILTER CHECK seen_filter 'tok-1'");
    assert!(bool_col(&filter_hit.result.records[0], "exists"));
    let filter_miss = exec(&rt, "FILTER CHECK seen_filter 'tok-missing'");
    assert!(!bool_col(&filter_miss.result.records[0], "exists"));

    // Verify all 3 sketches appear accurately in red.sketches.
    let sketches = exec(
        &rt,
        "SELECT name, kind, estimate, memory_bytes, parameters FROM red.sketches",
    );
    assert_eq!(sketches.result.records.len(), 3);
    let mut sketch_map = BTreeMap::new();
    for row in &sketches.result.records {
        sketch_map.insert(
            text_col(row, "name"),
            (
                text_col(row, "kind"),
                uint_col(row, "estimate"),
                uint_col(row, "memory_bytes"),
                text_col(row, "parameters"),
            ),
        );
    }

    let (hk, he, hm, hp) = sketch_map.get("uv_sketch").expect("uv_sketch listed");
    assert_eq!(hk, "hll");
    assert_eq!(*he, 3);
    assert!(*hm > 0);
    assert!(hp.contains("precision=12"), "unexpected hll params: {hp}");

    let (sk, se, sm, sp) = sketch_map.get("freq_sketch").expect("freq_sketch listed");
    assert_eq!(sk, "sketch");
    assert_eq!(*se, 9);
    assert!(*sm > 0);
    assert!(
        sp.contains("width=512") && sp.contains("depth=4"),
        "unexpected sketch params: {sp}"
    );

    let (fk, fe, fm, fp) = sketch_map.get("seen_filter").expect("seen_filter listed");
    assert_eq!(fk, "filter");
    assert_eq!(*fe, 2);
    assert!(*fm > 0);
    assert!(fp.contains("capacity="), "unexpected filter params: {fp}");

    // Sketches MUST NOT appear in SHOW COLLECTIONS or user red.collections.
    let sketch_names = ["uv_sketch", "freq_sketch", "seen_filter"];
    let user_colls = exec(
        &rt,
        "SELECT name FROM red.collections WHERE internal = false",
    );
    for row in &user_colls.result.records {
        let name = text_col(row, "name");
        assert!(
            !sketch_names.contains(&name.as_str()),
            "sketch '{name}' leaked into user red.collections"
        );
    }
    let show_colls = exec(&rt, "SHOW COLLECTIONS");
    for row in &show_colls.result.records {
        let name = text_col(row, "name");
        assert!(
            !sketch_names.contains(&name.as_str()),
            "sketch '{name}' leaked into SHOW COLLECTIONS"
        );
    }

    // Sketches must NOT write any new keys or state markers to red.config.
    let after_config_keys: BTreeSet<String> = red_config_keys_matching(&rt, |_| true)
        .into_iter()
        .collect();
    assert_eq!(
        after_config_keys, baseline_config_keys,
        "creating/mutating sketches must not write any keys to red.config"
    );
    let legacy_state_keys = red_config_keys_matching(&rt, |k| {
        k.starts_with("probabilistic.hll.")
            || k.starts_with("probabilistic.sketch.")
            || k.starts_with("probabilistic.filter.")
            || k == "probabilistic.state_encoding"
            || k.contains("uv_sketch")
            || k.contains("freq_sketch")
            || k.contains("seen_filter")
    });
    assert!(
        legacy_state_keys.is_empty(),
        "sketches must not write legacy probabilistic state keys to red.config: {legacy_state_keys:?}"
    );

    // Table DML (INSERT / UPDATE / DELETE) is cleanly rejected against all live sketches.
    for sketch_name in sketch_names {
        let ins_err = rt
            .execute_query(&format!("INSERT INTO {sketch_name} (a) VALUES ('x')"))
            .expect_err("INSERT into live sketch must fail");
        assert!(
            matches!(ins_err, RedDBError::InvalidOperation(ref m) if m.contains("red.sketches")),
            "unexpected INSERT error for {sketch_name}: {ins_err:?}"
        );

        let upd_err = rt
            .execute_query(&format!("UPDATE {sketch_name} SET a = 'y'"))
            .expect_err("UPDATE on live sketch must fail");
        assert!(
            matches!(upd_err, RedDBError::InvalidOperation(ref m) if m.contains("red.sketches")),
            "unexpected UPDATE error for {sketch_name}: {upd_err:?}"
        );

        let del_err = rt
            .execute_query(&format!("DELETE FROM {sketch_name}"))
            .expect_err("DELETE from live sketch must fail");
        assert!(
            matches!(del_err, RedDBError::InvalidOperation(ref m) if m.contains("red.sketches")),
            "unexpected DELETE error for {sketch_name}: {del_err:?}"
        );
    }

    // DROP cleans up all three from red.sketches.
    exec(&rt, "DROP HLL uv_sketch");
    exec(&rt, "DROP SKETCH freq_sketch");
    exec(&rt, "DROP FILTER seen_filter");

    let after_drop = exec(&rt, "SELECT * FROM red.sketches");
    assert!(
        after_drop.result.records.is_empty(),
        "red.sketches must be empty after DROP: {:?}",
        after_drop.result.records
    );
}

#[test]
fn layer4_red_sketches_survive_persistent_checkpoint_and_reopen() {
    let dir = tempfile::tempdir().expect("tempdir");
    let db_path = dir.path().join("adr0087_sketches.rdb");

    {
        let rt = RedDBRuntime::with_options(RedDBOptions::persistent(&db_path))
            .expect("open persistent runtime");
        exec(&rt, "CREATE HLL durable_hll PRECISION 14");
        exec(&rt, "HLL ADD durable_hll 'alpha' 'beta' 'gamma' 'delta'");

        exec(&rt, "CREATE SKETCH durable_cms WIDTH 256 DEPTH 4");
        exec(&rt, "SKETCH ADD durable_cms 'event:purchase' 11");

        exec(&rt, "CREATE FILTER durable_cf CAPACITY 512");
        exec(&rt, "FILTER ADD durable_cf 'key-99'");

        rt.checkpoint().expect("checkpoint sketches");
    }

    let reopened = RedDBRuntime::with_options(RedDBOptions::persistent(&db_path))
        .expect("reopen persistent runtime");

    let hll = exec(&reopened, "HLL COUNT durable_hll");
    assert_eq!(uint_col(&hll.result.records[0], "count"), 4);

    let cms = exec(&reopened, "SKETCH COUNT durable_cms 'event:purchase'");
    assert_eq!(uint_col(&cms.result.records[0], "estimate"), 11);

    let cf_hit = exec(&reopened, "FILTER CHECK durable_cf 'key-99'");
    assert!(bool_col(&cf_hit.result.records[0], "exists"));
    let cf_miss = exec(&reopened, "FILTER CHECK durable_cf 'key-missing'");
    assert!(!bool_col(&cf_miss.result.records[0], "exists"));

    let catalog = exec(&reopened, "SELECT name, kind, estimate FROM red.sketches");
    assert_eq!(catalog.result.records.len(), 3);
    let mut rows = BTreeMap::new();
    for row in &catalog.result.records {
        rows.insert(
            text_col(row, "name"),
            (text_col(row, "kind"), uint_col(row, "estimate")),
        );
    }
    assert_eq!(rows.get("durable_hll"), Some(&("hll".to_string(), 4)));
    assert_eq!(rows.get("durable_cms"), Some(&("sketch".to_string(), 11)));
    assert_eq!(rows.get("durable_cf"), Some(&("filter".to_string(), 1)));

    // Still zero pollution in user red.collections and red.config after reopen.
    let user_colls = exec(
        &reopened,
        "SELECT name FROM red.collections WHERE internal = false",
    );
    assert!(
        user_colls.result.records.is_empty(),
        "no sketch should appear as a user collection after reopen: {:?}",
        user_colls.result.records
    );
    let cfg_pollution = red_config_keys_matching(&reopened, |k| {
        k.starts_with("probabilistic.hll.")
            || k.starts_with("probabilistic.sketch.")
            || k.starts_with("probabilistic.filter.")
            || k == "probabilistic.state_encoding"
            || k.contains("durable_hll")
            || k.contains("durable_cms")
            || k.contains("durable_cf")
    });
    assert!(
        cfg_pollution.is_empty(),
        "no probabilistic sketch state keys in red.config after reopen: {cfg_pollution:?}"
    );
}
