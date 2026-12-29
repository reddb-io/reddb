#[path = "../../support/mod.rs"]
mod support;

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};

use reddb::document_migration::migrate_store_to_binary_body;
use reddb::storage::{EntityData, EntityId, EntityKind, RowData, UnifiedEntity};
use reddb::{RedDBOptions, RedDBRuntime};
use reddb_types::Value;

const DATA_FILE: &str = "db.rdb";

fn fresh_store_dir(tag: &str) -> PathBuf {
    static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let n = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!(
        "reddb-mig-1404-{}-{}-{}",
        std::process::id(),
        tag,
        n
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("create store dir");
    dir
}

fn open(store_dir: &Path) -> RedDBRuntime {
    RedDBRuntime::with_options(RedDBOptions::persistent(store_dir.join(DATA_FILE))).expect("open")
}

fn json_field_to_storage(value: &reddb::json::Value) -> Value {
    match value {
        reddb::json::Value::String(text) => Value::text(text.clone()),
        reddb::json::Value::Integer(number) => Value::Integer(*number),
        reddb::json::Value::Number(number) => {
            if number.fract() == 0.0 && *number >= i64::MIN as f64 && *number <= i64::MAX as f64 {
                Value::Integer(*number as i64)
            } else {
                Value::Float(*number)
            }
        }
        reddb::json::Value::Bool(value) => Value::Boolean(*value),
        other => Value::Json(reddb::json::to_vec(other).expect("encode JSON field")),
    }
}

fn insert_legacy_document(rt: &RedDBRuntime, collection: &str, body_json: &str) {
    let body: reddb::json::Value = reddb::json::from_str(body_json).expect("valid fixture JSON");
    let object = body.as_object().expect("fixture document object");
    let mut names = vec!["body".to_string()];
    let mut values = vec![Value::Json(body_json.as_bytes().to_vec())];
    for (key, value) in object {
        names.push(key.clone());
        values.push(json_field_to_storage(value));
    }
    let row = RowData::with_names(values, names);
    let entity = UnifiedEntity::new(
        EntityId::new(0),
        EntityKind::TableRow {
            table: collection.into(),
            row_id: 0,
        },
        EntityData::Row(row),
    );
    rt.db()
        .store()
        .insert(collection, entity)
        .unwrap_or_else(|err| panic!("insert legacy {collection}: {err:?}"));
}

fn stored_columns(rt: &RedDBRuntime, collection: &str) -> BTreeSet<String> {
    let page = rt
        .scan_collection(collection, None, 10_000)
        .expect("scan_collection");
    let mut cols = BTreeSet::new();
    for entity in &page.items {
        if let EntityData::Row(row) = &entity.data {
            for (name, _) in row.iter_fields() {
                cols.insert(name.to_string());
            }
        }
    }
    cols
}

fn as_text(value: Option<&Value>) -> String {
    match value {
        Some(Value::Text(text)) => text.to_string(),
        other => panic!("expected text, got {other:?}"),
    }
}

fn as_int(value: Option<&Value>) -> i64 {
    match value {
        Some(Value::Integer(v)) => *v,
        Some(Value::UnsignedInteger(v)) => i64::try_from(*v).expect("u64 fits i64"),
        other => panic!("expected int, got {other:?}"),
    }
}

fn read_fingerprint(rt: &RedDBRuntime, collection: &str) -> Vec<(String, i64, String)> {
    rt.execute_query(&format!(
        "SELECT name, score, city FROM {collection} ORDER BY name"
    ))
    .unwrap_or_else(|err| panic!("fingerprint read: {err:?}"))
    .result
    .records
    .iter()
    .map(|record| {
        (
            as_text(record.get("name")),
            as_int(record.get("score")),
            as_text(record.get("city")),
        )
    })
    .collect()
}

fn build_fixture(store_dir: &Path) {
    let rt = open(store_dir);
    rt.execute_query("CREATE DOCUMENT users")
        .expect("create users");
    insert_legacy_document(&rt, "users", r#"{"name":"alice","score":30,"city":"SP"}"#);
    insert_legacy_document(&rt, "users", r#"{"name":"bob","score":10,"city":"RJ"}"#);
    insert_legacy_document(&rt, "users", r#"{"name":"carol","score":50,"city":"SP"}"#);
    insert_legacy_document(&rt, "users", r#"{"name":"dave","score":20,"city":"BH"}"#);

    rt.execute_query("CREATE DOCUMENT orders")
        .expect("create orders");
    insert_legacy_document(&rt, "orders", r#"{"name":"o1","score":5,"city":"SP"}"#);
    insert_legacy_document(&rt, "orders", r#"{"name":"o2","score":7,"city":"RJ"}"#);

    rt.flush().expect("flush");
    rt.checkpoint().expect("checkpoint");
    drop(rt);
}

#[test]
fn migrates_fixture_store_reversibly_with_indexes_and_count_verification() {
    let store_dir = fresh_store_dir("happy");
    build_fixture(&store_dir);

    let pre_users;
    let pre_orders;
    let pre_filtered;
    {
        let rt = open(&store_dir);
        let cols = stored_columns(&rt, "users");
        for promoted in ["name", "score", "city"] {
            assert!(
                cols.contains(promoted),
                "fixture must materialise promoted column `{promoted}`: {cols:?}"
            );
        }
        pre_users = read_fingerprint(&rt, "users");
        pre_orders = read_fingerprint(&rt, "orders");
        pre_filtered = rt
            .execute_query("SELECT name FROM users WHERE score > 25 ORDER BY name")
            .expect("filtered")
            .result
            .records
            .iter()
            .map(|r| as_text(r.get("name")))
            .collect::<Vec<_>>();
        drop(rt);
    }
    assert_eq!(pre_filtered, vec!["alice".to_string(), "carol".to_string()]);

    let report = migrate_store_to_binary_body(&store_dir).expect("migration");

    assert_eq!(report.total_documents, 6);
    let users_mig = report
        .collections
        .iter()
        .find(|c| c.name == "users")
        .expect("users report");
    assert_eq!(users_mig.source_documents, 4);
    assert_eq!(users_mig.migrated_documents, 4);
    assert_eq!(
        users_mig.auto_indexed_fields,
        vec!["city".to_string(), "name".to_string(), "score".to_string()]
    );

    assert!(
        report.backup_dir.is_dir(),
        "backup dir must exist: {}",
        report.backup_dir.display()
    );
    assert!(report.backup_dir.join(DATA_FILE).is_file());

    let rt = open(&store_dir);

    let cols = stored_columns(&rt, "users");
    assert!(cols.contains("body"), "body is always stored: {cols:?}");
    for promoted in ["name", "score", "city"] {
        assert!(
            !cols.contains(promoted),
            "promoted column `{promoted}` must be gone post-migration: {cols:?}"
        );
    }

    let index_store = rt.index_store_ref();
    for field in ["name", "score", "city"] {
        let index = index_store
            .find_index_for_column("users", field)
            .unwrap_or_else(|| panic!("missing index for previously-promoted field {field}"));
        assert_eq!(index.name, format!("mig_users_{field}"));
        assert!(
            index_store.entries_indexed(&index).is_none()
                || index_store.sorted.has_index("users", field)
        );
    }

    assert_eq!(read_fingerprint(&rt, "users"), pre_users);
    assert_eq!(read_fingerprint(&rt, "orders"), pre_orders);
    let post_filtered = rt
        .execute_query("SELECT name FROM users WHERE score > 25 ORDER BY name")
        .expect("filtered post")
        .result
        .records
        .iter()
        .map(|r| as_text(r.get("name")))
        .collect::<Vec<_>>();
    assert_eq!(post_filtered, pre_filtered);
    drop(rt);

    let backup_rt = open(&report.backup_dir);
    let backup_cols = stored_columns(&backup_rt, "users");
    for promoted in ["name", "score", "city"] {
        assert!(
            backup_cols.contains(promoted),
            "rollback point must still carry promoted column `{promoted}`: {backup_cols:?}"
        );
    }
    assert_eq!(read_fingerprint(&backup_rt, "users"), pre_users);
    drop(backup_rt);

    let _ = std::fs::remove_dir_all(&store_dir);
    let _ = std::fs::remove_dir_all(&report.backup_dir);
}

#[test]
fn aborts_when_a_sibling_migration_dir_already_exists() {
    let store_dir = fresh_store_dir("guard");
    build_fixture(&store_dir);

    let stale = store_dir.with_file_name(format!(
        "{}.migrating",
        store_dir
            .file_name()
            .and_then(|name| name.to_str())
            .expect("store dir has a name")
    ));
    std::fs::create_dir_all(&stale).expect("stale sibling");

    let err = migrate_store_to_binary_body(&store_dir);
    assert!(err.is_err(), "must refuse when sibling dir exists");

    let rt = open(&store_dir);
    let cols = stored_columns(&rt, "users");
    assert!(
        cols.contains("name") && cols.contains("body"),
        "source store must be untouched after a refused migration: {cols:?}"
    );
    drop(rt);

    let _ = std::fs::remove_dir_all(&store_dir);
    let _ = std::fs::remove_dir_all(&stale);
}
