//! Comprehensive integration tests for RedDB — Entity CRUD operations and query features.
//!
//! Covers row/document/KV/node/edge/vector creation, patching, deletion, SELECT queries
//! with filtering/ordering/pagination, universal queries, EXPLAIN, scan, similarity search,
//! text search, and cross-model entity scenarios.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use crate::support::{self, exec, in_memory_runtime as rt, only_record, text, text_ref, uint};
use reddb::application::{
    CreateDocumentInput, CreateEdgeInput, CreateEntityOutput, CreateKvInput,
    CreateNodeEmbeddingInput, CreateNodeInput, CreateRowInput, CreateVectorInput,
    DeleteEntityInput, ExecuteQueryInput, ExplainQueryInput, PatchEntityInput,
    PatchEntityOperation, PatchEntityOperationType, ScanCollectionInput, SearchSimilarInput,
    SearchTextInput,
};
use reddb::json::{json, Value as JsonValue};
use reddb::storage::{EntityData, EntityId, EntityKind, RowData, UnifiedEntity};
use reddb::{EntityUseCases, MetadataValue, NativeUseCases, RedDBError, RedDBRuntime, ScanPage};
use reddb_types::Value;

type Entities<'a> = EntityUseCases<'a, RedDBRuntime>;

fn try_row(
    entity: &Entities<'_>,
    col: &str,
    fields: Vec<(&str, Value)>,
) -> Result<CreateEntityOutput, RedDBError> {
    entity.create_row(CreateRowInput {
        collection: col.into(),
        fields: fields.into_iter().map(|(k, v)| (k.into(), v)).collect(),
        metadata: vec![],
        node_links: vec![],
        vector_links: vec![],
    })
}

fn add_row(entity: &Entities<'_>, col: &str, fields: Vec<(&str, Value)>) -> CreateEntityOutput {
    try_row(entity, col, fields).expect("create_row should succeed")
}

fn add_doc(entity: &Entities<'_>, col: &str, body: JsonValue) -> CreateEntityOutput {
    entity
        .create_document(CreateDocumentInput {
            collection: col.into(),
            body,
            metadata: vec![],
            node_links: vec![],
            vector_links: vec![],
        })
        .expect("create_document should succeed")
}

fn add_kv(entity: &Entities<'_>, col: &str, key: &str, value: Value) -> CreateEntityOutput {
    entity
        .create_kv(CreateKvInput {
            collection: col.into(),
            key: key.into(),
            value,
            metadata: vec![],
        })
        .expect("create_kv should succeed")
}

fn try_node(
    entity: &Entities<'_>,
    col: &str,
    label: &str,
    node_type: &str,
    props: Vec<(&str, Value)>,
    metadata: Vec<(String, MetadataValue)>,
    embeddings: Vec<CreateNodeEmbeddingInput>,
) -> Result<CreateEntityOutput, RedDBError> {
    entity.create_node(CreateNodeInput {
        collection: col.into(),
        label: label.into(),
        node_type: Some(node_type.into()),
        properties: props.into_iter().map(|(k, v)| (k.into(), v)).collect(),
        metadata,
        embeddings,
        table_links: vec![],
        node_links: vec![],
    })
}

fn add_node(
    entity: &Entities<'_>,
    col: &str,
    label: &str,
    node_type: &str,
    props: Vec<(&str, Value)>,
) -> CreateEntityOutput {
    try_node(entity, col, label, node_type, props, vec![], vec![])
        .expect("create_node should succeed")
}

fn try_edge(
    entity: &Entities<'_>,
    col: &str,
    label: &str,
    from: EntityId,
    to: EntityId,
    props: Vec<(&str, Value)>,
    metadata: Vec<(String, MetadataValue)>,
) -> Result<CreateEntityOutput, RedDBError> {
    entity.create_edge(CreateEdgeInput {
        collection: col.into(),
        label: label.into(),
        from,
        to,
        weight: Some(1.0),
        properties: props.into_iter().map(|(k, v)| (k.into(), v)).collect(),
        metadata,
    })
}

fn add_vec(
    entity: &Entities<'_>,
    col: &str,
    dense: Vec<f32>,
    content: &str,
    metadata: Vec<(String, MetadataValue)>,
) -> CreateEntityOutput {
    entity
        .create_vector(CreateVectorInput {
            collection: col.into(),
            dense,
            content: Some(content.into()),
            metadata,
            link_row: None,
            link_node: None,
        })
        .expect("create_vector should succeed")
}

fn try_patch_op(
    entity: &Entities<'_>,
    col: &str,
    id: EntityId,
    op: PatchEntityOperationType,
    path: &[&str],
    value: Option<JsonValue>,
) -> Result<CreateEntityOutput, RedDBError> {
    entity.patch(PatchEntityInput {
        collection: col.into(),
        id,
        payload: JsonValue::Object(Default::default()),
        operations: vec![PatchEntityOperation {
            op,
            path: path.iter().map(|s| (*s).into()).collect(),
            value,
        }],
    })
}

fn scan(rt: &RedDBRuntime, col: &str, offset: usize, limit: usize) -> ScanPage {
    rt.scan(ScanCollectionInput {
        collection: col.into(),
        offset,
        limit,
    })
    .expect("scan should succeed")
}

// ===========================================================================
// Entity CRUD Tests
// ===========================================================================

#[test]
fn test_row_create_and_query() {
    let rt = rt();
    let entity = EntityUseCases::new(&rt);
    let ids: HashSet<u64> = [
        ("Alice", 30),
        ("Bob", 25),
        ("Charlie", 35),
        ("Diana", 28),
        ("Eve", 40),
    ]
    .into_iter()
    .map(|(name, age)| {
        add_row(
            &entity,
            "users_create",
            vec![("name", Value::text(name)), ("age", Value::Integer(age))],
        )
        .id
        .raw()
    })
    .collect();
    assert_eq!(ids.len(), 5, "all IDs should be unique");

    let result = exec(&rt, "SELECT * FROM users_create");
    assert_eq!(
        result.result.records.len(),
        5,
        "SELECT should return all 5 rows"
    );
    for col in ["name", "age"] {
        assert!(
            result.result.columns.contains(&col.to_string()),
            "columns should include '{col}': {:?}",
            result.result.columns
        );
    }
}

#[test]
fn test_row_patch_set() {
    let rt = rt();
    let entity = EntityUseCases::new(&rt);
    let out = add_row(
        &entity,
        "patch_set",
        vec![
            ("name", Value::text("Alice")),
            ("role", Value::text("developer")),
        ],
    );
    try_patch_op(
        &entity,
        "patch_set",
        out.id,
        PatchEntityOperationType::Set,
        &["fields", "role"],
        Some(JsonValue::String("architect".into())),
    )
    .expect("patch should succeed");
    let result = exec(&rt, "SELECT * FROM patch_set");
    assert_eq!(text_ref(only_record(&result), "role"), "architect");
}

#[test]
fn test_row_patch_unset() {
    let rt = rt();
    let entity = EntityUseCases::new(&rt);
    let out = add_row(
        &entity,
        "patch_unset",
        vec![
            ("name", Value::text("Bob")),
            ("email", Value::text("bob@example.com")),
            ("phone", Value::text("+1234567890")),
        ],
    );
    try_patch_op(
        &entity,
        "patch_unset",
        out.id,
        PatchEntityOperationType::Unset,
        &["fields", "phone"],
        None,
    )
    .expect("unset patch should succeed");
    let result = exec(&rt, "SELECT * FROM patch_unset");
    let record = only_record(&result);
    let phone_val = record.get("phone");
    assert!(
        phone_val.is_none() || matches!(phone_val, Some(Value::Null)),
        "phone should be unset, got {phone_val:?}"
    );
    assert!(record.contains_column("name"), "name should still exist");
    assert!(record.contains_column("email"), "email should still exist");
}

#[test]
fn test_select_by_entity_id_sees_latest_updated_row_image() {
    let rt = rt();
    let entity = EntityUseCases::new(&rt);
    let created = add_row(
        &entity,
        "entity_id_latest",
        vec![
            ("name", Value::text("Alice")),
            ("role", Value::text("developer")),
        ],
    );
    exec(
        &rt,
        &format!(
            "UPDATE entity_id_latest SET role = 'architect' WHERE rid = {}",
            created.id.raw()
        ),
    );
    let result = exec(
        &rt,
        &format!(
            "SELECT role FROM entity_id_latest WHERE rid = {}",
            created.id.raw()
        ),
    );
    assert_eq!(text_ref(only_record(&result), "role"), "architect");
}

#[test]
fn test_table_row_logical_identity_compatibility() {
    let rt = rt();
    exec(
        &rt,
        "CREATE TABLE logical_identity_rows (name TEXT, seen INT)",
    );
    let mk = |eid, row_id, name| {
        UnifiedEntity::new(
            EntityId::new(eid),
            EntityKind::TableRow {
                table: Arc::from("logical_identity_rows"),
                row_id,
            },
            EntityData::Row(RowData {
                columns: Vec::new(),
                named: Some(Box::new(HashMap::from([
                    ("name".to_string(), Value::text(name)),
                    ("seen".to_string(), Value::Integer(1)),
                ]))),
                schema: None,
            }),
        )
    };
    let legacy = mk(50, 1, "legacy");
    assert!(!legacy.has_explicit_logical_id());
    assert_eq!(legacy.logical_id(), EntityId::new(50));

    let mut versioned = mk(200, 2, "versioned");
    versioned.set_logical_id(EntityId::new(100));

    let store = rt.db().store();
    store
        .insert_auto("logical_identity_rows", legacy)
        .expect("legacy row insert should succeed");
    store
        .insert_auto("logical_identity_rows", versioned)
        .expect("versioned row insert should succeed");

    let new_row = exec(
        &rt,
        "INSERT INTO logical_identity_rows (name, seen) VALUES ('new', 1) RETURNING rid",
    );
    let new_id = EntityId::new(uint(only_record(&new_row), "rid"));
    let stored_new = store
        .get("logical_identity_rows", new_id)
        .expect("new row should be stored by physical id");
    assert!(stored_new.has_explicit_logical_id());
    assert_eq!(stored_new.logical_id(), new_id);

    let selected = exec(
        &rt,
        "SELECT rid, name FROM logical_identity_rows WHERE rid = 100",
    );
    let rec = only_record(&selected);
    assert_eq!(rec.get("rid"), Some(&Value::UnsignedInteger(100)));
    assert_eq!(rec.get("name"), Some(&Value::text("versioned")));

    exec(
        &rt,
        "UPDATE logical_identity_rows SET seen = 2 WHERE rid = 100",
    );
    let updated = exec(
        &rt,
        "SELECT seen FROM logical_identity_rows WHERE rid = 100",
    );
    assert_eq!(only_record(&updated).get("seen"), Some(&Value::Integer(2)));

    exec(&rt, "DELETE FROM logical_identity_rows WHERE rid = 100");
    assert!(exec(
        &rt,
        "SELECT name FROM logical_identity_rows WHERE rid = 100"
    )
    .result
    .records
    .is_empty());
}

#[test]
fn test_row_patch_top_level_ttl_payload_expires_entity() {
    let rt = rt();
    let entity = EntityUseCases::new(&rt);
    let out = add_row(
        &entity,
        "patch_ttl_payload",
        vec![("name", Value::text("ttl-payload"))],
    );
    entity
        .patch(PatchEntityInput {
            collection: "patch_ttl_payload".into(),
            id: out.id,
            payload: json!({ "ttl": "0s" }),
            operations: vec![],
        })
        .expect("patch with top-level ttl should succeed");
    NativeUseCases::new(&rt)
        .apply_retention_policy()
        .expect("apply_retention_policy should succeed");
    assert_eq!(
        exec(&rt, "SELECT * FROM patch_ttl_payload")
            .result
            .records
            .len(),
        0
    );
}

#[test]
fn test_row_patch_public_ttl_operation_expires_entity() {
    let rt = rt();
    let entity = EntityUseCases::new(&rt);
    let out = add_row(
        &entity,
        "patch_ttl_operation",
        vec![("name", Value::text("ttl-op"))],
    );
    try_patch_op(
        &entity,
        "patch_ttl_operation",
        out.id,
        PatchEntityOperationType::Set,
        &["ttl"],
        Some(JsonValue::String("0s".into())),
    )
    .expect("patch operation with ttl should succeed");
    NativeUseCases::new(&rt)
        .apply_retention_policy()
        .expect("apply_retention_policy should succeed");
    assert_eq!(
        exec(&rt, "SELECT * FROM patch_ttl_operation")
            .result
            .records
            .len(),
        0
    );
}

#[test]
fn test_row_delete() {
    let rt = rt();
    let entity = EntityUseCases::new(&rt);
    let out = add_row(
        &entity,
        "delete_test",
        vec![("name", Value::text("ToBeDeleted"))],
    );
    assert_eq!(
        exec(&rt, "SELECT * FROM delete_test").result.records.len(),
        1
    );
    let deleted = entity
        .delete(DeleteEntityInput {
            collection: "delete_test".into(),
            id: out.id,
        })
        .expect("delete should succeed");
    assert!(deleted.deleted, "delete should report deleted=true");
    assert_eq!(
        exec(&rt, "SELECT * FROM delete_test").result.records.len(),
        0
    );
}

#[test]
fn test_document_create_and_flatten() {
    let rt = rt();
    let entity = EntityUseCases::new(&rt);
    let address = json!({ "city": "NYC", "zip": "10001" });
    add_doc(
        &entity,
        "doc_flatten",
        json!({
            "name": "Alice", "age": 30.0, "active": true, "address": address
        }),
    );
    let result = exec(&rt, "SELECT * FROM doc_flatten");
    assert_eq!(result.result.records.len(), 1, "should have 1 document");
    for col in ["name", "age"] {
        assert!(
            result.result.columns.contains(&col.to_string()),
            "columns should include '{col}': {:?}",
            result.result.columns
        );
    }
}

#[test]
fn test_document_multiple() {
    let rt = rt();
    let entity = EntityUseCases::new(&rt);
    for i in 0..5 {
        let title = format!("Doc {i}");
        add_doc(
            &entity,
            "doc_multi",
            json!({ "title": title, "index": i as f64 }),
        );
    }
    assert_eq!(exec(&rt, "SELECT * FROM doc_multi").result.records.len(), 5);
}

#[test]
fn test_kv_set_get_delete() {
    let rt = rt();
    let uc = EntityUseCases::new(&rt);
    for i in 0..5 {
        add_kv(
            &uc,
            "kv_crud",
            &format!("key_{i}"),
            Value::text(format!("value_{i}")),
        );
    }
    for i in 0..5 {
        let val = uc
            .get_kv("kv_crud", &format!("key_{i}"))
            .expect("get_kv")
            .expect("key exists");
        assert_eq!(val.0, Value::text(format!("value_{i}")));
    }
    assert!(uc
        .delete_kv("kv_crud", "key_0")
        .expect("delete_kv for overwrite"));
    add_kv(&uc, "kv_crud", "key_0", Value::text("overwritten"));
    assert_eq!(
        uc.get_kv("kv_crud", "key_0")
            .expect("get_kv")
            .expect("exists")
            .0,
        Value::text("overwritten")
    );
    assert!(uc.delete_kv("kv_crud", "key_0").expect("delete_kv"));
    assert!(uc.get_kv("kv_crud", "key_0").expect("get_kv").is_none());
    for i in 1..5 {
        assert!(
            uc.get_kv("kv_crud", &format!("key_{i}"))
                .expect("get_kv")
                .is_some(),
            "key_{i} should exist"
        );
    }
    assert!(!uc.delete_kv("kv_crud", "nonexistent").expect("delete_kv"));
}

#[test]
fn test_kv_list_all() {
    let rt = rt();
    let entity = EntityUseCases::new(&rt);
    for i in 0..10 {
        add_kv(
            &entity,
            "kv_list",
            &format!("setting.{i}"),
            Value::Integer(i * 100),
        );
    }
    let page = scan(&rt, "kv_list", 0, 20);
    assert_eq!((page.items.len(), page.total), (10, 10));
}

#[test]
fn test_node_create_with_properties() {
    let rt = rt();
    let entity = EntityUseCases::new(&rt);
    add_node(
        &entity,
        "node_props",
        "server_alpha",
        "Server",
        vec![
            ("hostname", Value::text("alpha.example.com")),
            ("cpu_cores", Value::Integer(16)),
            ("memory_gb", Value::Float(64.0)),
            ("active", Value::Boolean(true)),
        ],
    );
    let page = scan(&rt, "node_props", 0, 10);
    assert_eq!(page.items.len(), 1);
    assert!(page.items[0].data.is_node());
    assert!(page.items[0]
        .data
        .as_node()
        .expect("node")
        .properties
        .contains_key("hostname"));
}

#[test]
fn test_edge_create_bidirectional() {
    let rt = rt();
    let entity = EntityUseCases::new(&rt);
    let node_a = add_node(
        &entity,
        "edge_net",
        "server_a",
        "Server",
        vec![("ip", Value::text("10.0.0.1"))],
    );
    let node_b = add_node(
        &entity,
        "edge_net",
        "server_b",
        "Server",
        vec![("ip", Value::text("10.0.0.2"))],
    );
    try_edge(
        &entity,
        "edge_net",
        "connects",
        node_a.id,
        node_b.id,
        vec![("latency_ms", Value::Integer(5))],
        vec![],
    )
    .expect("edge A->B should succeed");
    try_edge(
        &entity,
        "edge_net",
        "connects",
        node_b.id,
        node_a.id,
        vec![("latency_ms", Value::Integer(3))],
        vec![],
    )
    .expect("edge B->A should succeed");

    let page = scan(&rt, "edge_net", 0, 20);
    assert_eq!(page.items.len(), 4);
    assert_eq!(page.items.iter().filter(|e| e.data.is_edge()).count(), 2);
    assert_eq!(page.items.iter().filter(|e| e.data.is_node()).count(), 2);
}

#[test]
fn test_vector_create_with_metadata() {
    let rt = rt();
    let entity = EntityUseCases::new(&rt);
    add_vec(
        &entity,
        "vec_meta",
        vec![1.0, 0.0, 0.0],
        "test vector",
        vec![
            ("source".into(), MetadataValue::String("sensor_1".into())),
            ("confidence".into(), MetadataValue::Float(0.95)),
            (
                "tags".into(),
                MetadataValue::Array(vec![
                    MetadataValue::String("important".into()),
                    MetadataValue::String("verified".into()),
                ]),
            ),
        ],
    );
    let page = scan(&rt, "vec_meta", 0, 10);
    assert_eq!(page.items.len(), 1);
    assert!(page.items[0].data.is_vector());
    let vec_data = page.items[0].data.as_vector().expect("vector");
    assert_eq!(vec_data.dense, vec![1.0, 0.0, 0.0]);
    assert_eq!(vec_data.content.as_deref(), Some("test vector"));
}

#[test]
fn test_vector_create_and_search() {
    let rt = rt();
    let entity = EntityUseCases::new(&rt);
    for i in 0..50 {
        let angle = (i as f32) * std::f32::consts::PI * 2.0 / 50.0;
        add_vec(
            &entity,
            "vec_search",
            vec![angle.cos(), angle.sin(), 0.0],
            &format!("vector_{i}"),
            vec![],
        );
    }
    let results = rt
        .search_similar_input(SearchSimilarInput {
            collection: "vec_search".into(),
            vector: vec![1.0, 0.0, 0.0],
            k: 5,
            min_score: 0.0,
            text: None,
            provider: None,
        })
        .expect("search_similar should succeed");
    assert!(!results.is_empty() && results.len() <= 5);
    for w in results.windows(2) {
        assert!(
            w[0].score >= w[1].score,
            "not sorted descending: {} < {}",
            w[0].score,
            w[1].score
        );
    }
    assert!(
        results[0].score > 0.9,
        "closest score > 0.9, got {}",
        results[0].score
    );
}

// ===========================================================================
// Query Tests
// ===========================================================================

#[test]
fn test_select_with_filter() {
    let rt = rt();
    let entity = EntityUseCases::new(&rt);
    for (name, dept, age) in [
        ("Alice", "engineering", 30),
        ("Bob", "marketing", 25),
        ("Charlie", "engineering", 35),
        ("Diana", "sales", 28),
        ("Eve", "engineering", 40),
    ] {
        add_row(
            &entity,
            "filter_test",
            vec![
                ("name", Value::text(name)),
                ("dept", Value::text(dept)),
                ("age", Value::Integer(age)),
            ],
        );
    }
    let result = exec(&rt, "SELECT * FROM filter_test WHERE dept = 'engineering'");
    assert_eq!(result.result.records.len(), 3);
    for record in &result.result.records {
        assert_eq!(text_ref(record, "dept"), "engineering");
    }
}

#[test]
fn test_select_with_order_by() {
    let rt = rt();
    let entity = EntityUseCases::new(&rt);
    for (i, age) in [30, 25, 35, 28, 40].into_iter().enumerate() {
        add_row(
            &entity,
            "order_test",
            vec![
                ("name", Value::text(format!("user_{i}"))),
                ("age", Value::Integer(age)),
            ],
        );
    }
    let result = exec(&rt, "SELECT * FROM order_test ORDER BY age ASC");
    assert_eq!(result.result.records.len(), 5);
    let ages: Vec<i64> = result
        .result
        .records
        .iter()
        .filter_map(|r| match r.get("age") {
            Some(Value::Integer(n)) => Some(*n),
            Some(Value::Float(f)) => Some(*f as i64),
            _ => None,
        })
        .collect();
    for w in ages.windows(2) {
        assert!(
            w[0] <= w[1],
            "ages should be ascending: {} <= {}",
            w[0],
            w[1]
        );
    }
}

#[test]
fn test_select_with_limit_offset() {
    let rt = rt();
    let entity = EntityUseCases::new(&rt);
    for i in 0..20 {
        add_row(
            &entity,
            "paginate",
            vec![
                ("index", Value::Integer(i)),
                ("name", Value::text(format!("item_{i}"))),
            ],
        );
    }
    assert!(
        exec(&rt, "SELECT * FROM paginate LIMIT 5 OFFSET 3")
            .result
            .records
            .len()
            <= 5
    );
    assert_eq!(
        exec(&rt, "SELECT * FROM paginate LIMIT 3")
            .result
            .records
            .len(),
        3
    );
}

#[test]
fn test_select_universal_from_any() {
    let rt = rt();
    let entity = EntityUseCases::new(&rt);
    add_row(
        &entity,
        "universal_mix",
        vec![("category", Value::text("row"))],
    );
    add_node(
        &entity,
        "universal_mix",
        "node_one",
        "Type",
        vec![("category", Value::text("node"))],
    );
    add_vec(
        &entity,
        "universal_mix",
        vec![1.0, 0.0, 0.0],
        "a vector",
        vec![],
    );
    assert!(exec(&rt, "SELECT * FROM any").result.records.len() >= 3);
}

#[test]
fn test_scalar_length_without_from_returns_single_row() {
    let rt = rt();
    let result = exec(&rt, "SELECT LENGTH('josé') AS chars");
    assert_eq!(uint(only_record(&result), "chars"), 4);
}

#[test]
fn test_select_universal_with_filter() {
    let rt = rt();
    let entity = EntityUseCases::new(&rt);
    for i in 0..3 {
        add_row(&entity, "univ_a", vec![("val", Value::Integer(i))]);
    }
    for i in 0..2 {
        add_row(&entity, "univ_b", vec![("val", Value::Integer(i))]);
    }
    assert_eq!(
        exec(&rt, "SELECT * FROM any WHERE red_collection = 'univ_a'")
            .result
            .records
            .len(),
        3
    );
}

#[test]
fn test_explain_query() {
    let rt = rt();
    let explain = rt
        .explain(ExplainQueryInput {
            query: "SELECT * FROM any".into(),
        })
        .expect("explain");
    assert!(explain.is_universal);
    assert_eq!(explain.statement, "table");
    assert!(!explain.query.is_empty());

    let explain2 = rt
        .explain(ExplainQueryInput {
            query: "SELECT * FROM some_table".into(),
        })
        .expect("explain2");
    assert!(!explain2.is_universal);
    assert_eq!(explain2.statement, "table");
}

#[test]
fn test_scan_collection() {
    let rt = rt();
    let entity = EntityUseCases::new(&rt);
    for i in 0..15 {
        add_row(&entity, "scan_test", vec![("idx", Value::Integer(i))]);
    }
    let page1 = scan(&rt, "scan_test", 0, 5);
    assert_eq!((page1.items.len(), page1.total), (5, 15));
    assert!(page1.next.is_some());
    let page2 = scan(&rt, "scan_test", 5, 5);
    let page3 = scan(&rt, "scan_test", 10, 5);
    let page_last = scan(&rt, "scan_test", 14, 5);
    assert_eq!(
        (page2.items.len(), page3.items.len(), page_last.items.len()),
        (5, 5, 1)
    );
    assert_eq!(
        page1.items.len() + page2.items.len() + page3.items.len(),
        15
    );
}

#[test]
fn test_search_similar() {
    let rt = rt();
    let entity = EntityUseCases::new(&rt);
    let vectors = [
        vec![1.0, 0.0, 0.0],
        vec![0.0, 1.0, 0.0],
        vec![0.0, 0.0, 1.0],
        vec![0.9, 0.1, 0.0],
        vec![0.8, 0.2, 0.0],
        vec![0.1, 0.9, 0.0],
        vec![-1.0, 0.0, 0.0],
    ];
    for (i, v) in vectors.into_iter().enumerate() {
        add_vec(&entity, "sim_search", v, &format!("vec_{i}"), vec![]);
    }
    let search = |k, min_score| {
        rt.search_similar_input(SearchSimilarInput {
            collection: "sim_search".into(),
            vector: vec![1.0, 0.0, 0.0],
            k,
            min_score,
            text: None,
            provider: None,
        })
        .expect("search_similar")
    };
    let results = search(3, 0.0);
    assert_eq!(results.len(), 3);
    assert!(results[0].score > 0.99, "got {}", results[0].score);
    for r in search(10, 0.8) {
        assert!(r.score >= 0.8, "got {}", r.score);
    }
}

#[test]
fn test_search_text() {
    let rt = rt();
    let entity = EntityUseCases::new(&rt);
    for (title, description) in [
        (
            "Database Management Systems",
            "Explains relational databases and SQL",
        ),
        (
            "Network Security Fundamentals",
            "Covers firewalls and intrusion detection",
        ),
        (
            "Machine Learning Basics",
            "Introduction to neural networks and deep learning",
        ),
        (
            "Database Optimization Techniques",
            "Indexing and query optimization for databases",
        ),
        ("Web Development Guide", "HTML CSS and JavaScript tutorials"),
    ] {
        add_row(
            &entity,
            "text_search",
            vec![
                ("title", Value::text(title)),
                ("description", Value::text(description)),
            ],
        );
    }
    let run = |query: &str, fuzzy| {
        rt.search_text_input(SearchTextInput {
            query: query.into(),
            collections: Some(vec!["text_search".into()]),
            entity_types: None,
            capabilities: None,
            fields: None,
            limit: Some(10),
            fuzzy,
        })
        .expect("search_text")
    };
    let result = run("database", false);
    assert!(result.matches.len() >= 2, "got {}", result.matches.len());
    let _ = run("databse", true);
}

// ===========================================================================
// Cross-model Tests
// ===========================================================================

#[test]
fn test_node_with_embedding() {
    let rt = rt();
    let entity = EntityUseCases::new(&rt);
    try_node(
        &entity,
        "embed_nodes",
        "concept_ai",
        "Concept",
        vec![
            ("name", Value::text("Artificial Intelligence")),
            ("field", Value::text("computer_science")),
        ],
        vec![],
        vec![CreateNodeEmbeddingInput {
            name: "semantic".into(),
            vector: vec![0.5, 0.3, 0.8, 0.1],
            model: Some("test-model".into()),
        }],
    )
    .expect("create_node with embedding should succeed");
    let page = scan(&rt, "embed_nodes", 0, 10);
    assert_eq!(page.items.len(), 1);
    assert!(page.items[0].data.is_node());
    assert!(!page.items[0].embeddings().is_empty());
}

#[test]
fn test_row_linked_to_node() {
    let rt = rt();
    let entity = EntityUseCases::new(&rt);
    let node_out = add_node(
        &entity,
        "linked",
        "product_alpha",
        "Product",
        vec![("sku", Value::text("SKU-001"))],
    );
    let row_out = add_row(
        &entity,
        "linked",
        vec![
            ("description", Value::text("Alpha product review")),
            ("rating", Value::Integer(5)),
        ],
    );
    let page = scan(&rt, "linked", 0, 10);
    assert_eq!(page.items.len(), 2);
    assert!(page.items.iter().any(|e| e.data.is_node()));
    assert!(page.items.iter().any(|e| e.data.is_row()));
    assert_ne!(node_out.id, row_out.id);
}

// ---------------------------------------------------------------------------
// SQL TTL & DELETE Tests
// ---------------------------------------------------------------------------

#[test]
fn test_sql_insert_row_ttl_ms_expiration() {
    let rt = rt();
    exec(
        &rt,
        "INSERT INTO ttl_rows (name, _ttl_ms) VALUES ('row-with-ttl-ms', 1)",
    );
    std::thread::sleep(Duration::from_millis(10));
    assert_eq!(exec(&rt, "SELECT * FROM ttl_rows").result.records.len(), 0);
    NativeUseCases::new(&rt)
        .apply_retention_policy()
        .expect("retention");
    assert_eq!(exec(&rt, "SELECT * FROM ttl_rows").result.records.len(), 0);
}

#[test]
fn test_sql_insert_node_ttl_expiration() {
    let rt = rt();
    exec(&rt, "INSERT INTO ttl_nodes NODE (label, node_type, ip, _ttl_ms) VALUES ('node-ttl-ms', 'Host', '10.0.0.1', 1)");
    assert_eq!(
        scan(&rt, "ttl_nodes", 0, 10)
            .items
            .iter()
            .filter(|i| i.data.is_node())
            .count(),
        1
    );
    NativeUseCases::new(&rt)
        .apply_retention_policy()
        .expect("retention");
    assert_eq!(
        scan(&rt, "ttl_nodes", 0, 10)
            .items
            .iter()
            .filter(|i| i.data.is_node())
            .count(),
        0
    );
}

#[test]
fn test_sql_insert_edge_ttl_expiration() {
    let rt = rt();
    let entity = EntityUseCases::new(&rt);
    let from = add_node(
        &entity,
        "ttl_edges",
        "edge-node-a",
        "Host",
        vec![("name", Value::text("node-a"))],
    );
    let to = add_node(
        &entity,
        "ttl_edges",
        "edge-node-b",
        "Host",
        vec![("name", Value::text("node-b"))],
    );
    exec(&rt, &format!(
        "INSERT INTO ttl_edges EDGE (label, from, to, weight, _ttl_ms) VALUES ('connects', {}, {}, 0.9, 1)",
        from.id.raw(), to.id.raw()
    ));
    assert_eq!(
        scan(&rt, "ttl_edges", 0, 20)
            .items
            .iter()
            .filter(|i| i.data.is_edge())
            .count(),
        1
    );
    NativeUseCases::new(&rt)
        .apply_retention_policy()
        .expect("retention");
    assert_eq!(
        scan(&rt, "ttl_edges", 0, 20)
            .items
            .iter()
            .filter(|i| i.data.is_edge())
            .count(),
        0
    );
}

#[test]
fn test_sql_update_ttl_after_insert() {
    let rt = rt();
    exec(
        &rt,
        "INSERT INTO ttl_updates (name, status) VALUES ('target-row', 'alive')",
    );
    exec(
        &rt,
        "UPDATE ttl_updates SET _ttl = 0 WHERE name = 'target-row'",
    );
    assert_eq!(
        exec(&rt, "SELECT * FROM ttl_updates").result.records.len(),
        0
    );
    NativeUseCases::new(&rt)
        .apply_retention_policy()
        .expect("retention");
    assert_eq!(
        exec(&rt, "SELECT * FROM ttl_updates").result.records.len(),
        0
    );
}

#[test]
fn test_sql_update_ttl_on_node_after_insert() {
    let rt = rt();
    exec(&rt, "INSERT INTO ttl_node_updates NODE (label, node_type, ip) VALUES ('node-update-target', 'Host', '10.0.0.8')");
    exec(
        &rt,
        "UPDATE ttl_node_updates NODES SET _ttl = 0 WHERE label = 'node-update-target'",
    );
    assert_eq!(
        scan(&rt, "ttl_node_updates", 0, 10)
            .items
            .iter()
            .filter(|i| i.data.is_node())
            .count(),
        1
    );
    NativeUseCases::new(&rt)
        .apply_retention_policy()
        .expect("retention");
    assert_eq!(
        scan(&rt, "ttl_node_updates", 0, 10)
            .items
            .iter()
            .filter(|i| i.data.is_node())
            .count(),
        0
    );
}

#[test]
fn test_sql_delete_node_with_where_clause() {
    let rt = rt();
    exec(&rt, "INSERT INTO delete_nodes NODE (label, node_type, ip) VALUES ('delete-me', 'Host', '10.0.0.9')");
    let deleted = exec(&rt, "DELETE FROM delete_nodes WHERE label = 'delete-me'");
    assert_eq!(deleted.affected_rows, 1);
    assert_eq!(
        scan(&rt, "delete_nodes", 0, 10)
            .items
            .iter()
            .filter(|i| i.data.is_node())
            .count(),
        0
    );
}

#[test]
fn test_create_table_with_ttl_applies_default_to_api_insert() {
    let rt = rt();
    let entity = EntityUseCases::new(&rt);
    exec(
        &rt,
        "CREATE TABLE sessions (token TEXT, user_id TEXT) WITH TTL 0s",
    );
    add_row(
        &entity,
        "sessions",
        vec![
            ("token", Value::text("t-1")),
            ("user_id", Value::text("u-1")),
        ],
    );
    assert_eq!(exec(&rt, "SELECT * FROM sessions").result.records.len(), 0);
    NativeUseCases::new(&rt)
        .apply_retention_policy()
        .expect("retention");
    assert_eq!(exec(&rt, "SELECT * FROM sessions").result.records.len(), 0);
}

#[test]
fn test_password_hash_and_verify() {
    let rt = rt();
    exec(
        &rt,
        "INSERT INTO accounts (username, pw) VALUES ('alice', PASSWORD('MyP@ss123'))",
    );
    assert_eq!(
        only_record(&exec(
            &rt,
            "SELECT VERIFY_PASSWORD(pw, 'MyP@ss123') AS ok FROM accounts"
        ))
        .get("ok"),
        Some(&Value::Boolean(true))
    );
    assert_eq!(
        only_record(&exec(
            &rt,
            "SELECT VERIFY_PASSWORD(pw, 'wrong') AS ok FROM accounts"
        ))
        .get("ok"),
        Some(&Value::Boolean(false))
    );

    let check_phc = |sql: &str, plain: &str, check_mask: bool| {
        let raw = exec(&rt, sql);
        let pw_value = only_record(&raw).get("pw").expect("pw present");
        match pw_value {
            Value::Password(h) => {
                assert!(
                    h.starts_with("$argon2id$v=19$"),
                    "expected PHC argon2id hash, got: {h}"
                );
                assert!(!h.contains(plain), "plaintext must not be in stored hash");
            }
            other => panic!("expected Value::Password, got {other:?}"),
        }
        if check_mask {
            assert_eq!(format!("{pw_value}"), "***");
        }
    };
    check_phc("SELECT pw FROM accounts", "MyP@ss123", true);

    exec(
        &rt,
        "UPDATE accounts SET pw = PASSWORD('NewP@ss456') WHERE username = 'alice'",
    );
    assert_eq!(
        only_record(&exec(
            &rt,
            "SELECT VERIFY_PASSWORD(pw, 'MyP@ss123') AS ok FROM accounts"
        ))
        .get("ok"),
        Some(&Value::Boolean(false))
    );
    assert_eq!(
        only_record(&exec(
            &rt,
            "SELECT VERIFY_PASSWORD(pw, 'NewP@ss456') AS ok FROM accounts"
        ))
        .get("ok"),
        Some(&Value::Boolean(true))
    );
    check_phc("SELECT pw FROM accounts", "NewP@ss456", false);
}

#[test]
fn test_secret_encrypt_and_compute_without_implicit_reveal() {
    let rt = rt();
    let without_vault = rt.execute(ExecuteQueryInput {
        query: "INSERT INTO creds (name, token) VALUES ('stripe', SECRET('sk_live_abc'))".into(),
    });
    assert!(without_vault.is_err(), "SECRET() without a vault must fail");

    let auth = Arc::new(reddb::prelude::AuthStore::new(
        reddb::prelude::AuthConfig::default(),
    ));
    auth.ensure_vault_secret_key();
    rt.set_auth_store(auth);

    exec(
        &rt,
        "INSERT INTO creds (name, token) VALUES ('stripe', SECRET('sk_live_abc'))",
    );
    assert!(matches!(
        only_record(&exec(&rt, "SELECT name, token FROM creds")).get("token"),
        Some(Value::Secret(_))
    ));

    let assert_masked = |plain: &str| {
        exec(&rt, "SET CONFIG secret.auto_decrypt = false");
        match only_record(&exec(&rt, "SELECT name, token FROM creds")).get("token") {
            Some(Value::Secret(bytes)) => assert!(
                !String::from_utf8_lossy(bytes).contains(plain),
                "ciphertext revealed plaintext"
            ),
            other => panic!("expected Value::Secret, got {other:?}"),
        }
    };
    assert_masked("sk_live_abc");

    exec(&rt, "SET CONFIG secret.auto_decrypt = true");
    exec(
        &rt,
        "UPDATE creds SET token = SECRET('sk_live_updated') WHERE name = 'stripe'",
    );
    assert!(matches!(
        only_record(&exec(&rt, "SELECT name, token FROM creds")).get("token"),
        Some(Value::Secret(_))
    ));
    assert_eq!(
        exec(
            &rt,
            "SELECT name FROM creds WHERE token = 'sk_live_updated'"
        )
        .result
        .records
        .len(),
        1
    );
    assert_masked("sk_live_updated");
}

#[test]
fn test_fast_entity_id_lookup_persistent() {
    let _tmp_dir = support::temp_data_dir("entity-fast-id");
    let path_str = _tmp_dir.join("data.rdb").to_string_lossy().to_string();
    let rt = RedDBRuntime::with_options(reddb::api::RedDBOptions::persistent(&path_str))
        .expect("open persistent");
    exec(&rt, "INSERT INTO fastid (name) VALUES ('alice')");
    let eid = uint(only_record(&exec(&rt, "SELECT * FROM fastid")), "rid");
    assert_eq!(
        exec(&rt, &format!("SELECT * FROM fastid WHERE rid = {eid}"))
            .result
            .records
            .len(),
        1
    );
}

#[test]
fn test_rid_filter_with_bloom_probe_keeps_row_sets() {
    let rt = rt();
    exec(
        &rt,
        "INSERT INTO rid_bloom_probe (name, dept) VALUES ('alice', 'engineering')",
    );
    let rid = uint(
        only_record(&exec(&rt, "SELECT * FROM rid_bloom_probe")),
        "rid",
    );

    let by_rid = exec(
        &rt,
        &format!("SELECT * FROM rid_bloom_probe WHERE rid = {rid}"),
    );
    let by_rid_dept = exec(
        &rt,
        &format!("SELECT * FROM rid_bloom_probe WHERE rid = {rid} AND dept = 'engineering'"),
    );
    let (r1, r2) = (only_record(&by_rid), only_record(&by_rid_dept));
    assert_eq!(
        (r2.get("name"), r2.get("dept")),
        (r1.get("name"), r1.get("dept"))
    );

    let absent = rid + 1000;
    assert!(exec(
        &rt,
        &format!("SELECT * FROM rid_bloom_probe WHERE rid = {absent}")
    )
    .result
    .records
    .is_empty());
    assert!(exec(
        &rt,
        &format!("SELECT * FROM rid_bloom_probe WHERE rid = {absent} AND dept = 'engineering'")
    )
    .result
    .records
    .is_empty());
}

#[test]
fn test_drop_table_cleans_contract_and_indices() {
    let rt = rt();
    let entity = EntityUseCases::new(&rt);
    exec(
        &rt,
        "CREATE TABLE drop_cleanup (id TEXT PRIMARY KEY, name TEXT)",
    );
    exec(
        &rt,
        "CREATE INDEX idx_name ON drop_cleanup (name) USING HASH",
    );
    add_row(
        &entity,
        "drop_cleanup",
        vec![("id", Value::text("u-1")), ("name", Value::text("alice"))],
    );
    exec(&rt, "DROP TABLE drop_cleanup");
    exec(
        &rt,
        "CREATE TABLE drop_cleanup (id TEXT, email TEXT UNIQUE)",
    );
    add_row(
        &entity,
        "drop_cleanup",
        vec![
            ("id", Value::text("u-1")),
            ("email", Value::text("a@x.com")),
        ],
    );
    assert!(try_row(
        &entity,
        "drop_cleanup",
        vec![
            ("id", Value::text("u-2")),
            ("email", Value::text("a@x.com"))
        ]
    )
    .is_err());
}

#[test]
fn test_primary_key_enforcement_rejects_duplicates() {
    let rt = rt();
    let entity = EntityUseCases::new(&rt);
    exec(
        &rt,
        "CREATE TABLE pk_users (id TEXT PRIMARY KEY, name TEXT)",
    );
    add_row(
        &entity,
        "pk_users",
        vec![("id", Value::text("u-1")), ("name", Value::text("alice"))],
    );
    let msg = format!(
        "{:?}",
        try_row(
            &entity,
            "pk_users",
            vec![
                ("id", Value::text("u-1")),
                ("name", Value::text("alice-again"))
            ]
        )
        .expect_err("dup PK")
    );
    assert!(
        msg.contains("primary key") && msg.contains("pk_users"),
        "got: {msg}"
    );
}

#[test]
fn test_unique_constraint_rejects_duplicates_allows_null() {
    let rt = rt();
    let entity = EntityUseCases::new(&rt);
    exec(&rt, "CREATE TABLE uq_users (id TEXT, email TEXT UNIQUE)");
    add_row(
        &entity,
        "uq_users",
        vec![
            ("id", Value::text("u-1")),
            ("email", Value::text("a@x.com")),
        ],
    );
    let msg = format!(
        "{:?}",
        try_row(
            &entity,
            "uq_users",
            vec![
                ("id", Value::text("u-2")),
                ("email", Value::text("a@x.com"))
            ]
        )
        .expect_err("dup UNIQUE")
    );
    assert!(
        msg.contains("unique") && msg.contains("uq_users"),
        "got: {msg}"
    );
    add_row(
        &entity,
        "uq_users",
        vec![("id", Value::text("u-3")), ("email", Value::Null)],
    );
    add_row(
        &entity,
        "uq_users",
        vec![("id", Value::text("u-4")), ("email", Value::Null)],
    );
}

#[test]
fn test_patch_respects_unique_but_allows_self_update() {
    let rt = rt();
    let entity = EntityUseCases::new(&rt);
    exec(&rt, "CREATE TABLE patch_uq (id TEXT, email TEXT UNIQUE)");
    let first = add_row(
        &entity,
        "patch_uq",
        vec![
            ("id", Value::text("u-1")),
            ("email", Value::text("a@x.com")),
        ],
    );
    add_row(
        &entity,
        "patch_uq",
        vec![
            ("id", Value::text("u-2")),
            ("email", Value::text("b@x.com")),
        ],
    );

    try_patch_op(
        &entity,
        "patch_uq",
        first.id,
        PatchEntityOperationType::Set,
        &["fields", "email"],
        Some(JsonValue::String("a@x.com".into())),
    )
    .expect("self-update must succeed");
    let msg = format!(
        "{:?}",
        try_patch_op(
            &entity,
            "patch_uq",
            first.id,
            PatchEntityOperationType::Set,
            &["fields", "email"],
            Some(JsonValue::String("b@x.com".into()))
        )
        .expect_err("collision must fail")
    );
    assert!(
        msg.contains("unique") && msg.contains("patch_uq"),
        "got: {msg}"
    );
}

// ===========================================================================
// WITH timestamps = true — auto-managed created_at / updated_at columns
// ===========================================================================

fn read_ts_fields(entity: &UnifiedEntity) -> (u64, u64) {
    let EntityData::Row(row) = &entity.data else {
        panic!("expected Row entity, got {:?}", entity.data);
    };
    let lookup = |key: &str| -> u64 {
        let val = row
            .named
            .as_ref()
            .and_then(|n| n.get(key))
            .or_else(|| {
                row.schema
                    .as_ref()
                    .and_then(|s| s.iter().position(|c| c == key))
                    .map(|idx| &row.columns[idx])
            })
            .unwrap_or_else(|| panic!("column {key} missing from row"));
        match val {
            Value::UnsignedInteger(n) => *n,
            other => panic!("{key} must be UnsignedInteger, got {other:?}"),
        }
    };
    (lookup("created_at"), lookup("updated_at"))
}

#[test]
fn test_with_timestamps_auto_populates_on_insert_and_update() {
    let rt = rt();
    let entity = EntityUseCases::new(&rt);
    exec(
        &rt,
        "CREATE TABLE ts_auto (name TEXT) WITH timestamps = true",
    );
    let out = add_row(&entity, "ts_auto", vec![("name", Value::text("alice"))]);
    let (created_ms, updated_ms) = read_ts_fields(&out.entity.expect("entity returned"));
    assert!(created_ms > 0 && (created_ms as i128 - updated_ms as i128).abs() <= 1);

    std::thread::sleep(Duration::from_millis(50));
    try_patch_op(
        &entity,
        "ts_auto",
        out.id,
        PatchEntityOperationType::Set,
        &["fields", "name"],
        Some(JsonValue::String("alice_v2".into())),
    )
    .expect("patch must succeed");

    let after = exec(&rt, "SELECT * FROM ts_auto");
    let rec = only_record(&after);
    assert_eq!(uint(rec, "created_at"), created_ms, "created_at immutable");
    assert!(uint(rec, "updated_at") > updated_ms, "updated_at must bump");
}

#[test]
fn test_with_timestamps_rejects_user_set_created_at_on_insert() {
    let rt = rt();
    let entity = EntityUseCases::new(&rt);
    exec(
        &rt,
        "CREATE TABLE ts_guard (name TEXT) WITH timestamps = true",
    );
    let msg = format!(
        "{:?}",
        try_row(
            &entity,
            "ts_guard",
            vec![
                ("name", Value::text("bob")),
                ("created_at", Value::UnsignedInteger(0))
            ]
        )
        .expect_err("explicit created_at")
    );
    assert!(
        msg.contains("created_at") && msg.contains("automatically"),
        "got: {msg}"
    );
}

// ===========================================================================
// Finding #1 regression suite — query engine must see freshly-inserted data
// ===========================================================================

#[test]
fn finding_1_select_after_bulk_insert_same_process_in_memory() {
    let rt = rt();
    let entity = EntityUseCases::new(&rt);
    exec(
        &rt,
        "CREATE TABLE f1_mem (id BIGINT PRIMARY KEY, name TEXT, age INT)",
    );
    const N: usize = 50;
    for i in 0..N {
        add_row(
            &entity,
            "f1_mem",
            vec![
                ("id", Value::Integer((i as i64) + 1)),
                ("name", Value::text(format!("User_{i}"))),
                ("age", Value::Integer(20 + (i as i64 % 50))),
            ],
        );
    }
    assert_eq!(exec(&rt, "SELECT * FROM f1_mem").result.records.len(), N);
    assert!(
        !exec(&rt, "SELECT * FROM f1_mem WHERE age BETWEEN 20 AND 40")
            .result
            .records
            .is_empty()
    );
}

#[test]
fn finding_1_select_after_bulk_insert_persistent_reopen() {
    let _tmp_dir = support::temp_data_dir("entity-f1-reopen");
    let path_str = _tmp_dir.join("data.rdb").to_string_lossy().to_string();
    const N: usize = 25;
    {
        let rt = RedDBRuntime::with_options(reddb::api::RedDBOptions::persistent(&path_str))
            .expect("open");
        {
            let entity = EntityUseCases::new(&rt);
            exec(
                &rt,
                "CREATE TABLE f1_disk (id BIGINT PRIMARY KEY, name TEXT)",
            );
            for i in 0..N {
                add_row(
                    &entity,
                    "f1_disk",
                    vec![
                        ("id", Value::Integer((i as i64) + 1)),
                        ("name", Value::text(format!("Row_{i}"))),
                    ],
                );
            }
        }
        rt.checkpoint().expect("checkpoint");
    }
    std::thread::sleep(Duration::from_millis(50));
    let rt2 = RedDBRuntime::with_options(reddb::api::RedDBOptions::persistent(&path_str))
        .expect("reopen");
    assert_eq!(exec(&rt2, "SELECT * FROM f1_disk").result.records.len(), N);
}

#[test]
fn test_direct_node_create_rejects_reserved_tree_metadata() {
    let rt = rt();
    let entity = EntityUseCases::new(&rt);
    let err = try_node(
        &entity,
        "tree_guard_nodes",
        "bad-node",
        "Host",
        vec![],
        vec![("red.tree.name".into(), MetadataValue::String("org".into()))],
        vec![],
    )
    .expect_err("must reject reserved tree metadata");
    assert!(
        err.to_string().contains("reserved for managed trees"),
        "got: {err}"
    );
}

#[test]
fn test_direct_edge_create_rejects_reserved_tree_label() {
    let rt = rt();
    let entity = EntityUseCases::new(&rt);
    let left = add_node(&entity, "tree_guard_edges", "left", "Host", vec![]);
    let right = add_node(&entity, "tree_guard_edges", "right", "Host", vec![]);
    let err = try_edge(
        &entity,
        "tree_guard_edges",
        "TREE_CHILD",
        left.id,
        right.id,
        vec![],
        vec![],
    )
    .expect_err("must reject reserved tree label");
    assert!(
        err.to_string().contains("reserved for managed trees"),
        "got: {err}"
    );
}

#[test]
fn test_direct_edge_create_rejects_reserved_tree_metadata() {
    let rt = rt();
    let entity = EntityUseCases::new(&rt);
    let left = add_node(&entity, "tree_guard_edge_metadata", "left", "Host", vec![]);
    let right = add_node(&entity, "tree_guard_edge_metadata", "right", "Host", vec![]);
    let err = try_edge(
        &entity,
        "tree_guard_edge_metadata",
        "connects",
        left.id,
        right.id,
        vec![],
        vec![("red.tree.child_index".into(), MetadataValue::Int(0))],
    )
    .expect_err("must reject reserved tree metadata");
    assert!(
        err.to_string().contains("reserved for managed trees"),
        "got: {err}"
    );
}

#[test]
fn test_direct_patch_rejects_reserved_tree_metadata() {
    let rt = rt();
    let entity = EntityUseCases::new(&rt);
    let created = add_node(&entity, "tree_guard_patch", "safe", "Host", vec![]);
    let err = try_patch_op(
        &entity,
        "tree_guard_patch",
        created.id,
        PatchEntityOperationType::Set,
        &["metadata", "red.tree.name"],
        Some(JsonValue::String("org".into())),
    )
    .expect_err("must reject reserved tree metadata");
    assert!(
        err.to_string().contains("reserved for managed trees"),
        "got: {err}"
    );
}

#[test]
fn test_select_config_function_accepts_bare_path_and_default() {
    let rt = rt();
    exec(&rt, "SET CONFIG ai.default.provider = 'groq'");
    assert_eq!(
        text_ref(
            only_record(&exec(
                &rt,
                "SELECT CONFIG(ai.default.provider, openai) AS provider"
            )),
            "provider"
        ),
        "groq"
    );
    assert_eq!(
        text_ref(
            only_record(&exec(
                &rt,
                "SELECT CONFIG(ai.default.missing, openai) AS provider"
            )),
            "provider"
        ),
        "openai"
    );
}

#[test]
fn test_kv_function_filters_rows_and_uses_bare_default() {
    let rt = rt();
    let entity = EntityUseCases::new(&rt);
    add_kv(&entity, "cfg_lookup", "default.role", Value::text("admin"));
    for (name, role) in [("Alice", "admin"), ("Bob", "guest"), ("Cara", "admin")] {
        add_row(
            &entity,
            "kv_fn_users",
            vec![
                ("name", Value::text(name)),
                ("role", Value::text(role)),
                ("tier", Value::text("basic")),
            ],
        );
    }
    let names = |sql: &str| {
        exec(&rt, sql)
            .result
            .records
            .iter()
            .map(|r| text(r, "name"))
            .collect::<Vec<_>>()
    };
    assert_eq!(names("SELECT name FROM kv_fn_users WHERE role = KV(cfg_lookup, default.role, guest) ORDER BY name ASC"), vec!["Alice", "Cara"]);
    assert_eq!(names("SELECT name FROM kv_fn_users WHERE role = KV(cfg_lookup, missing.role, guest) ORDER BY name ASC"), vec!["Bob"]);
}

#[test]
fn test_update_accepts_config_assignment_and_kv_filter() {
    let rt = rt();
    let entity = EntityUseCases::new(&rt);
    add_kv(&entity, "cfg_update", "default.role", Value::text("admin"));
    exec(&rt, "SET CONFIG app.users.default.tier = 'premium'");
    for (name, role) in [("Alice", "admin"), ("Bob", "guest"), ("Cara", "admin")] {
        add_row(
            &entity,
            "kv_update_users",
            vec![
                ("name", Value::text(name)),
                ("role", Value::text(role)),
                ("tier", Value::text("basic")),
            ],
        );
    }
    exec(&rt, "UPDATE kv_update_users SET tier = CONFIG(app.users.default.tier, free) WHERE role = KV(cfg_update, default.role, guest)");
    let tiers: Vec<(String, String)> = exec(
        &rt,
        "SELECT name, tier FROM kv_update_users ORDER BY name ASC",
    )
    .result
    .records
    .iter()
    .map(|r| (text(r, "name"), text(r, "tier")))
    .collect();
    assert_eq!(
        tiers,
        vec![
            ("Alice".into(), "premium".into()),
            ("Bob".into(), "basic".into()),
            ("Cara".into(), "premium".into())
        ]
    );
}
