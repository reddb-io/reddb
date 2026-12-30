use crate::runtime_ext::{rt, RuntimeTestExt};
#[allow(dead_code)]
#[path = "../../support/mod.rs"]
mod support;

use reddb::application::{
    CreateDocumentInput, CreateEdgeInput, CreateKvInput, CreateNodeInput, CreateRowInput,
    CreateVectorInput, DeleteEntityInput, ExecuteQueryInput, ExplainQueryInput, PatchEntityInput,
    PatchEntityOperation, PatchEntityOperationType, ScanCollectionInput, SearchSimilarInput,
    SearchTextInput,
};
use reddb::json::Value as JsonValue;
use reddb::MetadataValue;
use reddb::{EntityUseCases, NativeUseCases};
use reddb_types::Value;

#[test]
fn test_row_create_and_query() {
    let rt = rt();
    let entity = EntityUseCases::new(&rt);
    let query = &rt;

    let names = ["Alice", "Bob", "Charlie", "Diana", "Eve"];
    let ages = [30, 25, 35, 28, 40];
    let mut ids = Vec::new();

    for (name, age) in names.iter().zip(ages.iter()) {
        let out = entity.create_row(CreateRowInput {
            collection: "users_create".into(),
            fields: vec![
                ("name".into(), Value::text(name.to_string())),
                ("age".into(), Value::Integer(*age)),
            ],
            ..Default::default()
        });
        assert!(out.is_ok());
        ids.push(out.unwrap().id);
    }
    let unique_count = {
        let mut set = std::collections::HashSet::new();
        ids.iter().for_each(|id| {
            set.insert(id.raw());
        });
        set.len()
    };
    assert_eq!(unique_count, 5);
    let result = query.execute_query("SELECT * FROM users_create");
    assert!(result.is_ok());
    let result = result.unwrap();
    assert_eq!(result.result.records.len(), 5);
    assert!(result.result.columns.contains(&"name".to_string()));
    assert!(result.result.columns.contains(&"age".to_string()));
}

#[test]
fn test_row_patch_set() {
    let rt = rt();
    let entity = EntityUseCases::new(&rt);
    let query = &rt;

    let out = entity
        .create_row(CreateRowInput {
            collection: "patch_set".into(),
            fields: vec![
                ("name".into(), Value::text("Alice")),
                ("role".into(), Value::text("developer")),
            ],
            ..Default::default()
        })
        .expect("");
    let patched = entity.patch(PatchEntityInput {
        collection: "patch_set".into(),
        id: out.id,
        payload: JsonValue::Object(Default::default()),
        operations: vec![PatchEntityOperation {
            op: PatchEntityOperationType::Set,
            path: vec!["fields".into(), "role".into()],
            value: Some(JsonValue::String("architect".into())),
        }],
    });
    assert!(patched.is_ok());
    let result = query.exec("SELECT * FROM patch_set");

    assert_eq!(result.result.records.len(), 1);

    let record = &result.result.records[0];
    let role_val = record.get("role");
    assert!(role_val.is_some());
    match role_val.unwrap() {
        Value::Text(s) => assert_eq!(s.as_ref(), "architect"),
        other => panic!("{:?}", other),
    }
}

#[test]
fn test_row_patch_unset() {
    let rt = rt();
    let entity = EntityUseCases::new(&rt);
    let query = &rt;

    let out = entity
        .create_row(CreateRowInput {
            collection: "patch_unset".into(),
            fields: vec![
                ("name".into(), Value::text("Bob")),
                ("email".into(), Value::text("bob@example.com")),
                ("phone".into(), Value::text("+1234567890")),
            ],
            ..Default::default()
        })
        .expect("");
    let patched = entity.patch(PatchEntityInput {
        collection: "patch_unset".into(),
        id: out.id,
        payload: JsonValue::Object(Default::default()),
        operations: vec![PatchEntityOperation {
            op: PatchEntityOperationType::Unset,
            path: vec!["fields".into(), "phone".into()],
            value: None,
        }],
    });
    assert!(patched.is_ok());
    let result = query.exec("SELECT * FROM patch_unset");

    assert_eq!(result.result.records.len(), 1);
    let record = &result.result.records[0];
    let phone_val = record.get("phone");
    assert!(phone_val.is_none() || matches!(phone_val, Some(Value::Null)));
    assert!(record.contains_column("name"));
    assert!(record.contains_column("email"));
}

#[test]
fn test_select_by_entity_id_sees_latest_updated_row_image() {
    let rt = rt();
    let entity = EntityUseCases::new(&rt);
    let query = &rt;

    let created = entity
        .create_row(CreateRowInput {
            collection: "entity_id_latest".into(),
            fields: vec![
                ("name".into(), Value::text("Alice")),
                ("role".into(), Value::text("developer")),
            ],
            ..Default::default()
        })
        .expect("");

    query
        .execute(ExecuteQueryInput {
            query: format!(
                "UPDATE entity_id_latest SET role = 'architect' WHERE rid = {}",
                created.id.raw()
            ),
        })
        .expect("");
    let result = query
        .execute(ExecuteQueryInput {
            query: format!(
                "SELECT role FROM entity_id_latest WHERE rid = {}",
                created.id.raw()
            ),
        })
        .expect("");

    assert_eq!(result.result.records.len(), 1);
    match result.result.records[0].get("role") {
        Some(Value::Text(value)) => assert_eq!(value.as_ref(), "architect"),
        other => panic!("{:?}", other),
    }
}

#[test]
fn test_table_row_logical_identity_compatibility() {
    use std::collections::HashMap;
    use std::sync::Arc;

    use reddb::storage::{EntityData, EntityId, EntityKind, RowData, UnifiedEntity};

    let rt = rt();
    let query = &rt;
    query.exec("CREATE TABLE logical_identity_rows (name TEXT, seen INT)");

    let legacy = UnifiedEntity::new(
        EntityId::new(50),
        EntityKind::TableRow {
            table: Arc::from("logical_identity_rows"),
            row_id: 1,
        },
        EntityData::Row(RowData {
            named: Some(Box::new(HashMap::from([
                ("name".to_string(), Value::text("legacy")),
                ("seen".to_string(), Value::Integer(1)),
            ]))),
            ..Default::default()
        }),
    );
    assert!(!legacy.has_explicit_logical_id());
    assert_eq!(legacy.logical_id(), EntityId::new(50));

    let mut versioned = UnifiedEntity::new(
        EntityId::new(200),
        EntityKind::TableRow {
            table: Arc::from("logical_identity_rows"),
            row_id: 2,
        },
        EntityData::Row(RowData {
            named: Some(Box::new(HashMap::from([
                ("name".to_string(), Value::text("versioned")),
                ("seen".to_string(), Value::Integer(1)),
            ]))),
            ..Default::default()
        }),
    );
    versioned.set_logical_id(EntityId::new(100));

    let store = rt.db().store();
    store
        .insert_auto("logical_identity_rows", legacy)
        .expect("");
    store
        .insert_auto("logical_identity_rows", versioned)
        .expect("");

    let new_row = query
        .execute(ExecuteQueryInput {
            query: "INSERT INTO logical_identity_rows (name, seen) VALUES ('new', 1) RETURNING rid"
                .into(),
        })
        .expect("");
    let new_id = match new_row.result.records[0].get("rid") {
        Some(Value::Integer(id)) => EntityId::new(*id as u64),
        Some(Value::UnsignedInteger(id)) => EntityId::new(*id),
        other => panic!("{other:?}"),
    };
    let stored_new = store.get("logical_identity_rows", new_id).expect("");
    assert!(stored_new.has_explicit_logical_id());
    assert_eq!(stored_new.logical_id(), new_id);

    let selected = query.exec("SELECT rid, name FROM logical_identity_rows WHERE rid = 100");
    assert_eq!(selected.result.records.len(), 1);
    assert_eq!(
        selected.result.records[0].get("rid"),
        Some(&Value::UnsignedInteger(100))
    );
    assert_eq!(
        selected.result.records[0].get("name"),
        Some(&Value::text("versioned"))
    );
    query.exec("UPDATE logical_identity_rows SET seen = 2 WHERE rid = 100");
    let updated = query.exec("SELECT seen FROM logical_identity_rows WHERE rid = 100");
    assert_eq!(
        updated.result.records[0].get("seen"),
        Some(&Value::Integer(2))
    );
    query.exec("DELETE FROM logical_identity_rows WHERE rid = 100");
    let deleted = query.exec("SELECT name FROM logical_identity_rows WHERE rid = 100");
    assert!(deleted.result.records.is_empty());
}

#[test]
fn test_row_patch_top_level_ttl_payload_expires_entity() {
    let rt = rt();
    let entity = EntityUseCases::new(&rt);
    let query = &rt;
    let native = NativeUseCases::new(&rt);

    let out = entity
        .create_row(CreateRowInput {
            collection: "patch_ttl_payload".into(),
            fields: vec![("name".into(), Value::text("ttl-payload"))],
            ..Default::default()
        })
        .expect("");

    entity
        .patch(PatchEntityInput {
            collection: "patch_ttl_payload".into(),
            id: out.id,
            payload: JsonValue::Object(
                [("ttl".to_string(), JsonValue::String("0s".into()))]
                    .into_iter()
                    .collect(),
            ),
            operations: vec![],
        })
        .expect("");

    native.apply_retention_policy().expect("");
    let result = query.exec("SELECT * FROM patch_ttl_payload");
    assert_eq!(result.result.records.len(), 0);
}

#[test]
fn test_row_patch_public_ttl_operation_expires_entity() {
    let rt = rt();
    let entity = EntityUseCases::new(&rt);
    let query = &rt;
    let native = NativeUseCases::new(&rt);

    let out = entity
        .create_row(CreateRowInput {
            collection: "patch_ttl_operation".into(),
            fields: vec![("name".into(), Value::text("ttl-op"))],
            ..Default::default()
        })
        .expect("");

    entity
        .patch(PatchEntityInput {
            collection: "patch_ttl_operation".into(),
            id: out.id,
            payload: JsonValue::Object(Default::default()),
            operations: vec![PatchEntityOperation {
                op: PatchEntityOperationType::Set,
                path: vec!["ttl".into()],
                value: Some(JsonValue::String("0s".into())),
            }],
        })
        .expect("");

    native.apply_retention_policy().expect("");
    let result = query.exec("SELECT * FROM patch_ttl_operation");
    assert_eq!(result.result.records.len(), 0);
}

#[test]
fn test_row_delete() {
    let rt = rt();
    let entity = EntityUseCases::new(&rt);
    let query = &rt;

    let out = entity
        .create_row(CreateRowInput {
            collection: "delete_test".into(),
            fields: vec![("name".into(), Value::text("ToBeDeleted"))],
            ..Default::default()
        })
        .expect("");
    let result = query.exec("SELECT * FROM delete_test");
    assert_eq!(result.result.records.len(), 1);
    let deleted = entity.delete(DeleteEntityInput {
        collection: "delete_test".into(),
        id: out.id,
    });
    assert!(deleted.is_ok());
    assert!(deleted.unwrap().deleted);
    let result = query.exec("SELECT * FROM delete_test");
    assert_eq!(result.result.records.len(), 0);
}

#[test]
fn test_document_create_and_flatten() {
    let rt = rt();
    let entity = EntityUseCases::new(&rt);
    let query = &rt;

    let mut body = reddb::json::Map::new();
    body.insert("name".into(), JsonValue::String("Alice".into()));
    body.insert("age".into(), JsonValue::Number(30.0));
    body.insert("active".into(), JsonValue::Bool(true));

    let mut address = reddb::json::Map::new();
    address.insert("city".into(), JsonValue::String("NYC".into()));
    address.insert("zip".into(), JsonValue::String("10001".into()));
    body.insert("address".into(), JsonValue::Object(address));

    let out = entity.create_document(CreateDocumentInput {
        collection: "doc_flatten".into(),
        body: JsonValue::Object(body),
        ..Default::default()
    });
    assert!(out.is_ok());

    let result = query.execute_query("SELECT * FROM doc_flatten");
    assert!(result.is_ok());
    let result = result.unwrap();
    assert_eq!(result.result.records.len(), 1);

    let columns = &result.result.columns;
    assert!(columns.contains(&"name".to_string()));
    assert!(columns.contains(&"age".to_string()));
}

#[test]
fn test_document_multiple() {
    let rt = rt();
    let entity = EntityUseCases::new(&rt);
    let query = &rt;

    for i in 0..5 {
        let mut body = reddb::json::Map::new();
        body.insert("title".into(), JsonValue::String(format!("Doc {}", i)));
        body.insert("index".into(), JsonValue::Number(i as f64));

        entity
            .create_document(CreateDocumentInput {
                collection: "doc_multi".into(),
                body: JsonValue::Object(body),
                ..Default::default()
            })
            .unwrap_or_else(|e| panic!("{} {:?}", i, e));
    }

    let result = query.exec("SELECT * FROM doc_multi");

    assert_eq!(result.result.records.len(), 5);
}

#[test]
fn test_kv_set_get_delete() {
    let rt = rt();
    let uc = EntityUseCases::new(&rt);
    for i in 0..5 {
        let out = uc.create_kv(CreateKvInput {
            collection: "kv_crud".into(),
            key: format!("key_{}", i),
            value: Value::text(format!("value_{}", i)),
            metadata: vec![],
        });
        assert!(out.is_ok());
    }
    for i in 0..5 {
        let val = uc
            .get_kv("kv_crud", &format!("key_{}", i))
            .expect("")
            .expect("");
        match &val.0 {
            Value::Text(s) => assert_eq!(s.as_ref(), &format!("value_{}", i)),
            other => panic!("{:?}", other),
        }
    }
    let deleted = uc.delete_kv("kv_crud", "key_0").expect("");
    assert!(deleted);
    uc.create_kv(CreateKvInput {
        collection: "kv_crud".into(),
        key: "key_0".into(),
        value: Value::text("overwritten"),
        metadata: vec![],
    })
    .expect("");
    let val = uc.get_kv("kv_crud", "key_0").expect("").expect("");
    match &val.0 {
        Value::Text(s) => assert_eq!(s.as_ref(), "overwritten"),
        other => panic!("{:?}", other),
    }
    let deleted = uc.delete_kv("kv_crud", "key_0").expect("");
    assert!(deleted);
    let val = uc.get_kv("kv_crud", "key_0").expect("");
    assert!(val.is_none());
    for i in 1..5 {
        let val = uc.get_kv("kv_crud", &format!("key_{}", i)).expect("");
        assert!(val.is_some());
    }
    let deleted = uc.delete_kv("kv_crud", "nonexistent").expect("");
    assert!(!deleted);
}

#[test]
fn test_kv_list_all() {
    let rt = rt();
    let entity = EntityUseCases::new(&rt);
    let query = &rt;
    for i in 0..10 {
        entity
            .create_kv(CreateKvInput {
                collection: "kv_list".into(),
                key: format!("setting.{}", i),
                value: Value::Integer(i * 100),
                metadata: vec![],
            })
            .expect("");
    }
    let page = query.scan(ScanCollectionInput {
        collection: "kv_list".into(),
        offset: 0,
        limit: 20,
    });
    assert!(page.is_ok());
    let page = page.unwrap();
    assert_eq!(page.items.len(), 10);
    assert_eq!(page.total, 10);
}

#[test]
fn test_node_create_with_properties() {
    let rt = rt();
    let entity = EntityUseCases::new(&rt);
    let query = &rt;

    let out = entity.create_node(CreateNodeInput {
        collection: "node_props".into(),
        label: "server_alpha".into(),
        node_type: Some("Server".into()),
        properties: vec![
            ("hostname".into(), Value::text("alpha.example.com")),
            ("cpu_cores".into(), Value::Integer(16)),
            ("memory_gb".into(), Value::Float(64.0)),
            ("active".into(), Value::Boolean(true)),
        ],
        ..Default::default()
    });
    assert!(out.is_ok());

    let page = query
        .scan(ScanCollectionInput {
            collection: "node_props".into(),
            offset: 0,
            limit: 10,
        })
        .expect("");
    assert_eq!(page.items.len(), 1);

    let item = &page.items[0];
    assert!(item.data.is_node());
    let node_data = item.data.as_node().unwrap();
    assert!(node_data.properties.contains_key("hostname"));
}

#[test]
fn test_edge_create_bidirectional() {
    let rt = rt();
    let entity = EntityUseCases::new(&rt);

    let node_a = entity
        .create_node(CreateNodeInput {
            collection: "edge_net".into(),
            label: "server_a".into(),
            node_type: Some("Server".into()),
            properties: vec![("ip".into(), Value::text("10.0.0.1"))],
            ..Default::default()
        })
        .expect("");

    let node_b = entity
        .create_node(CreateNodeInput {
            collection: "edge_net".into(),
            label: "server_b".into(),
            node_type: Some("Server".into()),
            properties: vec![("ip".into(), Value::text("10.0.0.2"))],
            ..Default::default()
        })
        .expect("");
    let edge_ab = entity.create_edge(CreateEdgeInput {
        collection: "edge_net".into(),
        label: "connects".into(),
        from: node_a.id,
        to: node_b.id,
        weight: Some(1.0),
        properties: vec![("latency_ms".into(), Value::Integer(5))],
        metadata: vec![],
    });
    assert!(edge_ab.is_ok());
    let edge_ba = entity.create_edge(CreateEdgeInput {
        collection: "edge_net".into(),
        label: "connects".into(),
        from: node_b.id,
        to: node_a.id,
        weight: Some(1.0),
        properties: vec![("latency_ms".into(), Value::Integer(3))],
        metadata: vec![],
    });
    assert!(edge_ba.is_ok());
    let query = &rt;
    let page = query
        .scan(ScanCollectionInput {
            collection: "edge_net".into(),
            offset: 0,
            limit: 20,
        })
        .expect("");
    assert_eq!(page.items.len(), 4);

    let edge_count = page.items.iter().filter(|e| e.data.is_edge()).count();
    assert_eq!(edge_count, 2);

    let node_count = page.items.iter().filter(|e| e.data.is_node()).count();
    assert_eq!(node_count, 2);
}

#[test]
fn test_vector_create_with_metadata() {
    let rt = rt();
    let entity = EntityUseCases::new(&rt);
    let query = &rt;

    let out = entity.create_vector(CreateVectorInput {
        collection: "vec_meta".into(),
        dense: vec![1.0, 0.0, 0.0],
        content: Some("test vector".into()),
        metadata: vec![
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
        ..Default::default()
    });
    assert!(out.is_ok());

    let page = query
        .scan(ScanCollectionInput {
            collection: "vec_meta".into(),
            offset: 0,
            limit: 10,
        })
        .expect("");
    assert_eq!(page.items.len(), 1);

    let item = &page.items[0];
    assert!(item.data.is_vector());
    let vec_data = item.data.as_vector().unwrap();
    assert_eq!(vec_data.dense, vec![1.0, 0.0, 0.0]);
    assert_eq!(vec_data.content.as_deref(), Some("test vector"));
}

#[test]
fn test_vector_create_and_search() {
    let rt = rt();
    let entity = EntityUseCases::new(&rt);
    let query = &rt;
    for i in 0..50 {
        let angle = (i as f32) * std::f32::consts::PI * 2.0 / 50.0;
        entity
            .create_vector(CreateVectorInput {
                collection: "vec_search".into(),
                dense: vec![angle.cos(), angle.sin(), 0.0],
                content: Some(format!("vector_{}", i)),
                ..Default::default()
            })
            .unwrap_or_else(|e| panic!("{} {:?}", i, e));
    }
    let results = query.search_similar_input(SearchSimilarInput {
        collection: "vec_search".into(),
        vector: vec![1.0, 0.0, 0.0],
        k: 5,
        min_score: 0.0,
        text: None,
        provider: None,
    });
    assert!(results.is_ok());
    let results = results.unwrap();

    assert!(!results.is_empty());
    assert!(results.len() <= 5);
    for window in results.windows(2) {
        assert!(window[0].score >= window[1].score);
    }
    assert!(results[0].score > 0.9);
}

#[test]
fn test_select_with_filter() {
    let rt = rt();
    let entity = EntityUseCases::new(&rt);
    let query = &rt;

    let entries = vec![
        ("Alice", "engineering", 30),
        ("Bob", "marketing", 25),
        ("Charlie", "engineering", 35),
        ("Diana", "sales", 28),
        ("Eve", "engineering", 40),
    ];

    for (name, dept, age) in &entries {
        entity
            .create_row(CreateRowInput {
                collection: "filter_test".into(),
                fields: vec![
                    ("name".into(), Value::text(name.to_string())),
                    ("dept".into(), Value::text(dept.to_string())),
                    ("age".into(), Value::Integer(*age)),
                ],
                ..Default::default()
            })
            .expect("");
    }
    let result = query.execute_query("SELECT * FROM filter_test WHERE dept = 'engineering'");
    assert!(result.is_ok());
    let result = result.unwrap();
    assert_eq!(result.result.records.len(), 3);

    for record in &result.result.records {
        let dept = record.get("dept");
        match dept {
            Some(Value::Text(s)) => assert_eq!(s.as_ref(), "engineering"),
            other => panic!("{:?}", other),
        }
    }
}

#[test]
fn test_select_with_order_by() {
    let rt = rt();
    let entity = EntityUseCases::new(&rt);
    let query = &rt;

    let ages = [30, 25, 35, 28, 40];
    for (i, age) in ages.iter().enumerate() {
        entity
            .create_row(CreateRowInput {
                collection: "order_test".into(),
                fields: vec![
                    ("name".into(), Value::text(format!("user_{}", i))),
                    ("age".into(), Value::Integer(*age)),
                ],
                ..Default::default()
            })
            .expect("");
    }
    let result = query.execute_query("SELECT * FROM order_test ORDER BY age ASC");
    assert!(result.is_ok());
    let result = result.unwrap();
    assert_eq!(result.result.records.len(), 5);

    let result_ages: Vec<i64> = result
        .result
        .records
        .iter()
        .filter_map(|r| match r.get("age") {
            Some(Value::Integer(n)) => Some(*n),
            Some(Value::Float(f)) => Some(*f as i64),
            _ => None,
        })
        .collect();

    for window in result_ages.windows(2) {
        assert!(window[0] <= window[1]);
    }
}

#[test]
fn test_select_with_limit_offset() {
    let rt = rt();
    let entity = EntityUseCases::new(&rt);
    let query = &rt;

    for i in 0..20 {
        entity
            .create_row(CreateRowInput {
                collection: "paginate".into(),
                fields: vec![
                    ("index".into(), Value::Integer(i)),
                    ("name".into(), Value::text(format!("item_{}", i))),
                ],
                ..Default::default()
            })
            .expect("");
    }
    let result = query.execute_query("SELECT * FROM paginate LIMIT 5 OFFSET 3");
    assert!(result.is_ok());
    let result = result.unwrap();

    assert!(result.result.records.len() <= 5);
    let result_limit = query.exec("SELECT * FROM paginate LIMIT 3");
    assert_eq!(result_limit.result.records.len(), 3);
}

#[test]
fn test_select_universal_from_any() {
    let rt = rt();
    let entity = EntityUseCases::new(&rt);
    let query = &rt;
    entity
        .create_row(CreateRowInput {
            collection: "universal_mix".into(),
            fields: vec![("category".into(), Value::text("row"))],
            ..Default::default()
        })
        .expect("");

    entity
        .create_node(CreateNodeInput {
            collection: "universal_mix".into(),
            label: "node_one".into(),
            node_type: Some("Type".into()),
            properties: vec![("category".into(), Value::text("node"))],
            ..Default::default()
        })
        .expect("");

    entity
        .create_vector(CreateVectorInput {
            collection: "universal_mix".into(),
            dense: vec![1.0, 0.0, 0.0],
            content: Some("a vector".into()),
            ..Default::default()
        })
        .expect("");

    let result = query.execute_query("SELECT * FROM any");
    assert!(result.is_ok());
    let result = result.unwrap();
    assert!(result.result.records.len() >= 3);
}

#[test]
fn test_scalar_length_without_from_returns_single_row() {
    let rt = rt();
    let query = &rt;

    let result = query.exec("SELECT LENGTH('josé') AS chars");

    assert_eq!(result.result.records.len(), 1);
    match result.result.records[0].get("chars") {
        Some(Value::Integer(value)) => assert_eq!(*value, 4),
        Some(Value::UnsignedInteger(value)) => assert_eq!(*value, 4),
        other => panic!("{other:?}"),
    }
}

#[test]
fn test_select_universal_with_filter() {
    let rt = rt();
    let entity = EntityUseCases::new(&rt);
    let query = &rt;

    for i in 0..3 {
        entity
            .create_row(CreateRowInput {
                collection: "univ_a".into(),
                fields: vec![("val".into(), Value::Integer(i))],
                ..Default::default()
            })
            .expect("");
    }
    for i in 0..2 {
        entity
            .create_row(CreateRowInput {
                collection: "univ_b".into(),
                fields: vec![("val".into(), Value::Integer(i))],
                ..Default::default()
            })
            .expect("");
    }
    let result = query.execute_query("SELECT * FROM any WHERE red_collection = 'univ_a'");
    assert!(result.is_ok());
    let result = result.unwrap();
    assert_eq!(result.result.records.len(), 3);
}

#[test]
fn test_explain_query() {
    let rt = rt();
    let query = &rt;

    let explain = query.explain(ExplainQueryInput {
        query: "SELECT * FROM any".into(),
    });
    assert!(explain.is_ok());
    let explain = explain.unwrap();

    assert!(explain.is_universal);
    assert_eq!(explain.statement, "table");
    assert!(!explain.query.is_empty());
    let explain2 = query.explain(ExplainQueryInput {
        query: "SELECT * FROM some_table".into(),
    });
    assert!(explain2.is_ok());
    let explain2 = explain2.unwrap();
    assert!(!explain2.is_universal);
    assert_eq!(explain2.statement, "table");
}

#[test]
fn test_scan_collection() {
    let rt = rt();
    let entity = EntityUseCases::new(&rt);
    let query = &rt;

    for i in 0..15 {
        entity
            .create_row(CreateRowInput {
                collection: "scan_test".into(),
                fields: vec![("idx".into(), Value::Integer(i))],
                ..Default::default()
            })
            .expect("");
    }
    let page1 = query
        .scan(ScanCollectionInput {
            collection: "scan_test".into(),
            offset: 0,
            limit: 5,
        })
        .expect("");
    assert_eq!(page1.items.len(), 5);
    assert_eq!(page1.total, 15);
    assert!(page1.next.is_some());
    let page2 = query
        .scan(ScanCollectionInput {
            collection: "scan_test".into(),
            offset: 5,
            limit: 5,
        })
        .expect("");
    assert_eq!(page2.items.len(), 5);
    let page3 = query
        .scan(ScanCollectionInput {
            collection: "scan_test".into(),
            offset: 10,
            limit: 5,
        })
        .expect("");
    assert_eq!(page3.items.len(), 5);
    let page_last = query
        .scan(ScanCollectionInput {
            collection: "scan_test".into(),
            offset: 14,
            limit: 5,
        })
        .expect("");
    assert_eq!(page_last.items.len(), 1);
    let total_scanned = page1.items.len() + page2.items.len() + page3.items.len();
    assert_eq!(total_scanned, 15);
}

#[test]
fn test_search_similar() {
    let rt = rt();
    let entity = EntityUseCases::new(&rt);
    let query = &rt;

    let vectors: Vec<Vec<f32>> = vec![
        vec![1.0, 0.0, 0.0],
        vec![0.0, 1.0, 0.0],
        vec![0.0, 0.0, 1.0],
        vec![0.9, 0.1, 0.0],
        vec![0.8, 0.2, 0.0],
        vec![0.1, 0.9, 0.0],
        vec![-1.0, 0.0, 0.0],
    ];

    for (i, v) in vectors.iter().enumerate() {
        entity
            .create_vector(CreateVectorInput {
                collection: "sim_search".into(),
                dense: v.clone(),
                content: Some(format!("vec_{}", i)),
                ..Default::default()
            })
            .expect("");
    }

    let results = query
        .search_similar_input(SearchSimilarInput {
            collection: "sim_search".into(),
            vector: vec![1.0, 0.0, 0.0],
            k: 3,
            min_score: 0.0,
            text: None,
            provider: None,
        })
        .expect("");

    assert_eq!(results.len(), 3);

    assert!(results[0].score > 0.99);
    let results_filtered = query
        .search_similar_input(SearchSimilarInput {
            collection: "sim_search".into(),
            vector: vec![1.0, 0.0, 0.0],
            k: 10,
            min_score: 0.8,
            text: None,
            provider: None,
        })
        .expect("");

    for r in &results_filtered {
        assert!(r.score >= 0.8);
    }
}

#[test]
fn test_search_text() {
    let rt = rt();
    let entity = EntityUseCases::new(&rt);
    let query = &rt;

    let texts = [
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
    ];

    for (title, description) in &texts {
        entity
            .create_row(CreateRowInput {
                collection: "text_search".into(),
                fields: vec![
                    ("title".into(), Value::text(title.to_string())),
                    ("description".into(), Value::text(description.to_string())),
                ],
                ..Default::default()
            })
            .expect("");
    }

    let result = query.search_text_input(SearchTextInput {
        query: "database".into(),
        collections: Some(vec!["text_search".into()]),
        entity_types: None,
        capabilities: None,
        fields: None,
        limit: Some(10),
        fuzzy: false,
    });
    assert!(result.is_ok());
    let result = result.unwrap();
    assert!(!result.matches.is_empty());
    assert!(result.matches.len() >= 2);
    let fuzzy_result = query.search_text_input(SearchTextInput {
        query: "databse".into(),
        collections: Some(vec!["text_search".into()]),
        entity_types: None,
        capabilities: None,
        fields: None,
        limit: Some(10),
        fuzzy: true,
    });
    let fuzzy_result = fuzzy_result.expect("");
    assert_eq!(fuzzy_result.matches.len(), result.matches.len());
}

#[test]
fn test_node_with_embedding() {
    let rt = rt();
    let entity = EntityUseCases::new(&rt);
    let query = &rt;

    use reddb::application::CreateNodeEmbeddingInput;

    let out = entity.create_node(CreateNodeInput {
        collection: "embed_nodes".into(),
        label: "concept_ai".into(),
        node_type: Some("Concept".into()),
        properties: vec![
            ("name".into(), Value::text("Artificial Intelligence")),
            ("field".into(), Value::text("computer_science")),
        ],
        embeddings: vec![CreateNodeEmbeddingInput {
            name: "semantic".into(),
            vector: vec![0.5, 0.3, 0.8, 0.1],
            model: Some("test-model".into()),
        }],
        ..Default::default()
    });
    assert!(out.is_ok());

    let page = query
        .scan(ScanCollectionInput {
            collection: "embed_nodes".into(),
            offset: 0,
            limit: 10,
        })
        .expect("");
    assert_eq!(page.items.len(), 1);

    let item = &page.items[0];
    assert!(item.data.is_node());

    assert!(!item.embeddings().is_empty());
}

#[test]
fn test_row_linked_to_node() {
    let rt = rt();
    let entity = EntityUseCases::new(&rt);
    let query = &rt;

    let node_out = entity
        .create_node(CreateNodeInput {
            collection: "linked".into(),
            label: "product_alpha".into(),
            node_type: Some("Product".into()),
            properties: vec![("sku".into(), Value::text("SKU-001"))],
            ..Default::default()
        })
        .expect("");

    let row_out = entity
        .create_row(CreateRowInput {
            collection: "linked".into(),
            fields: vec![
                ("description".into(), Value::text("Alpha product review")),
                ("rating".into(), Value::Integer(5)),
            ],
            ..Default::default()
        })
        .expect("");
    let page = query
        .scan(ScanCollectionInput {
            collection: "linked".into(),
            offset: 0,
            limit: 10,
        })
        .expect("");

    assert_eq!(page.items.len(), 2);

    let has_node = page.items.iter().any(|e| e.data.is_node());
    let has_row = page.items.iter().any(|e| e.data.is_row());
    assert!(has_node);
    assert!(has_row);

    assert_ne!(node_out.id, row_out.id);
}

#[test]
fn test_sql_insert_row_ttl_ms_expiration() {
    let rt = rt();
    let query = &rt;
    let native = NativeUseCases::new(&rt);

    let inserted =
        query.execute_query("INSERT INTO ttl_rows (name, _ttl_ms) VALUES ('row-with-ttl-ms', 1)");
    assert!(inserted.is_ok());
    std::thread::sleep(std::time::Duration::from_millis(10));

    let before = query.exec("SELECT * FROM ttl_rows");
    assert_eq!(before.result.records.len(), 0);

    native.apply_retention_policy().expect("");

    let after = query.exec("SELECT * FROM ttl_rows");
    assert_eq!(after.result.records.len(), 0);
}

#[test]
fn test_sql_insert_node_ttl_expiration() {
    let rt = rt();
    let query = &rt;
    let native = NativeUseCases::new(&rt);

    let inserted = query.execute(ExecuteQueryInput {
        query: "INSERT INTO ttl_nodes NODE (label, node_type, ip, _ttl_ms) VALUES ('node-ttl-ms', 'Host', '10.0.0.1', 1)"
            .into(),
    });
    assert!(inserted.is_ok());
    let before_scan = query
        .scan(ScanCollectionInput {
            collection: "ttl_nodes".into(),
            offset: 0,
            limit: 10,
        })
        .expect("");
    assert_eq!(
        before_scan
            .items
            .iter()
            .filter(|item| item.data.is_node())
            .count(),
        1
    );

    native.apply_retention_policy().expect("");

    let after_scan = query
        .scan(ScanCollectionInput {
            collection: "ttl_nodes".into(),
            offset: 0,
            limit: 10,
        })
        .expect("");
    assert_eq!(
        after_scan
            .items
            .iter()
            .filter(|item| item.data.is_node())
            .count(),
        0
    );
}

#[test]
fn test_sql_insert_edge_ttl_expiration() {
    let rt = rt();
    let entity = EntityUseCases::new(&rt);
    let query = &rt;
    let native = NativeUseCases::new(&rt);

    let from = entity.create_node(CreateNodeInput {
        collection: "ttl_edges".into(),
        label: "edge-node-a".into(),
        node_type: Some("Host".into()),
        properties: vec![("name".into(), Value::text("node-a"))],
        ..Default::default()
    });
    assert!(from.is_ok());
    let to = entity.create_node(CreateNodeInput {
        collection: "ttl_edges".into(),
        label: "edge-node-b".into(),
        node_type: Some("Host".into()),
        properties: vec![("name".into(), Value::text("node-b"))],
        ..Default::default()
    });
    assert!(to.is_ok());
    let from = from.unwrap();
    let to = to.unwrap();

    let inserted = query.execute(ExecuteQueryInput {
        query: format!(
            "INSERT INTO ttl_edges EDGE (label, from, to, weight, _ttl_ms) VALUES ('connects', {}, {}, 0.9, 1)",
            from.id.raw(),
            to.id.raw()
        ),
    });
    assert!(inserted.is_ok());
    let before_scan = query
        .scan(ScanCollectionInput {
            collection: "ttl_edges".into(),
            offset: 0,
            limit: 20,
        })
        .expect("");
    assert_eq!(
        before_scan
            .items
            .iter()
            .filter(|item| item.data.is_edge())
            .count(),
        1
    );

    native.apply_retention_policy().expect("");

    let after_scan = query
        .scan(ScanCollectionInput {
            collection: "ttl_edges".into(),
            offset: 0,
            limit: 20,
        })
        .expect("");
    assert_eq!(
        after_scan
            .items
            .iter()
            .filter(|item| item.data.is_edge())
            .count(),
        0
    );
}

#[test]
fn test_sql_update_ttl_after_insert() {
    let rt = rt();
    let query = &rt;
    let native = NativeUseCases::new(&rt);

    let inserted = query
        .execute_query("INSERT INTO ttl_updates (name, status) VALUES ('target-row', 'alive')");
    assert!(inserted.is_ok());

    let updated = query.execute_query("UPDATE ttl_updates SET _ttl = 0 WHERE name = 'target-row'");
    assert!(updated.is_ok());

    let before = query.exec("SELECT * FROM ttl_updates");
    assert_eq!(before.result.records.len(), 0);

    native.apply_retention_policy().expect("");

    let after = query.exec("SELECT * FROM ttl_updates");
    assert_eq!(after.result.records.len(), 0);
}

#[test]
fn test_sql_update_ttl_on_node_after_insert() {
    let rt = rt();
    let query = &rt;
    let native = NativeUseCases::new(&rt);

    let inserted = query.execute(ExecuteQueryInput {
        query: "INSERT INTO ttl_node_updates NODE (label, node_type, ip) VALUES ('node-update-target', 'Host', '10.0.0.8')"
            .into(),
    });
    assert!(inserted.is_ok());

    let updated = query.execute(ExecuteQueryInput {
        query: "UPDATE ttl_node_updates NODES SET _ttl = 0 WHERE label = 'node-update-target'"
            .into(),
    });
    assert!(updated.is_ok());

    let before_scan = query
        .scan(ScanCollectionInput {
            collection: "ttl_node_updates".into(),
            offset: 0,
            limit: 10,
        })
        .expect("");
    assert_eq!(
        before_scan
            .items
            .iter()
            .filter(|item| item.data.is_node())
            .count(),
        1
    );

    native.apply_retention_policy().expect("");

    let after_scan = query
        .scan(ScanCollectionInput {
            collection: "ttl_node_updates".into(),
            offset: 0,
            limit: 10,
        })
        .expect("");
    assert_eq!(
        after_scan
            .items
            .iter()
            .filter(|item| item.data.is_node())
            .count(),
        0
    );
}

#[test]
fn test_sql_delete_node_with_where_clause() {
    let rt = rt();
    let query = &rt;

    let inserted = query.execute(ExecuteQueryInput {
        query: "INSERT INTO delete_nodes NODE (label, node_type, ip) VALUES ('delete-me', 'Host', '10.0.0.9')"
            .into(),
    });
    assert!(inserted.is_ok());

    let deleted = query.execute_query("DELETE FROM delete_nodes WHERE label = 'delete-me'");
    assert!(deleted.is_ok());
    assert_eq!(deleted.unwrap().affected_rows, 1);

    let after_scan = query
        .scan(ScanCollectionInput {
            collection: "delete_nodes".into(),
            offset: 0,
            limit: 10,
        })
        .expect("");
    assert_eq!(
        after_scan
            .items
            .iter()
            .filter(|item| item.data.is_node())
            .count(),
        0
    );
}

#[test]
fn test_create_table_with_ttl_applies_default_to_api_insert() {
    let rt = rt();
    let entity = EntityUseCases::new(&rt);
    let query = &rt;
    let native = NativeUseCases::new(&rt);

    let created =
        query.execute_query("CREATE TABLE sessions (token TEXT, user_id TEXT) WITH TTL 0s");
    assert!(created.is_ok());

    let inserted = entity.create_row(CreateRowInput {
        collection: "sessions".into(),
        fields: vec![
            ("token".into(), Value::text("t-1")),
            ("user_id".into(), Value::text("u-1")),
        ],
        ..Default::default()
    });
    assert!(inserted.is_ok());

    let before = query.exec("SELECT * FROM sessions");
    assert_eq!(before.result.records.len(), 0);

    native.apply_retention_policy().expect("");

    let after = query.exec("SELECT * FROM sessions");
    assert_eq!(after.result.records.len(), 0);
}

#[test]
fn test_password_hash_and_verify() {
    let rt = rt();
    let query = &rt;
    let insert = query.execute_query(
        "INSERT INTO accounts (username, pw) VALUES ('alice', PASSWORD('MyP@ss123'))",
    );
    assert!(insert.is_ok());
    let matching = query.exec("SELECT VERIFY_PASSWORD(pw, 'MyP@ss123') AS ok FROM accounts");
    let row = matching.result.records.first().expect("");
    let ok = row.get("ok").cloned().unwrap_or(Value::Boolean(false));
    assert_eq!(ok, Value::Boolean(true));

    let non_matching = query.exec("SELECT VERIFY_PASSWORD(pw, 'wrong') AS ok FROM accounts");
    let row = non_matching.result.records.first().expect("");
    let ok = row.get("ok").cloned().unwrap_or(Value::Boolean(true));
    assert_eq!(ok, Value::Boolean(false));
    let raw = query.exec("SELECT pw FROM accounts");
    let row = raw.result.records.first().expect("");
    if let Some(pw_value) = row.get("pw") {
        match pw_value {
            Value::Password(h) => {
                assert!(h.starts_with("$argon2id$v=19$"));
                assert!(!h.contains("MyP@ss123"));
            }
            other => panic!("{other:?}"),
        }
        assert_eq!(format!("{pw_value}"), "***");
    }

    query
        .execute(ExecuteQueryInput {
            query: "UPDATE accounts SET pw = PASSWORD('NewP@ss456') WHERE username = 'alice'"
                .into(),
        })
        .expect("");

    let old_after_update =
        query.exec("SELECT VERIFY_PASSWORD(pw, 'MyP@ss123') AS ok FROM accounts");
    assert_eq!(
        old_after_update.result.records[0].get("ok"),
        Some(&Value::Boolean(false))
    );

    let new_after_update =
        query.exec("SELECT VERIFY_PASSWORD(pw, 'NewP@ss456') AS ok FROM accounts");
    assert_eq!(
        new_after_update.result.records[0].get("ok"),
        Some(&Value::Boolean(true))
    );

    let raw_after_update = query.exec("SELECT pw FROM accounts");
    match raw_after_update.result.records[0].get("pw") {
        Some(Value::Password(h)) => {
            assert!(h.starts_with("$argon2id$v=19$"));
            assert!(!h.contains("NewP@ss456"));
        }
        other => panic!("{other:?}"),
    }
}

#[test]
fn test_secret_encrypt_and_compute_without_implicit_reveal() {
    use std::sync::Arc;

    let rt = rt();
    let without_vault = &rt
        .execute_query("INSERT INTO creds (name, token) VALUES ('stripe', SECRET('sk_live_abc'))");
    assert!(without_vault.is_err());
    let auth = Arc::new(reddb::prelude::AuthStore::new(
        reddb::prelude::AuthConfig::default(),
    ));
    auth.ensure_vault_secret_key();
    rt.set_auth_store(Arc::clone(&auth));

    let query = &rt;
    query
        .execute(ExecuteQueryInput {
            query: "INSERT INTO creds (name, token) VALUES ('stripe', SECRET('sk_live_abc'))"
                .into(),
        })
        .expect("");

    let decrypted = query.exec("SELECT name, token FROM creds");
    let row = decrypted.result.records.first().expect("");
    let tok_val = row.get("token").expect("");
    assert!(matches!(tok_val, Value::Secret(_)));
    query.exec("SET CONFIG secret.auto_decrypt = false");

    let masked = query.exec("SELECT name, token FROM creds");
    let row = masked.result.records.first().expect("");
    let tok_val = row.get("token").expect("");
    match tok_val {
        Value::Secret(bytes) => {
            assert!(!String::from_utf8_lossy(bytes).contains("sk_live_abc"));
        }
        other => panic!("{other:?}"),
    }

    query.exec("SET CONFIG secret.auto_decrypt = true");
    query
        .execute(ExecuteQueryInput {
            query: "UPDATE creds SET token = SECRET('sk_live_updated') WHERE name = 'stripe'"
                .into(),
        })
        .expect("");

    let updated_decrypted = query.exec("SELECT name, token FROM creds");
    assert!(matches!(
        updated_decrypted.result.records[0].get("token"),
        Some(Value::Secret(_))
    ));
    assert_eq!(
        query
            .exec("SELECT name FROM creds WHERE token = 'sk_live_updated'")
            .result
            .records
            .len(),
        1
    );
    query.exec("SET CONFIG secret.auto_decrypt = false");
    let updated_masked = query.exec("SELECT name, token FROM creds");
    match updated_masked.result.records[0].get("token") {
        Some(Value::Secret(bytes)) => {
            assert!(!String::from_utf8_lossy(bytes).contains("sk_live_updated"));
        }
        other => panic!("{other:?}"),
    }
}

#[test]
fn test_fast_entity_id_lookup_persistent() {
    let _tmp_dir = support::temp_data_dir("entity-fast-id");
    let tmp = _tmp_dir.join("data.rdb");
    let path_str = tmp.to_string_lossy().to_string();

    let rt = reddb::RedDBRuntime::with_options(reddb::api::RedDBOptions::persistent(&path_str))
        .expect("");
    let q = &rt;

    q.exec("INSERT INTO fastid (name) VALUES ('alice')");

    let all = q.exec("SELECT * FROM fastid");
    let eid = match all.result.records.first().expect("").get("rid").expect("") {
        Value::UnsignedInteger(n) => *n,
        other => panic!("{other:?}"),
    };

    let eq_sql = format!("SELECT * FROM fastid WHERE rid = {eid}");
    let by_eq = q.execute(ExecuteQueryInput { query: eq_sql }).expect("");
    assert_eq!(by_eq.result.records.len(), 1);
}

#[test]
fn test_rid_filter_with_bloom_probe_keeps_row_sets() {
    let rt = rt();
    let query = &rt;
    query
        .execute(ExecuteQueryInput {
            query: "INSERT INTO rid_bloom_probe (name, dept) VALUES ('alice', 'engineering')"
                .into(),
        })
        .expect("");

    let all = query.exec("SELECT * FROM rid_bloom_probe");
    let rid = match all.result.records[0].get("rid") {
        Some(Value::UnsignedInteger(n)) => *n,
        other => panic!("{other:?}"),
    };

    let by_rid = query.exec(&format!("SELECT * FROM rid_bloom_probe WHERE rid = {rid}"));
    let by_rid_and_dept = query
        .execute(ExecuteQueryInput {
            query: format!(
                "SELECT * FROM rid_bloom_probe WHERE rid = {rid} AND dept = 'engineering'"
            ),
        })
        .expect("");
    assert_eq!(by_rid.result.records.len(), 1);
    assert_eq!(by_rid_and_dept.result.records.len(), 1);
    assert_eq!(
        by_rid_and_dept.result.records[0].get("name"),
        by_rid.result.records[0].get("name")
    );
    assert_eq!(
        by_rid_and_dept.result.records[0].get("dept"),
        by_rid.result.records[0].get("dept")
    );

    let absent_rid = rid + 1000;
    let absent_by_rid = query.exec(&format!(
        "SELECT * FROM rid_bloom_probe WHERE rid = {absent_rid}"
    ));
    let absent_by_rid_and_dept = query
        .execute(ExecuteQueryInput {
            query: format!(
                "SELECT * FROM rid_bloom_probe WHERE rid = {absent_rid} AND dept = 'engineering'"
            ),
        })
        .expect("");

    assert!(absent_by_rid.result.records.is_empty());
    assert!(absent_by_rid_and_dept.result.records.is_empty());
}

#[test]
fn test_drop_table_cleans_contract_and_indices() {
    let rt = rt();
    let query = &rt;
    let entity = EntityUseCases::new(&rt);

    query.exec("CREATE TABLE drop_cleanup (id TEXT PRIMARY KEY, name TEXT)");

    query.exec("CREATE INDEX idx_name ON drop_cleanup (name) USING HASH");

    entity
        .create_row(CreateRowInput {
            collection: "drop_cleanup".into(),
            fields: vec![
                ("id".into(), Value::text("u-1")),
                ("name".into(), Value::text("alice")),
            ],
            ..Default::default()
        })
        .expect("");

    query.exec("DROP TABLE drop_cleanup");

    query.exec("CREATE TABLE drop_cleanup (id TEXT, email TEXT UNIQUE)");

    entity
        .create_row(CreateRowInput {
            collection: "drop_cleanup".into(),
            fields: vec![
                ("id".into(), Value::text("u-1")),
                ("email".into(), Value::text("a@x.com")),
            ],
            ..Default::default()
        })
        .expect(
            "insert on fresh table must succeed — PK constraint from old schema must not apply",
        );

    let dup = entity.create_row(CreateRowInput {
        collection: "drop_cleanup".into(),
        fields: vec![
            ("id".into(), Value::text("u-2")),
            ("email".into(), Value::text("a@x.com")),
        ],
        ..Default::default()
    });
    assert!(dup.is_err());
}

#[test]
fn test_primary_key_enforcement_rejects_duplicates() {
    let rt = rt();
    let entity = EntityUseCases::new(&rt);
    let query = &rt;
    query.exec("CREATE TABLE pk_users (id TEXT PRIMARY KEY, name TEXT)");

    entity
        .create_row(CreateRowInput {
            collection: "pk_users".into(),
            fields: vec![
                ("id".into(), Value::text("u-1")),
                ("name".into(), Value::text("alice")),
            ],
            ..Default::default()
        })
        .expect("");

    let dup = entity.create_row(CreateRowInput {
        collection: "pk_users".into(),
        fields: vec![
            ("id".into(), Value::text("u-1")),
            ("name".into(), Value::text("alice-again")),
        ],
        ..Default::default()
    });
    let err = dup.expect_err("duplicate PK must be rejected");
    let msg = format!("{err:?}");
    assert!(msg.contains("primary key") && msg.contains("pk_users"));
}

#[test]
fn test_unique_constraint_rejects_duplicates_allows_null() {
    let rt = rt();
    let entity = EntityUseCases::new(&rt);
    let query = &rt;
    query.exec("CREATE TABLE uq_users (id TEXT, email TEXT UNIQUE)");

    entity
        .create_row(CreateRowInput {
            collection: "uq_users".into(),
            fields: vec![
                ("id".into(), Value::text("u-1")),
                ("email".into(), Value::text("a@x.com")),
            ],
            ..Default::default()
        })
        .expect("");

    let dup = entity.create_row(CreateRowInput {
        collection: "uq_users".into(),
        fields: vec![
            ("id".into(), Value::text("u-2")),
            ("email".into(), Value::text("a@x.com")),
        ],
        ..Default::default()
    });
    let err = dup.expect_err("duplicate UNIQUE value must be rejected");
    let msg = format!("{err:?}");
    assert!(msg.contains("unique") && msg.contains("uq_users"));

    entity
        .create_row(CreateRowInput {
            collection: "uq_users".into(),
            fields: vec![
                ("id".into(), Value::text("u-3")),
                ("email".into(), Value::Null),
            ],
            ..Default::default()
        })
        .expect("");
    entity
        .create_row(CreateRowInput {
            collection: "uq_users".into(),
            fields: vec![
                ("id".into(), Value::text("u-4")),
                ("email".into(), Value::Null),
            ],
            ..Default::default()
        })
        .expect("");
}

#[test]
fn test_patch_respects_unique_but_allows_self_update() {
    let rt = rt();
    let entity = EntityUseCases::new(&rt);
    let query = &rt;
    query.exec("CREATE TABLE patch_uq (id TEXT, email TEXT UNIQUE)");

    let first = entity
        .create_row(CreateRowInput {
            collection: "patch_uq".into(),
            fields: vec![
                ("id".into(), Value::text("u-1")),
                ("email".into(), Value::text("a@x.com")),
            ],
            ..Default::default()
        })
        .expect("");

    entity
        .create_row(CreateRowInput {
            collection: "patch_uq".into(),
            fields: vec![
                ("id".into(), Value::text("u-2")),
                ("email".into(), Value::text("b@x.com")),
            ],
            ..Default::default()
        })
        .expect("");

    let self_update = entity.patch(PatchEntityInput {
        collection: "patch_uq".into(),
        id: first.id,
        payload: JsonValue::Object(Default::default()),
        operations: vec![PatchEntityOperation {
            op: PatchEntityOperationType::Set,
            path: vec!["fields".into(), "email".into()],
            value: Some(JsonValue::String("a@x.com".into())),
        }],
    });
    assert!(self_update.is_ok());

    let collision = entity.patch(PatchEntityInput {
        collection: "patch_uq".into(),
        id: first.id,
        payload: JsonValue::Object(Default::default()),
        operations: vec![PatchEntityOperation {
            op: PatchEntityOperationType::Set,
            path: vec!["fields".into(), "email".into()],
            value: Some(JsonValue::String("b@x.com".into())),
        }],
    });
    let err = collision.expect_err("patching to another row's UNIQUE value must fail");
    let msg = format!("{err:?}");
    assert!(msg.contains("unique") && msg.contains("patch_uq"));
}

fn read_ts_fields(entity: &reddb::storage::UnifiedEntity) -> (u64, u64) {
    match &entity.data {
        reddb::storage::EntityData::Row(row) => {
            let lookup = |key: &str| -> Value {
                if let Some(named) = &row.named {
                    if let Some(v) = named.get(key) {
                        return v.clone();
                    }
                }
                if let Some(schema) = row.schema.as_ref() {
                    for (idx, name) in schema.iter().enumerate() {
                        if name == key {
                            return row.columns[idx].clone();
                        }
                    }
                }
                panic!("{key}");
            };
            let created = match lookup("created_at") {
                Value::UnsignedInteger(n) => n,
                other => panic!("{other:?}"),
            };
            let updated = match lookup("updated_at") {
                Value::UnsignedInteger(n) => n,
                other => panic!("{other:?}"),
            };
            (created, updated)
        }
        other => panic!("{other:?}"),
    }
}

#[test]
fn test_with_timestamps_auto_populates_on_insert_and_update() {
    let rt = rt();
    let query = &rt;
    let entity = EntityUseCases::new(&rt);

    query.exec("CREATE TABLE ts_auto (name TEXT) WITH timestamps = true");

    let out = entity
        .create_row(CreateRowInput {
            collection: "ts_auto".into(),
            fields: vec![("name".into(), Value::text("alice"))],
            ..Default::default()
        })
        .expect("");

    let inserted = out.entity.expect("");
    let (created_ms, updated_ms) = read_ts_fields(&inserted);
    assert!(created_ms > 0 && (created_ms as i128 - updated_ms as i128).abs() <= 1);
    std::thread::sleep(std::time::Duration::from_millis(50));

    let _patched = entity
        .patch(PatchEntityInput {
            collection: "ts_auto".into(),
            id: out.id,
            payload: JsonValue::Object(Default::default()),
            operations: vec![PatchEntityOperation {
                op: PatchEntityOperationType::Set,
                path: vec!["fields".into(), "name".into()],
                value: Some(JsonValue::String("alice_v2".into())),
            }],
        })
        .expect("");
    let select_after = query.exec("SELECT * FROM ts_auto");
    let rec_after = select_after.result.records.first().expect("");
    let created_after = match rec_after.get("created_at").expect("") {
        Value::UnsignedInteger(n) => *n,
        Value::Integer(n) if *n >= 0 => *n as u64,
        other => panic!("{other:?}"),
    };
    let updated_after = match rec_after.get("updated_at").expect("") {
        Value::UnsignedInteger(n) => *n,
        Value::Integer(n) if *n >= 0 => *n as u64,
        other => panic!("{other:?}"),
    };
    assert_eq!(created_after, created_ms);
    assert!(updated_after > updated_ms);
}

#[test]
fn test_with_timestamps_rejects_user_set_created_at_on_insert() {
    let rt = rt();
    let query = &rt;
    let entity = EntityUseCases::new(&rt);

    query.exec("CREATE TABLE ts_guard (name TEXT) WITH timestamps = true");

    let err = entity
        .create_row(CreateRowInput {
            collection: "ts_guard".into(),
            fields: vec![
                ("name".into(), Value::text("bob")),
                ("created_at".into(), Value::UnsignedInteger(0)),
            ],
            ..Default::default()
        })
        .expect_err("insert with explicit created_at must fail");
    let msg = format!("{err:?}");
    assert!(msg.contains("created_at") && msg.contains("automatically"));
}

#[test]
fn finding_1_select_after_bulk_insert_same_process_in_memory() {
    let rt = rt();
    let query = &rt;
    let entity = EntityUseCases::new(&rt);

    query.exec("CREATE TABLE f1_mem (id BIGINT PRIMARY KEY, name TEXT, age INT)");

    const N: usize = 50;
    for i in 0..N {
        entity
            .create_row(CreateRowInput {
                collection: "f1_mem".into(),
                fields: vec![
                    ("id".into(), Value::Integer((i as i64) + 1)),
                    ("name".into(), Value::text(format!("User_{i}"))),
                    ("age".into(), Value::Integer(20 + (i as i64 % 50))),
                ],
                ..Default::default()
            })
            .unwrap_or_else(|e| panic!("{i} {e:?}"));
    }

    let all = query.exec("SELECT * FROM f1_mem");
    assert_eq!(all.result.records.len(), N);
    let ranged = query.exec("SELECT * FROM f1_mem WHERE age BETWEEN 20 AND 40");
    assert!(!ranged.result.records.is_empty());
}

#[test]
fn finding_1_select_after_bulk_insert_persistent_reopen() {
    let _tmp_dir = support::temp_data_dir("entity-f1-reopen");
    let tmp = _tmp_dir.join("data.rdb");
    let path_str = tmp.to_string_lossy().to_string();

    const N: usize = 25;
    {
        let rt = reddb::RedDBRuntime::with_options(reddb::api::RedDBOptions::persistent(&path_str))
            .expect("");
        {
            let query = &rt;
            let entity = EntityUseCases::new(&rt);
            query.exec("CREATE TABLE f1_disk (id BIGINT PRIMARY KEY, name TEXT)");
            for i in 0..N {
                entity
                    .create_row(CreateRowInput {
                        collection: "f1_disk".into(),
                        fields: vec![
                            ("id".into(), Value::Integer((i as i64) + 1)),
                            ("name".into(), Value::text(format!("Row_{i}"))),
                        ],
                        ..Default::default()
                    })
                    .unwrap_or_else(|e| panic!("{i} {e:?}"));
            }
        }
        rt.checkpoint().expect("");
    }
    std::thread::sleep(std::time::Duration::from_millis(50));

    let rt2 = reddb::RedDBRuntime::with_options(reddb::api::RedDBOptions::persistent(&path_str))
        .expect("");
    let query2 = &rt2;
    let all = query2.exec("SELECT * FROM f1_disk");
    assert_eq!(all.result.records.len(), N);

    drop(rt2);
}

#[test]
fn test_direct_node_create_rejects_reserved_tree_metadata() {
    let rt = rt();
    let entity = EntityUseCases::new(&rt);

    let err = entity
        .create_node(CreateNodeInput {
            collection: "tree_guard_nodes".into(),
            label: "bad-node".into(),
            node_type: Some("Host".into()),
            metadata: vec![("red.tree.name".into(), MetadataValue::String("org".into()))],
            ..Default::default()
        })
        .expect_err("generic node create must reject reserved tree metadata");

    assert!(err.to_string().contains("reserved for managed trees"));
}

#[test]
fn test_direct_edge_create_rejects_reserved_tree_label() {
    let rt = rt();
    let entity = EntityUseCases::new(&rt);

    let left = entity
        .create_node(CreateNodeInput {
            collection: "tree_guard_edges".into(),
            label: "left".into(),
            node_type: Some("Host".into()),
            ..Default::default()
        })
        .expect("");
    let right = entity
        .create_node(CreateNodeInput {
            collection: "tree_guard_edges".into(),
            label: "right".into(),
            node_type: Some("Host".into()),
            ..Default::default()
        })
        .expect("");

    let err = entity
        .create_edge(CreateEdgeInput {
            collection: "tree_guard_edges".into(),
            label: "TREE_CHILD".into(),
            from: left.id,
            to: right.id,
            weight: Some(1.0),
            properties: vec![],
            metadata: vec![],
        })
        .expect_err("generic edge create must reject reserved tree label");

    assert!(err.to_string().contains("reserved for managed trees"));
}

#[test]
fn test_direct_edge_create_rejects_reserved_tree_metadata() {
    let rt = rt();
    let entity = EntityUseCases::new(&rt);

    let left = entity
        .create_node(CreateNodeInput {
            collection: "tree_guard_edge_metadata".into(),
            label: "left".into(),
            node_type: Some("Host".into()),
            ..Default::default()
        })
        .expect("");
    let right = entity
        .create_node(CreateNodeInput {
            collection: "tree_guard_edge_metadata".into(),
            label: "right".into(),
            node_type: Some("Host".into()),
            ..Default::default()
        })
        .expect("");

    let err = entity
        .create_edge(CreateEdgeInput {
            collection: "tree_guard_edge_metadata".into(),
            label: "connects".into(),
            from: left.id,
            to: right.id,
            weight: Some(1.0),
            properties: vec![],
            metadata: vec![("red.tree.child_index".into(), MetadataValue::Int(0))],
        })
        .expect_err("generic edge create must reject reserved tree metadata");

    assert!(err.to_string().contains("reserved for managed trees"));
}

#[test]
fn test_direct_patch_rejects_reserved_tree_metadata() {
    let rt = rt();
    let entity = EntityUseCases::new(&rt);

    let created = entity
        .create_node(CreateNodeInput {
            collection: "tree_guard_patch".into(),
            label: "safe".into(),
            node_type: Some("Host".into()),
            ..Default::default()
        })
        .expect("");

    let err = entity
        .patch(PatchEntityInput {
            collection: "tree_guard_patch".into(),
            id: created.id,
            payload: JsonValue::Object(Default::default()),
            operations: vec![PatchEntityOperation {
                op: PatchEntityOperationType::Set,
                path: vec!["metadata".into(), "red.tree.name".into()],
                value: Some(JsonValue::String("org".into())),
            }],
        })
        .expect_err("generic patch must reject reserved tree metadata");

    assert!(err.to_string().contains("reserved for managed trees"));
}

#[test]
fn test_select_config_function_accepts_bare_path_and_default() {
    let rt = rt();
    let query = &rt;
    query.exec("SET CONFIG ai.default.provider = 'groq'");

    let configured = query.exec("SELECT CONFIG(ai.default.provider, openai) AS provider");

    assert_eq!(configured.result.records.len(), 1);
    match configured.result.records[0].get("provider") {
        Some(Value::Text(value)) => assert_eq!(value.as_ref(), "groq"),
        other => panic!("{:?}", other),
    }

    let fallback = query.exec("SELECT CONFIG(ai.default.missing, openai) AS provider");

    assert_eq!(fallback.result.records.len(), 1);
    match fallback.result.records[0].get("provider") {
        Some(Value::Text(value)) => assert_eq!(value.as_ref(), "openai"),
        other => panic!("{:?}", other),
    }
}

#[test]
fn test_kv_function_filters_rows_and_uses_bare_default() {
    let rt = rt();
    let entity = EntityUseCases::new(&rt);
    let query = &rt;
    entity
        .create_kv(CreateKvInput {
            collection: "cfg_lookup".into(),
            key: "default.role".into(),
            value: Value::text("admin"),
            metadata: vec![],
        })
        .expect("");

    for (name, role) in [("Alice", "admin"), ("Bob", "guest"), ("Cara", "admin")] {
        entity
            .create_row(CreateRowInput {
                collection: "kv_fn_users".into(),
                fields: vec![
                    ("name".into(), Value::text(name)),
                    ("role".into(), Value::text(role)),
                    ("tier".into(), Value::text("basic")),
                ],
                ..Default::default()
            })
            .expect("");
    }

    let admins = query
        .exec("SELECT name FROM kv_fn_users WHERE role = KV(cfg_lookup, default.role, guest) ORDER BY name ASC");

    let admin_names = admins
        .result
        .records
        .iter()
        .map(|record| match record.get("name") {
            Some(Value::Text(value)) => value.to_string(),
            other => panic!("{:?}", other),
        })
        .collect::<Vec<_>>();
    assert_eq!(admin_names, vec!["Alice".to_string(), "Cara".to_string()]);

    let guests = query
        .exec("SELECT name FROM kv_fn_users WHERE role = KV(cfg_lookup, missing.role, guest) ORDER BY name ASC");

    let guest_names = guests
        .result
        .records
        .iter()
        .map(|record| match record.get("name") {
            Some(Value::Text(value)) => value.to_string(),
            other => panic!("{:?}", other),
        })
        .collect::<Vec<_>>();
    assert_eq!(guest_names, vec!["Bob".to_string()]);
}

#[test]
fn test_update_accepts_config_assignment_and_kv_filter() {
    let rt = rt();
    let entity = EntityUseCases::new(&rt);
    let query = &rt;
    entity
        .create_kv(CreateKvInput {
            collection: "cfg_update".into(),
            key: "default.role".into(),
            value: Value::text("admin"),
            metadata: vec![],
        })
        .expect("");

    query.exec("SET CONFIG app.users.default.tier = 'premium'");

    for (name, role) in [("Alice", "admin"), ("Bob", "guest"), ("Cara", "admin")] {
        entity
            .create_row(CreateRowInput {
                collection: "kv_update_users".into(),
                fields: vec![
                    ("name".into(), Value::text(name)),
                    ("role".into(), Value::text(role)),
                    ("tier".into(), Value::text("basic")),
                ],
                ..Default::default()
            })
            .expect("");
    }

    query
        .exec("UPDATE kv_update_users SET tier = CONFIG(app.users.default.tier, free) WHERE role = KV(cfg_update, default.role, guest)");
    let result = query.exec("SELECT name, tier FROM kv_update_users ORDER BY name ASC");

    let tiers = result
        .result
        .records
        .iter()
        .map(|record| {
            let name = match record.get("name") {
                Some(Value::Text(value)) => value.to_string(),
                other => panic!("{:?}", other),
            };
            let tier = match record.get("tier") {
                Some(Value::Text(value)) => value.to_string(),
                other => panic!("{:?}", other),
            };
            (name, tier)
        })
        .collect::<Vec<_>>();

    assert_eq!(
        tiers,
        vec![
            ("Alice".to_string(), "premium".to_string()),
            ("Bob".to_string(), "basic".to_string()),
            ("Cara".to_string(), "premium".to_string()),
        ]
    );
}
