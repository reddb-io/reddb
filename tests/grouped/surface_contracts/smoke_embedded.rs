use crate::runtime_ext::RuntimeTestExt;
use reddb::application::{
    CreateDocumentInput, CreateEdgeInput, CreateKvInput, CreateNodeInput, CreateRowInput,
    CreateVectorInput, ExplainQueryInput, SearchSimilarInput,
};
use reddb::json::Value as JsonValue;
use reddb::{
    shm_path_for, ArtifactState, EntityUseCases, NativeUseCases, RedDBOptions, RedDBRuntime,
    StorageDeployPreset,
};
use reddb_types::Value;
use std::fs;

use super::support::PersistentRuntime;

fn rt() -> PersistentRuntime {
    super::support::persistent_test_runtime("surface-smoke-embedded")
}

fn embedded_options(path: &std::path::Path) -> RedDBOptions {
    RedDBOptions::persistent(path)
        .with_storage_profile(StorageDeployPreset::Embedded.selection())
        .expect("")
}

#[test]
fn smoke_health_report() {
    let rt = rt();
    let native = NativeUseCases::new(rt.runtime());
    let report = native.health();
    assert!(report.is_healthy() || matches!(report.state, reddb::HealthState::Degraded));
}

#[test]
fn embedded_phase3_census_has_no_dwb_sidecars_and_no_shm() {
    let db = super::support::temp_db_file("embedded-phase3-census");
    let path = db.path();

    {
        let rt = RedDBRuntime::with_options(embedded_options(path)).expect("");
        rt.exec("CREATE TABLE phase3_rows (id INT, label TEXT)");
        for i in 0..96 {
            rt.exec(&format!(
                "INSERT INTO phase3_rows (id, label) VALUES ({i}, 'row-{i}')"
            ));
        }
        rt.checkpoint().expect("");
    }
    {
        let rt = RedDBRuntime::with_options(embedded_options(path)).expect("");
        let rows = rt.exec("SELECT id FROM phase3_rows");
        assert_eq!(rows.result.records.len(), 96);
        rt.checkpoint().expect("");
    }

    let parent = path.parent().expect("");
    let names: Vec<_> = fs::read_dir(parent)
        .expect("")
        .map(|entry| entry.expect("").file_name().to_string_lossy().into_owned())
        .collect();
    assert!(names
        .iter()
        .all(|name| !name.ends_with("-dwb") && !name.ends_with(".rdb-dwb")));
    assert!(!shm_path_for(path).exists());
    assert!(names.iter().any(|name| name == "data.rdb"));
}

#[test]
fn smoke_row_crud() {
    let rt = rt();
    let uc = EntityUseCases::new(rt.runtime());

    let out = uc.create_row(CreateRowInput {
        collection: "users".into(),
        fields: vec![
            ("name".into(), Value::text("Alice")),
            ("age".into(), Value::Integer(30)),
        ],
        ..Default::default()
    });
    assert!(out.is_ok());
    let _id = out.unwrap().id;
}

#[test]
fn smoke_vector_insert_and_search() {
    let rt = rt();
    let entity = EntityUseCases::new(rt.runtime());
    let query = rt.runtime();

    for v in [
        vec![1.0f32, 0.0, 0.0],
        vec![0.0, 1.0, 0.0],
        vec![0.9, 0.1, 0.0],
    ] {
        entity
            .create_vector(CreateVectorInput {
                collection: "embeddings".into(),
                dense: v,
                ..Default::default()
            })
            .unwrap();
    }
    let results = query.search_similar_input(SearchSimilarInput {
        collection: "embeddings".into(),
        vector: vec![1.0, 0.0, 0.0],
        k: 3,
        min_score: 0.0,
        text: None,
        provider: None,
    });
    assert!(results.is_ok());
}

#[test]
fn smoke_graph_crud() {
    let rt = rt();
    let uc = EntityUseCases::new(rt.runtime());

    let node_a = uc
        .create_node(CreateNodeInput {
            collection: "network".into(),
            label: "host_a".into(),
            node_type: Some("Host".into()),
            properties: vec![("ip".into(), Value::text("192.168.1.1"))],
            ..Default::default()
        })
        .unwrap();

    let node_b = uc
        .create_node(CreateNodeInput {
            collection: "network".into(),
            label: "host_b".into(),
            node_type: Some("Host".into()),
            properties: vec![("ip".into(), Value::text("10.0.0.1"))],
            ..Default::default()
        })
        .unwrap();

    let edge = uc.create_edge(CreateEdgeInput {
        collection: "network".into(),
        label: "connects_to".into(),
        from: node_a.id,
        to: node_b.id,
        weight: Some(1.0),
        properties: vec![],
        metadata: vec![],
    });
    assert!(edge.is_ok());
}

#[test]
fn smoke_query_select() {
    let rt = rt();
    let entity = EntityUseCases::new(rt.runtime());
    let query = rt.runtime();

    entity
        .create_row(CreateRowInput {
            collection: "hosts".into(),
            fields: vec![
                ("ip".into(), Value::text("192.168.1.1")),
                ("os".into(), Value::text("Linux")),
            ],
            ..Default::default()
        })
        .unwrap();

    let result = query.execute_query("SELECT * FROM hosts");
    assert!(result.is_ok());
}

#[test]
fn smoke_query_explain_universal() {
    let rt = rt();
    let query = rt.runtime();

    let explain = query.explain(ExplainQueryInput {
        query: "SELECT * FROM any".into(),
    });
    assert!(explain.is_ok());
    let explain = explain.unwrap();
    assert!(explain.is_universal);
}

#[test]
fn smoke_artifact_state_machine() {
    assert!(ArtifactState::Ready.is_queryable());
    assert!(!ArtifactState::Building.is_queryable());
    assert!(!ArtifactState::Failed.is_queryable());

    assert!(ArtifactState::Declared.can_rebuild());
    assert!(ArtifactState::Failed.can_rebuild());
    assert!(!ArtifactState::Ready.can_rebuild());

    assert_eq!(
        ArtifactState::from_build_state("ready", true),
        ArtifactState::Ready
    );
    assert_eq!(
        ArtifactState::from_build_state("ready", false),
        ArtifactState::Disabled
    );
    assert_eq!(
        ArtifactState::from_build_state("failed", true),
        ArtifactState::Failed
    );
    assert_eq!(
        ArtifactState::from_build_state("stale", true),
        ArtifactState::Stale
    );

    assert_eq!(ArtifactState::Ready.to_string(), "ready");
    assert_eq!(
        ArtifactState::RequiresRebuild.to_string(),
        "requires_rebuild"
    );
}

#[test]
fn smoke_kv_crud() {
    let rt = rt();
    let uc = EntityUseCases::new(rt.runtime());
    let out = uc.create_kv(CreateKvInput {
        collection: "config".into(),
        key: "app.name".into(),
        value: Value::text("RedDB"),
        metadata: vec![],
    });
    assert!(out.is_ok());
    let val = uc.get_kv("config", "app.name");
    assert!(val.is_ok());
    let val = val.unwrap();
    assert!(val.is_some());
    let (value, _id) = val.unwrap();
    assert!(matches!(value, Value::Text(ref s) if &**s == "RedDB"));
    let deleted = uc.delete_kv("config", "app.name");
    assert!(deleted.is_ok());
    assert!(deleted.unwrap());
    let val = uc.get_kv("config", "app.name").unwrap();
    assert!(val.is_none());
}

#[test]
fn smoke_document_crud() {
    let rt = rt();
    let uc = EntityUseCases::new(rt.runtime());

    let mut body = reddb::json::Map::new();
    body.insert("name".into(), JsonValue::String("Alice".into()));
    body.insert("age".into(), JsonValue::Number(30.0));
    body.insert("active".into(), JsonValue::Bool(true));

    let out = uc.create_document(CreateDocumentInput {
        collection: "profiles".into(),
        body: JsonValue::Object(body),
        ..Default::default()
    });
    assert!(out.is_ok());
    let result = rt.runtime().execute_query("SELECT * FROM profiles");
    assert!(result.is_ok());
}

#[test]
fn smoke_vector_hnsw_search() {
    let rt = rt();
    let entity = EntityUseCases::new(rt.runtime());
    let query = rt.runtime();
    for i in 0..120 {
        let angle = (i as f32) * std::f32::consts::PI * 2.0 / 120.0;
        entity
            .create_vector(CreateVectorInput {
                collection: "hnsw_test".into(),
                dense: vec![angle.cos(), angle.sin(), 0.0],
                content: Some(format!("vector_{}", i)),
                ..Default::default()
            })
            .unwrap();
    }
    let results = query.search_similar_input(SearchSimilarInput {
        collection: "hnsw_test".into(),
        vector: vec![1.0, 0.0, 0.0],
        k: 5,
        min_score: 0.0,
        text: None,
        provider: None,
    });
    assert!(results.is_ok());
    let results = results.unwrap();
    assert!(!results.is_empty());
}
