#[allow(dead_code)]
#[path = "../../support/mod.rs"]
mod support;

use std::path::Path;

use reddb::application::{
    CreateDocumentInput, EntityUseCases, PatchEntityInput, PatchEntityOperation,
    PatchEntityOperationType,
};
use reddb::json::json;
use reddb::{RedDBOptions, RedDBRuntime, StorageDeployPreset};

fn runtime() -> RedDBRuntime {
    RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime should open in-memory")
}

fn persistent_path(prefix: &str) -> support::TempDbFile {
    support::temp_db_file(prefix)
}

fn physical_metadata_options(path: &Path) -> RedDBOptions {
    RedDBOptions::persistent(path)
        .with_storage_profile(StorageDeployPreset::PrimaryReplicaProductionHa.selection())
        .expect("operational profile should persist physical metadata")
}

fn assert_reserved_error(message: &str, field: &str, context: &str) {
    assert!(
        message.contains("reserved system field"),
        "unexpected error: {message}"
    );
    assert!(message.contains(field), "unexpected error: {message}");
    assert!(message.contains(context), "unexpected error: {message}");
    assert!(
        message.contains("rid, rcollection, rkind, rtenant, rcreated_at, rupdated_at"),
        "unexpected error: {message}"
    );
    assert!(
        message.contains("Rename the field in the payload before insert or patch"),
        "unexpected error: {message}"
    );
}

#[test]
fn create_table_rejects_reserved_system_columns() {
    let rt = runtime();

    let err = rt
        .execute_query("CREATE TABLE reserved_rows (rid INT, name TEXT)")
        .expect_err("reserved table column should fail");

    assert_reserved_error(&err.to_string(), "rid", "table 'reserved_rows'");
}

#[test]
fn create_document_rejects_reserved_top_level_body_fields() {
    let rt = runtime();
    rt.execute_query("CREATE DOCUMENT reserved_docs")
        .expect("document collection should be created");

    let err = EntityUseCases::new(&rt)
        .create_document(CreateDocumentInput {
            collection: "reserved_docs".to_string(),
            body: json!({"rtenant": "acme", "title": "runbook"}),
            metadata: Vec::new(),
            node_links: Vec::new(),
            vector_links: Vec::new(),
        })
        .expect_err("reserved document field should fail");

    assert_reserved_error(&err.to_string(), "rtenant", "document 'reserved_docs'");

    // Unprefixed domain fields (`kind`, `collection`, `tenant`) are now free for user data.
    EntityUseCases::new(&rt)
        .create_document(CreateDocumentInput {
            collection: "reserved_docs".to_string(),
            body: json!({"tenant": "acme", "kind": "runbook", "collection": "ops", "title": "ok"}),
            metadata: Vec::new(),
            node_links: Vec::new(),
            vector_links: Vec::new(),
        })
        .expect("unprefixed user fields should succeed in documents");
}

#[test]
fn sql_document_insert_reserved_error_names_full_envelope_and_recourse() {
    let rt = runtime();
    rt.execute_query("CREATE DOCUMENT sql_reserved_docs")
        .expect("document collection should be created");

    let err = rt
        .execute_query(r#"INSERT INTO sql_reserved_docs DOCUMENT VALUES ({"rkind":"runbook"})"#)
        .expect_err("reserved document field should fail");

    assert_eq!(
        err.to_string(),
        "query error: reserved system field 'rkind' cannot be used as a top-level user field in document 'sql_reserved_docs'. Reserved envelope fields are: rid, rcollection, rkind, rtenant, rcreated_at, rupdated_at. Rename the field in the payload before insert or patch."
    );
}

#[test]
fn document_patch_rejects_reserved_top_level_body_fields() {
    let rt = runtime();
    rt.execute_query("CREATE DOCUMENT patch_reserved_docs")
        .expect("document collection should be created");

    let created = EntityUseCases::new(&rt)
        .create_document(CreateDocumentInput {
            collection: "patch_reserved_docs".to_string(),
            body: json!({"title": "runbook"}),
            metadata: Vec::new(),
            node_links: Vec::new(),
            vector_links: Vec::new(),
        })
        .expect("document should be created");

    let err = EntityUseCases::new(&rt)
        .patch(PatchEntityInput {
            collection: "patch_reserved_docs".to_string(),
            id: created.id,
            payload: json!(null),
            operations: vec![PatchEntityOperation {
                op: PatchEntityOperationType::Set,
                path: vec!["body".to_string(), "rtenant".to_string()],
                value: Some(json!("acme")),
            }],
        })
        .expect_err("reserved document patch field should fail");

    assert_reserved_error(
        &err.to_string(),
        "rtenant",
        "document 'patch_reserved_docs'",
    );
}

#[test]
fn graph_payloads_reject_reserved_top_level_properties() {
    let rt = runtime();

    let node_err = rt
        .execute_query("INSERT INTO reserved_graph NODE (label, rkind) VALUES ('host-a', 'host')")
        .expect_err("reserved node property should fail");
    assert_reserved_error(&node_err.to_string(), "rkind", "node 'reserved_graph'");

    // Unprefixed `kind` is now free as a user node property.
    rt.execute_query(
        "INSERT INTO reserved_graph NODE (label, kind, name) VALUES ('a', 'host', 'A')",
    )
    .expect("source node with user kind property should be created");
    rt.execute_query("INSERT INTO reserved_graph NODE (label, name) VALUES ('b', 'B')")
        .expect("target node should be created");
    let edge_err = rt
        .execute_query(
            "INSERT INTO reserved_graph EDGE (label, from, to, rupdated_at) \
             VALUES ('connects', 'a', 'b', 123)",
        )
        .expect_err("reserved edge property should fail");
    assert_reserved_error(
        &edge_err.to_string(),
        "rupdated_at",
        "edge 'reserved_graph'",
    );
}

#[test]
fn startup_rejects_persisted_table_contract_reserved_columns() {
    let path = persistent_path("reserved_startup");

    let mut metadata = {
        let rt = RedDBRuntime::with_options(physical_metadata_options(path.path()))
            .expect("persistent runtime should open");
        rt.execute_query("CREATE TABLE persisted_rows (name TEXT)")
            .expect("table should be created");
        rt.checkpoint().expect("runtime should flush metadata");
        rt.db().physical_metadata().expect("internal metadata")
    };
    let contract = metadata
        .collection_contracts
        .iter_mut()
        .find(|contract| contract.name == "persisted_rows")
        .expect("contract should exist");
    contract
        .declared_columns
        .push(reddb::physical::DeclaredColumnContract {
            name: "rcollection".to_string(),
            description: None,
            description_generated: false,
            data_type: "TEXT".to_string(),
            sql_type: Some(reddb_types::SqlTypeName::simple("TEXT")),
            not_null: false,
            default: None,
            generated: None,
            check: None,
            masking: None,
            compress: None,
            unique: false,
            primary_key: false,
            enum_variants: Vec::new(),
            array_element: None,
            decimal_precision: None,
        });
    let fixture_dir = tempfile::tempdir().expect("contract fixture");
    let fixture = fixture_dir.path().join("invalid.json");
    metadata
        .save_to_path(&fixture)
        .expect("encode invalid contract");
    {
        let store = reddb::storage::UnifiedStore::open(path.path()).expect("fixture editor");
        store
            .try_set_storage_metadata(
                "physical",
                &reddb::serde_json::Value::String(
                    std::fs::read_to_string(&fixture).expect("fixture document"),
                ),
            )
            .expect("persist invalid semantic contract");
        store.persist().expect("checkpoint invalid contract");
    }

    let err = match RedDBRuntime::with_options(physical_metadata_options(path.path())) {
        Ok(_) => panic!("reserved persisted contract should fail startup"),
        Err(err) => err,
    };

    assert_reserved_error(&err.to_string(), "rcollection", "table 'persisted_rows'");
}

#[test]
fn declared_sql_timestamps_survive_reopen_independently_of_the_envelope() {
    let path = persistent_path("sql_timestamp_columns");
    {
        let rt = RedDBRuntime::with_options(physical_metadata_options(path.path())).expect("open");
        rt.execute_query(
            "CREATE TABLE recorded (id INT PRIMARY KEY, created_at BIGINT, updated_at BIGINT)",
        )
        .expect("declare timestamps");
        rt.execute_query("INSERT INTO recorded (id, created_at) VALUES (1, 11)")
            .expect("write application timestamp");
        let row = rt
            .execute_query("SELECT updated_at FROM recorded WHERE id = 1")
            .expect("read null");
        assert_eq!(
            row.result.records[0].get("updated_at"),
            Some(&reddb_types::Value::Null)
        );
        rt.execute_query("UPDATE recorded SET updated_at = 22 WHERE id = 1")
            .expect("set application update time");
        rt.checkpoint().expect("flush");
    }
    let rt = RedDBRuntime::with_options(physical_metadata_options(path.path())).expect("reopen");
    let rows = rt
        .execute_query("SELECT created_at, updated_at FROM recorded WHERE updated_at = 22")
        .expect("read after reopen");
    assert_eq!(rows.result.records.len(), 1);
    let row = &rows.result.records[0];
    assert_eq!(
        row.get("created_at").expect("creation time").to_string(),
        "11"
    );
    assert_eq!(
        row.get("updated_at").expect("update time").to_string(),
        "22"
    );
    let wildcard = rt
        .execute_query("SELECT * FROM recorded WHERE id = 1 LIMIT 1")
        .expect("read wildcard after reopen");
    assert_eq!(wildcard.result.records.len(), 1);
    let wildcard_row = &wildcard.result.records[0];
    assert_eq!(wildcard_row.get("created_at"), row.get("created_at"));
    assert_eq!(wildcard_row.get("updated_at"), row.get("updated_at"));
    let manager = rt
        .db()
        .store()
        .get_collection("recorded")
        .expect("collection");
    let mut found = false;
    manager.scan_for_each(None, |entity| {
        if entity
            .data
            .as_row()
            .and_then(|r| r.get_field("updated_at"))
            .is_some_and(|v| v.to_string() == "22")
        {
            assert!(entity.created_at > 22 && entity.updated_at > 22);
            found = true;
        }
        true
    });
    assert!(
        found,
        "application timestamps must be retained in the native row"
    );
}

#[test]
fn metadata_only_alter_cannot_expose_envelope_times_as_application_data() {
    let rt = runtime();
    rt.execute_query("CREATE TABLE existing (id INT PRIMARY KEY)")
        .expect("ordinary table");
    rt.execute_query("INSERT INTO existing (id) VALUES (1)")
        .expect("legacy row");
    let error = rt
        .execute_query("ALTER TABLE existing ADD COLUMN created_at BIGINT")
        .expect_err("changing timestamp interpretation requires migrating existing rows");
    assert!(error.to_string().contains("requires a row migration"));
}
