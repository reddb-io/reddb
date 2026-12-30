use crate::runtime_ext::RuntimeTestExt;
use crate::runtime_ext::{exec_ok as exec, rt as open_runtime};
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::thread;
use std::time::Duration;

use reddb::runtime::within_clause::{FieldOverride, ScopeOverride};
use reddb::server::RedDBServer;
use reddb::storage::query::unified::UnifiedRecord;
use reddb::storage::StorageDeployPreset;
use reddb::{RedDBOptions, RedDBRuntime};
use reddb_types::Value;

const COLLECTION_COLUMNS: [&str; 19] = [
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
    "profile",
    "traits",
];

fn seed_collection_inventory(rt: &RedDBRuntime) {
    exec(rt, "SET TENANT 'acme'");
    exec(
        rt,
        "CREATE TABLE acme_orders (id INT, tenant_id TEXT) TENANT BY (tenant_id)",
    );
    exec(
        rt,
        "CREATE INDEX acme_orders_id ON acme_orders (id) USING HASH",
    );

    exec(rt, "SET TENANT 'globex'");
    exec(
        rt,
        "CREATE TABLE globex_orders (id INT, tenant_id TEXT) TENANT BY (tenant_id)",
    );

    exec(rt, "SET TENANT NULL");
}

fn assert_collection_columns(columns: &[String]) {
    let expected = COLLECTION_COLUMNS.map(str::to_string).to_vec();
    assert_eq!(columns, expected);
}

fn text_field<'a>(record: &'a UnifiedRecord, field: &str) -> &'a str {
    match record.get(field) {
        Some(Value::Text(value)) => value.as_ref(),
        other => panic!("{field} {other:?} {record:?}"),
    }
}

fn bool_field(record: &UnifiedRecord, field: &str) -> bool {
    match record.get(field) {
        Some(Value::Boolean(value)) => *value,
        other => panic!("{field} {other:?} {record:?}"),
    }
}

fn names(records: &[UnifiedRecord]) -> Vec<String> {
    let mut out: Vec<String> = records
        .iter()
        .map(|record| text_field(record, "name").to_string())
        .collect();
    out.sort();
    out
}

#[test]
fn select_star_from_red_collections_returns_collection_inventory() {
    let rt = open_runtime();
    seed_collection_inventory(&rt);

    let result = rt.exec("SELECT * FROM red.collections");

    assert_collection_columns(&result.result.columns);
    let names = names(&result.result.records);
    assert!(names.iter().any(|name| name == "acme_orders"));
    assert!(names.iter().any(|name| name == "globex_orders"));

    let acme = result
        .result
        .records
        .iter()
        .find(|record| text_field(record, "name") == "acme_orders")
        .expect("");
    assert_eq!(text_field(acme, "tenant_id"), "acme");
    assert!(matches!(acme.get("model"), Some(Value::Text(_))));
    assert!(matches!(acme.get("schema_mode"), Some(Value::Text(_))));
    for numeric in ["entities", "segments", "indices", "in_memory_bytes"] {
        assert!(matches!(
            acme.get(numeric),
            Some(Value::Integer(_)) | Some(Value::UnsignedInteger(_))
        ));
    }
    assert_eq!(acme.get("on_disk_bytes"), Some(&Value::Null));
    assert!(matches!(
        acme.get("queue_mode"),
        Some(Value::Null) | Some(Value::Text(_))
    ));
    assert!(!bool_field(acme, "internal"));
}

#[test]
fn show_collections_reaches_same_result_as_selecting_red_collections() {
    let rt = open_runtime();
    seed_collection_inventory(&rt);

    let via_select = rt.exec("SELECT * FROM red.collections WHERE internal = false");
    let via_show = rt.exec("SHOW COLLECTIONS");

    assert_collection_columns(&via_show.result.columns);
    assert_eq!(via_show.result.columns, via_select.result.columns);
    assert_eq!(
        names(&via_show.result.records),
        names(&via_select.result.records)
    );
}

#[test]
fn dlq_is_internal_and_show_collections_hides_it_by_default() {
    let rt = open_runtime();
    exec(&rt, "CREATE QUEUE foo WITH DLQ failed_foo");

    let catalog = rt.exec("SELECT name, internal FROM red.collections WHERE name = 'failed_foo'");
    assert_eq!(catalog.result.records.len(), 1);
    assert!(bool_field(&catalog.result.records[0], "internal"));

    let shown = rt.exec("SHOW COLLECTIONS");
    let shown_names = names(&shown.result.records);
    assert!(shown_names.iter().any(|name| name == "foo"));
    assert!(!shown_names.iter().any(|name| name == "failed_foo"));
}

#[test]
fn show_collections_including_internal_returns_dlq() {
    let rt = open_runtime();
    exec(&rt, "CREATE QUEUE foo WITH DLQ failed_foo");

    let shown = rt.exec("SHOW COLLECTIONS INCLUDING INTERNAL");
    let shown_names = names(&shown.result.records);
    assert!(shown_names.iter().any(|name| name == "foo"));
    assert!(shown_names.iter().any(|name| name == "failed_foo"));
}

#[test]
fn red_collections_respects_tenant_scope_and_cluster_admin_bypass() {
    let rt = open_runtime();
    seed_collection_inventory(&rt);

    let acme = ScopeOverride {
        tenant: FieldOverride::Set("acme".into()),
        ..Default::default()
    };
    let acme_result = rt
        .execute_query_with_scope("SELECT * FROM red.collections", acme)
        .expect("");
    let acme_names = names(&acme_result.result.records);
    assert!(acme_names.iter().any(|name| name == "acme_orders"));
    assert!(!acme_names.iter().any(|name| name == "globex_orders"));

    let cluster_admin = ScopeOverride {
        tenant: FieldOverride::Clear,
        role: FieldOverride::Set("admin".into()),
        ..Default::default()
    };
    let admin_result = rt
        .execute_query_with_scope("SELECT * FROM red.collections", cluster_admin)
        .expect("");
    let admin_names = names(&admin_result.result.records);
    assert!(admin_names.iter().any(|name| name == "acme_orders"));
    assert!(admin_names.iter().any(|name| name == "globex_orders"));
}

#[test]
fn red_system_schema_is_read_only_for_dml() {
    let rt = open_runtime();
    seed_collection_inventory(&rt);

    for sql in [
        "INSERT INTO red.collections (name) VALUES ('evil')",
        "UPDATE red.collections SET model = 'table' WHERE name = 'acme_orders'",
        "DELETE FROM red.collections WHERE name = 'acme_orders'",
    ] {
        let err = match rt.execute_query(sql) {
            Ok(result) => panic!("{sql} {result:?}"),
            Err(err) => err,
        };
        let message = err.to_string();
        assert!(message.contains("system schema is read-only"));
    }
}

fn spawn_http(rt: RedDBRuntime) -> (String, thread::JoinHandle<std::io::Result<()>>) {
    let server = RedDBServer::new(rt);
    let listener = TcpListener::bind("127.0.0.1:0").expect("");
    let addr = listener.local_addr().unwrap();
    let handle = thread::spawn(move || server.serve_one_on(listener));
    (addr.to_string(), handle)
}

fn http_post_query(addr: &str, query: &str) -> (u16, serde_json::Value) {
    let body = serde_json::json!({ "query": query }).to_string();
    let mut tcp = TcpStream::connect(addr).expect("");
    tcp.set_read_timeout(Some(Duration::from_secs(30))).unwrap();
    tcp.set_write_timeout(Some(Duration::from_secs(5))).unwrap();
    let req = format!(
        "POST /query HTTP/1.1\r\n\
         Host: localhost\r\n\
         Content-Type: application/json\r\n\
         Content-Length: {}\r\n\
         Connection: close\r\n\
         \r\n\
         {}",
        body.len(),
        body
    );
    tcp.write_all(req.as_bytes()).unwrap();
    tcp.flush().unwrap();
    let mut buf = Vec::new();
    tcp.read_to_end(&mut buf).expect("");
    let resp = String::from_utf8_lossy(&buf).to_string();
    let status = resp
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse::<u16>().ok())
        .unwrap_or(0);
    let body_idx = resp.find("\r\n\r\n").map(|i| i + 4).unwrap_or(resp.len());
    let json = serde_json::from_str(&resp[body_idx..]).unwrap_or_else(|err| panic!("{err} {resp}"));
    (status, json)
}

fn http_get(addr: &str, path: &str) -> (u16, serde_json::Value) {
    let mut tcp = TcpStream::connect(addr).expect("");
    tcp.set_read_timeout(Some(Duration::from_secs(30))).unwrap();
    tcp.set_write_timeout(Some(Duration::from_secs(5))).unwrap();
    let req = format!(
        "GET {path} HTTP/1.1\r\n\
         Host: localhost\r\n\
         Connection: close\r\n\
         \r\n"
    );
    tcp.write_all(req.as_bytes()).unwrap();
    tcp.flush().unwrap();
    let mut buf = Vec::new();
    tcp.read_to_end(&mut buf).expect("");
    let resp = String::from_utf8_lossy(&buf).to_string();
    let status = resp
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse::<u16>().ok())
        .unwrap_or(0);
    let body_idx = resp.find("\r\n\r\n").map(|i| i + 4).unwrap_or(resp.len());
    let json = serde_json::from_str(&resp[body_idx..]).unwrap_or_else(|err| panic!("{err} {resp}"));
    (status, json)
}

#[test]
fn http_query_endpoint_returns_red_collections_inventory() {
    let rt = open_runtime();
    seed_collection_inventory(&rt);
    let (addr, handle) = spawn_http(rt);

    let (status, body) = http_post_query(&addr, "SELECT * FROM red.collections");
    handle.join().expect("").expect("");

    assert_eq!(status, 200);
    assert_eq!(body["ok"], true);
    assert_eq!(
        body["result"]["columns"],
        serde_json::json!(COLLECTION_COLUMNS)
    );
    let encoded = body.to_string();
    assert!(encoded.contains("acme_orders") && encoded.contains("globex_orders"));
}

#[test]
fn persistent_collection_disk_bytes_fit_cluster_status_db_size() {
    let dir = tempfile::Builder::new()
        .prefix("reddb-red-collections-cluster-size-")
        .tempdir()
        .expect("");
    let path = dir.path().join("data.rdb");
    let options = RedDBOptions::persistent(&path)
        .with_storage_profile(StorageDeployPreset::Serverless.selection())
        .expect("");
    let rt = RedDBRuntime::with_options(options).expect("");
    exec(&rt, "CREATE TABLE orders (id INT, tenant_id TEXT)");
    exec(&rt, "INSERT INTO orders (id, tenant_id) VALUES (1, 'acme')");
    rt.checkpoint().expect("");

    let catalog = rt.exec("SELECT on_disk_bytes FROM red.collections WHERE name = 'orders'");
    let collection_bytes: u64 = catalog
        .result
        .records
        .iter()
        .map(|row| match row.get("on_disk_bytes") {
            Some(Value::UnsignedInteger(bytes)) => *bytes,
            other => panic!("{other:?}"),
        })
        .sum();

    let (addr, handle) = spawn_http(rt);
    let (status, body) = http_get(&addr, "/cluster/status");
    handle.join().expect("").expect("");

    assert_eq!(status, 200);
    let db_size_bytes = body["storage"]["db_size_bytes"]
        .as_u64()
        .unwrap_or_else(|| panic!("{body}"));
    let total = body["storage"]["volume_total_bytes"].as_u64().expect("");
    let available = body["storage"]["volume_available_bytes"]
        .as_u64()
        .expect("");
    assert!(total > 0 && available <= total);
    assert!(collection_bytes > 0);
    assert!(collection_bytes <= db_size_bytes);
}
