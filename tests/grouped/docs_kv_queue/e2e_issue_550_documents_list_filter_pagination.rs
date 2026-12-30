use crate::runtime_ext::RuntimeTestExt;
use crate::runtime_ext::{http_request, rt as runtime};
#[path = "../../support/mod.rs"]
mod support;

use std::net::TcpListener;

use reddb::server::RedDBServer;
use reddb::storage::query::UnifiedRecord;
use reddb::RedDBRuntime;
use reddb_types::Value;
use serde_json::{json, Value as JsonValue};

fn text_field<'a>(row: &'a UnifiedRecord, field: &str) -> &'a str {
    match row.get(field) {
        Some(Value::Text(value)) => value.as_ref(),
        other => panic!("{field} {other:?} {row:?}"),
    }
}

fn number_field(row: &UnifiedRecord, field: &str) -> f64 {
    match row.get(field) {
        Some(Value::Integer(value)) => *value as f64,
        Some(Value::Float(value)) => *value,
        Some(Value::UnsignedInteger(value)) => *value as f64,
        other => panic!("{field} {other:?} {row:?}"),
    }
}

fn spawn_http_server() -> (support::TempDbFile, RedDBRuntime, String) {
    let (db, rt) = support::persistent_runtime("documents-list-http");
    let server = RedDBServer::new(rt.clone());
    let listener = TcpListener::bind("127.0.0.1:0").expect("");
    let addr = listener.local_addr().expect("").to_string();
    server.serve_in_background_on(listener);
    (db, rt, addr)
}

fn seed_documents(rt: &RedDBRuntime, collection: &str, count: usize) {
    rt.exec(&format!("CREATE DOCUMENT {collection}"));
    for i in 0..count {
        let kind = if i % 2 == 0 { "login" } else { "logout" };
        let payload = format!(r#"{{"event_type":"{kind}","seq":{i},"meta":{{"i":{i}}}}}"#);
        rt.exec(&format!(
            "INSERT INTO {collection} DOCUMENT VALUES ({payload})"
        ));
    }
}

#[test]
fn sql_select_with_where_limit_offset_returns_expected_slice() {
    let rt = runtime();
    seed_documents(&rt, "issue550_sql_basic", 10);
    let page = rt.exec(
        "SELECT event_type, seq FROM issue550_sql_basic \
             WHERE event_type = 'login' ORDER BY seq LIMIT 2 OFFSET 1",
    );
    assert_eq!(page.result.records.len(), 2);
    assert_eq!(text_field(&page.result.records[0], "event_type"), "login");
    assert_eq!(number_field(&page.result.records[0], "seq"), 2.0);
    assert_eq!(number_field(&page.result.records[1], "seq"), 4.0);
}

#[test]
fn sql_create_index_on_document_attribute_registers_and_filters() {
    let rt = runtime();
    seed_documents(&rt, "issue550_sql_indexed", 10);

    rt.exec("CREATE INDEX idx_issue550_event_type ON issue550_sql_indexed (event_type)");

    let indices = rt.exec(
        "SELECT name, collection, columns FROM red.indices \
             WHERE collection = 'issue550_sql_indexed'",
    );
    assert_eq!(indices.result.records.len(), 1);
    assert_eq!(
        text_field(&indices.result.records[0], "name"),
        "idx_issue550_event_type"
    );

    let page = rt.exec(
        "SELECT event_type, seq FROM issue550_sql_indexed \
             WHERE event_type = 'logout' ORDER BY seq LIMIT 2 OFFSET 1",
    );
    assert_eq!(page.result.records.len(), 2);
    assert_eq!(text_field(&page.result.records[0], "event_type"), "logout");
    assert_eq!(number_field(&page.result.records[0], "seq"), 3.0);
    assert_eq!(number_field(&page.result.records[1], "seq"), 5.0);
}

#[test]
fn sql_select_with_filter_that_matches_nothing_returns_empty_page() {
    let rt = runtime();
    seed_documents(&rt, "issue550_sql_empty_filter", 4);

    let page = rt.exec(
        "SELECT event_type, seq FROM issue550_sql_empty_filter \
             WHERE event_type = 'never_inserted' LIMIT 5 OFFSET 0",
    );
    assert!(page.result.records.is_empty());
}

#[test]
fn sql_select_beyond_end_offset_returns_empty_page() {
    let rt = runtime();
    seed_documents(&rt, "issue550_sql_beyond_end", 3);

    let page = rt.exec(
        "SELECT event_type, seq FROM issue550_sql_beyond_end \
             ORDER BY seq LIMIT 10 OFFSET 100",
    );
    assert!(page.result.records.is_empty());
}

#[test]
fn http_scan_offset_and_limit_paginates_documents() {
    let (_db, rt, addr) = spawn_http_server();
    seed_documents(&rt, "issue550_http_scan", 5);
    let (status, first) = http_request(
        &addr,
        "GET",
        "/collections/issue550_http_scan/scan?offset=0&limit=2",
        None,
    );
    assert_eq!(status, 200);
    let items = first["items"].as_array().expect("");
    assert_eq!(items.len(), 2);
    let (status, second) = http_request(
        &addr,
        "GET",
        "/collections/issue550_http_scan/scan?offset=2&limit=2",
        None,
    );
    assert_eq!(status, 200);
    let second_items = second["items"].as_array().expect("");
    assert_eq!(second_items.len(), 2);

    let collect_ids = |array: &[JsonValue]| -> Vec<u64> {
        array
            .iter()
            .filter_map(|entry| entry["id"].as_u64())
            .collect()
    };
    let first_ids = collect_ids(items);
    let second_ids = collect_ids(second_items);
    for id in &first_ids {
        assert!(!second_ids.contains(id));
    }
}

#[test]
fn http_scan_beyond_end_offset_returns_empty_page() {
    let (_db, rt, addr) = spawn_http_server();
    seed_documents(&rt, "issue550_http_beyond", 3);

    let (status, page) = http_request(
        &addr,
        "GET",
        "/collections/issue550_http_beyond/scan?offset=100&limit=10",
        None,
    );
    assert_eq!(status, 200);
    let items = page["items"].as_array().expect("");
    assert!(items.is_empty());
}

#[test]
fn http_query_with_where_limit_offset_filters_and_paginates() {
    let (_db, rt, addr) = spawn_http_server();
    seed_documents(&rt, "issue550_http_filter", 8);
    let (status, body) = http_request(
        &addr,
        "POST",
        "/query",
        Some(json!({
            "query":
                "SELECT event_type, seq FROM issue550_http_filter \
                 WHERE event_type = 'login' ORDER BY seq LIMIT 2 OFFSET 1"
        })),
    );
    assert_eq!(status, 200);
    let records = body["result"]["records"]
        .as_array()
        .or_else(|| body["records"].as_array())
        .unwrap_or_else(|| panic!("{body}"));
    assert_eq!(records.len(), 2);
    let field = |record: &JsonValue, name: &str| -> JsonValue {
        record
            .get("values")
            .and_then(|values| values.get(name))
            .cloned()
            .or_else(|| record.get(name).cloned())
            .unwrap_or_else(|| panic!("{name} {record}"))
    };
    let seq_value = |record: &JsonValue| -> f64 {
        field(record, "seq")
            .as_f64()
            .unwrap_or_else(|| panic!("{record}"))
    };
    let event_type = |record: &JsonValue| -> String {
        field(record, "event_type")
            .as_str()
            .map(|value| value.to_string())
            .unwrap_or_else(|| panic!("{record}"))
    };
    assert_eq!(event_type(&records[0]), "login");
    assert_eq!(seq_value(&records[0]), 2.0);
    assert_eq!(seq_value(&records[1]), 4.0);
}
