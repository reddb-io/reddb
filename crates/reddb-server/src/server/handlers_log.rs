use super::transport::{json_response, HttpResponse};
use crate::json::{from_slice as json_from_slice, Map, Value as JsonValue};
use crate::log::id::LogId;
use crate::log::store::{LogCollection, LogCollectionConfig, LogEntry, LogRetention};
use crate::query_payload_render::storage_value_to_json;
use crate::runtime::execution_context::CurrentSnapshotGuard;
use crate::runtime::write_gate::WriteKind;
use crate::runtime::RedDBRuntime;
use reddb_types::Value;
use std::collections::HashMap;
use std::sync::Arc;

pub(crate) fn handle_log_append(
    runtime: &RedDBRuntime,
    collection: &str,
    body: Vec<u8>,
) -> HttpResponse {
    if crate::runtime::is_system_schema_name(collection) {
        return json_response(403, err("system schema is read-only"));
    }
    let _write = match runtime
        .check_direct_write()
        .and_then(|()| runtime.enter_write(WriteKind::Dml))
    {
        Ok(write) => write,
        Err(error) => return runtime_error(&error),
    };
    handle_log_append_with_store(runtime.db().store(), collection, body)
}

fn handle_log_append_with_store(
    store: Arc<crate::storage::unified::store::UnifiedStore>,
    collection: &str,
    body: Vec<u8>,
) -> HttpResponse {
    let body: JsonValue = json_from_slice(&body).unwrap_or(JsonValue::Null);

    let fields = match &body {
        JsonValue::Object(obj) => {
            let mut map = HashMap::new();
            for (k, v) in obj {
                map.insert(k.clone(), json_to_value(v));
            }
            map
        }
        _ => return json_response(400, err("provide JSON object with log fields")),
    };

    let log = LogCollection::new(store, LogCollectionConfig::new(collection));
    let id = match log.append_checked(fields) {
        Ok(id) => id,
        Err(error) => {
            tracing::error!(%error, "log append failed");
            return json_response(500, err("log append failed"));
        }
    };

    let mut out = Map::new();
    out.insert("ok".to_string(), JsonValue::Bool(true));
    out.insert("id".to_string(), JsonValue::Number(id.raw() as f64));
    out.insert(
        "timestamp_ms".to_string(),
        JsonValue::Number(id.timestamp_ms() as f64),
    );
    json_response(200, JsonValue::Object(out))
}

pub(crate) fn handle_log_query(
    runtime: &RedDBRuntime,
    collection: &str,
    query: &std::collections::BTreeMap<String, String>,
) -> HttpResponse {
    // A read must not create the collection it names.
    if runtime.db().store().get_collection(collection).is_none() {
        return log_entries_response(&[]);
    }
    let denied = match runtime.check_whole_rows(collection) {
        Ok(denied) => denied,
        Err(error) => return runtime_error(&error),
    };
    let (snapshot, _retention) = match runtime.native_read_snapshot() {
        Ok(read) => read,
        Err(error) => return runtime_error(&error),
    };
    let _snapshot = CurrentSnapshotGuard::install(snapshot);
    let log = get_or_create_log(runtime, collection);

    let limit = query
        .get("limit")
        .and_then(|v| v.parse::<usize>().ok())
        .unwrap_or(100);

    let entries = if let Some(since) = query.get("since").and_then(|v| v.parse::<u64>().ok()) {
        let from = LogId(since);
        let to = LogId(u64::MAX);
        log.try_range(from, to, limit)
    } else {
        log.try_recent(limit)
    };
    let entries = match entries {
        Ok(entries) => entries,
        Err(error) => {
            tracing::error!(%error, collection, "log query failed");
            return json_response(500, err("the log can't be read; see the server log"));
        }
    };
    if let Some(denied) = denied {
        for entry in &entries {
            let fields = entry.fields.iter();
            let checked = denied.check_fields(fields.map(|(name, value)| (name.as_str(), value)));
            if let Err(error) = checked {
                return runtime_error(&error);
            }
        }
    }
    log_entries_response(&entries)
}

fn log_entries_response(entries: &[LogEntry]) -> HttpResponse {
    let items: Vec<JsonValue> = entries
        .iter()
        .map(|entry| {
            let mut obj = Map::new();
            obj.insert("id".to_string(), JsonValue::Number(entry.id.raw() as f64));
            obj.insert(
                "timestamp_ms".to_string(),
                JsonValue::Number(entry.id.timestamp_ms() as f64),
            );
            for (k, v) in &entry.fields {
                obj.insert(k.clone(), storage_value_to_json(v));
            }
            JsonValue::Object(obj)
        })
        .collect();

    let mut out = Map::new();
    out.insert("ok".to_string(), JsonValue::Bool(true));
    out.insert("count".to_string(), JsonValue::Number(items.len() as f64));
    out.insert("entries".to_string(), JsonValue::Array(items));
    json_response(200, JsonValue::Object(out))
}

pub(crate) fn handle_log_retention(runtime: &RedDBRuntime, collection: &str) -> HttpResponse {
    if crate::runtime::is_system_schema_name(collection) {
        return json_response(403, err("system schema is read-only"));
    }
    let _write = match runtime
        .check_direct_write()
        .and_then(|()| runtime.enter_write(WriteKind::Dml))
    {
        Ok(write) => write,
        Err(error) => return runtime_error(&error),
    };
    let log = get_or_create_log(runtime, collection);
    let deleted = log.apply_retention();

    let mut out = Map::new();
    out.insert("ok".to_string(), JsonValue::Bool(true));
    out.insert("deleted".to_string(), JsonValue::Number(deleted as f64));
    out.insert("remaining".to_string(), JsonValue::Number(log.len() as f64));
    json_response(200, JsonValue::Object(out))
}

fn runtime_error(error: &crate::RedDBError) -> HttpResponse {
    let (status, message) = super::transport::map_runtime_error(error);
    json_response(status, err(&message))
}

fn get_or_create_log(runtime: &RedDBRuntime, collection: &str) -> LogCollection {
    let store = runtime.db().store();
    let config = LogCollectionConfig::new(collection);
    LogCollection::new(store, config)
}

fn json_to_value(v: &JsonValue) -> Value {
    match v {
        JsonValue::Null => Value::Null,
        JsonValue::Bool(b) => Value::Boolean(*b),
        JsonValue::Integer(n) => Value::Integer(*n),
        JsonValue::Number(n) => Value::Float(*n),
        JsonValue::Decimal(n) => Value::DecimalText(n.clone()),
        JsonValue::String(s) => Value::text(s.clone()),
        JsonValue::Array(arr) => Value::Array(arr.iter().map(json_to_value).collect()),
        JsonValue::Object(_) => Value::Json(v.to_string_compact().into_bytes()),
    }
}

fn err(msg: &str) -> JsonValue {
    let mut obj = Map::<String, JsonValue>::new();
    obj.insert("ok".to_string(), JsonValue::Bool(false));
    // `msg` reaches us from request validation paths that may
    // include user-supplied field names. Route through the
    // JSON-boundary guard. ADR 0010 §3 / #178.
    obj.insert(
        "error".to_string(),
        crate::json_field::SerializedJsonField::tainted(msg),
    );
    JsonValue::Object(obj)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::unified::store::{UnifiedStore, UnifiedStoreConfig};

    #[test]
    fn append_reports_storage_failure() {
        let directory = tempfile::tempdir().expect("temporary directory");
        let config = UnifiedStoreConfig::default().with_embedded_wal_path(directory.path());
        let store = Arc::new(UnifiedStore::with_config(config));

        let response =
            handle_log_append_with_store(store, "logs", br#"{"message":"hello"}"#.to_vec());

        assert_eq!(
            response.status, 500,
            "failed storage must not be acknowledged"
        );
        assert!(String::from_utf8_lossy(&response.body).contains("\"ok\":false"));
    }

    #[test]
    fn append_success_recovers_after_reopen() {
        let directory = tempfile::tempdir().expect("temporary directory");
        let path = directory.path().join("logs.rdb");
        let store = Arc::new(UnifiedStore::open(&path).expect("open store"));

        let response = handle_log_append_with_store(
            Arc::clone(&store),
            "logs",
            br#"{"message":"hello"}"#.to_vec(),
        );
        assert_eq!(response.status, 200);
        drop(store);

        let reopened = Arc::new(UnifiedStore::open(&path).expect("reopen store"));
        let log = LogCollection::new(reopened, LogCollectionConfig::new("logs"));
        let entries = log.recent(10);
        assert_eq!(entries.len(), 1);
        assert_eq!(
            entries[0].fields.get("message"),
            Some(&Value::text("hello"))
        );
    }

    /// B-641: an object came back as the text of a Rust structure, and so did
    /// a list.
    #[test]
    fn objects_and_lists_come_back_as_they_were_sent() {
        let runtime = RedDBRuntime::in_memory().expect("runtime");
        let sent = r#"{"message":"paid","user":{"id":7,"tags":["a","b"]},"steps":[1,{"name":"x"}],"ok":true}"#;
        let answer = handle_log_append(&runtime, "events", sent.as_bytes().to_vec());
        assert_eq!(answer.status, 200);
        let answer = handle_log_query(&runtime, "events", &Default::default());
        assert_eq!(answer.status, 200);
        let answer: JsonValue = json_from_slice(&answer.body).expect("JSON");
        let entry = &answer
            .get("entries")
            .and_then(JsonValue::as_array)
            .expect("entries")[0];
        let sent: JsonValue = json_from_slice(sent.as_bytes()).expect("JSON");
        for name in ["message", "user", "steps", "ok"] {
            assert_eq!(entry.get(name), sent.get(name), "{name}");
        }
    }

    /// The query read entries in memory only, so after a checkpoint or a
    /// restart it returned the entries written since then, without an error.
    #[test]
    fn b361_log_query_finds_entries_on_disk() {
        let directory = tempfile::tempdir().expect("fixture");
        let options = crate::RedDBOptions::persistent(directory.path().join("logs.rdb"))
            .with_memory_budget(64 * 1024 * 1024)
            .with_bounded_disk_residency(true);
        let open = || RedDBRuntime::with_options(options.clone()).expect("runtime");
        let append = |runtime: &RedDBRuntime, number: i64| -> u64 {
            let body = format!("{{\"number\": {number}}}").into_bytes();
            let answer = handle_log_append(runtime, "events", body);
            assert_eq!(answer.status, 200);
            number_of(&json_from_slice(&answer.body).expect("JSON"), "id") as u64
        };
        let query = |runtime: &RedDBRuntime, parameters: &[(&str, String)]| -> Vec<i64> {
            let parameters = parameters
                .iter()
                .map(|(name, value)| (name.to_string(), value.clone()))
                .collect();
            let answer = handle_log_query(runtime, "events", &parameters);
            assert_eq!(answer.status, 200);
            let answer: JsonValue = json_from_slice(&answer.body).expect("JSON");
            let entries = answer.get("entries").and_then(JsonValue::as_array);
            let entries = entries.expect("entries").iter();
            entries
                .map(|entry| number_of(entry, "number") as i64)
                .collect()
        };
        let limit = |value: usize| [("limit", value.to_string())];

        let runtime = open();
        let ids: Vec<u64> = (0..20).map(|number| append(&runtime, number)).collect();
        let check = |runtime: &RedDBRuntime, count: i64, stage: &str| {
            let newest_first: Vec<i64> = (0..count).rev().collect();
            assert_eq!(query(runtime, &[]), newest_first, "{stage}");
            assert_eq!(query(runtime, &limit(3)), newest_first[..3], "{stage}");
            assert!(query(runtime, &limit(0)).is_empty(), "{stage}");
            // `since` reads forward, so that a reader can continue.
            let since = ("since", ids[5].to_string());
            let after: Vec<i64> = (5..count).collect();
            assert_eq!(query(runtime, &[since.clone()]), after, "{stage}");
            let page = query(runtime, &[since, ("limit", "4".to_string())]);
            assert_eq!(page, [5, 6, 7, 8], "{stage}");
        };
        check(&runtime, 20, "in memory");
        runtime.checkpoint().expect("checkpoint");
        let in_memory = {
            let store = runtime.db().store();
            let manager = store.get_collection("events").expect("events");
            manager.query_all(|_| true).len()
        };
        assert_eq!(in_memory, 0, "the checkpoint must move the entries to disk");
        check(&runtime, 20, "on disk");
        drop(runtime);
        let runtime = open();
        check(&runtime, 20, "reopened");
        append(&runtime, 20);
        append(&runtime, 21);
        check(&runtime, 22, "disk and memory");
        runtime
            .execute_query("DELETE FROM events WHERE number = 21")
            .expect("delete");
        check(&runtime, 21, "deleted");
    }

    fn number_of(object: &JsonValue, name: &str) -> f64 {
        match object.get(name) {
            Some(JsonValue::Number(number)) => *number,
            Some(JsonValue::Integer(number)) => *number as f64,
            other => panic!("{name}: {other:?}"),
        }
    }
}
