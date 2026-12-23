use super::transport::{json_response, HttpResponse};
use crate::json::{from_slice as json_from_slice, Map, Value as JsonValue};
use crate::log::id::LogId;
use crate::log::store::{LogCollection, LogCollectionConfig, LogEntry};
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
    if let Err(error) = runtime
        .check_direct_write()
        .and_then(|()| runtime.check_write(WriteKind::Dml))
    {
        return runtime_error(&error);
    }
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
                obj.insert(k.clone(), value_to_json(v));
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

/// What a retention request keeps.
#[derive(Debug, PartialEq)]
enum Keep {
    Days(u64),
    Entries(u64),
}

/// `None` when the request does not say what to keep.
fn keep_from_body(body: &[u8]) -> Result<Option<Keep>, &'static str> {
    let body: JsonValue = json_from_slice(body).unwrap_or(JsonValue::Null);
    let count = |name: &str| match body.get(name) {
        None => Ok(None),
        Some(JsonValue::Integer(count)) if *count > 0 => Ok(Some(*count as u64)),
        Some(JsonValue::Number(count)) if *count >= 1.0 && count.fract() == 0.0 => {
            Ok(Some(*count as u64))
        }
        Some(_) => Err("'days' and 'max_entries' must be whole numbers above 0"),
    };
    match (count("days")?, count("max_entries")?) {
        (Some(_), Some(_)) => Err("send either 'days' or 'max_entries', not both"),
        (Some(days), None) => Ok(Some(Keep::Days(days))),
        (None, entries) => Ok(entries.map(Keep::Entries)),
    }
}

/// Delete the entries that `keep` leaves out, with the rights of the caller.
/// Returns how many were deleted and how many are left.
fn delete_old_entries(
    runtime: &RedDBRuntime,
    collection: &str,
    keep: Keep,
) -> crate::RedDBResult<(u64, u64)> {
    let table = format!("\"{}\"", collection.replace('"', "\"\""));
    let number = |value: Option<&Value>| match value {
        Some(Value::Integer(n) | Value::BigInt(n)) => u64::try_from(*n).ok(),
        Some(Value::UnsignedInteger(n)) => Some(*n),
        Some(Value::Float(n)) if *n >= 0.0 => Some(*n as u64),
        _ => None,
    };
    let all = runtime.execute_query(&format!(
        "SELECT COUNT(*) AS stored, COUNT(id) AS with_id, MIN(id) AS oldest, MAX(id) AS newest \
         FROM {table}"
    ))?;
    let all = all.result.records.first();
    let all = |name: &str| number(all.and_then(|record| record.get(name)));
    let stored = all("stored").unwrap_or(0);
    if stored == 0 {
        return Ok((0, 0));
    }
    // The ID of an entry is its time. An ordinary table has other IDs, and all
    // of them would look very old.
    let is_time = |id: Option<u64>| id.is_some_and(|id| LogId(id).timestamp_ms() > OLDEST_LOG_MS);
    if all("with_id") != Some(stored) || !is_time(all("oldest")) || !is_time(all("newest")) {
        return Err(crate::RedDBError::Query(format!(
            "'{collection}' has rows that are not log entries, so nothing was deleted"
        )));
    }
    let first_kept = match keep {
        Keep::Days(days) => {
            let now_ms = std::time::UNIX_EPOCH
                .elapsed()
                .map_or(0, |now| now.as_millis() as u64);
            let age_ms = days.saturating_mul(86_400_000);
            Some(LogId::from_ms(now_ms.saturating_sub(age_ms)).raw())
        }
        Keep::Entries(entries) => {
            let sql = format!(
                "SELECT id FROM {table} ORDER BY id DESC LIMIT 1 OFFSET {}",
                entries - 1
            );
            let oldest = runtime.execute_query(&sql)?;
            let oldest = oldest.result.records.first();
            number(oldest.and_then(|record| record.get("id")))
        }
    };
    let Some(first_kept) = first_kept else {
        return Ok((0, stored));
    };
    let deleted = runtime
        .execute_query(&format!("DELETE FROM {table} WHERE id < {first_kept}"))?
        .affected_rows;
    Ok((deleted, stored.saturating_sub(deleted)))
}

/// September 2001. No log is older.
const OLDEST_LOG_MS: u64 = 1_000_000_000_000;

pub(crate) fn handle_log_retention(
    runtime: &RedDBRuntime,
    collection: &str,
    body: &[u8],
) -> HttpResponse {
    if crate::runtime::is_system_schema_name(collection) {
        return json_response(403, err("system schema is read-only"));
    }
    if let Err(error) = runtime
        .check_direct_write()
        .and_then(|()| runtime.check_write(WriteKind::Dml))
    {
        return runtime_error(&error);
    }
    let keep = match keep_from_body(body) {
        Ok(keep) => keep,
        Err(message) => return json_response(400, err(message)),
    };
    let mut out = Map::new();
    out.insert("ok".to_string(), JsonValue::Bool(true));
    let (deleted, remaining) = match keep {
        Some(_) if runtime.db().store().get_collection(collection).is_none() => {
            return json_response(404, err("log collection not found"));
        }
        Some(keep) => match delete_old_entries(runtime, collection, keep) {
            Ok(counts) => counts,
            Err(error) => return runtime_error(&error),
        },
        None => {
            let warning = "nothing was deleted: say what to keep, {\"days\": 7} or \
                           {\"max_entries\": 100000}. A later version will refuse a request \
                           without it";
            out.insert(
                "warning".to_string(),
                JsonValue::String(warning.to_string()),
            );
            (0, get_or_create_log(runtime, collection).len() as u64)
        }
    };
    out.insert("deleted".to_string(), JsonValue::Number(deleted as f64));
    out.insert("remaining".to_string(), JsonValue::Number(remaining as f64));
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
        JsonValue::Object(_) => Value::text(format!("{:?}", v)),
    }
}

fn value_to_json(v: &Value) -> JsonValue {
    use crate::json_field::SerializedJsonField;
    match v {
        Value::Null => JsonValue::Null,
        Value::Boolean(b) => JsonValue::Bool(*b),
        Value::Integer(n) => JsonValue::Number(*n as f64),
        Value::UnsignedInteger(n) => JsonValue::Number(*n as f64),
        Value::Float(f) => JsonValue::Number(*f),
        Value::Text(s) => SerializedJsonField::tainted(s),
        // Fallback path: a non-canonical Value type debug-formatted
        // into a string. Round-trip through the JSON guard so any
        // delimiters in the Debug output cannot terminate the field
        // early. ADR 0010 §3 / #178.
        other => {
            let text = format!("{:?}", other);
            SerializedJsonField::tainted(&text)
        }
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

    #[test]
    fn retention_deletes_what_the_request_leaves_out() {
        let directory = tempfile::tempdir().expect("fixture");
        let path = directory.path().join("logs.rdb");
        let runtime =
            RedDBRuntime::with_options(crate::RedDBOptions::persistent(&path)).expect("runtime");
        let numbers = || -> Vec<i64> {
            let rows = runtime
                .execute_query("SELECT number FROM events ORDER BY id")
                .expect("rows")
                .result
                .records;
            rows.iter()
                .map(|row| match row.get("number") {
                    Some(Value::Integer(number)) => *number,
                    other => panic!("{other:?}"),
                })
                .collect()
        };
        let call = |body: &str| {
            let answer = handle_log_retention(&runtime, "events", body.as_bytes());
            let json: JsonValue = json_from_slice(&answer.body).expect("JSON");
            (answer.status, json)
        };
        let counts = |body: &str| {
            let (status, answer) = call(body);
            assert_eq!(status, 200, "{body}");
            (
                number_of(&answer, "deleted"),
                number_of(&answer, "remaining"),
            )
        };

        for number in 0..6 {
            let body = format!("{{\"number\": {number}}}").into_bytes();
            assert_eq!(handle_log_append(&runtime, "events", body).status, 200);
        }
        runtime.checkpoint().expect("checkpoint");
        for number in [6, 7] {
            let body = format!("{{\"number\": {number}}}").into_bytes();
            assert_eq!(handle_log_append(&runtime, "events", body).status, 200);
        }
        for body in ["", "{}", "{\"other\": 1}"] {
            let (status, answer) = call(body);
            assert_eq!(status, 200, "{body}");
            assert!(answer.get("warning").is_some(), "{body}");
            assert_eq!(counts(body), (0.0, 8.0), "{body}");
        }
        for body in [
            "{\"days\": 0}",
            "{\"days\": -1}",
            "{\"days\": \"7\"}",
            "{\"max_entries\": 1.5}",
            "{\"days\": 1, \"max_entries\": 1}",
        ] {
            assert_eq!(call(body).0, 400, "{body}");
        }
        assert_eq!(counts("{\"max_entries\": 100}"), (0.0, 8.0));
        assert_eq!(counts("{\"days\": 1}"), (0.0, 8.0));
        assert_eq!(counts("{\"max_entries\": 5}"), (3.0, 5.0));
        assert_eq!(numbers(), [3, 4, 5, 6, 7]);

        let now_ms = std::time::UNIX_EPOCH.elapsed().expect("time").as_millis() as u64;
        for (number, days) in [(-3, 3), (-1, 1)] {
            let id = LogId::from_ms(now_ms - days * 86_400_000 - 1000).raw();
            runtime
                .execute_query(&format!(
                    "INSERT INTO events (id, number) VALUES ({id}, {number})"
                ))
                .expect("old entry");
        }
        assert_eq!(counts("{\"days\": 2}"), (1.0, 6.0));
        assert_eq!(numbers(), [-1, 3, 4, 5, 6, 7]);
        assert_eq!(counts("{\"max_entries\": 1}"), (5.0, 1.0));
        assert_eq!(numbers(), [7]);
        let absent = handle_log_retention(&runtime, "absent", b"{\"days\": 1}");
        assert_eq!(absent.status, 404);
    }

    /// The IDs of an ordinary table are no times.
    #[test]
    fn retention_leaves_an_ordinary_table_alone() {
        let runtime = RedDBRuntime::in_memory().expect("runtime");
        for (table, ids) in [
            ("numbers", ["1", "2"]),
            ("texts", ["'a'", "'b'"]),
            ("with_null", ["1", "NULL"]),
        ] {
            let kind = if table == "texts" { "TEXT" } else { "BIGINT" };
            for sql in [
                format!("CREATE TABLE {table} (id {kind}, note TEXT)"),
                format!(
                    "INSERT INTO {table} (id, note) VALUES ({}, 'x'), ({}, 'y')",
                    ids[0], ids[1]
                ),
            ] {
                runtime.execute_query(&sql).expect(&sql);
            }
            for body in ["{\"days\": 1}", "{\"max_entries\": 1}"] {
                let answer = handle_log_retention(&runtime, table, body.as_bytes());
                assert_ne!(answer.status, 200, "{table} {body}");
            }
            let left = runtime
                .execute_query(&format!("SELECT note FROM {table}"))
                .expect("rows");
            assert_eq!(left.result.records.len(), 2, "{table}");
        }
    }

    fn number_of(object: &JsonValue, name: &str) -> f64 {
        match object.get(name) {
            Some(JsonValue::Number(number)) => *number,
            Some(JsonValue::Integer(number)) => *number as f64,
            other => panic!("{name}: {other:?}"),
        }
    }
}
