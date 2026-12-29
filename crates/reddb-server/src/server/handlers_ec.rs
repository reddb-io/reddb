use super::transport::{json_error, json_response, map_runtime_error, HttpResponse};
use crate::json::{from_slice as json_from_slice, Map, Value as JsonValue};
use crate::runtime::RedDBRuntime;

pub(crate) fn handle_ec_mutate(
    runtime: &RedDBRuntime,
    collection: &str,
    field: &str,
    operation: &str,
    body: Vec<u8>,
) -> HttpResponse {
    let body: JsonValue = json_from_slice(&body).unwrap_or(JsonValue::Null);

    let id = match &body {
        JsonValue::Object(ref obj) => obj.get("id").and_then(|v| match v {
            JsonValue::Integer(n) => u64::try_from(*n).ok(),
            JsonValue::Number(n) if *n >= 0.0 && n.fract() == 0.0 => Some(*n as u64),
            JsonValue::String(s) => s.parse::<u64>().ok(),
            _ => None,
        }),
        _ => None,
    };

    let value = match &body {
        JsonValue::Object(ref obj) => obj.get("value").and_then(|v| match v {
            JsonValue::Integer(n) => Some(*n as f64),
            JsonValue::Number(n) => Some(*n),
            _ => None,
        }),
        _ => None,
    };

    let (Some(id), Some(value)) = (id, value) else {
        return json_error(
            400,
            "the body must be JSON with 'id', the rid of a row, and 'value', a number",
        );
    };

    let source = match &body {
        JsonValue::Object(ref obj) => obj.get("source").and_then(|v| match v {
            JsonValue::String(s) => Some(s.clone()),
            _ => None,
        }),
        _ => None,
    };

    let result = match operation {
        "add" => runtime.ec_add(collection, field, id, value, source.as_deref()),
        "sub" => runtime.ec_sub(collection, field, id, value, source.as_deref()),
        "set" => runtime.ec_set(collection, field, id, value, source.as_deref()),
        _ => Err(crate::RedDBError::Query("unknown EC operation".into())),
    };

    match result {
        Ok(tx_id) => {
            let mut obj = Map::new();
            obj.insert("ok".to_string(), JsonValue::Bool(true));
            obj.insert(
                "transaction_id".to_string(),
                JsonValue::Number(tx_id as f64),
            );
            json_response(200, JsonValue::Object(obj))
        }
        Err(e) => {
            let mut obj = Map::new();
            obj.insert("ok".to_string(), JsonValue::Bool(false));
            obj.insert("error".to_string(), JsonValue::String(e.to_string()));
            json_response(400, JsonValue::Object(obj))
        }
    }
}

pub(crate) fn handle_ec_consolidate(
    runtime: &RedDBRuntime,
    collection: &str,
    field: &str,
) -> HttpResponse {
    let result = match runtime.ec_consolidate(collection, field, None) {
        Ok(result) => result,
        Err(error) => {
            let (status, message) = map_runtime_error(&error);
            return json_error(status, message);
        }
    };
    let mut obj = Map::new();
    obj.insert("ok".to_string(), JsonValue::Bool(result.error.is_none()));
    let status = if let Some(error) = result.error {
        obj.insert("error".to_string(), JsonValue::String(error));
        400
    } else {
        200
    };
    obj.insert(
        "records_consolidated".to_string(),
        JsonValue::Number(result.records_consolidated as f64),
    );
    obj.insert(
        "transactions_applied".to_string(),
        JsonValue::Number(result.transactions_applied as f64),
    );
    obj.insert(
        "errors".to_string(),
        JsonValue::Number(result.errors as f64),
    );
    json_response(status, JsonValue::Object(obj))
}

pub(crate) fn handle_ec_status(
    runtime: &RedDBRuntime,
    collection: &str,
    field: &str,
    query: &std::collections::BTreeMap<String, String>,
) -> HttpResponse {
    let id = query
        .get("id")
        .and_then(|v| v.parse::<u64>().ok())
        .unwrap_or(0);

    let status = runtime.ec_status(collection, field, id);
    let mut obj = Map::new();
    obj.insert("ok".to_string(), JsonValue::Bool(true));
    obj.insert(
        "consolidated".to_string(),
        JsonValue::Number(status.consolidated),
    );
    obj.insert(
        "pending_value".to_string(),
        JsonValue::Number(status.pending_value),
    );
    obj.insert(
        "pending_transactions".to_string(),
        JsonValue::Number(status.pending_transactions as f64),
    );
    obj.insert(
        "has_pending_set".to_string(),
        JsonValue::Bool(status.has_pending_set),
    );
    obj.insert("field".to_string(), JsonValue::String(status.field));
    obj.insert(
        "collection".to_string(),
        JsonValue::String(status.collection),
    );
    obj.insert("reducer".to_string(), JsonValue::String(status.reducer));
    obj.insert("mode".to_string(), JsonValue::String(status.mode));
    json_response(200, JsonValue::Object(obj))
}

pub(crate) fn handle_ec_global_status(runtime: &RedDBRuntime) -> HttpResponse {
    let statuses = runtime.ec_global_status();
    let fields: Vec<JsonValue> = statuses
        .into_iter()
        .map(|s| {
            let mut obj = Map::new();
            obj.insert("collection".to_string(), JsonValue::String(s.collection));
            obj.insert("field".to_string(), JsonValue::String(s.field));
            obj.insert("reducer".to_string(), JsonValue::String(s.reducer));
            obj.insert("mode".to_string(), JsonValue::String(s.mode));
            obj.insert(
                "pending_transactions".to_string(),
                JsonValue::Number(s.pending_transactions as f64),
            );
            JsonValue::Object(obj)
        })
        .collect();

    let mut obj = Map::new();
    obj.insert("ok".to_string(), JsonValue::Bool(true));
    obj.insert(
        "total_fields".to_string(),
        JsonValue::Number(fields.len() as f64),
    );
    obj.insert("fields".to_string(), JsonValue::Array(fields));
    json_response(200, JsonValue::Object(obj))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ec::config::{EcFieldConfig, EcMode};
    use crate::RedDBOptions;
    use reddb_types::Value;

    fn run(runtime: &RedDBRuntime, sql: &str) {
        runtime
            .execute_query(sql)
            .unwrap_or_else(|error| panic!("{sql}: {error}"));
    }

    /// The ids of a collection's rows, from memory.
    fn ids(runtime: &RedDBRuntime, collection: &str) -> Vec<u64> {
        let store = runtime.db().store();
        let Some(manager) = store.get_collection(collection) else {
            return Vec::new();
        };
        let rows = manager.query_all(|_| true);
        rows.iter().map(|entity| entity.id.raw()).collect()
    }

    /// A row that keeps its fields by name, as the embedded API writes it.
    fn wallet(runtime: &RedDBRuntime, balance: Value) -> u64 {
        let fields = vec![("name", Value::text("Alice")), ("balance", balance)];
        let id = runtime.db().row("wallets", fields).save().expect("wallet");
        id.raw()
    }

    /// Counters accepted every row and answered `ok`, but the amount never
    /// reached rows created with SQL, documents or keys.
    #[test]
    fn b359_counters_refuse_rows_they_cannot_change() {
        let runtime = RedDBRuntime::in_memory().expect("runtime");
        for sql in [
            "CREATE TABLE urls (slug TEXT, clicks INTEGER)",
            "INSERT INTO urls (slug, clicks) VALUES ('home', 5)",
            "INSERT INTO loose (slug, clicks) VALUES ('home', 5)",
            "CREATE DOCUMENT pages",
            "INSERT INTO pages DOCUMENT VALUES ({\"slug\":\"home\",\"clicks\":5})",
            "CREATE KV settings",
            "KV PUT settings.clicks = 5",
            "INSERT INTO links NODE (label, clicks) VALUES ('home', 5)",
        ] {
            run(&runtime, sql);
        }
        let mut targets = vec![("urls", "clicks", 999_999), ("nothing", "clicks", 1)];
        for (collection, field) in [
            ("urls", "clicks"),
            ("loose", "clicks"),
            ("pages", "clicks"),
            ("settings", "value"),
            ("links", "clicks"),
        ] {
            let found = ids(&runtime, collection);
            assert_eq!(found.len(), 1, "{collection}");
            targets.push((collection, field, found[0]));
        }
        targets.push(("wallets", "name", wallet(&runtime, Value::Float(1.0))));
        for (collection, field, id) in targets {
            for operation in ["add", "sub", "set"] {
                let body = format!("{{\"id\": {id}, \"value\": 3}}").into_bytes();
                let answer = handle_ec_mutate(&runtime, collection, field, operation, body);
                let text = String::from_utf8_lossy(&answer.body).to_string();
                assert_eq!(answer.status, 400, "{collection} {operation}: {text}");
                assert!(text.contains("UPDATE"), "{text}");
            }
            let log = EcFieldConfig::new(collection, field).tx_collection_name();
            assert!(ids(&runtime, &log).is_empty(), "{collection}");
        }
    }

    #[test]
    fn b359_counters_need_a_row_and_an_amount() {
        let runtime = RedDBRuntime::in_memory().expect("runtime");
        let id = wallet(&runtime, Value::Float(0.0));
        let add = |body: String| {
            handle_ec_mutate(&runtime, "wallets", "balance", "add", body.into_bytes()).status
        };
        for body in [
            String::new(),
            "{\"value\": 3}".to_string(),
            "{\"id\": -1, \"value\": 3}".to_string(),
            "{\"id\": 1.5, \"value\": 3}".to_string(),
            format!("{{\"id\": {id}}}"),
            format!("{{\"id\": {id}, \"value\": \"3\"}}"),
        ] {
            assert_eq!(add(body.clone()), 400, "{body}");
        }
        assert_eq!(add(format!("{{\"id\": {id}, \"value\": 3}}")), 200);
        assert_eq!(add(format!("{{\"id\": \"{id}\", \"value\": 4}}")), 200);
        let answer = handle_ec_consolidate(&runtime, "wallets", "balance");
        assert_eq!(answer.status, 200);
        assert_eq!(balance(&runtime, id), 7.0);
    }

    fn balance(runtime: &RedDBRuntime, id: u64) -> f64 {
        runtime.ec_status("wallets", "balance", id).consolidated
    }

    /// The case that worked before keeps working.
    #[test]
    fn b359_counters_still_change_rows_of_the_embedded_api() {
        let runtime = RedDBRuntime::in_memory().expect("runtime");
        for start in [Value::Float(10.0), Value::Integer(10), Value::Null] {
            let base = if start == Value::Null { 0.0 } else { 10.0 };
            let id = wallet(&runtime, start);
            for value in [100.0, 50.0] {
                runtime
                    .ec_add("wallets", "balance", id, value, None)
                    .expect("add");
            }
            runtime
                .ec_sub("wallets", "balance", id, 20.0, None)
                .expect("sub");
            let status = runtime.ec_status("wallets", "balance", id);
            assert_eq!(
                (status.pending_transactions, status.pending_value),
                (3, 130.0)
            );
            let result = runtime
                .ec_consolidate("wallets", "balance", Some(id))
                .expect("consolidate");
            assert_eq!((result.transactions_applied, result.errors), (3, 0));
            assert_eq!(balance(&runtime, id), base + 130.0);
        }
        let mut config = EcFieldConfig::new("wallets", "balance");
        config.mode = EcMode::Sync;
        runtime.ec_register_field(config);
        let id = wallet(&runtime, Value::Float(0.0));
        std::thread::scope(|scope| {
            for _ in 0..4 {
                scope.spawn(|| {
                    for _ in 0..25 {
                        runtime
                            .ec_add("wallets", "balance", id, 1.0, None)
                            .expect("add");
                    }
                });
            }
        });
        assert_eq!(balance(&runtime, id), 100.0);
    }

    #[test]
    fn b359_cold_amounts_survive_a_failed_publication_and_apply_once() {
        let directory = tempfile::tempdir().expect("fixture");
        let options = RedDBOptions::persistent(directory.path().join("counters.rdb"))
            .with_memory_budget(64 * 1024 * 1024)
            .with_background_work(false)
            .with_bounded_disk_residency(true);
        let open = || RedDBRuntime::with_options(options.clone()).expect("runtime");
        let runtime = open();
        let id = wallet(&runtime, Value::Float(10.0));
        runtime
            .ec_add("wallets", "balance", id, 7.0, None)
            .expect("add");
        runtime.checkpoint().expect("checkpoint");
        drop(runtime);

        let runtime = open();
        assert!(
            ids(&runtime, "wallets").is_empty(),
            "the row must be on disk"
        );
        let store = runtime.db().store();
        store
            .test_fail_deferred_wal_append
            .store(true, std::sync::atomic::Ordering::Release);
        let failed = runtime
            .ec_consolidate("wallets", "balance", None)
            .expect("consolidate");
        assert_eq!((failed.transactions_applied, failed.errors), (0, 1));
        assert!(failed
            .error
            .as_deref()
            .is_some_and(|e| e.contains("injected row publication failure")));
        let before = runtime.ec_status("wallets", "balance", id);
        assert_eq!(
            (
                before.consolidated,
                before.pending_value,
                before.pending_transactions
            ),
            (10.0, 7.0, 1)
        );
        drop(store);
        runtime.checkpoint().expect("checkpoint after rollback");
        drop(runtime);

        let runtime = open();
        assert!(ids(&runtime, "wallets").is_empty());
        assert_eq!(
            handle_ec_consolidate(&runtime, "wallets", "balance").status,
            200
        );
        assert_eq!(balance(&runtime, id), 17.0);
        drop(runtime);
        for _ in 0..2 {
            let runtime = open();
            let result = runtime
                .ec_consolidate("wallets", "balance", Some(id))
                .expect("retry");
            assert_eq!((result.transactions_applied, result.errors), (0, 0));
            let status = runtime.ec_status("wallets", "balance", id);
            assert_eq!(
                (status.consolidated, status.pending_transactions),
                (17.0, 0)
            );
            let row = runtime
                .db()
                .store()
                .try_get("wallets", crate::storage::EntityId::new(id), usize::MAX)
                .expect("read wallet")
                .expect("wallet");
            assert_eq!(
                row.data.as_row().expect("row").get_field("name"),
                Some(&Value::text("Alice"))
            );
            runtime.checkpoint().expect("checkpoint applied amount");
        }
    }
}
