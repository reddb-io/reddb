use super::transport::{json_response, HttpResponse};
use crate::json::{from_slice as json_from_slice, Value as JsonValue};
use crate::runtime::RedDBRuntime;

pub(crate) fn handle_ec_mutate(
    runtime: &RedDBRuntime,
    collection: &str,
    field: &str,
    operation: &str,
    body: Vec<u8>,
) -> HttpResponse {
    let body: JsonValue = json_from_slice(&body).unwrap_or(JsonValue::Null);
    let obj = body.as_object();
    let id = obj
        .and_then(|o| o.get("id"))
        .and_then(|v| match v {
            JsonValue::Integer(n) if *n >= 0 => Some(*n as u64),
            JsonValue::Number(n) => Some(*n as u64),
            JsonValue::String(s) => s.parse::<u64>().ok(),
            _ => None,
        })
        .unwrap_or(0);
    let value = obj
        .and_then(|o| o.get("value"))
        .and_then(|v| match v {
            JsonValue::Integer(n) => Some(*n as f64),
            JsonValue::Number(n) => Some(*n),
            _ => None,
        })
        .unwrap_or(0.0);
    let source = obj
        .and_then(|o| o.get("source"))
        .and_then(JsonValue::as_str);

    let result = match operation {
        "add" => runtime.ec_add(collection, field, id, value, source),
        "sub" => runtime.ec_sub(collection, field, id, value, source),
        "set" => runtime.ec_set(collection, field, id, value, source),
        _ => Err(crate::RedDBError::Query("unknown EC operation".into())),
    };

    match result {
        Ok(tx_id) => json_response(
            200,
            crate::json!({ "ok": true, "transaction_id": tx_id as f64 }),
        ),
        Err(e) => json_response(400, crate::json!({ "ok": false, "error": e.to_string() })),
    }
}

pub(crate) fn handle_ec_consolidate(
    runtime: &RedDBRuntime,
    collection: &str,
    field: &str,
) -> HttpResponse {
    crate::server::transport::run_use_case(
        || runtime.ec_consolidate(collection, field, None),
        |result| {
            crate::json!({
                "ok": true,
                "records_consolidated": result.records_consolidated as f64,
                "transactions_applied": result.transactions_applied as f64,
                "errors": result.errors as f64,
            })
        },
    )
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
    json_response(
        200,
        crate::json!({
            "ok": true,
            "consolidated": status.consolidated,
            "pending_value": status.pending_value,
            "pending_transactions": status.pending_transactions as f64,
            "has_pending_set": status.has_pending_set,
            "field": status.field,
            "collection": status.collection,
            "reducer": status.reducer,
            "mode": status.mode,
        }),
    )
}

pub(crate) fn handle_ec_global_status(runtime: &RedDBRuntime) -> HttpResponse {
    let fields: Vec<JsonValue> = runtime
        .ec_global_status()
        .into_iter()
        .map(|s| {
            crate::json!({
                "collection": s.collection,
                "field": s.field,
                "reducer": s.reducer,
                "mode": s.mode,
                "pending_transactions": s.pending_transactions as f64,
            })
        })
        .collect();
    let JsonValue::Object(mut obj) = crate::json!({
        "ok": true,
        "total_fields": fields.len(),
    }) else {
        unreachable!()
    };
    obj.insert("fields".to_string(), JsonValue::Array(fields));
    json_response(200, JsonValue::Object(obj))
}
