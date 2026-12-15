//! The browser owner supplies a private publication, never an HTTP client.
//! No listener, credentials, server configuration or visitor access is involved.
use super::*;

pub(crate) fn request(rt: &RedDBRuntime, params: &JsonValue) -> JsonValue {
    let response = dispatch(rt, params).unwrap_or_else(|error| error);
    let mut headers = Row::new();
    headers.insert("cache-control".into(), JsonValue::String("no-store".into()));
    if !response.body.is_empty() {
        headers.insert(
            "content-type".into(),
            JsonValue::String(response.content_type.into()),
        );
    }
    for (key, value) in response.extra_headers {
        if let Ok(text) = value.to_str() {
            headers.insert(key.into(), JsonValue::String(text.into()));
        }
    }
    JsonValue::Object(Row::from([
        ("status".into(), JsonValue::Integer(response.status.into())),
        ("headers".into(), JsonValue::Object(headers)),
        (
            "body".into(),
            JsonValue::String(String::from_utf8_lossy(&response.body).into_owned()),
        ),
    ]))
}

fn dispatch(rt: &RedDBRuntime, params: &JsonValue) -> Result<HttpResponse> {
    if rt.connection_in_transaction(crate::runtime::impl_core::current_connection_id()) {
        return Err(json_error(
            409,
            "Commit or roll back the SQL transaction first",
        ));
    }
    let text = |key| params.get(key).and_then(JsonValue::as_str).ok_or_else(bad);
    let method = text("method")?;
    let target = text("path")?;
    let body = text("body")?.as_bytes();
    let prefer = text("prefer")?;
    if body.len() > MAX_BODY_BYTES {
        return Err(json_error(413, "Body too large"));
    }
    if target.len() > 4608 || prefer.len() > 256 {
        return Err(bad());
    }
    let (path, query) = target.split_once('?').unwrap_or((target, ""));
    let route = path.strip_prefix("/rest/v1/").ok_or_else(missing)?;
    let parts: Vec<_> = route.split('/').collect();
    if parts.len() > 3 || !parts.iter().all(|part| valid_segment(part)) {
        return Err(bad());
    }
    let name = parts[0];
    let source = params.get("resources").ok_or_else(bad)?.to_string_compact();
    if source.len() > 65536 {
        return Err(bad());
    }
    let catalog: Catalog = serde_json::from_str(&source).map_err(|_| bad())?;
    let spec = catalog
        .get(name)
        .filter(|s| !s.nested_only)
        .ok_or_else(missing)?;
    if catalog.len() > 16 {
        return Err(bad());
    }
    for (table, resource) in &catalog {
        resource.validate(table)?;
        validate_table(rt, &catalog, table)?;
    }
    let opts = args(&Args::from([(String::new(), query.into())]))?;
    let headers = Args::from([("prefer".into(), prefer.into())]);
    let _live_policies = crate::runtime::execution_context::UncachedResults::enter();
    if method == "GET" {
        if !body.is_empty() {
            return Err(bad());
        }
        read::get(rt, &catalog, spec, name, &parts[1..], path, &headers, &opts)
    } else {
        if !opts.is_empty() {
            return Err(bad());
        }
        write::mutate(rt, method, name, spec, &parts[1..], body, &headers)
    }
}
