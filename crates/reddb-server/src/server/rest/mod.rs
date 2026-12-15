//! Opt-in collection resources. Every data statement runs synchronously inside
//! the HTTP request's identity guard, including both hops of a relationship.
use super::*;
#[cfg(not(target_os = "wasi"))]
use crate::runtime::execution_context::{current_auth_identity, current_auth_principal};
use crate::runtime::query_request::{
    ParamValue, PreparedRegistry, QueryRequest, QueryRequestExecutor,
};
use serde::Deserialize;

#[cfg(not(target_os = "wasi"))]
mod admin;
#[cfg(not(target_os = "wasi"))]
mod meter;
mod read;
mod table;
#[cfg(all(test, not(target_os = "wasi")))]
mod tests;
#[cfg(not(target_os = "wasi"))]
mod visitor;
mod write;
use table::validate_table;
#[cfg(target_os = "wasi")]
mod local;
#[cfg(target_os = "wasi")]
pub(crate) use local::request;

type Result<T> = std::result::Result<T, HttpResponse>;
type Row = BTreeMap<String, JsonValue>;
type Args = BTreeMap<String, String>;
pub(super) const MAX_BODY_BYTES: usize = 8192;

// Used before the route catalog normalizes aliases at dispatch.
#[cfg(not(target_os = "wasi"))]
pub(super) fn is_collection_path(path: &str) -> bool {
    path.starts_with("/rest/v1/") || path.starts_with("/v1/rest/")
}

#[cfg(not(target_os = "wasi"))]
pub(super) fn is_publication_path(path: &str) -> bool {
    path.strip_prefix("/v1")
        .unwrap_or(path)
        .strip_prefix("/collections/")
        .and_then(|rest| rest.split_once('/'))
        .is_some_and(|(_, suffix)| {
            matches!(suffix, "rest-publication" | "rest-publication/visitor")
        })
}

#[cfg(not(target_os = "wasi"))]
pub(super) fn visitor_insert_candidate(method: &str, path: &str, headers: &Args) -> bool {
    method == "POST"
        && !headers.contains_key("authorization")
        && path.strip_prefix("/rest/v1/").is_some_and(ident)
}

fn bad() -> HttpResponse {
    json_error(400, "Invalid REST request")
}
fn missing() -> HttpResponse {
    json_error(404, "Resource unavailable")
}
fn invalid() -> HttpResponse {
    json_error(422, "Invalid resource data")
}
fn config_error() -> HttpResponse {
    json_error(503, "Invalid or unavailable REST configuration")
}
fn ident(s: &str) -> bool {
    s.len() <= 100 && reddb_wire::redwire::stream::is_safe_sql_identifier(s)
}
fn valid_segment(s: &str) -> bool {
    (1..=100).contains(&s.len())
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"_-".contains(&b))
}
fn header(response: HttpResponse, k: &'static str, v: &str) -> Result<HttpResponse> {
    let value =
        super::header_escape_guard::HeaderEscapeGuard::header_value(v).map_err(|_| bad())?;
    Ok(response.with_header(k, value))
}

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct Resource {
    fields: Vec<String>,
    key: Option<String>,
    // Published series use (time, rid) for ties. A document without a public key
    // uses rid only as its internal bookmark.
    time: Option<String>,
    nested_only: bool,
    relations: BTreeMap<String, Relation>,
    insert: Vec<String>,
    #[cfg(not(target_os = "wasi"))]
    visitor_insert: Option<visitor::Publication>,
    generate_key: bool,
    update: Vec<String>,
    delete: bool,
    queue_group: Option<String>,
    cache_namespace: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Relation {
    target: String,
    local: String,
    foreign: String,
    #[serde(default)]
    one: bool,
    // (collection, source reference, destination reference)
    via: Option<[String; 3]>,
}

type Catalog = BTreeMap<String, Resource>;

#[cfg(not(target_os = "wasi"))]
#[derive(Default)]
pub(super) struct Publications {
    last: std::sync::Mutex<Option<(Arc<str>, Arc<Catalog>)>>,
}

#[cfg(not(target_os = "wasi"))]
impl Publications {
    fn snapshot(&self, rt: &RedDBRuntime) -> Result<Arc<Catalog>> {
        let json = match config(rt, "rest.resources")? {
            None => return Err(missing()),
            Some(Value::Text(s)) if s.len() <= 256 * 1024 => s,
            _ => return Err(config_error()),
        };
        let mut slot = self.last.lock().map_err(|_| config_error())?;
        if let Some((source, catalog)) = slot.as_ref() {
            if Arc::ptr_eq(source, &json) || *source == json {
                return Ok(Arc::clone(catalog));
            }
        }
        let catalog: Catalog = serde_json::from_str(&json).map_err(|_| config_error())?;
        for (name, spec) in &catalog {
            spec.validate(name)?;
        }
        let catalog = Arc::new(catalog);
        *slot = Some((json, Arc::clone(&catalog)));
        Ok(catalog)
    }
}
impl Resource {
    fn validate(&self, name: &str) -> Result<()> {
        if !ident(name) || name.starts_with('_') || name.eq_ignore_ascii_case("red") {
            return Err(config_error());
        }
        #[cfg(not(target_os = "wasi"))]
        if let Some(visitor) = &self.visitor_insert {
            visitor.validate(name, self)?;
        }
        if let Some(namespace) = &self.cache_namespace {
            if !valid_segment(namespace)
                || !self.fields.is_empty()
                || self.key.is_some()
                || self.time.is_some()
                || self.nested_only
                || !self.relations.is_empty()
                || !self.insert.is_empty()
                || self.generate_key
                || !self.update.is_empty()
                || self.delete
                || self.queue_group.is_some()
            {
                return Err(config_error());
            }
            return Ok(());
        }
        let spec = self;
        let published = |field: &String| spec.fields.contains(field);
        if spec.fields.len() > 64
            || spec
                .fields
                .iter()
                .any(|s| !ident(s) || s.eq_ignore_ascii_case("rid"))
            || spec
                .key
                .iter()
                .chain(&spec.time)
                .chain(&spec.insert)
                .chain(&spec.update)
                .any(|k| !published(k))
            || spec.key.as_ref().is_some_and(|k| {
                spec.update.contains(k) || (spec.generate_key && spec.insert.contains(k))
            })
            || (spec.generate_key && spec.key.is_none())
            || spec.queue_group.iter().any(|g| !ident(g))
            || (spec.queue_group.is_none() && spec.fields.is_empty())
            || spec.relations.iter().any(|(k, r)| {
                !ident(k)
                    || spec.fields.contains(k)
                    || !published(&r.local)
                    || !ident(&r.target)
                    || !ident(&r.foreign)
                    || r.via
                        .iter()
                        .flatten()
                        .any(|s| !ident(s) || s.starts_with('_'))
            })
        {
            return Err(config_error());
        }
        Ok(())
    }
    fn order(&self) -> Vec<String> {
        if let Some(time) = &self.time {
            vec![time.clone(), "rid".into()]
        } else {
            vec![self.key.clone().unwrap_or_else(|| "rid".into())]
        }
    }
}

fn config(rt: &RedDBRuntime, key: &str) -> Result<Option<Value>> {
    rt.db()
        .store()
        .try_get_config(key)
        .map_err(|_| config_error())
}
fn integer(rt: &RedDBRuntime, key: &str, default: i64) -> Result<i64> {
    match config(rt, key)? {
        None => Ok(default),
        Some(Value::Integer(n)) => Ok(n),
        Some(Value::UnsignedInteger(n)) => i64::try_from(n).map_err(|_| config_error()),
        // SET CONFIG persists its numeric literals through the JSON tree as f64.
        Some(Value::Float(n)) if n.fract() == 0.0 && n.abs() < (1_u64 << 53) as f64 => Ok(n as i64),
        _ => Err(config_error()),
    }
}

fn args(query: &Args) -> Result<Args> {
    let mut out = Args::new();
    let raw = query.get("").map(String::as_str).unwrap_or("");
    if raw.len() > 4096 {
        return Err(bad());
    }
    for pair in raw.split('&').filter(|_| !raw.is_empty()) {
        let (k, v) = pair.split_once('=').ok_or_else(bad)?;
        let decode =
            |s: &str| super::percent_decode_path_segment(&s.replace('+', " ")).map_err(|_| bad());
        if out.len() >= 8 || out.insert(decode(k)?, decode(v)?).is_some() {
            return Err(bad());
        }
    }
    Ok(out)
}

fn execute(
    rt: &RedDBRuntime,
    sql: String,
    values: &[JsonValue],
) -> Result<crate::runtime::owned_query_result::OwnedQueryResult> {
    let params = values
        .iter()
        .map(ParamValue::decode_json)
        .collect::<std::result::Result<Vec<_>, _>>()
        .map_err(|_| bad())?;
    let registry = PreparedRegistry::new();
    QueryRequestExecutor::new(rt, &registry)
        .execute(QueryRequest::sql(sql, params))
        .map_err(|err| {
            let (status, msg) = super::response::map_runtime_error(&err);
            let detail = match &err {
                crate::api::RedDBError::Query(s) => s.as_str(),
                _ => "",
            };
            if crate::runtime::execution_context::VisitorInsert::active() {
                if detail.ends_with("denied by row-level security")
                    || detail.ends_with("denied by IAM policy")
                {
                    return json_error(403, "forbidden");
                }
                if detail.starts_with("serialization conflict:") {
                    return json_error(503, "REST operation unavailable");
                }
            }
            if [
                "primary key '",
                "unique constraint '",
                "duplicate key violates unique index '",
            ]
            .iter()
            .any(|s| detail.starts_with(s))
            {
                return json_error(409, "Resource conflicts with a uniqueness constraint");
            }
            if status == 403 {
                json_error(403, "forbidden")
            } else if status >= 500 {
                json_error(status, "REST operation unavailable")
            } else {
                json_error(status, msg)
            }
        })
}

fn run(rt: &RedDBRuntime, sql: String, values: &[JsonValue]) -> Result<Vec<Row>> {
    let result = execute(rt, sql, values)?;
    Ok(result
        .result
        .records
        .iter()
        .map(|r| crate::query_payload_render::projected_values_json(r, &result.result.columns))
        .collect())
}

fn select(
    rt: &RedDBRuntime,
    name: &str,
    fields: &[String],
    pred: &[String],
    params: &[JsonValue],
    order: &[String],
    limit: usize,
) -> Result<Vec<Row>> {
    let mut sql = format!("SELECT {} FROM {name}", fields.join(", "));
    if !pred.is_empty() {
        sql.push_str(&format!(" WHERE {}", pred.join(" AND ")))
    }
    sql.push_str(&format!(" ORDER BY {} LIMIT {limit}", order.join(", ")));
    let _read = crate::runtime::rest_read_cache::RestReads::statement(rt, name, &sql);
    run(rt, sql, params)
}
fn item(rt: &RedDBRuntime, name: &str, spec: &Resource, id: &str) -> Result<Row> {
    let key = spec.key.as_ref().ok_or_else(missing)?;
    select(
        rt,
        name,
        &spec.fields,
        &[format!("{key}=$1")],
        &[JsonValue::String(id.into())],
        std::slice::from_ref(key),
        1,
    )?
    .pop()
    .ok_or_else(missing)
}
fn empty(status: u16) -> HttpResponse {
    HttpResponse {
        status,
        body: Default::default(),
        content_type: "application/json",
        extra_headers: Vec::new(),
    }
}

#[cfg(not(target_os = "wasi"))]
impl RedDBServer {
    pub(super) fn rest_collections(
        &self,
        request: &super::route_catalog::RouteRequest<'_>,
    ) -> HttpResponse {
        let (method, path, query, headers, body) = (
            request.method,
            request.path,
            request.query,
            request.headers,
            request.body,
        );
        let result = (|| {
            if current_auth_principal().is_none() && visitor_insert_candidate(method, path, headers)
            {
                return self.visitor_insert(request);
            }
            let principal =
                current_auth_principal().ok_or_else(|| json_error(401, "Session required"))?;
            let (_, role) =
                current_auth_identity().ok_or_else(|| json_error(401, "Session required"))?;
            if !self
                .runtime
                .auth_store()
                .is_some_and(|store| store.is_enabled())
            {
                return Err(json_error(503, "REST policies unavailable"));
            }
            if !matches!(
                config(&self.runtime, "rest.enabled")?,
                Some(Value::Boolean(true))
            ) {
                return Err(missing());
            }
            self.charge_rest_request(&principal)?;
            if method != "GET" && !role.can_write() {
                return Err(json_error(403, "forbidden"));
            }
            let path_parts: Vec<_> = path
                .strip_prefix("/rest/v1/")
                .ok_or_else(missing)?
                .split('/')
                .collect();
            if path_parts.len() > 4 || !path_parts.iter().all(|s| valid_segment(s)) {
                return Err(bad());
            }
            let _live_policies = crate::runtime::execution_context::UncachedResults::enter();
            let name = path_parts[0];
            let catalog = self.rest_publications.snapshot(&self.runtime)?;
            let spec = catalog.get(name).ok_or_else(missing)?;
            if spec.nested_only {
                return Err(missing());
            }
            let opts = args(query)?;
            if body.len() > MAX_BODY_BYTES {
                return Err(json_error(413, "Body too large"));
            }
            if let Some(namespace) = &spec.cache_namespace {
                let [_, key] = path_parts.as_slice() else {
                    return Err(missing());
                };
                if !opts.is_empty() || (method != "PUT" && !body.is_empty()) {
                    return Err(bad());
                }
                let (operation, action) = match method {
                    "GET" => ("get", "cache:read"),
                    "PUT" => ("put", "cache:write"),
                    "DELETE" => ("invalidate", "cache:invalidate"),
                    _ => return Err(json_error(405, "Unsupported cache method")),
                };
                return self.cache_operation(request, namespace, Some(key), operation, action);
            }
            if let Some(group) = &spec.queue_group {
                return write::queue(
                    &self.runtime,
                    &principal,
                    name,
                    group,
                    method,
                    &path_parts[1..],
                    &opts,
                    body,
                );
            }
            if method == "GET" {
                if !body.is_empty() {
                    return Err(bad());
                }
                let cache = match config(&self.runtime, "rest.cache.enabled")? {
                    Some(Value::Boolean(true)) => {
                        Some(crate::runtime::rest_read_cache::RestReads::enter())
                    }
                    None | Some(Value::Boolean(false)) => None,
                    _ => return Err(config_error()),
                };
                let response = read::get(
                    &self.runtime,
                    &catalog,
                    spec,
                    name,
                    &path_parts[1..],
                    path,
                    headers,
                    &opts,
                )?;
                return header(
                    response,
                    "x-reddb-cache",
                    cache.as_ref().map_or("bypass", |c| c.status()),
                );
            }
            if !opts.is_empty() {
                return Err(bad());
            }
            write::mutate(
                &self.runtime,
                method,
                name,
                spec,
                &path_parts[1..],
                body,
                headers,
            )
        })();
        result
            .unwrap_or_else(|r| r)
            .with_header("cache-control", http::HeaderValue::from_static("no-store"))
    }
}
