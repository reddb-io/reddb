use super::*;
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use hmac::{Hmac, KeyInit, Mac};
use sha2::Sha256;
use std::sync::OnceLock;

const BATCH: usize = 25;
const BRIDGE_BUDGET: usize = 625;

fn field<'a>(row: &'a Row, k: &str) -> Result<&'a JsonValue> {
    row.get(k)
        .ok_or_else(|| json_error(403, "Field unavailable"))
}
fn public(mut row: Row, spec: &Resource) -> Row {
    row.retain(|k, _| spec.fields.contains(k));
    row
}
fn page_limit(rt: &RedDBRuntime, args: &Args) -> Result<usize> {
    let default = integer(rt, "rest.pagination.default_size", 25)?;
    let cap = integer(rt, "rest.pagination.max_size", 1000)?;
    if default < 1 || default > cap || cap == i64::MAX {
        return Err(config_error());
    }
    let limit = match args.get("limit") {
        None => default,
        Some(s) if !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit()) => {
            s.parse::<i64>().map_err(|_| bad())?
        }
        _ => return Err(bad()),
    };
    if !(1..=cap).contains(&limit) {
        return Err(bad());
    }
    usize::try_from(limit).map_err(|_| bad())
}

struct Bookmark(Hmac<Sha256>);
impl Bookmark {
    fn new(headers: &Args, path: &str, args: &Args) -> Result<Self> {
        static SECRET: OnceLock<Vec<u8>> = OnceLock::new();
        let key = SECRET.get_or_init(|| crate::auth::store::random_bytes(32));
        let scope: Vec<_> = args
            .iter()
            .filter(|(k, _)| !matches!(k.as_str(), "cursor" | "limit"))
            .collect();
        let data =
            serde_json::to_vec(&(headers.get("authorization"), path, scope)).map_err(|_| bad())?;
        let mut mac = Hmac::new_from_slice(key).expect("HMAC accepts arbitrary key lengths");
        mac.update(&data);
        Ok(Self(mac))
    }
    fn encode(&self, position: Vec<JsonValue>) -> String {
        let payload = JsonValue::Array(position).to_string_compact();
        let mut mac = self.0.clone();
        mac.update(payload.as_bytes());
        let mut bytes = mac.finalize().into_bytes().to_vec();
        bytes.extend(payload.as_bytes());
        URL_SAFE_NO_PAD.encode(bytes)
    }
    fn decode(&self, encoded: &str, count: usize) -> Result<Vec<JsonValue>> {
        let raw = URL_SAFE_NO_PAD.decode(encoded).map_err(|_| bad())?;
        let (tag, data) = raw.split_at_checked(32).ok_or_else(bad)?;
        let mut mac = self.0.clone();
        mac.update(data);
        mac.verify_slice(tag).map_err(|_| bad())?;
        match crate::json::from_slice(data).map_err(|_| bad())? {
            JsonValue::Array(v) if v.len() == count => Ok(v),
            _ => Err(bad()),
        }
    }
}

fn query_component(s: &str) -> String {
    let mut out = String::new();
    for b in s.bytes() {
        if b.is_ascii_alphanumeric() || b"-._~".contains(&b) {
            out.push(b as char)
        } else {
            use std::fmt::Write;
            write!(&mut out, "%{b:02X}").expect("writing to String is infallible")
        }
    }
    out
}

fn any(field: &str, values: &[JsonValue], params: &mut Vec<JsonValue>) -> String {
    if values.is_empty() {
        return "rid IS NULL".into();
    }
    let mut clauses = Vec::with_capacity(values.len());
    for v in values {
        params.push(v.clone());
        clauses.push(format!("{field}=${}", params.len()))
    }
    format!("({})", clauses.join(" OR "))
}

struct WhereClause {
    pred: Vec<String>,
    params: Vec<JsonValue>,
}
impl WhereClause {
    fn new() -> Self {
        Self {
            pred: Vec::new(),
            params: Vec::new(),
        }
    }
    fn add(&mut self, col: &str, op: &str, v: JsonValue) {
        self.params.push(v);
        self.pred.push(format!("{col}{op}${}", self.params.len()))
    }
    fn after(&mut self, order: &[String], values: &[JsonValue]) {
        let n = self.params.len() + 1;
        let first = &order[0];
        let mut p = format!("{first}>${n}");
        if let [_, second] = order {
            p = format!("({p} OR ({first}=${n} AND {second}>${}))", n + 1)
        }
        self.pred.push(p);
        self.params.extend_from_slice(values);
    }
}

fn related(
    rt: &RedDBRuntime,
    name: &str,
    fields: &[String],
    col: &str,
    keys: &[JsonValue],
    order: &[String],
    limit: usize,
) -> Result<Vec<Row>> {
    let mut vals = Vec::new();
    let pred = any(col, keys, &mut vals);
    select(rt, name, fields, &[pred], &vals, order, limit)
}

pub(super) fn target<'a>(catalog: &'a Catalog, rel: &Relation) -> Result<&'a Resource> {
    let dest = catalog.get(&rel.target).ok_or_else(config_error)?;
    if !dest.fields.contains(&rel.foreign)
        || (rel.via.is_some() && dest.key.as_ref() != Some(&rel.foreign))
    {
        return Err(config_error());
    }
    Ok(dest)
}

// Resolve links as independent engine reads so bridge and destination policies
// both apply. The local key can repeat across a page (e.g. several leads per form).
fn embed(
    rt: &RedDBRuntime,
    catalog: &Catalog,
    rows: &mut [Row],
    alias: &str,
    rel: &Relation,
) -> Result<()> {
    let dest = target(catalog, rel)?;
    if dest.time.is_some() {
        return Err(bad());
    }
    let keys = rows
        .iter()
        .map(|r| field(r, &rel.local).cloned())
        .collect::<Result<Vec<_>>>()?;
    let mut grouped: BTreeMap<String, Vec<JsonValue>> = BTreeMap::new();
    if let Some([bridge, local, foreign]) = &rel.via {
        let links = related(
            rt,
            bridge,
            &[local.clone(), foreign.clone()],
            local,
            &keys,
            std::slice::from_ref(foreign),
            BRIDGE_BUDGET + 1,
        )?;
        if links.len() > BRIDGE_BUDGET {
            return Err(embed_limit());
        }
        let ids = links
            .iter()
            .map(|l| field(l, foreign).cloned())
            .collect::<Result<Vec<_>>>()?;
        let mut targets = BTreeMap::new();
        for batch in nonempty_chunks(&ids) {
            for row in related(
                rt,
                &rel.target,
                &dest.fields,
                &rel.foreign,
                batch,
                &dest.order(),
                BATCH,
            )? {
                targets.insert(
                    field(&row, &rel.foreign)?.to_string_compact(),
                    JsonValue::Object(public(row, dest)),
                );
            }
        }
        for link in links {
            if let Some(row) = targets.get(&field(&link, foreign)?.to_string_compact()) {
                grouped
                    .entry(field(&link, local)?.to_string_compact())
                    .or_default()
                    .push(row.clone())
            }
        }
    } else {
        let limit = keys.len().max(1) * BATCH;
        let children = related(
            rt,
            &rel.target,
            &dest.fields,
            &rel.foreign,
            &keys,
            &dest.order(),
            limit + 1,
        )?;
        if children.len() > limit {
            return Err(embed_limit());
        }
        for row in children {
            grouped
                .entry(field(&row, &rel.foreign)?.to_string_compact())
                .or_default()
                .push(JsonValue::Object(public(row, dest)));
        }
    }
    for row in rows {
        let found = grouped
            .get(&field(row, &rel.local)?.to_string_compact())
            .map(Vec::as_slice)
            .unwrap_or_default();
        if found.len() > BATCH || (rel.one && found.len() > 1) {
            return Err(embed_limit());
        }
        let val = if rel.one {
            found.first().cloned().unwrap_or(JsonValue::Null)
        } else {
            JsonValue::Array(found.to_vec())
        };
        row.insert(alias.into(), val);
    }
    Ok(())
}
fn nonempty_chunks<T>(v: &[T]) -> impl Iterator<Item = &[T]> {
    v.chunks(BATCH).chain(v.is_empty().then_some(v))
}
fn embed_limit() -> HttpResponse {
    json_error(422, "Page through the relationship route")
}

fn bridge_page(
    rt: &RedDBRuntime,
    rel: &Relation,
    parent: &JsonValue,
    dest: &Resource,
    filter: &WhereClause,
    after: Option<JsonValue>,
    count: usize,
) -> Result<Vec<Row>> {
    let [table, local, foreign] = rel.via.as_ref().ok_or_else(config_error)?;
    let mut after = after;
    let mut items = Vec::new();
    for _ in (0..count.saturating_add(BRIDGE_BUDGET)).step_by(BATCH) {
        let mut f = WhereClause::new();
        f.add(local, "=", parent.clone());
        if let Some(last) = after.take() {
            f.add(foreign, ">", last)
        }
        let links = select(
            rt,
            table,
            std::slice::from_ref(foreign),
            &f.pred,
            &f.params,
            std::slice::from_ref(foreign),
            BATCH + 1,
        )?;
        let ids = links
            .iter()
            .take(BATCH)
            .map(|r| field(r, foreign).cloned())
            .collect::<Result<Vec<_>>>()?;
        let mut params = filter.params.clone();
        let mut pred = filter.pred.clone();
        pred.push(any(&rel.foreign, &ids, &mut params));
        items.extend(select(
            rt,
            &rel.target,
            &dest.fields,
            &pred,
            &params,
            &dest.order(),
            BATCH,
        )?);
        if items.len() >= count || links.len() <= BATCH {
            items.truncate(count);
            return Ok(items);
        }
        after = ids.last().cloned();
    }
    Err(embed_limit())
}

pub(super) fn get(
    rt: &RedDBRuntime,
    catalog: &Catalog,
    root: &Resource,
    name: &str,
    parts: &[&str],
    path: &str,
    headers: &Args,
    opts: &Args,
) -> Result<HttpResponse> {
    let mut filter = WhereClause::new();
    let mut bridge = None;
    let (spec, name, single) = match parts {
        [] => (root, name, false),
        [id] => {
            filter.add(
                root.key.as_deref().ok_or_else(missing)?,
                "=",
                JsonValue::String((*id).into()),
            );
            (root, name, true)
        }
        [id, alias] => {
            let rel = root.relations.get(*alias).ok_or_else(missing)?;
            let parent = item(rt, name, root, id)?;
            let value = field(&parent, &rel.local)?.clone();
            let child = target(catalog, rel)?;
            if rel.via.is_some() {
                bridge = Some((rel, value))
            } else {
                filter.add(&rel.foreign, "=", value)
            }
            (child, rel.target.as_str(), rel.one)
        }
        _ => return Err(missing()),
    };
    if let Some(time) = &spec.time {
        let bound = |k: &str| {
            opts.get(k)
                .and_then(|s| s.parse::<i64>().ok())
                .ok_or_else(bad)
        };
        let (from, to) = (bound("from_ns")?, bound("until_ns")?);
        if from < 0 || to <= from || to - from > 86_400_000_000_000 {
            return Err(invalid());
        }
        filter.add(time, ">=", JsonValue::Integer(from));
        filter.add(time, "<", JsonValue::Integer(to));
    }
    for (k, v) in opts {
        if matches!(k.as_str(), "limit" | "cursor" | "include")
            || (spec.time.is_some() && matches!(k.as_str(), "from_ns" | "until_ns"))
        {
            continue;
        }
        if single || !spec.fields.contains(k) {
            return Err(bad());
        }
        filter.add(
            k,
            "=",
            JsonValue::String(v.strip_prefix("eq.").ok_or_else(bad)?.into()),
        );
    }
    let mut includes = BTreeMap::new();
    for alias in opts.get("include").into_iter().flat_map(|s| s.split(',')) {
        let rel = spec.relations.get(alias).ok_or_else(bad)?;
        if includes.insert(alias, rel).is_some() {
            return Err(bad());
        }
    }
    if single && (opts.contains_key("cursor") || opts.contains_key("limit")) {
        return Err(bad());
    }
    let limit = if single { 1 } else { page_limit(rt, opts)? };
    let order = spec.order();
    let codec = Bookmark::new(headers, path, opts)?;
    let position = opts
        .get("cursor")
        .map(|s| codec.decode(s, order.len()))
        .transpose()?;
    let count = if single { 1 } else { limit + 1 };
    let mut rows = if let Some((rel, key)) = bridge {
        bridge_page(
            rt,
            rel,
            &key,
            spec,
            &filter,
            position.and_then(|v| v.into_iter().next()),
            count,
        )?
    } else {
        if let Some(v) = position {
            filter.after(&order, &v)
        }
        let mut cols = spec.fields.clone();
        for k in &order {
            if !cols.contains(k) {
                cols.push(k.clone())
            }
        }
        select(rt, name, &cols, &filter.pred, &filter.params, &order, count)?
    };
    let next = if rows.len() > limit {
        rows.truncate(limit);
        let last = rows.last().ok_or_else(bad)?;
        let position = order
            .iter()
            .map(|k| field(last, k).cloned())
            .collect::<Result<Vec<_>>>()?;
        Some(codec.encode(position))
    } else {
        None
    };
    if single && rows.is_empty() {
        return Err(missing());
    }
    for row in &mut rows {
        row.retain(|k, _| spec.fields.contains(k))
    }
    for (alias, rel) in includes {
        if rows.is_empty() {
            embed(rt, catalog, &mut [], alias, rel)?
        }
        for chunk in rows.chunks_mut(BATCH) {
            embed(rt, catalog, chunk, alias, rel)?
        }
    }
    let value = if single {
        JsonValue::Object(rows.pop().ok_or_else(missing)?)
    } else {
        JsonValue::Array(rows.into_iter().map(JsonValue::Object).collect())
    };
    let body = rt.serialize_query_json(&value).map_err(|err| match err {
        crate::runtime::memory_buffers::QueryBufferError::ResultLimit => {
            json_error(413, "REST result too large")
        }
        crate::runtime::memory_buffers::QueryBufferError::MemoryBudget => {
            json_error(507, "REST memory budget exceeded")
        }
    })?;
    let response = HttpResponse { body, ..empty(200) };
    if let Some(cursor) = next {
        let mut query = opts.clone();
        query.insert("cursor".into(), cursor);
        let pairs = query
            .iter()
            .map(|(k, v)| format!("{}={}", query_component(k), query_component(v)))
            .collect::<Vec<_>>();
        return header(
            response,
            "link",
            &format!("<{path}?{}>; rel=\"next\"", pairs.join("&")),
        );
    }
    Ok(response)
}
