use crate::json::{Map, Value as JsonValue};
use crate::runtime::{QueryEnvelopeMetadata, RuntimeQueryResult, RuntimeStats};
use crate::storage::query::is_universal_entity_source as is_universal_query_source;
use crate::storage::query::unified::{QueryStats, UnifiedRecord, UnifiedResult};
use reddb_rql::ast::QueryExpr;
use reddb_rql::modes::QueryMode;
use reddb_types::types::Value as StorageValue;
use std::sync::Arc;

pub(crate) fn query_mode_name(mode: QueryMode) -> &'static str {
    match mode {
        QueryMode::Sql => "sql",
        QueryMode::Gremlin => "gremlin",
        QueryMode::Cypher => "cypher",
        QueryMode::Sparql => "sparql",
        QueryMode::Path => "path",
        QueryMode::Natural => "natural",
        QueryMode::Unknown => "unknown",
    }
}

pub(crate) fn query_mode_capability(mode: QueryMode) -> &'static str {
    match mode {
        QueryMode::Sql => "table",
        QueryMode::Gremlin | QueryMode::Cypher | QueryMode::Sparql | QueryMode::Path => "graph",
        QueryMode::Natural => "multi",
        QueryMode::Unknown => "unknown",
    }
}

pub(crate) fn runtime_query_json(
    result: &RuntimeQueryResult,
    entity_types: &Option<Vec<String>>,
    capabilities: &Option<Vec<String>>,
) -> JsonValue {
    runtime_query_json_with_metadata(result, entity_types, capabilities, None)
}

pub(crate) fn runtime_query_json_with_metadata(
    result: &RuntimeQueryResult,
    entity_types: &Option<Vec<String>>,
    capabilities: &Option<Vec<String>>,
    metadata: Option<&QueryEnvelopeMetadata>,
) -> JsonValue {
    let records = crate::presentation::query_view::filter_query_records(
        &result.result.records,
        entity_types,
        capabilities,
    );

    let mut object = Map::new();
    object.insert("ok".to_string(), JsonValue::Bool(true));
    object.insert("query".to_string(), JsonValue::String(result.query.clone()));
    object.insert(
        "mode".to_string(),
        JsonValue::String(query_mode_name(result.mode).to_string()),
    );
    object.insert(
        "capability".to_string(),
        JsonValue::String(query_mode_capability_from_runtime_result(result).to_string()),
    );
    object.insert(
        "statement".to_string(),
        JsonValue::String(result.statement.to_string()),
    );
    object.insert(
        "engine".to_string(),
        JsonValue::String(result.engine.to_string()),
    );
    if let Some(freshness) = metadata.and_then(|meta| meta.freshness.as_ref()) {
        object.insert(
            "freshness".to_string(),
            serde_json_to_json_value(freshness.to_json_value()),
        );
    }
    if let Some(range_trace) = metadata.and_then(|meta| meta.range_trace.as_ref()) {
        object.insert(
            "range_trace".to_string(),
            serde_json_to_json_value(range_trace.to_json_value()),
        );
    }
    object.insert(
        "record_count".to_string(),
        JsonValue::Number(records.len() as f64),
    );
    if result.affected_rows > 0 {
        object.insert(
            "affected_rows".to_string(),
            JsonValue::Number(result.affected_rows as f64),
        );
    }
    if result.statement_type != "select" {
        object.insert(
            "statement_type".to_string(),
            JsonValue::String(result.statement_type.to_string()),
        );
    }
    if let Some(bookmark) = result.bookmark.as_deref() {
        object.insert(
            "bookmark".to_string(),
            JsonValue::String(bookmark.to_string()),
        );
    }
    if let Some(notice) = result.notice.as_deref() {
        object.insert("notice".to_string(), JsonValue::String(notice.to_string()));
    }
    object.insert(
        "result".to_string(),
        match rendered_ask(result, &records) {
            Some(ask) => unified_result_json_with_rendered_records(&result.result, vec![ask]),
            None => unified_result_json_with_records(&result.result, &records),
        },
    );
    object.insert(
        "descriptor".to_string(),
        descriptor_json(&result.result, &records),
    );
    object.insert(
        "selection".to_string(),
        crate::presentation::query_view::search_selection_json(entity_types, capabilities),
    );
    JsonValue::Object(object)
}

/// The shared ASK envelope, or `None` for other statements and for
/// `ASK ... PLAN`, which has no answer and renders as an ordinary record.
fn rendered_ask(result: &RuntimeQueryResult, records: &[UnifiedRecord]) -> Option<JsonValue> {
    (result.statement == "ask")
        .then(|| super::query_result::ask_json(records))
        .flatten()
}

/// Stream the canonical query response envelope directly to `out` without
/// constructing intermediate `JsonValue` / `BTreeMap` trees for the envelope,
/// descriptor, stats, or table rows. Emits byte-for-byte identical JSON to
/// [`runtime_query_json`] followed by `write_compact_to`.
pub(crate) fn write_runtime_query_json<W: std::fmt::Write + ?Sized>(
    result: &RuntimeQueryResult,
    entity_types: &Option<Vec<String>>,
    capabilities: &Option<Vec<String>>,
    out: &mut W,
) -> std::fmt::Result {
    write_runtime_query_json_with_metadata(result, entity_types, capabilities, None, out)
}

pub(crate) fn write_runtime_query_json_with_metadata<W: std::fmt::Write + ?Sized>(
    result: &RuntimeQueryResult,
    entity_types: &Option<Vec<String>>,
    capabilities: &Option<Vec<String>>,
    metadata: Option<&QueryEnvelopeMetadata>,
    out: &mut W,
) -> std::fmt::Result {
    write_query_json(result, entity_types, capabilities, None, metadata, out)
}

pub(crate) fn write_http_query_json(
    result: &RuntimeQueryResult,
    entity_types: &Option<Vec<String>>,
    capabilities: &Option<Vec<String>>,
    out: &mut dyn std::fmt::Write,
) -> std::fmt::Result {
    write_http_query_json_with_metadata(result, entity_types, capabilities, None, out)
}

pub(crate) fn write_http_query_json_with_metadata(
    result: &RuntimeQueryResult,
    entity_types: &Option<Vec<String>>,
    capabilities: &Option<Vec<String>>,
    metadata: Option<&QueryEnvelopeMetadata>,
    out: &mut dyn std::fmt::Write,
) -> std::fmt::Result {
    let schema = shared_row_schema(&result.result.records);
    write_query_json(result, entity_types, capabilities, schema, metadata, out)
}

fn shared_row_schema(records: &[UnifiedRecord]) -> Option<&[Arc<str>]> {
    let [first, _, ..] = records else { return None };
    let schema = first.columnar_schema()?;
    if schema.is_empty() {
        return None;
    }
    for record in records {
        if !Arc::ptr_eq(schema, record.columnar_schema()?)
            || record.schema_values().len() != schema.len()
            || record.overflow().is_some_and(|fields| !fields.is_empty())
        {
            return None;
        }
    }
    Some(schema.as_slice())
}

fn write_query_json<W: std::fmt::Write + ?Sized>(
    result: &RuntimeQueryResult,
    entity_types: &Option<Vec<String>>,
    capabilities: &Option<Vec<String>>,
    schema: Option<&[Arc<str>]>,
    metadata: Option<&QueryEnvelopeMetadata>,
    out: &mut W,
) -> std::fmt::Result {
    use reddb_types::serde_json::{write_quoted_string, write_u64};

    let records = crate::presentation::query_view::filter_query_records(
        &result.result.records,
        entity_types,
        capabilities,
    );

    // Keys emitted in exact BTreeMap alphabetical order:
    // [affected_rows], [bookmark], capability, descriptor, engine, [freshness],
    // mode, [notice], ok, query, [range_trace], record_count, result, selection,
    // statement, [statement_type]
    out.write_str("{")?;
    let mut need_comma = false;
    let write_comma = |out: &mut W, need: &mut bool| -> std::fmt::Result {
        if *need {
            out.write_str(",")?;
        }
        *need = true;
        Ok(())
    };

    if result.affected_rows > 0 {
        write_comma(out, &mut need_comma)?;
        out.write_str("\"affected_rows\":")?;
        write_u64(out, result.affected_rows)?;
    }
    if let Some(bookmark) = result.bookmark.as_deref() {
        write_comma(out, &mut need_comma)?;
        out.write_str("\"bookmark\":")?;
        write_quoted_string(out, bookmark)?;
    }
    write_comma(out, &mut need_comma)?;
    out.write_str("\"capability\":")?;
    write_quoted_string(out, query_mode_capability_from_runtime_result(result))?;

    out.write_str(",\"descriptor\":")?;
    write_descriptor_json(&result.result, &records, schema, out)?;

    out.write_str(",\"engine\":")?;
    write_quoted_string(out, result.engine)?;

    if let Some(freshness) = metadata.and_then(|meta| meta.freshness.as_ref()) {
        out.write_str(",\"freshness\":")?;
        serde_json_to_json_value(freshness.to_json_value()).write_compact_to(out)?;
    }

    out.write_str(",\"mode\":")?;
    write_quoted_string(out, query_mode_name(result.mode))?;

    if let Some(notice) = result.notice.as_deref() {
        out.write_str(",\"notice\":")?;
        write_quoted_string(out, notice)?;
    }

    out.write_str(",\"ok\":true,\"query\":")?;
    write_quoted_string(out, &result.query)?;

    if let Some(range_trace) = metadata.and_then(|meta| meta.range_trace.as_ref()) {
        out.write_str(",\"range_trace\":")?;
        serde_json_to_json_value(range_trace.to_json_value()).write_compact_to(out)?;
    }

    out.write_str(",\"record_count\":")?;
    write_u64(out, records.len() as u64)?;

    out.write_str(",\"result\":")?;
    match rendered_ask(result, &records) {
        Some(ask) => unified_result_json_with_rendered_records(&result.result, vec![ask])
            .write_compact_to(out)?,
        None => write_unified_result_json(&result.result, &records, schema, out)?,
    }

    out.write_str(",\"selection\":")?;
    write_search_selection_json(entity_types, capabilities, out)?;

    out.write_str(",\"statement\":")?;
    write_quoted_string(out, result.statement)?;

    if result.statement_type != "select" {
        out.write_str(",\"statement_type\":")?;
        write_quoted_string(out, result.statement_type)?;
    }

    out.write_str("}")
}

fn serde_json_to_json_value(value: ::serde_json::Value) -> JsonValue {
    match value {
        ::serde_json::Value::Null => JsonValue::Null,
        ::serde_json::Value::Bool(b) => JsonValue::Bool(b),
        ::serde_json::Value::Number(num) => {
            if let Some(i) = num.as_i64() {
                JsonValue::Integer(i)
            } else if let Some(u) = num.as_u64() {
                JsonValue::Decimal(u.to_string())
            } else if let Some(f) = num.as_f64() {
                JsonValue::Number(f)
            } else {
                JsonValue::Decimal(num.to_string())
            }
        }
        ::serde_json::Value::String(s) => JsonValue::String(s),
        ::serde_json::Value::Array(items) => {
            JsonValue::Array(items.into_iter().map(serde_json_to_json_value).collect())
        }
        ::serde_json::Value::Object(entries) => {
            let mut map = Map::new();
            for (key, val) in entries {
                map.insert(key, serde_json_to_json_value(val));
            }
            JsonValue::Object(map)
        }
    }
}

fn write_descriptor_json<W: std::fmt::Write + ?Sized>(
    result: &UnifiedResult,
    records: &[UnifiedRecord],
    schema: Option<&[Arc<str>]>,
    out: &mut W,
) -> std::fmt::Result {
    use reddb_types::serde_json::{write_quoted_string, write_u64};

    let mut rows = 0usize;
    let mut nodes = 0usize;
    let mut edges = 0usize;
    let mut paths = 0usize;
    let mut vector_matches = 0usize;

    for record in records {
        if schema.is_some() || record.iter_fields().next().is_some() {
            rows += 1;
        }
        nodes += record.nodes.len();
        edges += record.edges.len();
        paths += record.paths.len();
        vector_matches += record.vector_results.len();
    }

    let has_table = rows > 0 || !result.columns.is_empty();
    let has_graph = nodes > 0 || edges > 0 || paths > 0;
    let has_vector = vector_matches > 0;

    let result_kind = match (has_table, has_graph, has_vector) {
        (false, false, false) => "empty",
        (true, false, false) => "table",
        (false, true, false) => "graph",
        (false, false, true) => "vector",
        _ => "mixed",
    };

    // Alphabetical keys: columns, counts_by_kind, has_graph, has_metrics,
    // has_queue, has_table, has_timeseries, has_vector, models_present,
    // renderer_hints, result_kind
    out.write_str("{\"columns\":[")?;
    for (idx, name) in result.columns.iter().enumerate() {
        if idx > 0 {
            out.write_str(",")?;
        }
        let (ty, nullable) = match schema {
            Some(names) => match names.iter().rposition(|key| key.as_ref() == name) {
                Some(slot) => infer_values(records.iter().map(|row| row.schema_values().get(slot))),
                None => ("unknown", true),
            },
            None => infer_column_type(name, records),
        };
        out.write_str("{\"name\":")?;
        write_quoted_string(out, name)?;
        out.write_str(",\"nullable\":")?;
        out.write_str(if nullable { "true" } else { "false" })?;
        out.write_str(",\"type\":")?;
        write_quoted_string(out, ty)?;
        out.write_str("}")?;
    }
    out.write_str("],\"counts_by_kind\":{\"edges\":")?;
    write_u64(out, edges as u64)?;
    out.write_str(",\"nodes\":")?;
    write_u64(out, nodes as u64)?;
    out.write_str(",\"paths\":")?;
    write_u64(out, paths as u64)?;
    out.write_str(",\"rows\":")?;
    write_u64(out, rows as u64)?;
    out.write_str(",\"vector_matches\":")?;
    write_u64(out, vector_matches as u64)?;

    out.write_str("},\"has_graph\":")?;
    out.write_str(if has_graph { "true" } else { "false" })?;
    out.write_str(",\"has_metrics\":false,\"has_queue\":false,\"has_table\":")?;
    out.write_str(if has_table { "true" } else { "false" })?;
    out.write_str(",\"has_timeseries\":false,\"has_vector\":")?;
    out.write_str(if has_vector { "true" } else { "false" })?;

    out.write_str(",\"models_present\":[")?;
    let mut need_comma = false;
    for (present, label) in [
        (has_table, "\"table\""),
        (has_graph, "\"graph\""),
        (has_vector, "\"vector\""),
    ] {
        if present {
            if need_comma {
                out.write_str(",")?;
            }
            need_comma = true;
            out.write_str(label)?;
        }
    }

    out.write_str("],\"renderer_hints\":[")?;
    match result_kind {
        "empty" => out.write_str("\"empty\"")?,
        "table" => out.write_str("\"table\"")?,
        "graph" => out.write_str("\"graph\"")?,
        "vector" => out.write_str("\"vector\"")?,
        _ => {
            let mut need_comma = false;
            for (present, label) in [
                (has_graph, "\"graph\""),
                (has_vector, "\"vector\""),
                (has_table, "\"table\""),
            ] {
                if present {
                    if need_comma {
                        out.write_str(",")?;
                    }
                    need_comma = true;
                    out.write_str(label)?;
                }
            }
        }
    }
    out.write_str("],\"result_kind\":")?;
    write_quoted_string(out, result_kind)?;
    out.write_str("}")
}

fn write_unified_result_json<W: std::fmt::Write + ?Sized>(
    result: &UnifiedResult,
    records: &[UnifiedRecord],
    schema: Option<&[Arc<str>]>,
    out: &mut W,
) -> std::fmt::Result {
    use reddb_types::serde_json::write_quoted_string;

    // Alphabetical keys: columns, records, stats
    out.write_str("{\"columns\":[")?;
    for (idx, col) in result.columns.iter().enumerate() {
        if idx > 0 {
            out.write_str(",")?;
        }
        write_quoted_string(out, col)?;
    }

    // Pre-sort and deduplicate column names once per query so each row
    // serializes `values` in BTreeMap order without allocating a map.
    let mut sorted_columns: Vec<&str> = result.columns.iter().map(String::as_str).collect();
    sorted_columns.sort_unstable();
    sorted_columns.dedup();
    let layout =
        schema.map(|names| crate::query_payload_render::RecordLayout::new(names, &sorted_columns));

    out.write_str("],\"records\":[")?;
    for (idx, record) in records.iter().enumerate() {
        if idx > 0 {
            out.write_str(",")?;
        }
        crate::query_payload_render::write_unified_record_json(
            out,
            record,
            &result.columns,
            &sorted_columns,
            layout.as_ref(),
        )?;
    }

    out.write_str("],\"stats\":")?;
    write_query_stats_json(&result.stats, out)?;
    out.write_str("}")
}

fn write_query_stats_json<W: std::fmt::Write + ?Sized>(
    stats: &QueryStats,
    out: &mut W,
) -> std::fmt::Result {
    use reddb_types::serde_json::write_u64;

    if stats.vector.is_some() {
        return query_stats_json(stats).write_compact_to(out);
    }

    // Alphabetical keys: edges_scanned, exec_time_us, nodes_scanned,
    // rows_scanned, segments_pruned, segments_scanned, segments_total
    out.write_str("{\"edges_scanned\":")?;
    write_u64(out, stats.edges_scanned)?;
    out.write_str(",\"exec_time_us\":")?;
    write_u64(out, stats.exec_time_us)?;
    out.write_str(",\"nodes_scanned\":")?;
    write_u64(out, stats.nodes_scanned)?;
    out.write_str(",\"rows_scanned\":")?;
    write_u64(out, stats.rows_scanned)?;
    out.write_str(",\"segments_pruned\":")?;
    write_u64(out, stats.segments_pruned)?;
    out.write_str(",\"segments_scanned\":")?;
    write_u64(out, stats.segments_scanned)?;
    out.write_str(",\"segments_total\":")?;
    write_u64(out, stats.segments_total)?;
    out.write_str("}")
}

fn write_search_selection_json<W: std::fmt::Write + ?Sized>(
    entity_types: &Option<Vec<String>>,
    capabilities: &Option<Vec<String>>,
    out: &mut W,
) -> std::fmt::Result {
    use reddb_types::serde_json::write_quoted_string;

    let entity_types = entity_types.as_ref().filter(|value| !value.is_empty());
    let capabilities = capabilities.as_ref().filter(|value| !value.is_empty());
    let has_filter = entity_types.is_some() || capabilities.is_some();

    // Alphabetical keys: [capabilities], [entity_types], scope
    out.write_str("{")?;
    let mut need_comma = false;
    if let Some(caps) = capabilities {
        out.write_str("\"capabilities\":[")?;
        for (idx, cap) in caps.iter().enumerate() {
            if idx > 0 {
                out.write_str(",")?;
            }
            write_quoted_string(out, cap)?;
        }
        out.write_str("]")?;
        need_comma = true;
    }
    if let Some(types) = entity_types {
        if need_comma {
            out.write_str(",")?;
        }
        out.write_str("\"entity_types\":[")?;
        for (idx, ty) in types.iter().enumerate() {
            if idx > 0 {
                out.write_str(",")?;
            }
            write_quoted_string(out, ty)?;
        }
        out.write_str("]")?;
        need_comma = true;
    }
    if need_comma {
        out.write_str(",")?;
    }
    out.write_str("\"scope\":")?;
    out.write_str(if has_filter {
        "\"filtered\""
    } else {
        "\"any\""
    })?;
    out.write_str("}")
}

/// #737 — additive query-result descriptor metadata.
///
/// Lets Red UI (and any other client) pick a stable renderer for the
/// payload without probing rows. Strictly additive — every other
/// field of the response is unchanged, so legacy clients keep working
/// unmodified.
pub(crate) fn descriptor_json(result: &UnifiedResult, records: &[UnifiedRecord]) -> JsonValue {
    let mut rows = 0usize;
    let mut nodes = 0usize;
    let mut edges = 0usize;
    let mut paths = 0usize;
    let mut vector_matches = 0usize;

    for record in records {
        if record.iter_fields().next().is_some() {
            rows += 1;
        }
        nodes += record.nodes.len();
        edges += record.edges.len();
        paths += record.paths.len();
        vector_matches += record.vector_results.len();
    }

    let has_table = rows > 0 || !result.columns.is_empty();
    let has_graph = nodes > 0 || edges > 0 || paths > 0;
    let has_vector = vector_matches > 0;
    // The query endpoint doesn't return queue / timeseries / metrics
    // result shapes today. Acceptance criterion #3 requires honest
    // false flags here rather than "unknown" — the engine *does* know
    // these shapes are absent because the result envelope has no
    // carrier for them.
    let has_queue = false;
    let has_timeseries = false;
    let has_metrics = false;

    let mut models_present: Vec<&'static str> = Vec::new();
    if has_table {
        models_present.push("table");
    }
    if has_graph {
        models_present.push("graph");
    }
    if has_vector {
        models_present.push("vector");
    }

    let result_kind = match (has_table, has_graph, has_vector) {
        (false, false, false) => "empty",
        (true, false, false) => "table",
        (false, true, false) => "graph",
        (false, false, true) => "vector",
        _ => "mixed",
    };

    // Renderer hints — first entry is the primary renderer, the
    // remainder are fallback renderers the UI can offer as tabs.
    let renderer_hints: Vec<&'static str> = match result_kind {
        "empty" => vec!["empty"],
        "table" => vec!["table"],
        "graph" => vec!["graph"],
        "vector" => vec!["vector"],
        _ => {
            let mut hints = Vec::new();
            if has_graph {
                hints.push("graph");
            }
            if has_vector {
                hints.push("vector");
            }
            if has_table {
                hints.push("table");
            }
            hints
        }
    };

    let mut counts = Map::new();
    counts.insert("rows".to_string(), JsonValue::Number(rows as f64));
    counts.insert("nodes".to_string(), JsonValue::Number(nodes as f64));
    counts.insert("edges".to_string(), JsonValue::Number(edges as f64));
    counts.insert("paths".to_string(), JsonValue::Number(paths as f64));
    counts.insert(
        "vector_matches".to_string(),
        JsonValue::Number(vector_matches as f64),
    );

    let mut object = Map::new();
    object.insert(
        "result_kind".to_string(),
        JsonValue::String(result_kind.to_string()),
    );
    object.insert(
        "models_present".to_string(),
        JsonValue::Array(
            models_present
                .iter()
                .map(|name| JsonValue::String((*name).to_string()))
                .collect(),
        ),
    );
    object.insert(
        "renderer_hints".to_string(),
        JsonValue::Array(
            renderer_hints
                .iter()
                .map(|name| JsonValue::String((*name).to_string()))
                .collect(),
        ),
    );
    object.insert("counts_by_kind".to_string(), JsonValue::Object(counts));
    object.insert("has_table".to_string(), JsonValue::Bool(has_table));
    object.insert("has_graph".to_string(), JsonValue::Bool(has_graph));
    object.insert("has_vector".to_string(), JsonValue::Bool(has_vector));
    object.insert("has_queue".to_string(), JsonValue::Bool(has_queue));
    object.insert(
        "has_timeseries".to_string(),
        JsonValue::Bool(has_timeseries),
    );
    object.insert("has_metrics".to_string(), JsonValue::Bool(has_metrics));
    object.insert(
        "columns".to_string(),
        JsonValue::Array(descriptor_columns_json(&result.columns, records)),
    );

    JsonValue::Object(object)
}

/// Issue #805 / #750 — the descriptor frame emitted FIRST on the
/// `/query/stream` transport. Builds on the additive #737
/// [`descriptor_json`] (so the column/type/renderer metadata is
/// identical to the non-streaming `/query` response a UI already
/// knows) and adds a `schema_fingerprint`: a stable digest over the
/// ordered `(name,type)` column pairs. The fingerprint lets a client
/// detect when a resumed or re-issued stream's column shape diverges
/// from what it initialised its renderer against, without diffing the
/// whole column list. Computed from the already-inferred descriptor
/// columns so it never re-scans records.
pub(crate) fn stream_query_descriptor_json(
    result: &UnifiedResult,
    records: &[UnifiedRecord],
) -> JsonValue {
    let mut descriptor = descriptor_json(result, records);
    if let JsonValue::Object(map) = &mut descriptor {
        let fingerprint = schema_fingerprint(map.get("columns"));
        map.insert(
            "schema_fingerprint".to_string(),
            JsonValue::String(fingerprint),
        );
    }
    descriptor
}

/// Stable digest over the descriptor's ordered `(name,type)` column
/// pairs. Order-sensitive on purpose — two queries projecting the same
/// columns in a different order are different shapes for a column-bound
/// renderer. Returns a 16-byte (32 hex char) SHA-256 prefix.
fn schema_fingerprint(columns: Option<&JsonValue>) -> String {
    let mut material = String::new();
    if let Some(JsonValue::Array(entries)) = columns {
        for entry in entries {
            let name = entry.get("name").and_then(JsonValue::as_str).unwrap_or("");
            let ty = entry.get("type").and_then(JsonValue::as_str).unwrap_or("");
            material.push_str(name);
            material.push('\u{1f}');
            material.push_str(ty);
            material.push('\u{1e}');
        }
    }
    let digest = crate::crypto::sha256::sha256(material.as_bytes());
    crate::utils::to_hex_prefix(&digest, 16)
}

fn descriptor_columns_json(columns: &[String], records: &[UnifiedRecord]) -> Vec<JsonValue> {
    columns
        .iter()
        .map(|name| {
            let mut entry = Map::new();
            entry.insert("name".to_string(), JsonValue::String(name.clone()));
            let (ty, nullable) = infer_column_type(name, records);
            entry.insert("type".to_string(), JsonValue::String(ty.to_string()));
            entry.insert("nullable".to_string(), JsonValue::Bool(nullable));
            JsonValue::Object(entry)
        })
        .collect()
}

/// First non-null value of `column` determines its descriptor type.
/// `nullable=true` when at least one record has the column missing or
/// `Value::Null`. If no record ever carries a non-null value for the
/// column we return `("unknown", true)` — acceptance criterion #3
/// requires a safe unknown rather than a guess.
fn infer_column_type(column: &str, records: &[UnifiedRecord]) -> (&'static str, bool) {
    infer_values(records.iter().map(|record| record.get(column)))
}

fn infer_values<'a>(
    values: impl Iterator<Item = Option<&'a StorageValue>>,
) -> (&'static str, bool) {
    let mut concrete: Option<&'static str> = None;
    let mut nullable = false;
    for value in values {
        match value {
            None => nullable = true,
            Some(StorageValue::Null) => nullable = true,
            Some(value) => {
                if concrete.is_none() {
                    concrete = Some(coarse_type_for(value));
                }
            }
        }
    }
    match concrete {
        Some(ty) => (ty, nullable),
        None => ("unknown", true),
    }
}

/// Map a storage `Value` variant to a coarse JSON-renderer-friendly
/// type tag. Stays intentionally small — UI rendering cares about
/// "is this a number / string / object / vector / reference", not
/// every internal subtype.
fn coarse_type_for(value: &StorageValue) -> &'static str {
    match value {
        StorageValue::Null => "null",
        StorageValue::Boolean(_) => "boolean",
        StorageValue::Integer(_)
        | StorageValue::UnsignedInteger(_)
        | StorageValue::Float(_)
        | StorageValue::Decimal(_)
        | StorageValue::DecimalText(_)
        | StorageValue::BigInt(_)
        | StorageValue::Port(_)
        | StorageValue::Latitude(_)
        | StorageValue::Longitude(_)
        | StorageValue::EnumValue(_) => "number",
        StorageValue::Timestamp(_) | StorageValue::TimestampMs(_) => "timestamp",
        StorageValue::Duration(_) => "duration",
        StorageValue::Date(_) | StorageValue::Time(_) => "string",
        StorageValue::Text(_)
        | StorageValue::Email(_)
        | StorageValue::Url(_)
        | StorageValue::Password(_)
        | StorageValue::AssetCode(_) => "string",
        StorageValue::Uuid(_)
        | StorageValue::IpAddr(_)
        | StorageValue::Ipv4(_)
        | StorageValue::Ipv6(_)
        | StorageValue::MacAddr(_)
        | StorageValue::Cidr(_, _)
        | StorageValue::Subnet(_, _)
        | StorageValue::Country2(_)
        | StorageValue::Country3(_)
        | StorageValue::Lang2(_)
        | StorageValue::Lang5(_)
        | StorageValue::Currency(_)
        | StorageValue::Color(_)
        | StorageValue::ColorAlpha(_)
        | StorageValue::Phone(_)
        | StorageValue::Semver(_) => "string",
        StorageValue::Blob(_) | StorageValue::Secret(_) => "binary",
        StorageValue::Array(_) => "array",
        StorageValue::Json(_) | StorageValue::Money(_) => "object",
        StorageValue::Temperature(_) => "object",
        StorageValue::Cron(_) => "string",
        StorageValue::Vector(_) => "vector",
        StorageValue::NodeRef(_)
        | StorageValue::EdgeRef(_)
        | StorageValue::VectorRef(_, _)
        | StorageValue::RowRef(_, _)
        | StorageValue::KeyRef(_)
        | StorageValue::DocRef(_, _)
        | StorageValue::TableRef(_)
        | StorageValue::PageRef(_) => "reference",
        StorageValue::GeoPoint(_, _) => "object",
    }
}

pub(crate) fn unified_result_json_with_records(
    result: &UnifiedResult,
    records: &[UnifiedRecord],
) -> JsonValue {
    unified_result_json_with_rendered_records(
        result,
        records
            .iter()
            .map(|record| unified_record_json(record, &result.columns))
            .collect(),
    )
}

fn unified_result_json_with_rendered_records(
    result: &UnifiedResult,
    records: Vec<JsonValue>,
) -> JsonValue {
    let mut object = Map::new();
    object.insert(
        "columns".to_string(),
        JsonValue::Array(
            result
                .columns
                .iter()
                .cloned()
                .map(JsonValue::String)
                .collect(),
        ),
    );
    object.insert("records".to_string(), JsonValue::Array(records));
    object.insert("stats".to_string(), query_stats_json(&result.stats));
    JsonValue::Object(object)
}

pub(crate) fn query_stats_json(stats: &QueryStats) -> JsonValue {
    let mut object = Map::new();
    object.insert(
        "nodes_scanned".to_string(),
        JsonValue::Number(stats.nodes_scanned as f64),
    );
    object.insert(
        "edges_scanned".to_string(),
        JsonValue::Number(stats.edges_scanned as f64),
    );
    object.insert(
        "rows_scanned".to_string(),
        JsonValue::Number(stats.rows_scanned as f64),
    );
    object.insert(
        "segments_total".to_string(),
        JsonValue::Number(stats.segments_total as f64),
    );
    object.insert(
        "segments_scanned".to_string(),
        JsonValue::Number(stats.segments_scanned as f64),
    );
    object.insert(
        "segments_pruned".to_string(),
        JsonValue::Number(stats.segments_pruned as f64),
    );
    object.insert(
        "exec_time_us".to_string(),
        JsonValue::Number(stats.exec_time_us as f64),
    );
    if let Some(vector) = &stats.vector {
        let mut metrics = Map::new();
        metrics.insert("operators".into(), vector.operators_json());
        metrics.insert(
            "mode_requested".into(),
            JsonValue::String(vector.mode_requested.clone()),
        );
        metrics.insert(
            "mode_executed".into(),
            JsonValue::String(vector.mode_executed.clone()),
        );
        metrics.insert(
            "fallback_reason".into(),
            vector
                .fallback_reason
                .as_ref()
                .map_or(JsonValue::Null, |reason| JsonValue::String(reason.clone())),
        );

        metrics.insert("cache_hit".to_string(), JsonValue::Bool(vector.cache_hit));
        metrics.insert(
            "access_path".to_string(),
            JsonValue::String(vector.access_path.clone()),
        );
        metrics.insert("index_used".to_string(), JsonValue::Bool(vector.index_used));
        for (name, value) in [
            (
                "approximate_distance_evaluations",
                vector.approximate_distance_evaluations,
            ),
            ("peak_topk_entries", vector.peak_topk_entries),
            ("candidates_examined", vector.candidates_examined),
            ("metadata_rejected", vector.metadata_rejected),
            ("rls_rejected", vector.rls_rejected),
            ("visibility_rejected", vector.visibility_rejected),
            (
                "exact_distance_evaluations",
                vector.exact_distance_evaluations,
            ),
            ("rows_returned", vector.rows_returned),
        ] {
            metrics.insert(
                name.to_string(),
                StorageValue::UnsignedInteger(value).to_json(),
            );
        }
        object.insert("vector".to_string(), JsonValue::Object(metrics));
    }
    JsonValue::Object(object)
}

pub(crate) fn runtime_stats_json(stats: &RuntimeStats) -> JsonValue {
    let mut store = Map::new();
    store.insert(
        "collection_count".to_string(),
        JsonValue::Number(stats.store.collection_count as f64),
    );
    store.insert(
        "total_entities".to_string(),
        crate::presentation::catalog_json::count_json(stats.store.total_entities),
    );
    store.insert(
        "total_memory_bytes".to_string(),
        JsonValue::Number(stats.store.total_memory_bytes as f64),
    );
    store.insert(
        "cross_ref_count".to_string(),
        crate::presentation::catalog_json::count_json(stats.store.cross_ref_count),
    );

    let mut object = Map::new();
    object.insert(
        "active_connections".to_string(),
        JsonValue::Number(stats.active_connections as f64),
    );
    object.insert(
        "idle_connections".to_string(),
        JsonValue::Number(stats.idle_connections as f64),
    );
    object.insert(
        "total_checkouts".to_string(),
        JsonValue::Number(stats.total_checkouts as f64),
    );
    object.insert("paged_mode".to_string(), JsonValue::Bool(stats.paged_mode));
    object.insert(
        "started_at_unix_ms".to_string(),
        JsonValue::Number(stats.started_at_unix_ms as f64),
    );
    object.insert("store".to_string(), JsonValue::Object(store));

    let blob = stats.result_blob_cache;
    let mut result_blob_cache = Map::new();
    result_blob_cache.insert("hits".to_string(), JsonValue::Number(blob.hits() as f64));
    result_blob_cache.insert(
        "misses".to_string(),
        JsonValue::Number(blob.misses() as f64),
    );
    result_blob_cache.insert(
        "expirations".to_string(),
        JsonValue::Number(blob.expirations() as f64),
    );
    result_blob_cache.insert(
        "evictions".to_string(),
        JsonValue::Number(blob.evictions() as f64),
    );
    result_blob_cache.insert(
        "invalidations".to_string(),
        JsonValue::Number(blob.invalidations() as f64),
    );
    result_blob_cache.insert(
        "entries".to_string(),
        JsonValue::Number(blob.entries() as f64),
    );
    result_blob_cache.insert(
        "memory_bytes".to_string(),
        JsonValue::Number(blob.bytes_in_use() as f64),
    );
    result_blob_cache.insert(
        "l2_memory_bytes".to_string(),
        JsonValue::Number(blob.l2_bytes_in_use() as f64),
    );
    result_blob_cache.insert(
        "l2_full_rejections".to_string(),
        JsonValue::Number(blob.l2_full_rejections() as f64),
    );
    object.insert(
        "result_blob_cache".to_string(),
        JsonValue::Object(result_blob_cache),
    );

    let kv = stats.kv;
    let mut kv_object = Map::new();
    kv_object.insert("puts".to_string(), JsonValue::Number(kv.puts as f64));
    kv_object.insert("gets".to_string(), JsonValue::Number(kv.gets as f64));
    kv_object.insert("deletes".to_string(), JsonValue::Number(kv.deletes as f64));
    kv_object.insert("incrs".to_string(), JsonValue::Number(kv.incrs as f64));
    kv_object.insert(
        "cas_success".to_string(),
        JsonValue::Number(kv.cas_success as f64),
    );
    kv_object.insert(
        "cas_conflict".to_string(),
        JsonValue::Number(kv.cas_conflict as f64),
    );
    kv_object.insert(
        "watch_streams_active".to_string(),
        JsonValue::Number(kv.watch_streams_active as f64),
    );
    kv_object.insert(
        "watch_events_emitted".to_string(),
        JsonValue::Number(kv.watch_events_emitted as f64),
    );
    kv_object.insert(
        "watch_drops".to_string(),
        JsonValue::Number(kv.watch_drops as f64),
    );
    object.insert("kv".to_string(), JsonValue::Object(kv_object));

    let mut system = Map::new();
    system.insert(
        "pid".to_string(),
        JsonValue::Number(stats.system.pid as f64),
    );
    system.insert(
        "cpu_cores".to_string(),
        JsonValue::Number(stats.system.cpu_cores as f64),
    );
    system.insert(
        "total_memory_bytes".to_string(),
        JsonValue::Number(stats.system.total_memory_bytes as f64),
    );
    system.insert(
        "available_memory_bytes".to_string(),
        JsonValue::Number(stats.system.available_memory_bytes as f64),
    );
    system.insert("os".to_string(), JsonValue::String(stats.system.os.clone()));
    system.insert(
        "arch".to_string(),
        JsonValue::String(stats.system.arch.clone()),
    );
    system.insert(
        "hostname".to_string(),
        JsonValue::String(stats.system.hostname.clone()),
    );
    object.insert("system".to_string(), JsonValue::Object(system));

    JsonValue::Object(object)
}

fn query_mode_capability_from_runtime_result(result: &RuntimeQueryResult) -> &'static str {
    match result.mode {
        QueryMode::Sql => {
            if result.statement == "join" {
                return "multi";
            }
            // Only a read has a table source. The text of a write can be long.
            if matches!(result.statement_type, "insert" | "update" | "delete") {
                return query_mode_capability(result.mode);
            }
            if query_may_be_universal_or_join(&result.query) && is_any_table_query(&result.query) {
                "multi"
            } else {
                query_mode_capability(result.mode)
            }
        }
        mode => query_mode_capability(mode),
    }
}

/// Fast zero-allocation pre-filter before calling `parse_multi` to detect
/// `QueryExpr::Join` or universal table sources (`any`, `_any`, `all`,
/// `entity`, `universal`, `mixed`, `*`). Eliminates a redundant full SQL
/// lex+parse on every ordinary `SELECT` over HTTP and RedWire.
fn query_may_be_universal_or_join(query: &str) -> bool {
    let bytes = query.as_bytes();
    if bytes.len() < 4 {
        return false;
    }
    // Any Join query contains ASCII case-insensitive `JOIN`.
    if crate::utils::contains_ascii_ci(bytes, b"join") {
        return true;
    }
    // Check tokens immediately following an ASCII case-insensitive `FROM`
    // keyword boundary.
    let is_ident = |b: u8| b.is_ascii_alphanumeric() || b == b'_';
    let mut i = 0usize;
    while i + 4 <= bytes.len() {
        if bytes[i..i + 4].eq_ignore_ascii_case(b"from")
            && (i == 0 || !is_ident(bytes[i - 1]))
            && (i + 4 == bytes.len() || !is_ident(bytes[i + 4]))
        {
            let mut j = i + 4;
            while j < bytes.len() && bytes[j].is_ascii_whitespace() {
                j += 1;
            }
            if j >= bytes.len() {
                break;
            }
            let first = bytes[j];
            // Comment or parenthesized/subquery/quoted source: fall back to parser.
            if first == b'/' || first == b'-' || first == b'(' || first == b'"' || first == b'`' {
                return true;
            }
            if first == b'*' {
                return true;
            }
            let start = j;
            while j < bytes.len() && is_ident(bytes[j]) {
                j += 1;
            }
            if is_universal_table_source(&query[start..j]) {
                return true;
            }
            i = j;
            continue;
        }
        i += 1;
    }
    false
}

fn is_any_table_query(query: &str) -> bool {
    let Ok(expr) = reddb_rql::modes::parse_multi(query) else {
        return false;
    };

    match expr {
        QueryExpr::Table(table) => is_universal_table_source(&table.table),
        QueryExpr::Join(_) => true,
        _ => false,
    }
}

fn is_universal_table_source(table: &str) -> bool {
    is_universal_query_source(table)
}

pub(crate) use crate::query_payload_render::unified_record_json;

#[cfg(test)]
mod descriptor_tests {
    //! #737 — contract tests for the additive query-result descriptor.
    //!
    //! These exercise `descriptor_json` directly against
    //! `UnifiedResult` fixtures so the contract is pinned independent
    //! of the SQL/Gremlin executor stack. The seven shapes the brief
    //! calls out (table-only, document/JSON, graph, vector, queue,
    //! timeseries-or-metrics, mixed multimodel) each get one test.
    use super::*;
    use crate::storage::query::unified::{
        GraphPath, MatchedEdge, MatchedNode, UnifiedRecord, UnifiedResult, VectorSearchResult,
    };
    use reddb_types::types::Value as StorageValue;
    use std::collections::HashMap;
    use std::sync::Arc;

    fn arc_schema(cols: &[&str]) -> Arc<Vec<Arc<str>>> {
        Arc::new(cols.iter().map(|c| Arc::from(*c)).collect())
    }

    fn descriptor(result: &UnifiedResult) -> JsonValue {
        descriptor_json(result, &result.records)
    }

    fn as_kind(d: &JsonValue) -> &str {
        d.get("result_kind").and_then(JsonValue::as_str).unwrap()
    }

    fn as_models(d: &JsonValue) -> Vec<String> {
        d.get("models_present")
            .and_then(JsonValue::as_array)
            .unwrap()
            .iter()
            .map(|v| v.as_str().unwrap().to_string())
            .collect()
    }

    fn as_count(d: &JsonValue, key: &str) -> f64 {
        d.get("counts_by_kind")
            .and_then(|c| c.get(key))
            .and_then(JsonValue::as_f64)
            .unwrap()
    }

    fn as_bool(d: &JsonValue, key: &str) -> bool {
        d.get(key).and_then(JsonValue::as_bool).unwrap()
    }

    #[test]
    fn descriptor_table_only_classifies_table_with_typed_columns() {
        let schema = arc_schema(&["id", "name", "active"]);
        let rec = UnifiedRecord::with_schema(
            schema,
            vec![
                StorageValue::Integer(1),
                StorageValue::Text(Arc::from("alice")),
                StorageValue::Boolean(true),
            ],
        );
        let mut result =
            UnifiedResult::with_columns(vec!["id".into(), "name".into(), "active".into()]);
        result.push(rec);

        let d = descriptor(&result);
        assert_eq!(as_kind(&d), "table");
        assert_eq!(as_models(&d), vec!["table"]);
        assert_eq!(as_count(&d, "rows"), 1.0);
        assert_eq!(as_count(&d, "nodes"), 0.0);
        assert_eq!(as_count(&d, "vector_matches"), 0.0);
        assert!(as_bool(&d, "has_table"));
        assert!(!as_bool(&d, "has_graph"));
        assert!(!as_bool(&d, "has_vector"));
        assert!(!as_bool(&d, "has_queue"));
        assert!(!as_bool(&d, "has_timeseries"));
        assert!(!as_bool(&d, "has_metrics"));

        let cols = d.get("columns").and_then(JsonValue::as_array).unwrap();
        let types: Vec<(&str, &str, bool)> = cols
            .iter()
            .map(|c| {
                (
                    c.get("name").and_then(JsonValue::as_str).unwrap(),
                    c.get("type").and_then(JsonValue::as_str).unwrap(),
                    c.get("nullable").and_then(JsonValue::as_bool).unwrap(),
                )
            })
            .collect();
        assert_eq!(
            types,
            vec![
                ("id", "number", false),
                ("name", "string", false),
                ("active", "boolean", false),
            ]
        );
    }

    #[test]
    fn descriptor_document_json_record_is_a_table_with_object_column() {
        // Document/JSON-shaped responses ride the same UnifiedResult
        // envelope as table responses (one record per document, with
        // a `Json` payload column). The descriptor must still resolve
        // them as `table` rather than guess at a "json" kind.
        let schema = arc_schema(&["id", "payload"]);
        let rec = UnifiedRecord::with_schema(
            schema,
            vec![
                StorageValue::Integer(7),
                StorageValue::Json(b"{\"k\":1}".to_vec()),
            ],
        );
        let mut result = UnifiedResult::with_columns(vec!["id".into(), "payload".into()]);
        result.push(rec);

        let d = descriptor(&result);
        assert_eq!(as_kind(&d), "table");
        let cols = d.get("columns").and_then(JsonValue::as_array).unwrap();
        let payload = cols
            .iter()
            .find(|c| c.get("name").and_then(JsonValue::as_str) == Some("payload"))
            .unwrap();
        assert_eq!(
            payload.get("type").and_then(JsonValue::as_str).unwrap(),
            "object"
        );
    }

    #[test]
    fn descriptor_graph_only_classifies_graph_and_counts_topology() {
        let mut rec = UnifiedRecord::new();
        rec.set_node(
            "n",
            MatchedNode {
                id: "n1".into(),
                label: "n1".into(),
                node_label: "person".into(),
                properties: HashMap::new(),
            },
        );
        rec.set_edge("e", MatchedEdge::from_tuple("n1", "knows", "n2", 1.0));
        rec.paths.push(
            GraphPath::start("n1").extend(MatchedEdge::from_tuple("n1", "knows", "n2", 1.0), "n2"),
        );

        let mut result = UnifiedResult::empty();
        result.push(rec);

        let d = descriptor(&result);
        assert_eq!(as_kind(&d), "graph");
        assert_eq!(as_models(&d), vec!["graph"]);
        assert_eq!(as_count(&d, "nodes"), 1.0);
        assert_eq!(as_count(&d, "edges"), 1.0);
        assert_eq!(as_count(&d, "paths"), 1.0);
        assert_eq!(as_count(&d, "rows"), 0.0);
        assert!(as_bool(&d, "has_graph"));
        assert!(!as_bool(&d, "has_table"));
        assert!(!as_bool(&d, "has_vector"));

        let hints = d
            .get("renderer_hints")
            .and_then(JsonValue::as_array)
            .unwrap();
        assert_eq!(hints[0].as_str(), Some("graph"));
    }

    #[test]
    fn descriptor_vector_only_classifies_vector_and_counts_matches() {
        let mut rec = UnifiedRecord::new();
        rec.vector_results
            .push(VectorSearchResult::new(1, "embeddings", 0.1));
        rec.vector_results
            .push(VectorSearchResult::new(2, "embeddings", 0.2));
        let mut result = UnifiedResult::empty();
        result.push(rec);

        let d = descriptor(&result);
        assert_eq!(as_kind(&d), "vector");
        assert_eq!(as_models(&d), vec!["vector"]);
        assert_eq!(as_count(&d, "vector_matches"), 2.0);
        assert!(as_bool(&d, "has_vector"));
        assert!(!as_bool(&d, "has_graph"));
        assert!(!as_bool(&d, "has_table"));
    }

    #[test]
    fn descriptor_queue_shape_is_absent_from_query_envelope() {
        // The `/query` endpoint can't carry queue payloads — the
        // engine has no `queue_results` slot on UnifiedResult. The
        // descriptor must report this as a known false rather than
        // an unknown, so the UI can confidently hide queue-only
        // renderers when reading query responses.
        let result = UnifiedResult::empty();
        let d = descriptor(&result);
        assert!(!as_bool(&d, "has_queue"));
        assert_eq!(as_kind(&d), "empty");
    }

    #[test]
    fn descriptor_timeseries_metrics_shape_is_absent_from_query_envelope() {
        // Same contract as the queue test: timeseries / metrics
        // shapes have no query-envelope carrier, so they're known
        // absent (not unknown).
        let schema = arc_schema(&["ts", "value"]);
        let rec = UnifiedRecord::with_schema(
            schema,
            vec![
                StorageValue::TimestampMs(1_700_000_000_000),
                StorageValue::Float(42.5),
            ],
        );
        let mut result = UnifiedResult::with_columns(vec!["ts".into(), "value".into()]);
        result.push(rec);

        let d = descriptor(&result);
        // Even though the payload *looks like* timeseries, the
        // query envelope's known-shape flag stays false: we
        // didn't add a typed carrier for it in this slice.
        assert!(!as_bool(&d, "has_timeseries"));
        assert!(!as_bool(&d, "has_metrics"));
        assert_eq!(as_kind(&d), "table");
        let cols = d.get("columns").and_then(JsonValue::as_array).unwrap();
        let ts = cols
            .iter()
            .find(|c| c.get("name").and_then(JsonValue::as_str) == Some("ts"))
            .unwrap();
        assert_eq!(
            ts.get("type").and_then(JsonValue::as_str).unwrap(),
            "timestamp"
        );
    }

    #[test]
    fn descriptor_mixed_multimodel_lists_each_present_model() {
        let schema = arc_schema(&["id"]);
        let mut rec = UnifiedRecord::with_schema(schema, vec![StorageValue::Integer(9)]);
        rec.set_node(
            "n",
            MatchedNode {
                id: "n1".into(),
                label: "n1".into(),
                node_label: "doc".into(),
                properties: HashMap::new(),
            },
        );
        rec.vector_results
            .push(VectorSearchResult::new(11, "embeds", 0.05));

        let mut result = UnifiedResult::with_columns(vec!["id".into()]);
        result.push(rec);

        let d = descriptor(&result);
        assert_eq!(as_kind(&d), "mixed");
        let models = as_models(&d);
        assert!(models.contains(&"table".to_string()));
        assert!(models.contains(&"graph".to_string()));
        assert!(models.contains(&"vector".to_string()));
        assert!(as_bool(&d, "has_table"));
        assert!(as_bool(&d, "has_graph"));
        assert!(as_bool(&d, "has_vector"));

        let hints = d
            .get("renderer_hints")
            .and_then(JsonValue::as_array)
            .unwrap();
        // mixed → at least 2 renderer hints offered to the UI
        assert!(hints.len() >= 2, "expected multiple hints, got {hints:?}");
    }

    #[test]
    fn descriptor_column_with_only_nulls_is_unknown_nullable() {
        // Acceptance criterion #3: safe unknown when the engine
        // can't determine the column type. We never observed a
        // non-null value, so `type=unknown, nullable=true`.
        let schema = arc_schema(&["mystery"]);
        let rec = UnifiedRecord::with_schema(schema, vec![StorageValue::Null]);
        let mut result = UnifiedResult::with_columns(vec!["mystery".into()]);
        result.push(rec);

        let d = descriptor(&result);
        let cols = d.get("columns").and_then(JsonValue::as_array).unwrap();
        let entry = &cols[0];
        assert_eq!(
            entry.get("type").and_then(JsonValue::as_str).unwrap(),
            "unknown"
        );
        assert!(entry.get("nullable").and_then(JsonValue::as_bool).unwrap());
    }

    #[test]
    fn descriptor_preserves_existing_query_response_shape() {
        // Acceptance criterion #2: additive. The base envelope keys
        // that pre-#737 clients rely on must all still be present,
        // and `descriptor` is the only new top-level key.
        use crate::runtime::RuntimeQueryResult;
        use reddb_rql::modes::QueryMode;

        let mut unified = UnifiedResult::with_columns(vec!["x".into()]);
        unified.push(UnifiedRecord::with_schema(
            arc_schema(&["x"]),
            vec![StorageValue::Integer(1)],
        ));

        let runtime_result = RuntimeQueryResult {
            query: "SELECT x FROM t".to_string(),
            mode: QueryMode::Sql,
            statement: "select",
            engine: "test",
            result: unified,
            affected_rows: 0,
            statement_type: "select",
            bookmark: None,
            notice: None,
        };

        let json = runtime_query_json(&runtime_result, &None, &None);
        let obj = json.as_object().unwrap();
        for key in [
            "ok",
            "query",
            "mode",
            "capability",
            "statement",
            "engine",
            "record_count",
            "result",
            "selection",
            "descriptor",
        ] {
            assert!(obj.contains_key(key), "missing key {key} in {obj:?}");
        }
    }

    #[test]
    fn http_query_json_preserves_columnar_and_irregular_records() {
        #[derive(Default)]
        struct Fragments(Vec<String>);
        impl std::fmt::Write for Fragments {
            fn write_str(&mut self, text: &str) -> std::fmt::Result {
                self.0.push(text.to_owned());
                Ok(())
            }
        }

        let check = |result: &RuntimeQueryResult, types: Option<Vec<String>>| {
            let mut expected = Fragments::default();
            write_runtime_query_json(result, &types, &None, &mut expected).unwrap();
            let mut actual = Fragments::default();
            write_http_query_json(result, &types, &None, &mut actual).unwrap();
            assert_eq!(actual.0, expected.0);
            assert!(!actual.0.concat().contains("private"));
        };
        let schema = arc_schema(&["z\"", "rid", "b", "rid", "b", "red_kind", "secret"]);
        let mut result = RuntimeQueryResult::ok_records(
            "SELECT * FROM items".into(),
            ["z\"", "b", "missing", "b", "secret"]
                .map(String::from)
                .into(),
            vec![],
            "select",
        );
        for (kind, value) in [
            ("table", StorageValue::Null),
            ("document", StorageValue::Integer(i64::MAX)),
        ] {
            let mut row = UnifiedRecord::with_schema(
                Arc::clone(&schema),
                vec![
                    StorageValue::Password("private".into()),
                    StorageValue::Integer(1),
                    StorageValue::text("overwritten"),
                    StorageValue::UnsignedInteger(u64::MAX),
                    value,
                    StorageValue::text(kind),
                    StorageValue::Secret(b"private".to_vec()),
                ],
            );
            row.vector_results
                .push(VectorSearchResult::new(7, "items", 0.25));
            result.result.push(row);
        }
        assert!(shared_row_schema(&result.result.records).is_some());
        check(&result, None);
        check(&result, Some(vec!["document".into()]));
        check(&result, Some(vec!["absent".into()]));
        result.result.columns.clear();
        check(&result, None);
        result.result.columns = vec!["b".into(), "rid".into(), "extra".into()];
        result.result.records[1].set("extra", StorageValue::Boolean(true));
        assert!(shared_row_schema(&result.result.records).is_none());
        check(&result, None);
        result.result.records[1] = UnifiedRecord::with_schema(schema, vec![StorageValue::Null]);
        check(&result, None);
        result.result.records[1] = UnifiedRecord::with_schema(
            arc_schema(&["b", "rid"]),
            vec![StorageValue::Float(f64::NAN), StorageValue::Integer(7)],
        );
        check(&result, None);
        result.result.columns.clear();
        let empty = arc_schema(&[]);
        for row in &mut result.result.records {
            *row = UnifiedRecord::with_schema(Arc::clone(&empty), Vec::new());
        }
        check(&result, None);
    }

    #[test]
    fn streaming_runtime_query_json_matches_dom_encoder_byte_for_byte() {
        use crate::runtime::RuntimeQueryResult;
        use reddb_rql::modes::QueryMode;

        // Exercise rich scalar types, special JSON escapes, metadata fields,
        // graph/vector fields, bookmarks, notices, affected_rows, and filters.
        let schema = arc_schema(&["z_text", "a_num", "m_float", "b_null", "rid"]);
        let mut rec1 = UnifiedRecord::with_schema(
            Arc::clone(&schema),
            vec![
                StorageValue::Text(Arc::from("line1\n\"quoted\"\t\\slash\x01ok")),
                StorageValue::Integer(42),
                StorageValue::Float(3.5),
                StorageValue::Null,
                StorageValue::UnsignedInteger(99),
            ],
        );
        rec1.nodes.insert(
            "n1".into(),
            MatchedNode {
                id: "n1".into(),
                label: "Alice".into(),
                node_label: "Person".into(),
                properties: HashMap::new(),
            },
        );
        rec1.vector_results
            .push(VectorSearchResult::new(7, "docs", 0.25));

        let rec2 = UnifiedRecord::with_schema(
            schema,
            vec![
                StorageValue::Text(Arc::from("plain")),
                StorageValue::Integer(i64::MAX),
                StorageValue::Float(f64::NAN),
                StorageValue::Boolean(false),
                StorageValue::UnsignedInteger(100),
            ],
        );

        let mut unified = UnifiedResult::with_columns(vec![
            "z_text".into(),
            "a_num".into(),
            "m_float".into(),
            "b_null".into(),
        ]);
        unified.push(rec1);
        unified.push(rec2);
        unified.stats.rows_scanned = 2;
        unified.stats.exec_time_us = 123;

        let runtime_result = RuntimeQueryResult {
            query: "SELECT z_text, a_num, m_float, b_null FROM items".to_string(),
            mode: QueryMode::Sql,
            statement: "select",
            engine: "unified",
            result: unified,
            affected_rows: 2,
            statement_type: "update",
            bookmark: Some("lsn:42".to_string()),
            notice: Some("ok".to_string()),
        };

        let entity_types = Some(vec!["table".to_string()]);
        let capabilities = None;

        let expected =
            runtime_query_json(&runtime_result, &entity_types, &capabilities).to_string_compact();
        let mut streamed = String::new();
        write_runtime_query_json(&runtime_result, &entity_types, &capabilities, &mut streamed)
            .expect("streamed JSON writes cleanly");
        assert_eq!(streamed, expected);

        // Also test universal table source capability detection.
        let mut empty_any = runtime_result;
        empty_any.query = "SELECT * FROM any LIMIT 5".to_string();
        empty_any.affected_rows = 0;
        empty_any.statement_type = "select";
        empty_any.bookmark = None;
        empty_any.notice = None;
        let expected_any = runtime_query_json(&empty_any, &None, &None).to_string_compact();
        let mut streamed_any = String::new();
        write_runtime_query_json(&empty_any, &None, &None, &mut streamed_any)
            .expect("streamed universal JSON writes cleanly");
        assert_eq!(streamed_any, expected_any);
        assert!(streamed_any.contains("\"capability\":\"multi\""));
    }

    #[test]
    fn query_envelope_metadata_none_and_empty_match_default_byte_for_byte() {
        let mut result = RuntimeQueryResult::ok_records(
            "SELECT id FROM orders".to_string(),
            vec!["id".to_string()],
            vec![vec![("id".to_string(), StorageValue::Integer(7))]],
            "select",
        );
        result.bookmark = Some("rbm2:test".to_string());
        let empty = QueryEnvelopeMetadata::default();

        let base_dom = runtime_query_json(&result, &None, &None).to_string_compact();
        let none_dom =
            runtime_query_json_with_metadata(&result, &None, &None, None).to_string_compact();
        let empty_dom = runtime_query_json_with_metadata(&result, &None, &None, Some(&empty))
            .to_string_compact();

        let mut base_stream = String::new();
        write_runtime_query_json(&result, &None, &None, &mut base_stream).expect("base stream");
        let mut empty_stream = String::new();
        write_runtime_query_json_with_metadata(
            &result,
            &None,
            &None,
            Some(&empty),
            &mut empty_stream,
        )
        .expect("empty metadata stream");
        let mut http_empty_stream = String::new();
        write_http_query_json_with_metadata(
            &result,
            &None,
            &None,
            Some(&empty),
            &mut http_empty_stream,
        )
        .expect("http empty metadata stream");

        assert_eq!(base_dom, none_dom);
        assert_eq!(base_dom, empty_dom);
        assert_eq!(base_dom, base_stream);
        assert_eq!(base_dom, empty_stream);
        assert_eq!(base_dom, http_empty_stream);
        assert!(!base_dom.contains("\"range_trace\""));
        assert!(!base_dom.contains("\"freshness\""));
    }

    #[test]
    fn query_envelope_metadata_serializes_freshness_and_range_trace_deterministically() {
        use crate::cluster::range_trace::{QueryRangeTrace, RangeTouch, RangeTouchKind};
        use crate::cluster::scatter_partial::{
            build_scatter_report, OmittedPartition, RegionFreshnessStatus,
        };
        use std::collections::BTreeMap;

        let result = RuntimeQueryResult::ok_records(
            "SELECT id FROM orders WHERE region = 'eu'".to_string(),
            vec!["id".to_string()],
            vec![vec![("id".to_string(), StorageValue::Integer(1))]],
            "select",
        );

        let mut trace = QueryRangeTrace::new();
        trace.record(RangeTouch {
            collection: "orders".to_string(),
            logical_partition_id: Some("eu:3600".to_string()),
            range_id: u64::MAX,
            owner_id: "eu-1".to_string(),
            ownership_epoch: 5,
            kind: RangeTouchKind::PrunedScan,
        });
        trace.record(RangeTouch {
            collection: "orders".to_string(),
            logical_partition_id: None,
            range_id: 7,
            owner_id: "us-1".to_string(),
            ownership_epoch: 2,
            kind: RangeTouchKind::ScatterRead,
        });

        let mut regions = BTreeMap::new();
        regions.insert(
            "us-east".to_string(),
            RegionFreshnessStatus::Present {
                applied_lsn: 120,
                lag_ms: 4,
                max_event_ts_ns: Some(1_700_000_000_000_000_000),
            },
        );
        let omitted = vec![OmittedPartition {
            collection: "orders".to_string(),
            range_id: 99,
            region: "eu-west".to_string(),
            reason: "region_unreachable".to_string(),
        }];
        let freshness = build_scatter_report(true, 17, regions, omitted)
            .expect("opt-in partial report succeeds");

        let both = QueryEnvelopeMetadata {
            range_trace: Some(trace.clone()),
            freshness: Some(freshness.clone()),
        };

        let expected = runtime_query_json_with_metadata(&result, &None, &None, Some(&both))
            .to_string_compact();
        let mut streamed = String::new();
        write_runtime_query_json_with_metadata(&result, &None, &None, Some(&both), &mut streamed)
            .expect("streamed with metadata");
        let mut http_streamed = String::new();
        write_http_query_json_with_metadata(&result, &None, &None, Some(&both), &mut http_streamed)
            .expect("http streamed with metadata");

        assert_eq!(streamed, expected);
        assert_eq!(http_streamed, expected);

        let engine_pos = expected.find("\"engine\":").expect("engine key");
        let freshness_pos = expected.find("\"freshness\":").expect("freshness key");
        let mode_pos = expected.find("\"mode\":").expect("mode key");
        assert!(engine_pos < freshness_pos && freshness_pos < mode_pos);

        let query_pos = expected.find("\"query\":").expect("query key");
        let trace_pos = expected.find("\"range_trace\":").expect("range_trace key");
        let count_pos = expected
            .find("\"record_count\":")
            .expect("record_count key");
        assert!(query_pos < trace_pos && trace_pos < count_pos);

        assert!(expected.contains("18446744073709551615"));

        let parsed = crate::json::from_str::<JsonValue>(&expected).expect("valid JSON envelope");
        let freshness_obj = parsed
            .get("freshness")
            .and_then(JsonValue::as_object)
            .expect("freshness object");
        assert_eq!(
            freshness_obj
                .get("completeness")
                .and_then(JsonValue::as_str),
            Some("partial")
        );
        assert_eq!(
            freshness_obj
                .get("catalog_version")
                .and_then(JsonValue::as_u64),
            Some(17)
        );
        let eu_region = freshness_obj
            .get("regions")
            .and_then(|v| v.get("eu-west"))
            .and_then(JsonValue::as_object)
            .expect("eu-west region status");
        assert_eq!(
            eu_region.get("status").and_then(JsonValue::as_str),
            Some("missing")
        );
        assert!(!eu_region.contains_key("applied_lsn"));

        let trace_obj = parsed
            .get("range_trace")
            .and_then(JsonValue::as_object)
            .expect("range_trace object");
        assert_eq!(
            trace_obj.get("has_scatter").and_then(JsonValue::as_bool),
            Some(true)
        );
        assert_eq!(
            trace_obj.get("recorded_events").and_then(JsonValue::as_u64),
            Some(2)
        );

        // Verify trace-only and freshness-only also match DOM encoder byte-for-byte.
        for partial_meta in [
            QueryEnvelopeMetadata {
                range_trace: Some(trace),
                freshness: None,
            },
            QueryEnvelopeMetadata {
                range_trace: None,
                freshness: Some(freshness),
            },
        ] {
            let dom = runtime_query_json_with_metadata(&result, &None, &None, Some(&partial_meta))
                .to_string_compact();
            let mut writer_out = String::new();
            write_runtime_query_json_with_metadata(
                &result,
                &None,
                &None,
                Some(&partial_meta),
                &mut writer_out,
            )
            .expect("partial metadata stream");
            assert_eq!(writer_out, dom);
        }
    }
}
