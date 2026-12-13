use super::{json_map, json_obj};
use crate::json::Value as JsonValue;
use crate::runtime::{RuntimeQueryResult, RuntimeStats};
use crate::storage::query::is_universal_entity_source as is_universal_query_source;
use crate::storage::query::unified::{QueryStats, UnifiedRecord, UnifiedResult};
use reddb_rql::ast::QueryExpr;
use reddb_rql::modes::QueryMode;
use reddb_types::types::Value as StorageValue;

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
    let records = crate::presentation::query_view::filter_query_records(
        &result.result.records,
        entity_types,
        capabilities,
    );
    let rendered_result = if result.statement == "ask" {
        unified_result_json_with_rendered_records(
            &result.result,
            super::query_result::ask_json(&records)
                .into_iter()
                .collect(),
        )
    } else {
        unified_result_json_with_records(&result.result, &records)
    };
    json_obj! {
        "ok": true,
        "query": &result.query,
        "mode": query_mode_name(result.mode),
        "capability": query_mode_capability_from_runtime_result(result),
        "statement": result.statement,
        "engine": result.engine,
        "record_count": records.len(),
        if result.affected_rows > 0 => "affected_rows": result.affected_rows,
        if result.statement_type != "select" => "statement_type": result.statement_type,
        ?"bookmark": result.bookmark.as_deref(),
        ?"notice": result.notice.as_deref(),
        "result": rendered_result,
        "descriptor": descriptor_json(&result.result, &records),
        "selection": crate::presentation::query_view::search_selection_json(entity_types, capabilities),
    }
}

struct DescriptorSummary {
    rows: usize,
    nodes: usize,
    edges: usize,
    paths: usize,
    vector_matches: usize,
    has_table: bool,
    has_graph: bool,
    has_vector: bool,
    result_kind: &'static str,
}

fn summarize_descriptor(result: &UnifiedResult, records: &[UnifiedRecord]) -> DescriptorSummary {
    let (mut rows, mut nodes, mut edges, mut paths, mut vector_matches) = (0, 0, 0, 0, 0);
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
    let result_kind = match (has_table, has_graph, has_vector) {
        (false, false, false) => "empty",
        (true, false, false) => "table",
        (false, true, false) => "graph",
        (false, false, true) => "vector",
        _ => "mixed",
    };
    DescriptorSummary {
        rows,
        nodes,
        edges,
        paths,
        vector_matches,
        has_table,
        has_graph,
        has_vector,
        result_kind,
    }
}

fn write_json_str_array<W: std::fmt::Write + ?Sized>(
    out: &mut W,
    values: &[String],
) -> std::fmt::Result {
    out.write_str("[")?;
    for (idx, value) in values.iter().enumerate() {
        if idx > 0 {
            out.write_str(",")?;
        }
        reddb_types::serde_json::write_quoted_string(out, value)?;
    }
    out.write_str("]")
}

fn write_present_labels<W: std::fmt::Write + ?Sized>(
    out: &mut W,
    flags: &[(bool, &str)],
) -> std::fmt::Result {
    let mut need_comma = false;
    for &(present, label) in flags {
        if present {
            if need_comma {
                out.write_str(",")?;
            }
            need_comma = true;
            out.write_str(label)?;
        }
    }
    Ok(())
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
    use reddb_types::serde_json::{write_quoted_string, write_u64};

    let records = crate::presentation::query_view::filter_query_records(
        &result.result.records,
        entity_types,
        capabilities,
    );

    // Keys emitted in exact BTreeMap alphabetical order:
    // [affected_rows], [bookmark], capability, descriptor, engine, mode,
    // [notice], ok, query, record_count, result, selection, statement, [statement_type]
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
    write_descriptor_json(&result.result, &records, out)?;

    out.write_str(",\"engine\":")?;
    write_quoted_string(out, result.engine)?;

    out.write_str(",\"mode\":")?;
    write_quoted_string(out, query_mode_name(result.mode))?;

    if let Some(notice) = result.notice.as_deref() {
        out.write_str(",\"notice\":")?;
        write_quoted_string(out, notice)?;
    }

    out.write_str(",\"ok\":true,\"query\":")?;
    write_quoted_string(out, &result.query)?;

    out.write_str(",\"record_count\":")?;
    write_u64(out, records.len() as u64)?;

    out.write_str(",\"result\":")?;
    if result.statement == "ask" {
        let rendered: Vec<JsonValue> = super::query_result::ask_json(&records)
            .into_iter()
            .collect();
        unified_result_json_with_rendered_records(&result.result, rendered)
            .write_compact_to(out)?;
    } else {
        write_unified_result_json(&result.result, &records, out)?;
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

fn write_descriptor_json<W: std::fmt::Write + ?Sized>(
    result: &UnifiedResult,
    records: &[UnifiedRecord],
    out: &mut W,
) -> std::fmt::Result {
    use reddb_types::serde_json::{write_quoted_string, write_u64};

    let s = summarize_descriptor(result, records);

    // Alphabetical keys: columns, counts_by_kind, has_graph, has_metrics,
    // has_queue, has_table, has_timeseries, has_vector, models_present,
    // renderer_hints, result_kind
    out.write_str("{\"columns\":[")?;
    for (idx, name) in result.columns.iter().enumerate() {
        if idx > 0 {
            out.write_str(",")?;
        }
        let (ty, nullable) = infer_column_type(name, records);
        out.write_str("{\"name\":")?;
        write_quoted_string(out, name)?;
        out.write_str(",\"nullable\":")?;
        out.write_str(if nullable { "true" } else { "false" })?;
        out.write_str(",\"type\":")?;
        write_quoted_string(out, ty)?;
        out.write_str("}")?;
    }
    out.write_str("],\"counts_by_kind\":{\"edges\":")?;
    write_u64(out, s.edges as u64)?;
    out.write_str(",\"nodes\":")?;
    write_u64(out, s.nodes as u64)?;
    out.write_str(",\"paths\":")?;
    write_u64(out, s.paths as u64)?;
    out.write_str(",\"rows\":")?;
    write_u64(out, s.rows as u64)?;
    out.write_str(",\"vector_matches\":")?;
    write_u64(out, s.vector_matches as u64)?;

    out.write_str("},\"has_graph\":")?;
    out.write_str(if s.has_graph { "true" } else { "false" })?;
    out.write_str(",\"has_metrics\":false,\"has_queue\":false,\"has_table\":")?;
    out.write_str(if s.has_table { "true" } else { "false" })?;
    out.write_str(",\"has_timeseries\":false,\"has_vector\":")?;
    out.write_str(if s.has_vector { "true" } else { "false" })?;

    out.write_str(",\"models_present\":[")?;
    write_present_labels(
        out,
        &[
            (s.has_table, "\"table\""),
            (s.has_graph, "\"graph\""),
            (s.has_vector, "\"vector\""),
        ],
    )?;

    out.write_str("],\"renderer_hints\":[")?;
    match s.result_kind {
        "empty" => out.write_str("\"empty\"")?,
        "table" => out.write_str("\"table\"")?,
        "graph" => out.write_str("\"graph\"")?,
        "vector" => out.write_str("\"vector\"")?,
        _ => write_present_labels(
            out,
            &[
                (s.has_graph, "\"graph\""),
                (s.has_vector, "\"vector\""),
                (s.has_table, "\"table\""),
            ],
        )?,
    }
    out.write_str("],\"result_kind\":")?;
    write_quoted_string(out, s.result_kind)?;
    out.write_str("}")
}

fn write_unified_result_json<W: std::fmt::Write + ?Sized>(
    result: &UnifiedResult,
    records: &[UnifiedRecord],
    out: &mut W,
) -> std::fmt::Result {
    // Alphabetical keys: columns, records, stats
    out.write_str("{\"columns\":")?;
    write_json_str_array(out, &result.columns)?;

    // Pre-sort and deduplicate column names once per query so each row
    // serializes `values` in BTreeMap order without allocating a map.
    let mut sorted_columns: Vec<&str> = result.columns.iter().map(String::as_str).collect();
    sorted_columns.sort_unstable();
    sorted_columns.dedup();

    out.write_str(",\"records\":[")?;
    for (idx, record) in records.iter().enumerate() {
        if idx > 0 {
            out.write_str(",")?;
        }
        crate::query_payload_render::write_unified_record_json(
            out,
            record,
            &result.columns,
            &sorted_columns,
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
    write_u64(out, stats.edges_scanned as u64)?;
    out.write_str(",\"exec_time_us\":")?;
    write_u64(out, stats.exec_time_us)?;
    out.write_str(",\"nodes_scanned\":")?;
    write_u64(out, stats.nodes_scanned as u64)?;
    out.write_str(",\"rows_scanned\":")?;
    write_u64(out, stats.rows_scanned as u64)?;
    out.write_str(",\"segments_pruned\":")?;
    write_u64(out, stats.segments_pruned as u64)?;
    out.write_str(",\"segments_scanned\":")?;
    write_u64(out, stats.segments_scanned as u64)?;
    out.write_str(",\"segments_total\":")?;
    write_u64(out, stats.segments_total as u64)?;
    out.write_str("}")
}

fn write_search_selection_json<W: std::fmt::Write + ?Sized>(
    entity_types: &Option<Vec<String>>,
    capabilities: &Option<Vec<String>>,
    out: &mut W,
) -> std::fmt::Result {
    let entity_types = entity_types.as_ref().filter(|value| !value.is_empty());
    let capabilities = capabilities.as_ref().filter(|value| !value.is_empty());
    let has_filter = entity_types.is_some() || capabilities.is_some();

    // Alphabetical keys: [capabilities], [entity_types], scope
    out.write_str("{")?;
    let mut need_comma = false;
    if let Some(caps) = capabilities {
        out.write_str("\"capabilities\":")?;
        write_json_str_array(out, caps)?;
        need_comma = true;
    }
    if let Some(types) = entity_types {
        if need_comma {
            out.write_str(",")?;
        }
        out.write_str("\"entity_types\":")?;
        write_json_str_array(out, types)?;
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
    let s = summarize_descriptor(result, records);
    let models_present: Vec<&'static str> = [
        (s.has_table, "table"),
        (s.has_graph, "graph"),
        (s.has_vector, "vector"),
    ]
    .into_iter()
    .filter_map(|(present, label)| present.then_some(label))
    .collect();

    // Renderer hints — first entry is the primary renderer, the
    // remainder are fallback renderers the UI can offer as tabs.
    let renderer_hints: Vec<&'static str> = match s.result_kind {
        "empty" => vec!["empty"],
        "table" => vec!["table"],
        "graph" => vec!["graph"],
        "vector" => vec!["vector"],
        _ => [
            (s.has_graph, "graph"),
            (s.has_vector, "vector"),
            (s.has_table, "table"),
        ]
        .into_iter()
        .filter_map(|(present, label)| present.then_some(label))
        .collect(),
    };

    // The query endpoint doesn't return queue / timeseries / metrics
    // result shapes today — report honest false flags rather than "unknown".
    json_obj! {
        "result_kind": s.result_kind,
        "models_present": models_present,
        "renderer_hints": renderer_hints,
        "counts_by_kind": json_obj! {
            "rows": s.rows,
            "nodes": s.nodes,
            "edges": s.edges,
            "paths": s.paths,
            "vector_matches": s.vector_matches,
        },
        "has_table": s.has_table,
        "has_graph": s.has_graph,
        "has_vector": s.has_vector,
        "has_queue": false,
        "has_timeseries": false,
        "has_metrics": false,
        "columns": descriptor_columns_json(&result.columns, records),
    }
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
            let (ty, nullable) = infer_column_type(name, records);
            json_obj! {
                "name": name,
                "type": ty,
                "nullable": nullable,
            }
        })
        .collect()
}

/// First non-null value of `column` determines its descriptor type.
/// `nullable=true` when at least one record has the column missing or
/// `Value::Null`. If no record ever carries a non-null value for the
/// column we return `("unknown", true)` — acceptance criterion #3
/// requires a safe unknown rather than a guess.
fn infer_column_type(column: &str, records: &[UnifiedRecord]) -> (&'static str, bool) {
    let mut concrete: Option<&'static str> = None;
    let mut nullable = false;
    for record in records {
        match record.get(column) {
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
    json_obj! {
        "columns": &result.columns,
        "records": records,
        "stats": query_stats_json(&result.stats),
    }
}

pub(crate) fn query_stats_json(stats: &QueryStats) -> JsonValue {
    let vector = stats.vector.as_ref().map(|vector| {
        let mut metrics = json_map! {
            "operators": vector.operators_json(),
            "mode_requested": &vector.mode_requested,
            "mode_executed": &vector.mode_executed,
            "fallback_reason": &vector.fallback_reason,
            "cache_hit": vector.cache_hit,
            "access_path": &vector.access_path,
            "index_used": vector.index_used,
        };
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
        metrics
    });
    json_obj! {
        "nodes_scanned": stats.nodes_scanned,
        "edges_scanned": stats.edges_scanned,
        "rows_scanned": stats.rows_scanned,
        "segments_total": stats.segments_total,
        "segments_scanned": stats.segments_scanned,
        "segments_pruned": stats.segments_pruned,
        "exec_time_us": stats.exec_time_us,
        ?"vector": vector,
    }
}

pub(crate) fn runtime_stats_json(stats: &RuntimeStats) -> JsonValue {
    let blob = stats.result_blob_cache;
    let kv = stats.kv;
    json_obj! {
        "active_connections": stats.active_connections,
        "idle_connections": stats.idle_connections,
        "total_checkouts": stats.total_checkouts,
        "paged_mode": stats.paged_mode,
        "started_at_unix_ms": stats.started_at_unix_ms,
        "store": json_obj! {
            "collection_count": stats.store.collection_count,
            "total_entities": stats.store.total_entities,
            "total_memory_bytes": stats.store.total_memory_bytes,
            "cross_ref_count": stats.store.cross_ref_count,
        },
        "result_blob_cache": json_obj! {
            "hits": blob.hits(),
            "misses": blob.misses(),
            "expirations": blob.expirations(),
            "evictions": blob.evictions(),
            "invalidations": blob.invalidations(),
            "entries": blob.entries(),
            "memory_bytes": blob.bytes_in_use(),
            "l2_memory_bytes": blob.l2_bytes_in_use(),
            "l2_full_rejections": blob.l2_full_rejections(),
        },
        "kv": json_obj! {
            "puts": kv.puts,
            "gets": kv.gets,
            "deletes": kv.deletes,
            "incrs": kv.incrs,
            "cas_success": kv.cas_success,
            "cas_conflict": kv.cas_conflict,
            "watch_streams_active": kv.watch_streams_active,
            "watch_events_emitted": kv.watch_events_emitted,
            "watch_drops": kv.watch_drops,
        },
        "system": json_obj! {
            "pid": stats.system.pid,
            "cpu_cores": stats.system.cpu_cores,
            "total_memory_bytes": stats.system.total_memory_bytes,
            "available_memory_bytes": stats.system.available_memory_bytes,
            "os": &stats.system.os,
            "arch": &stats.system.arch,
            "hostname": &stats.system.hostname,
        },
    }
}

fn query_mode_capability_from_runtime_result(result: &RuntimeQueryResult) -> &'static str {
    match result.mode {
        QueryMode::Sql => {
            if result.statement == "join" {
                return "multi";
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
    if bytes.windows(4).any(|w| w.eq_ignore_ascii_case(b"join")) {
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

    fn table_result(cols: &[&str], values: Vec<StorageValue>) -> UnifiedResult {
        let mut result =
            UnifiedResult::with_columns(cols.iter().map(|c| (*c).to_string()).collect());
        result.push(UnifiedRecord::with_schema(arc_schema(cols), values));
        result
    }

    fn matched_node(id: &str, label: &str, node_label: &str) -> MatchedNode {
        MatchedNode {
            id: id.into(),
            label: label.into(),
            node_label: node_label.into(),
            properties: HashMap::new(),
        }
    }

    fn descriptor(result: &UnifiedResult) -> JsonValue {
        descriptor_json(result, &result.records)
    }

    fn as_kind(d: &JsonValue) -> &str {
        d["result_kind"].as_str().unwrap()
    }

    fn as_models(d: &JsonValue) -> Vec<String> {
        d["models_present"]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| v.as_str().unwrap().to_string())
            .collect()
    }

    fn as_count(d: &JsonValue, key: &str) -> f64 {
        d["counts_by_kind"][key].as_f64().unwrap()
    }

    fn as_bool(d: &JsonValue, key: &str) -> bool {
        d[key].as_bool().unwrap()
    }

    fn col_type<'a>(d: &'a JsonValue, name: &str) -> &'a str {
        d["columns"]
            .as_array()
            .unwrap()
            .iter()
            .find(|c| c["name"].as_str() == Some(name))
            .unwrap()["type"]
            .as_str()
            .unwrap()
    }

    #[test]
    fn descriptor_table_only_classifies_table_with_typed_columns() {
        let result = table_result(
            &["id", "name", "active"],
            vec![
                StorageValue::Integer(1),
                StorageValue::Text(Arc::from("alice")),
                StorageValue::Boolean(true),
            ],
        );

        let d = descriptor(&result);
        assert_eq!(as_kind(&d), "table");
        assert_eq!(as_models(&d), vec!["table"]);
        assert_eq!(as_count(&d, "rows"), 1.0);
        assert_eq!(as_count(&d, "nodes"), 0.0);
        assert_eq!(as_count(&d, "vector_matches"), 0.0);
        assert!(as_bool(&d, "has_table"));
        for flag in [
            "has_graph",
            "has_vector",
            "has_queue",
            "has_timeseries",
            "has_metrics",
        ] {
            assert!(!as_bool(&d, flag), "{flag}");
        }

        let types: Vec<(&str, &str, bool)> = d["columns"]
            .as_array()
            .unwrap()
            .iter()
            .map(|c| {
                (
                    c["name"].as_str().unwrap(),
                    c["type"].as_str().unwrap(),
                    c["nullable"].as_bool().unwrap(),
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
        let result = table_result(
            &["id", "payload"],
            vec![
                StorageValue::Integer(7),
                StorageValue::Json(b"{\"k\":1}".to_vec()),
            ],
        );

        let d = descriptor(&result);
        assert_eq!(as_kind(&d), "table");
        assert_eq!(col_type(&d, "payload"), "object");
    }

    #[test]
    fn descriptor_graph_only_classifies_graph_and_counts_topology() {
        let mut rec = UnifiedRecord::new();
        rec.set_node("n", matched_node("n1", "n1", "person"));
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
        assert_eq!(
            d["renderer_hints"].as_array().unwrap()[0].as_str(),
            Some("graph")
        );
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
        let d = descriptor(&UnifiedResult::empty());
        assert!(!as_bool(&d, "has_queue"));
        assert_eq!(as_kind(&d), "empty");
    }

    #[test]
    fn descriptor_timeseries_metrics_shape_is_absent_from_query_envelope() {
        let result = table_result(
            &["ts", "value"],
            vec![
                StorageValue::TimestampMs(1_700_000_000_000),
                StorageValue::Float(42.5),
            ],
        );

        let d = descriptor(&result);
        assert!(!as_bool(&d, "has_timeseries"));
        assert!(!as_bool(&d, "has_metrics"));
        assert_eq!(as_kind(&d), "table");
        assert_eq!(col_type(&d, "ts"), "timestamp");
    }

    #[test]
    fn descriptor_mixed_multimodel_lists_each_present_model() {
        let mut rec =
            UnifiedRecord::with_schema(arc_schema(&["id"]), vec![StorageValue::Integer(9)]);
        rec.set_node("n", matched_node("n1", "n1", "doc"));
        rec.vector_results
            .push(VectorSearchResult::new(11, "embeds", 0.05));

        let mut result = UnifiedResult::with_columns(vec!["id".into()]);
        result.push(rec);

        let d = descriptor(&result);
        assert_eq!(as_kind(&d), "mixed");
        let models = as_models(&d);
        for expected in ["table", "graph", "vector"] {
            assert!(models.contains(&expected.to_string()));
        }
        assert!(as_bool(&d, "has_table"));
        assert!(as_bool(&d, "has_graph"));
        assert!(as_bool(&d, "has_vector"));

        let hints = d["renderer_hints"].as_array().unwrap();
        assert!(hints.len() >= 2, "expected multiple hints, got {hints:?}");
    }

    #[test]
    fn descriptor_column_with_only_nulls_is_unknown_nullable() {
        let result = table_result(&["mystery"], vec![StorageValue::Null]);
        let d = descriptor(&result);
        let entry = &d["columns"].as_array().unwrap()[0];
        assert_eq!(entry["type"].as_str(), Some("unknown"));
        assert_eq!(entry["nullable"].as_bool(), Some(true));
    }

    #[test]
    fn descriptor_preserves_existing_query_response_shape() {
        let runtime_result = RuntimeQueryResult {
            query: "SELECT x FROM t".to_string(),
            mode: QueryMode::Sql,
            statement: "select",
            engine: "test",
            result: table_result(&["x"], vec![StorageValue::Integer(1)]),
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
    fn streaming_runtime_query_json_matches_dom_encoder_byte_for_byte() {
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
        rec1.nodes
            .insert("n1".into(), matched_node("n1", "Alice", "Person"));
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
        let expected =
            runtime_query_json(&runtime_result, &entity_types, &None).to_string_compact();
        let mut streamed = String::new();
        write_runtime_query_json(&runtime_result, &entity_types, &None, &mut streamed)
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
}
