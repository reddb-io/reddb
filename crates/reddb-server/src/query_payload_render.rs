//! Canonical query record/scalar JSON shared by execution budgets and transports.
//! Request selection, descriptors and response envelopes stay in presentation.
use crate::json::{from_slice as json_from_slice, Map, Value as JsonValue};
use crate::storage::query::unified::{
    GraphPath, MatchedEdge, MatchedNode, UnifiedRecord, VectorSearchResult,
};
use reddb_types::Value;
const MAX_JSON_SAFE_INTEGER: i64 = 9_007_199_254_740_991;

pub(crate) fn storage_value_to_json(value: &Value) -> JsonValue {
    match value {
        Value::Null => JsonValue::Null,
        Value::Integer(value)
        | Value::Timestamp(value)
        | Value::Duration(value)
        | Value::TimestampMs(value)
        | Value::BigInt(value) => exact_i64_to_json(*value),
        Value::UnsignedInteger(value) | Value::Phone(value) => exact_u64_to_json(*value),
        Value::Float(value) if value.is_finite() => JsonValue::Number(*value),
        // Canonical query envelopes use the same lossless non-finite tags
        // understood by RedDB drivers. Bare NaN/Infinity are not RFC 8259
        // JSON and cannot be read back by `crate::json::from_slice`.
        Value::Float(value) => non_finite_float_to_json(*value),
        Value::Text(value) => JsonValue::String(value.to_string()),
        Value::Blob(value) => JsonValue::String(hex::encode(value)),
        Value::Boolean(value) => JsonValue::Bool(*value),
        Value::IpAddr(value) => JsonValue::String(value.to_string()),
        Value::MacAddr(value) => JsonValue::String(format_mac(value)),
        Value::Vector(value) => JsonValue::Array(
            value
                .iter()
                .map(|entry| JsonValue::Number(*entry as f64))
                .collect(),
        ),
        Value::Json(value) => storage_json_bytes_to_json(value),
        Value::Uuid(value) => JsonValue::String(hex::encode(value)),
        Value::NodeRef(value)
        | Value::EdgeRef(value)
        | Value::Email(value)
        | Value::Url(value)
        | Value::AssetCode(value)
        | Value::TableRef(value) => JsonValue::String(value.clone()),
        Value::VectorRef(collection, id) | Value::DocRef(collection, id) => {
            JsonValue::Object(Map::from([
                (
                    "collection".to_string(),
                    JsonValue::String(collection.to_string()),
                ),
                ("id".to_string(), exact_u64_to_json(*id)),
            ]))
        }
        Value::RowRef(table, row_id) => JsonValue::Object(Map::from([
            ("table".to_string(), JsonValue::String(table.to_string())),
            ("row_id".to_string(), exact_u64_to_json(*row_id)),
        ])),
        Value::Color([r, g, b]) => JsonValue::String(format!("#{:02X}{:02X}{:02X}", r, g, b)),
        Value::Semver(packed) => JsonValue::String(format!(
            "{}.{}.{}",
            packed / 1_000_000,
            (packed / 1_000) % 1_000,
            packed % 1_000
        )),
        Value::Cidr(ip, prefix) => JsonValue::String(format!("{}/{prefix}", format_ipv4(*ip))),
        Value::Date(days) => JsonValue::Integer(i64::from(*days)),
        Value::Time(ms) => JsonValue::Integer(i64::from(*ms)),
        Value::Decimal(v) => {
            exact_decimal_to_json(reddb_types::Value::Decimal(*v).display_string())
        }
        Value::DecimalText(v) => exact_decimal_to_json(v.clone()),
        Value::EnumValue(i) => JsonValue::Integer(i64::from(*i)),
        Value::Array(elems) => JsonValue::Array(elems.iter().map(storage_value_to_json).collect()),
        Value::Ipv4(ip) => JsonValue::String(format_ipv4(*ip)),
        Value::Ipv6(bytes) => JsonValue::String(format!("{}", std::net::Ipv6Addr::from(*bytes))),
        Value::Subnet(ip, mask) => {
            JsonValue::String(format!("{}/{}", format_ipv4(*ip), mask.leading_ones()))
        }
        Value::Port(p) => JsonValue::Integer(i64::from(*p)),
        Value::Latitude(micro) | Value::Longitude(micro) => {
            JsonValue::Number(*micro as f64 / 1_000_000.0)
        }
        Value::GeoPoint(lat, lon) => JsonValue::String(format!(
            "{:.6},{:.6}",
            *lat as f64 / 1_000_000.0,
            *lon as f64 / 1_000_000.0
        )),
        Value::Country2(c) => JsonValue::String(String::from_utf8_lossy(c).to_string()),
        Value::Country3(c) => JsonValue::String(String::from_utf8_lossy(c).to_string()),
        Value::Lang2(c) => JsonValue::String(String::from_utf8_lossy(c).to_string()),
        Value::Lang5(c) => JsonValue::String(String::from_utf8_lossy(c).to_string()),
        Value::Currency(c) => JsonValue::String(String::from_utf8_lossy(c).to_string()),
        Value::Temperature(_) | Value::Cron(_) => value.to_json(),
        Value::Money(money) => JsonValue::Object(Map::from([
            (
                "asset_code".to_string(),
                JsonValue::String(money.asset_code.clone()),
            ),
            (
                "minor_units".to_string(),
                exact_i64_to_json(money.minor_units),
            ),
            (
                "scale".to_string(),
                exact_i64_to_json(i64::from(money.scale)),
            ),
        ])),
        Value::ColorAlpha([r, g, b, a]) => {
            JsonValue::String(format!("#{:02X}{:02X}{:02X}{:02X}", r, g, b, a))
        }
        Value::KeyRef(pair) => JsonValue::Object(Map::from([
            ("collection".to_string(), JsonValue::String(pair.0.clone())),
            ("key".to_string(), JsonValue::String(pair.1.clone())),
        ])),
        Value::PageRef(page_id) => exact_u64_to_json(u64::from(*page_id)),
        // Secrets and passwords are always masked in JSON output.
        // SELECT decryption (if the vault is unsealed) happens earlier
        // in the query pipeline and replaces Value::Secret with
        // Value::Text before serialization.
        Value::Secret(_) | Value::Password(_) => JsonValue::String("***".to_string()),
    }
}

fn format_ipv4(ip: u32) -> String {
    format!(
        "{}.{}.{}.{}",
        (ip >> 24) & 0xFF,
        (ip >> 16) & 0xFF,
        (ip >> 8) & 0xFF,
        ip & 0xFF
    )
}

pub(crate) fn non_finite_float_to_json(value: f64) -> JsonValue {
    let token = if value.is_nan() {
        "NaN"
    } else if value.is_sign_positive() {
        "Infinity"
    } else {
        "-Infinity"
    };
    single_key_object("$float", JsonValue::String(token.to_string()))
}

pub(crate) fn exact_i64_to_json(value: i64) -> JsonValue {
    if (-MAX_JSON_SAFE_INTEGER..=MAX_JSON_SAFE_INTEGER).contains(&value) {
        JsonValue::Integer(value)
    } else {
        single_key_object("$int", JsonValue::String(value.to_string()))
    }
}

pub(crate) fn exact_u64_to_json(value: u64) -> JsonValue {
    if value <= MAX_JSON_SAFE_INTEGER as u64 {
        JsonValue::Integer(value as i64)
    } else {
        single_key_object("$uint", JsonValue::String(value.to_string()))
    }
}

pub(crate) fn exact_decimal_to_json(value: String) -> JsonValue {
    single_key_object("$decimal", JsonValue::String(value))
}

pub(crate) fn single_key_object(key: &str, value: JsonValue) -> JsonValue {
    JsonValue::Object([(key.to_string(), value)].into_iter().collect())
}

pub(crate) fn storage_json_bytes_to_json(bytes: &[u8]) -> JsonValue {
    // A document body may be stored as the native binary container (PRD-1398);
    // decode it back to JSON for the wire. Plain-JSON bytes fall through.
    if let Some(body) = crate::document_body::decode_container_to_json(bytes) {
        return body;
    }
    json_from_slice::<JsonValue>(bytes).unwrap_or_else(|_| {
        JsonValue::Object(Map::from([
            (
                "code".to_string(),
                JsonValue::String("INVALID_JSON".to_string()),
            ),
            ("hex".to_string(), JsonValue::String(hex::encode(bytes))),
        ]))
    })
}

fn format_mac(bytes: &[u8; 6]) -> String {
    bytes
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect::<Vec<_>>()
        .join(":")
}

pub(crate) fn unified_record_json(record: &UnifiedRecord, columns: &[String]) -> JsonValue {
    let mut object = Map::from([
        (
            "values".to_string(),
            JsonValue::Object(projected_values_json(record, columns)),
        ),
        (
            "nodes".to_string(),
            JsonValue::Object(
                record
                    .nodes
                    .iter()
                    .map(|(k, v)| (k.clone(), matched_node_json(v)))
                    .collect(),
            ),
        ),
        (
            "edges".to_string(),
            JsonValue::Object(
                record
                    .edges
                    .iter()
                    .map(|(k, v)| (k.clone(), matched_edge_json(v)))
                    .collect(),
            ),
        ),
        (
            "paths".to_string(),
            JsonValue::Array(record.paths.iter().map(graph_path_json).collect()),
        ),
        (
            "vector_results".to_string(),
            JsonValue::Array(
                record
                    .vector_results
                    .iter()
                    .map(vector_search_result_json)
                    .collect(),
            ),
        ),
    ]);
    let meta = record_metadata_json(record, columns);
    if !meta.is_empty() {
        object.insert("meta".to_string(), JsonValue::Object(meta));
    }
    JsonValue::Object(object)
}

pub(crate) fn projected_values_json(
    record: &UnifiedRecord,
    columns: &[String],
) -> Map<String, JsonValue> {
    if columns.is_empty() {
        return record
            .iter_fields()
            .map(|(key, value)| (key.to_string(), storage_value_to_json(value)))
            .collect();
    }

    columns
        .iter()
        .filter_map(|column| {
            record
                .get(column)
                .map(|value| (column.clone(), storage_value_to_json(value)))
        })
        .collect()
}

fn record_metadata_json(record: &UnifiedRecord, columns: &[String]) -> Map<String, JsonValue> {
    record
        .iter_fields()
        .filter_map(|(key, value)| {
            let key = key.as_ref();
            if columns.iter().any(|column| column == key) || !is_record_metadata_key(key) {
                return None;
            }
            Some((key.to_string(), storage_value_to_json(value)))
        })
        .collect()
}

fn is_record_metadata_key(key: &str) -> bool {
    matches!(
        key,
        "rid"
            | "rcollection"
            | "collection"
            | "red_collection"
            | "rkind"
            | "kind"
            | "red_kind"
            | "rtenant"
            | "tenant"
            | "rcreated_at"
            | "created_at"
            | "rupdated_at"
            | "updated_at"
            | "row_id"
            | "red_sequence_id"
            | "red_entity_type"
            | "red_capabilities"
    )
}

fn matched_node_json(node: &MatchedNode) -> JsonValue {
    JsonValue::Object(Map::from([
        ("id".to_string(), JsonValue::String(node.id.clone())),
        ("label".to_string(), JsonValue::String(node.label.clone())),
        (
            "node_type".to_string(),
            JsonValue::String(node.node_label.clone()),
        ),
    ]))
}

fn matched_edge_json(edge: &MatchedEdge) -> JsonValue {
    JsonValue::Object(Map::from([
        ("from".to_string(), JsonValue::String(edge.from.clone())),
        ("to".to_string(), JsonValue::String(edge.to.clone())),
        (
            "edge_type".to_string(),
            JsonValue::String(edge.edge_label.clone()),
        ),
        ("weight".to_string(), JsonValue::Number(edge.weight as f64)),
    ]))
}

fn graph_path_json(path: &GraphPath) -> JsonValue {
    JsonValue::Object(Map::from([
        (
            "nodes".to_string(),
            JsonValue::Array(path.nodes.iter().cloned().map(JsonValue::String).collect()),
        ),
        (
            "edges".to_string(),
            JsonValue::Array(path.edges.iter().map(matched_edge_json).collect()),
        ),
        (
            "total_weight".to_string(),
            JsonValue::Number(path.total_weight as f64),
        ),
    ]))
}

fn vector_search_result_json(result: &VectorSearchResult) -> JsonValue {
    let score = 1.0 / (1.0 + result.distance);
    JsonValue::Object(Map::from([
        ("id".to_string(), JsonValue::Number(result.id as f64)),
        ("entity_id".to_string(), JsonValue::Number(result.id as f64)),
        ("rid".to_string(), JsonValue::Number(result.id as f64)),
        (
            "collection".to_string(),
            JsonValue::String(result.collection.clone()),
        ),
        (
            "red_collection".to_string(),
            JsonValue::String(result.collection.clone()),
        ),
        (
            "red_kind".to_string(),
            JsonValue::String("vector".to_string()),
        ),
        (
            "red_entity_type".to_string(),
            JsonValue::String("vector".to_string()),
        ),
        (
            "red_capabilities".to_string(),
            JsonValue::String("vector,similarity,embedding".to_string()),
        ),
        ("_score".to_string(), JsonValue::Number(score as f64)),
        ("final_score".to_string(), JsonValue::Number(score as f64)),
        (
            "distance".to_string(),
            JsonValue::Number(result.distance as f64),
        ),
        (
            "_distance".to_string(),
            JsonValue::Number(result.distance as f64),
        ),
        (
            "vector_distance".to_string(),
            JsonValue::Number(result.distance as f64),
        ),
        (
            "vector".to_string(),
            result.vector.as_ref().map_or(JsonValue::Null, |vector| {
                JsonValue::Array(
                    vector
                        .iter()
                        .map(|v| JsonValue::Number(*v as f64))
                        .collect(),
                )
            }),
        ),
        (
            "metadata".to_string(),
            result
                .metadata
                .as_ref()
                .map_or(JsonValue::Null, |metadata| {
                    JsonValue::Object(
                        metadata
                            .iter()
                            .map(|(k, v)| (k.clone(), storage_value_to_json(v)))
                            .collect(),
                    )
                }),
        ),
        (
            "linked_node".to_string(),
            result
                .linked_node
                .as_ref()
                .map_or(JsonValue::Null, |v| JsonValue::String(v.clone())),
        ),
        (
            "linked_row".to_string(),
            result
                .linked_row
                .as_ref()
                .map_or(JsonValue::Null, |(table, row_id)| {
                    JsonValue::Object(Map::from([
                        ("table".to_string(), JsonValue::String(table.clone())),
                        ("row_id".to_string(), JsonValue::Number(*row_id as f64)),
                    ]))
                }),
        ),
    ]))
}

/// Write a storage [`Value`] directly as canonical compact JSON, matching
/// [`storage_value_to_json`] + `write_compact_to` byte-for-byte while avoiding
/// intermediate `JsonValue` / `BTreeMap` / `String` allocations on hot types.
pub(crate) fn write_storage_value_json<W: std::fmt::Write + ?Sized>(
    out: &mut W,
    value: &Value,
) -> std::fmt::Result {
    use reddb_types::serde_json::{write_i64, write_quoted_string};

    match value {
        Value::Null => out.write_str("null"),
        Value::Boolean(b) => out.write_str(if *b { "true" } else { "false" }),
        Value::Integer(v)
        | Value::Timestamp(v)
        | Value::Duration(v)
        | Value::TimestampMs(v)
        | Value::BigInt(v) => write_exact_i64(out, *v),
        Value::UnsignedInteger(v) | Value::Phone(v) => write_exact_u64(out, *v),
        Value::Date(days) => write_i64(out, i64::from(*days)),
        Value::Time(ms) => write_i64(out, i64::from(*ms)),
        Value::EnumValue(i) => write_i64(out, i64::from(*i)),
        Value::Port(p) => write_i64(out, i64::from(*p)),
        Value::PageRef(p) => write_exact_u64(out, u64::from(*p)),
        Value::Float(v) if v.is_finite() => write_json_f64(out, *v),
        Value::Float(v) => {
            let token = if v.is_nan() {
                "NaN"
            } else if v.is_sign_positive() {
                "Infinity"
            } else {
                "-Infinity"
            };
            out.write_str("{\"$float\":\"")?;
            out.write_str(token)?;
            out.write_str("\"}")
        }
        Value::Text(s) => write_quoted_string(out, s),
        Value::Email(s)
        | Value::Url(s)
        | Value::AssetCode(s)
        | Value::TableRef(s)
        | Value::NodeRef(s)
        | Value::EdgeRef(s) => write_quoted_string(out, s),
        Value::Secret(_) | Value::Password(_) => out.write_str("\"***\""),
        Value::Array(elems) => {
            out.write_str("[")?;
            for (idx, elem) in elems.iter().enumerate() {
                if idx > 0 {
                    out.write_str(",")?;
                }
                write_storage_value_json(out, elem)?;
            }
            out.write_str("]")
        }
        Value::Vector(vals) => {
            out.write_str("[")?;
            for (idx, v) in vals.iter().enumerate() {
                if idx > 0 {
                    out.write_str(",")?;
                }
                write_json_f64(out, f64::from(*v))?;
            }
            out.write_str("]")
        }
        _ => storage_value_to_json(value).write_compact_to(out),
    }
}

#[inline]
fn write_exact_i64<W: std::fmt::Write + ?Sized>(out: &mut W, value: i64) -> std::fmt::Result {
    if (-MAX_JSON_SAFE_INTEGER..=MAX_JSON_SAFE_INTEGER).contains(&value) {
        reddb_types::serde_json::write_i64(out, value)
    } else {
        out.write_str("{\"$int\":\"")?;
        reddb_types::serde_json::write_i64(out, value)?;
        out.write_str("\"}")
    }
}

#[inline]
fn write_exact_u64<W: std::fmt::Write + ?Sized>(out: &mut W, value: u64) -> std::fmt::Result {
    if value <= MAX_JSON_SAFE_INTEGER as u64 {
        reddb_types::serde_json::write_i64(out, value as i64)
    } else {
        out.write_str("{\"$uint\":\"")?;
        reddb_types::serde_json::write_u64(out, value)?;
        out.write_str("\"}")
    }
}

#[inline]
fn write_json_f64<W: std::fmt::Write + ?Sized>(out: &mut W, value: f64) -> std::fmt::Result {
    if value.fract() == 0.0 {
        reddb_types::serde_json::write_i64(out, value as i64)
    } else {
        write!(out, "{value}")
    }
}

fn write_sorted_map_entries<'a, W: std::fmt::Write + ?Sized, V: 'a>(
    out: &mut W,
    entries: impl Iterator<Item = (&'a String, &'a V)>,
    mut to_json: impl FnMut(&V) -> JsonValue,
) -> std::fmt::Result {
    let mut keys: Vec<(&String, &V)> = entries.collect();
    keys.sort_unstable_by(|a, b| a.0.cmp(b.0));
    for (idx, (k, v)) in keys.into_iter().enumerate() {
        if idx > 0 {
            out.write_str(",")?;
        }
        reddb_types::serde_json::write_quoted_string(out, k)?;
        out.write_str(":")?;
        to_json(v).write_compact_to(out)?;
    }
    Ok(())
}

fn write_sorted_dedup_fields<W: std::fmt::Write + ?Sized>(
    out: &mut W,
    mut fields: Vec<(&str, &Value)>,
) -> std::fmt::Result {
    fields.sort_by(|a, b| a.0.cmp(b.0));
    let mut dedup: Vec<(&str, &Value)> = Vec::with_capacity(fields.len());
    for pair in fields {
        if let Some(last) = dedup.last_mut() {
            if last.0 == pair.0 {
                *last = pair;
                continue;
            }
        }
        dedup.push(pair);
    }
    for (idx, (k, v)) in dedup.into_iter().enumerate() {
        if idx > 0 {
            out.write_str(",")?;
        }
        reddb_types::serde_json::write_quoted_string(out, k)?;
        out.write_str(":")?;
        write_storage_value_json(out, v)?;
    }
    Ok(())
}

/// Write a [`UnifiedRecord`] directly as canonical compact JSON matching
/// [`unified_record_json`] byte-for-byte, using pre-sorted column names to
/// avoid building a `BTreeMap` per row.
pub(crate) fn write_unified_record_json<W: std::fmt::Write + ?Sized>(
    out: &mut W,
    record: &UnifiedRecord,
    columns: &[String],
    sorted_columns: &[&str],
) -> std::fmt::Result {
    use reddb_types::serde_json::write_quoted_string;

    // Alphabetical key order: edges, [meta], nodes, paths, values, vector_results
    out.write_str("{\"edges\":{")?;
    if !record.edges.is_empty() {
        write_sorted_map_entries(out, record.edges.iter(), matched_edge_json)?;
    }
    out.write_str("}")?;

    // Optional `meta` (only non-column metadata fields, sorted alphabetically)
    let meta_fields: Vec<(&str, &Value)> = record
        .iter_fields()
        .filter_map(|(key, value)| {
            let k = key.as_ref();
            (is_record_metadata_key(k) && !columns.iter().any(|c| c == k)).then_some((k, value))
        })
        .collect();
    if !meta_fields.is_empty() {
        out.write_str(",\"meta\":{")?;
        write_sorted_dedup_fields(out, meta_fields)?;
        out.write_str("}")?;
    }

    out.write_str(",\"nodes\":{")?;
    if !record.nodes.is_empty() {
        write_sorted_map_entries(out, record.nodes.iter(), matched_node_json)?;
    }
    out.write_str("},\"paths\":[")?;
    for (idx, path) in record.paths.iter().enumerate() {
        if idx > 0 {
            out.write_str(",")?;
        }
        graph_path_json(path).write_compact_to(out)?;
    }
    out.write_str("],\"values\":{")?;
    if columns.is_empty() {
        let fields = record.iter_fields().map(|(k, v)| (k.as_ref(), v)).collect();
        write_sorted_dedup_fields(out, fields)?;
    } else {
        let mut first = true;
        for &col in sorted_columns {
            if let Some(value) = record.get(col) {
                if !first {
                    out.write_str(",")?;
                }
                first = false;
                write_quoted_string(out, col)?;
                out.write_str(":")?;
                write_storage_value_json(out, value)?;
            }
        }
    }
    out.write_str("},\"vector_results\":[")?;
    for (idx, vr) in record.vector_results.iter().enumerate() {
        if idx > 0 {
            out.write_str(",")?;
        }
        vector_search_result_json(vr).write_compact_to(out)?;
    }
    out.write_str("]}")
}
