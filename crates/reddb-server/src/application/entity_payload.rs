use crate::application::entity::{
    json_to_metadata_value, json_to_storage_value, CreateEdgeInput, CreateNodeEmbeddingInput,
    CreateNodeGraphLinkInput, CreateNodeInput, CreateNodeTableLinkInput, CreateRowInput,
    CreateVectorInput,
};
use crate::application::patch_payload::refuse_unknown_names;
use crate::application::ttl_payload::{
    parse_top_level_ttl_metadata_entries, INTERNAL_EXPIRES_AT_KEY, INTERNAL_TTL_MILLIS_KEY,
    INTERNAL_TTL_SECONDS_KEY,
};
use crate::json::{Map, Value as JsonValue};
use crate::runtime::query_request::ParamValue;
use crate::storage::unified::devx::refs::{NodeRef, TableRef, VectorRef};
use crate::storage::unified::MetadataValue;
use crate::storage::EntityId;
use crate::{RedDBError, RedDBResult};
use reddb_types::Value;

const TREE_CHILD_EDGE_LABEL: &str = "TREE_CHILD";
const TREE_METADATA_PREFIX: &str = "red.tree.";

/// Everything that can stand beside `fields` in the payload of a row.
const ROW_ENVELOPE_KEYS: [&str; 9] = [
    "fields",
    "metadata",
    "links",
    "ttl",
    "ttl_ms",
    "expires_at",
    INTERNAL_TTL_SECONDS_KEY,
    INTERNAL_TTL_MILLIS_KEY,
    INTERNAL_EXPIRES_AT_KEY,
];

/// A row as the client libraries send it: `{"fields": {...}}`, or only the columns.
///
/// A flat row can have columns such as `ttl` or `metadata`. They stay columns, as over
/// RedWire. An object named `fields` always holds the row.
pub(crate) fn parse_client_row_input(
    collection: String,
    payload: &JsonValue,
) -> RedDBResult<CreateRowInput> {
    match payload.as_object() {
        Some(row)
            if !matches!(row.get("fields"), Some(JsonValue::Object(_)))
                && row
                    .keys()
                    .any(|key| !ROW_ENVELOPE_KEYS.contains(&key.as_str())) =>
        {
            Ok(CreateRowInput {
                collection,
                fields: row_values(row)?,
                metadata: Vec::new(),
                node_links: Vec::new(),
                vector_links: Vec::new(),
            })
        }
        _ => parse_create_row_input(collection, payload),
    }
}

/// `value` of `{"key": ..., "value": ..., "tags": [...]}`. HTTP and gRPC both
/// read it here, so they store the same.
pub(crate) fn parse_kv_value(payload: &JsonValue) -> RedDBResult<Value> {
    match payload.get("value") {
        None => Ok(Value::Null),
        // More digits than a whole number or a float can hold.
        Some(JsonValue::Decimal(digits)) => Ok(Value::Json(digits.clone().into_bytes())),
        Some(value) => json_to_storage_value(value),
    }
}

pub(crate) fn json_string_array_field(
    payload: &JsonValue,
    field: &str,
) -> Result<Vec<String>, String> {
    match payload.get(field) {
        None | Some(JsonValue::Null) => Ok(Vec::new()),
        Some(JsonValue::Array(values)) => values
            .iter()
            .map(|value| {
                value
                    .as_str()
                    .map(ToOwned::to_owned)
                    .ok_or_else(|| format!("field '{field}' must be an array of strings"))
            })
            .collect(),
        _ => Err(format!("field '{field}' must be an array of strings")),
    }
}

fn row_values(row: &Map<String, JsonValue>) -> RedDBResult<Vec<(String, Value)>> {
    row.iter()
        .map(|(key, value)| Ok((key.clone(), row_value(value)?)))
        .collect()
}

/// The clients write values that JSON doesn't have as `{"$int": "..."}`, `{"$bytes": "..."}`
/// and so on.
fn row_value(value: &JsonValue) -> RedDBResult<Value> {
    match value {
        JsonValue::Object(object)
            if object.len() == 1 && object.keys().all(|key| key.starts_with('$')) =>
        {
            Ok(Value::from(ParamValue::decode_json_lossy(value)))
        }
        _ => json_to_storage_value(value),
    }
}

pub(crate) fn parse_create_row_input(
    collection: String,
    payload: &JsonValue,
) -> RedDBResult<CreateRowInput> {
    let fields = payload
        .get("fields")
        .and_then(JsonValue::as_object)
        .ok_or_else(|| {
            RedDBError::Query(
                "row create payload must contain an object field named 'fields'".to_string(),
            )
        })
        .and_then(row_values)?;
    refuse_unknown_names(
        payload,
        &["fields", "metadata", "links"],
        "write the columns under 'fields'",
    )?;
    let metadata = parse_metadata_entries(payload)?;
    let mut node_links = Vec::new();
    let mut vector_links = Vec::new();

    if let Some(links) = payload.get("links").and_then(JsonValue::as_object) {
        if let Some(nodes) = links.get("nodes").and_then(JsonValue::as_array) {
            for node in nodes {
                let (target_collection, id) = parse_collection_entity_ref(node, "row node link")?;
                node_links.push(NodeRef::new(target_collection, EntityId::new(id)));
            }
        }
        if let Some(vectors) = links.get("vectors").and_then(JsonValue::as_array) {
            for vector in vectors {
                let (target_collection, id) =
                    parse_collection_entity_ref(vector, "row vector link")?;
                vector_links.push(VectorRef::new(target_collection, EntityId::new(id)));
            }
        }
    }

    Ok(CreateRowInput {
        collection,
        fields,
        metadata,
        node_links,
        vector_links,
    })
}

pub(crate) fn parse_create_node_input(
    collection: String,
    payload: &JsonValue,
) -> RedDBResult<CreateNodeInput> {
    let label = payload
        .get("label")
        .and_then(JsonValue::as_str)
        .ok_or_else(|| {
            RedDBError::Query("payload must contain a string field named 'label'".to_string())
        })?;
    refuse_unknown_names(
        payload,
        &[
            "label",
            "node_type",
            "properties",
            "fields",
            "metadata",
            "embeddings",
            "links",
        ],
        "write your own values under 'properties'",
    )?;
    let properties = parse_optional_value_map(payload, &["properties", "fields"])?;
    let metadata = parse_metadata_entries(payload)?;
    let embeddings = parse_node_embeddings(payload)?;
    let mut table_links = Vec::new();
    let mut node_links = Vec::new();

    if let Some(links) = payload.get("links").and_then(JsonValue::as_object) {
        if let Some(tables) = links.get("tables").and_then(JsonValue::as_array) {
            for table in tables {
                let object = table
                    .as_object()
                    .ok_or_else(|| RedDBError::Query("table links must be objects".to_string()))?;
                let key = object
                    .get("key")
                    .and_then(JsonValue::as_str)
                    .ok_or_else(|| RedDBError::Query("table links require 'key'".to_string()))?;
                let table_name = object
                    .get("table")
                    .and_then(JsonValue::as_str)
                    .ok_or_else(|| RedDBError::Query("table links require 'table'".to_string()))?;
                let row_id = parse_required_u64_field(object, "row_id", "table links")?;
                table_links.push(CreateNodeTableLinkInput {
                    key: key.to_string(),
                    table: TableRef::new(table_name, row_id),
                });
            }
        }
        if let Some(nodes) = links.get("nodes").and_then(JsonValue::as_array) {
            for node in nodes {
                let object = node
                    .as_object()
                    .ok_or_else(|| RedDBError::Query("node links must be objects".to_string()))?;
                let target = parse_required_u64_field(object, "id", "node links")?;
                let edge_label = object
                    .get("edge_label")
                    .and_then(JsonValue::as_str)
                    .unwrap_or("RELATED_TO");
                ensure_non_tree_structural_edge_label(edge_label)?;
                let weight = object
                    .get("weight")
                    .and_then(JsonValue::as_f64)
                    .unwrap_or(1.0);
                node_links.push(CreateNodeGraphLinkInput {
                    target: EntityId::new(target),
                    edge_label: edge_label.to_string(),
                    weight: weight as f32,
                });
            }
        }
    }

    Ok(CreateNodeInput {
        collection,
        label: label.to_string(),
        node_type: payload
            .get("node_type")
            .map(|value| {
                value
                    .as_str()
                    .map(str::to_string)
                    .ok_or_else(|| RedDBError::Query("node_type must be one text value".into()))
            })
            .transpose()?,
        properties,
        metadata,
        embeddings,
        table_links,
        node_links,
    })
}

pub(crate) fn parse_create_edge_input(
    collection: String,
    payload: &JsonValue,
) -> RedDBResult<CreateEdgeInput> {
    let label = payload
        .get("label")
        .and_then(JsonValue::as_str)
        .ok_or_else(|| {
            RedDBError::Query("payload must contain a string field named 'label'".to_string())
        })?;
    ensure_non_tree_structural_edge_label(label)?;
    let from = parse_required_u64_json(payload, "from", "edge create payload")?;
    let to = parse_required_u64_json(payload, "to", "edge create payload")?;
    refuse_unknown_names(
        payload,
        &[
            "label",
            "from",
            "to",
            "weight",
            "properties",
            "fields",
            "metadata",
        ],
        "write your own values under 'properties'",
    )?;

    Ok(CreateEdgeInput {
        collection,
        label: label.to_string(),
        from: EntityId::new(from),
        to: EntityId::new(to),
        weight: payload
            .get("weight")
            .and_then(JsonValue::as_f64)
            .map(|value| value as f32),
        properties: parse_optional_value_map(payload, &["properties", "fields"])?,
        metadata: parse_metadata_entries(payload)?,
    })
}

pub(crate) fn parse_create_vector_input(
    collection: String,
    payload: &JsonValue,
) -> RedDBResult<CreateVectorInput> {
    let dense = parse_required_f32_array(payload, "dense", "vector create payload")?;
    refuse_unknown_names(
        payload,
        &["dense", "content", "metadata", "link"],
        "write your own values under 'metadata'",
    )?;
    let metadata = parse_metadata_entries(payload)?;
    let mut link_row = None;
    let mut link_node = None;

    if let Some(link) = payload.get("link").and_then(JsonValue::as_object) {
        if let Some(row) = link.get("row") {
            let object = row.as_object().ok_or_else(|| {
                RedDBError::Query("vector row link must be an object".to_string())
            })?;
            let table = object
                .get("table")
                .and_then(JsonValue::as_str)
                .ok_or_else(|| RedDBError::Query("vector row link requires 'table'".to_string()))?;
            let row_id = parse_required_u64_field(object, "row_id", "vector row link")?;
            link_row = Some(TableRef::new(table, row_id));
        }
        if let Some(node) = link.get("node") {
            let (target_collection, id) = parse_collection_entity_ref(node, "vector node link")?;
            link_node = Some(NodeRef::new(target_collection, EntityId::new(id)));
        }
    }

    Ok(CreateVectorInput {
        collection,
        dense,
        content: payload
            .get("content")
            .and_then(JsonValue::as_str)
            .map(str::to_string),
        metadata,
        link_row,
        link_node,
    })
}

fn parse_optional_value_map(
    payload: &JsonValue,
    fields: &[&str],
) -> RedDBResult<Vec<(String, Value)>> {
    for field in fields {
        if let Some(object) = payload.get(field).and_then(JsonValue::as_object) {
            let mut out = Vec::with_capacity(object.len());
            for (key, value) in object {
                out.push((key.clone(), json_to_storage_value(value)?));
            }
            return Ok(out);
        }
    }
    Ok(Vec::new())
}

fn parse_metadata_entries(payload: &JsonValue) -> RedDBResult<Vec<(String, MetadataValue)>> {
    let mut out = Vec::new();
    if let Some(metadata) = payload.get("metadata").and_then(JsonValue::as_object) {
        out.reserve(metadata.len());
        for (key, value) in metadata {
            ensure_non_tree_reserved_metadata_key(key)?;
            out.push((key.clone(), json_to_metadata_value(value)?));
        }
    }
    out.extend(parse_top_level_ttl_metadata_entries(payload)?);

    Ok(out)
}

fn ensure_non_tree_reserved_metadata_key(key: &str) -> RedDBResult<()> {
    if key.starts_with(TREE_METADATA_PREFIX) {
        return Err(RedDBError::Query(format!(
            "metadata key '{}' is reserved for managed trees",
            key
        )));
    }
    Ok(())
}

fn ensure_non_tree_structural_edge_label(label: &str) -> RedDBResult<()> {
    if label.eq_ignore_ascii_case(TREE_CHILD_EDGE_LABEL) {
        return Err(RedDBError::Query(format!(
            "edge label '{}' is reserved for managed trees",
            TREE_CHILD_EDGE_LABEL
        )));
    }
    Ok(())
}

fn parse_node_embeddings(payload: &JsonValue) -> RedDBResult<Vec<CreateNodeEmbeddingInput>> {
    let Some(values) = payload.get("embeddings").and_then(JsonValue::as_array) else {
        return Ok(Vec::new());
    };

    let mut out = Vec::with_capacity(values.len());
    for value in values {
        let object = value
            .as_object()
            .ok_or_else(|| RedDBError::Query("embeddings must be objects".to_string()))?;
        let name = object
            .get("name")
            .and_then(JsonValue::as_str)
            .ok_or_else(|| RedDBError::Query("embeddings require 'name'".to_string()))?;
        let vector = object
            .get("vector")
            .ok_or_else(|| RedDBError::Query("embeddings require 'vector'".to_string()))?;
        out.push(CreateNodeEmbeddingInput {
            name: name.to_string(),
            vector: parse_f32_array_value(vector, "embeddings.vector")?,
            model: object
                .get("model")
                .and_then(JsonValue::as_str)
                .map(str::to_string),
        });
    }
    Ok(out)
}

fn parse_collection_entity_ref(value: &JsonValue, context: &str) -> RedDBResult<(String, u64)> {
    let object = value
        .as_object()
        .ok_or_else(|| RedDBError::Query(format!("{context} must be an object")))?;
    let collection = object
        .get("collection")
        .and_then(JsonValue::as_str)
        .ok_or_else(|| RedDBError::Query(format!("{context} requires 'collection'")))?;
    let id = parse_required_u64_field(object, "id", context)?;
    Ok((collection.to_string(), id))
}

fn parse_required_u64_json(payload: &JsonValue, field: &str, context: &str) -> RedDBResult<u64> {
    let value = payload
        .get(field)
        .ok_or_else(|| RedDBError::Query(format!("{context} requires '{field}'")))?;
    parse_u64_value(value, field)
}

fn parse_required_u64_field(
    object: &Map<String, JsonValue>,
    field: &str,
    context: &str,
) -> RedDBResult<u64> {
    let value = object
        .get(field)
        .ok_or_else(|| RedDBError::Query(format!("{context} requires '{field}'")))?;
    parse_u64_value(value, field)
}

fn parse_required_f32_array(
    payload: &JsonValue,
    field: &str,
    context: &str,
) -> RedDBResult<Vec<f32>> {
    let value = payload
        .get(field)
        .ok_or_else(|| RedDBError::Query(format!("{context} requires '{field}'")))?;
    parse_f32_array_value(value, field)
}

fn parse_f32_array_value(value: &JsonValue, field: &str) -> RedDBResult<Vec<f32>> {
    let values = value
        .as_array()
        .ok_or_else(|| RedDBError::Query(format!("field '{field}' must be an array")))?;
    let mut out = Vec::with_capacity(values.len());
    for value in values {
        let number = value.as_f64().ok_or_else(|| {
            RedDBError::Query(format!("field '{field}' must contain only numbers"))
        })?;
        out.push(number as f32);
    }
    Ok(out)
}

fn parse_u64_value(value: &JsonValue, field: &str) -> RedDBResult<u64> {
    let Some(value) = value.as_f64() else {
        return Err(RedDBError::Query(format!(
            "field '{field}' must be a number"
        )));
    };
    if value.is_sign_negative() {
        return Err(RedDBError::Query(format!(
            "field '{field}' cannot be negative"
        )));
    }
    if value.fract().abs() > f64::EPSILON {
        return Err(RedDBError::Query(format!(
            "field '{field}' must be an integer"
        )));
    }
    if value > u64::MAX as f64 {
        return Err(RedDBError::Query(format!("field '{field}' is too large")));
    }
    Ok(value as u64)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn object(entries: Vec<(&str, JsonValue)>) -> JsonValue {
        JsonValue::Object(
            entries
                .into_iter()
                .map(|(key, value)| (key.to_string(), value))
                .collect(),
        )
    }

    #[test]
    fn parse_create_row_input_promotes_top_level_ttl_to_metadata() {
        let payload = object(vec![
            (
                "fields",
                object(vec![("name", JsonValue::String("alice".to_string()))]),
            ),
            ("ttl", JsonValue::String("1.5s".to_string())),
        ]);

        let input = parse_create_row_input("users".to_string(), &payload)
            .expect("row payload with ttl should parse");

        assert!(input
            .metadata
            .iter()
            .any(|(key, value)| { key == "_ttl_ms" && matches!(value, MetadataValue::Int(1500)) }));
    }

    fn client_row(json: &str) -> RedDBResult<CreateRowInput> {
        let payload = crate::json::from_str::<JsonValue>(json).expect("test JSON");
        parse_client_row_input("users".to_string(), &payload)
    }

    #[test]
    fn a_client_row_can_be_flat_or_inside_fields() {
        for json in [
            r#"{"id": 1, "name": "Ada"}"#,
            r#"{"fields": {"id": 1, "name": "Ada"}}"#,
        ] {
            let row = client_row(json).expect(json);
            assert_eq!(row.fields.len(), 2, "{json}");
            assert!(row.fields.contains(&("id".to_string(), Value::Integer(1))));
            assert!(row
                .fields
                .contains(&("name".to_string(), Value::text("Ada"))));
            assert!(row.metadata.is_empty(), "{json}");
        }
    }

    #[test]
    fn a_flat_client_row_keeps_columns_that_look_like_options() {
        let row = client_row(r#"{"id": 1, "ttl": 60, "metadata": {"a": 1}, "fields": "x"}"#)
            .expect("flat row");
        assert_eq!(row.fields.len(), 4);
        assert!(row.metadata.is_empty());

        // Only options, and no row.
        for json in [r#"{}"#, r#"{"ttl": 60}"#, r#"{"fields": 1}"#, r#"[1]"#] {
            let error = client_row(json).expect_err(json).to_string();
            assert!(error.contains("named 'fields'"), "{json}: {error}");
        }
    }

    #[test]
    fn a_client_row_keeps_exact_values() {
        for json in [
            r#"{"id": {"$int": "9007199254740993"}, "doc": {"a": 1}}"#,
            r#"{"fields": {"id": {"$int": "9007199254740993"}, "doc": {"a": 1}}}"#,
        ] {
            let row = client_row(json).expect(json);
            assert!(row
                .fields
                .contains(&("id".to_string(), Value::Integer(9_007_199_254_740_993))));
            assert!(row
                .fields
                .iter()
                .any(|(name, value)| name == "doc" && matches!(value, Value::Json(_))));
        }
    }

    /// B-1076: the answer was OK, and the value was lost.
    #[test]
    fn an_insert_refuses_names_it_would_drop() {
        let read = |kind: &str, json: &str| {
            let payload = crate::json::from_str::<JsonValue>(json).expect("test JSON");
            let name = "c".to_string();
            match kind {
                "row" => parse_client_row_input(name, &payload).map(drop),
                "node" => parse_create_node_input(name, &payload).map(drop),
                "edge" => parse_create_edge_input(name, &payload).map(drop),
                _ => parse_create_vector_input(name, &payload).map(drop),
            }
        };
        for (kind, start, known) in [
            (
                "row",
                r#""fields": {"a": 1}"#,
                r#""metadata": {}, "links": {}"#,
            ),
            (
                "node",
                r#""label": "x""#,
                r#""node_type": "x", "properties": {}, "metadata": {}, "embeddings": [], "links": {}"#,
            ),
            (
                "edge",
                r#""label": "x", "from": 1, "to": 2"#,
                r#""weight": 0.5, "properties": {}, "metadata": {}"#,
            ),
            (
                "vector",
                r#""dense": [1.0]"#,
                r#""content": "x", "metadata": {}"#,
            ),
        ] {
            for more in [known, r#""ttl": "1h""#, r#""_expires_at": 9999999999999"#] {
                let json = format!("{{{start}, {more}}}");
                read(kind, &json).unwrap_or_else(|error| panic!("{json}: {error}"));
            }
            let json = format!(r#"{{{start}, "color": "red", "size": 1}}"#);
            let message = read(kind, &json).expect_err(&json).to_string();
            assert!(
                message.contains("names 'color', 'size': write"),
                "{message}"
            );
        }
    }

    #[test]
    fn parse_create_node_input_rejects_duplicate_ttl_definition() {
        let payload = object(vec![
            ("label", JsonValue::String("host-a".to_string())),
            ("ttl", JsonValue::Number(60.0)),
            ("metadata", object(vec![("_ttl", JsonValue::Number(30.0))])),
        ]);

        let err = parse_create_node_input("hosts".to_string(), &payload)
            .expect_err("duplicate ttl definitions must fail");

        assert!(
            err.to_string().contains("cannot be defined both"),
            "unexpected error: {err}"
        );
    }
}
