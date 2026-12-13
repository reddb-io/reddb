use crate::application::entity::{
    ensure_non_tree_reserved_metadata_key, ensure_non_tree_structural_edge_label,
    json_to_metadata_value, json_to_storage_value, CreateEdgeInput, CreateNodeEmbeddingInput,
    CreateNodeGraphLinkInput, CreateNodeInput, CreateNodeTableLinkInput, CreateRowInput,
    CreateVectorInput,
};
use crate::application::json_input::{
    json_f32_field, json_string_field, parse_f32_array_json_value, parse_u64_json_value,
};
use crate::application::ttl_payload::parse_top_level_ttl_metadata_entries;
use crate::json::{Map, Value as JsonValue};
use crate::storage::unified::devx::refs::{NodeRef, TableRef, VectorRef};
use crate::storage::unified::MetadataValue;
use crate::storage::EntityId;
use crate::{RedDBError, RedDBResult};
use reddb_types::Value;

pub(crate) fn parse_create_row_input(
    collection: String,
    payload: &JsonValue,
) -> RedDBResult<CreateRowInput> {
    let fields = parse_required_value_map(payload, "fields", "row create payload")?;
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
    let label = required_payload_label(payload)?;
    let properties = parse_optional_value_map(payload, &["properties", "fields"])?;
    let metadata = parse_metadata_entries(payload)?;
    let embeddings = parse_node_embeddings(payload)?;
    let mut table_links = Vec::new();
    let mut node_links = Vec::new();

    if let Some(links) = payload.get("links").and_then(JsonValue::as_object) {
        if let Some(tables) = links.get("tables").and_then(JsonValue::as_array) {
            for table in tables {
                let object = require_object(table, "table links must be objects")?;
                let key = require_obj_str(object, "key", "table links")?;
                let table_name = require_obj_str(object, "table", "table links")?;
                let row_id = require_obj_u64(object, "row_id", "table links")?;
                table_links.push(CreateNodeTableLinkInput {
                    key: key.to_string(),
                    table: TableRef::new(table_name, row_id),
                });
            }
        }
        if let Some(nodes) = links.get("nodes").and_then(JsonValue::as_array) {
            for node in nodes {
                let object = require_object(node, "node links must be objects")?;
                let target = require_obj_u64(object, "id", "node links")?;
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
    let label = required_payload_label(payload)?;
    ensure_non_tree_structural_edge_label(label)?;
    let from = parse_required_u64_json(payload, "from", "edge create payload")?;
    let to = parse_required_u64_json(payload, "to", "edge create payload")?;

    Ok(CreateEdgeInput {
        collection,
        label: label.to_string(),
        from: EntityId::new(from),
        to: EntityId::new(to),
        weight: json_f32_field(payload, "weight"),
        properties: parse_optional_value_map(payload, &["properties", "fields"])?,
        metadata: parse_metadata_entries(payload)?,
    })
}

pub(crate) fn parse_create_vector_input(
    collection: String,
    payload: &JsonValue,
) -> RedDBResult<CreateVectorInput> {
    let dense_value = payload
        .get("dense")
        .ok_or_else(|| RedDBError::Query("vector create payload requires 'dense'".to_string()))?;
    let dense = parse_f32_array_json_value(dense_value, "dense", false)?;
    let metadata = parse_metadata_entries(payload)?;
    let mut link_row = None;
    let mut link_node = None;

    if let Some(link) = payload.get("link").and_then(JsonValue::as_object) {
        if let Some(row) = link.get("row") {
            let object = require_object(row, "vector row link must be an object")?;
            let table = require_obj_str(object, "table", "vector row link")?;
            let row_id = require_obj_u64(object, "row_id", "vector row link")?;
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
        content: json_string_field(payload, "content"),
        metadata,
        link_row,
        link_node,
    })
}

fn required_payload_label(payload: &JsonValue) -> RedDBResult<&str> {
    payload
        .get("label")
        .and_then(JsonValue::as_str)
        .ok_or_else(|| {
            RedDBError::Query("payload must contain a string field named 'label'".to_string())
        })
}

fn require_object<'a>(
    value: &'a JsonValue,
    message: &str,
) -> RedDBResult<&'a Map<String, JsonValue>> {
    value
        .as_object()
        .ok_or_else(|| RedDBError::Query(message.to_string()))
}

fn require_obj_str<'a>(
    object: &'a Map<String, JsonValue>,
    field: &str,
    context: &str,
) -> RedDBResult<&'a str> {
    object
        .get(field)
        .and_then(JsonValue::as_str)
        .ok_or_else(|| RedDBError::Query(format!("{context} requires '{field}'")))
}

fn require_obj_u64(
    object: &Map<String, JsonValue>,
    field: &str,
    context: &str,
) -> RedDBResult<u64> {
    let value = object
        .get(field)
        .ok_or_else(|| RedDBError::Query(format!("{context} requires '{field}'")))?;
    parse_u64_json_value(value, field)
}

fn parse_required_u64_json(payload: &JsonValue, field: &str, context: &str) -> RedDBResult<u64> {
    let value = payload
        .get(field)
        .ok_or_else(|| RedDBError::Query(format!("{context} requires '{field}'")))?;
    parse_u64_json_value(value, field)
}

fn decode_value_map(object: &Map<String, JsonValue>) -> RedDBResult<Vec<(String, Value)>> {
    let mut out = Vec::with_capacity(object.len());
    for (key, value) in object {
        out.push((key.clone(), json_to_storage_value(value)?));
    }
    Ok(out)
}

fn parse_optional_value_map(
    payload: &JsonValue,
    fields: &[&str],
) -> RedDBResult<Vec<(String, Value)>> {
    for field in fields {
        if let Some(object) = payload.get(field).and_then(JsonValue::as_object) {
            return decode_value_map(object);
        }
    }
    Ok(Vec::new())
}

fn parse_required_value_map(
    payload: &JsonValue,
    field: &str,
    context: &str,
) -> RedDBResult<Vec<(String, Value)>> {
    let object = payload
        .get(field)
        .and_then(JsonValue::as_object)
        .ok_or_else(|| {
            RedDBError::Query(format!(
                "{context} must contain an object field named '{field}'"
            ))
        })?;
    decode_value_map(object)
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

fn parse_node_embeddings(payload: &JsonValue) -> RedDBResult<Vec<CreateNodeEmbeddingInput>> {
    let Some(values) = payload.get("embeddings").and_then(JsonValue::as_array) else {
        return Ok(Vec::new());
    };

    let mut out = Vec::with_capacity(values.len());
    for value in values {
        let object = require_object(value, "embeddings must be objects")?;
        let name = object
            .get("name")
            .and_then(JsonValue::as_str)
            .ok_or_else(|| RedDBError::Query("embeddings require 'name'".to_string()))?;
        let vector = object
            .get("vector")
            .ok_or_else(|| RedDBError::Query("embeddings require 'vector'".to_string()))?;
        out.push(CreateNodeEmbeddingInput {
            name: name.to_string(),
            vector: parse_f32_array_json_value(vector, "embeddings.vector", false)?,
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
    let collection = require_obj_str(object, "collection", context)?;
    let id = require_obj_u64(object, "id", context)?;
    Ok((collection.to_string(), id))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn object(entries: Vec<(&str, JsonValue)>) -> JsonValue {
        JsonValue::Object(
            entries
                .into_iter()
                .map(|(k, v)| (k.to_string(), v))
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
            .any(|(key, value)| key == "_ttl_ms" && matches!(value, MetadataValue::Int(1500))));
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
