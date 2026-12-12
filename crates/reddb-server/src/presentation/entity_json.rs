use super::{json_array, json_obj};
use crate::application::CreateEntityOutput;
use crate::entity_render::{base_entity_object, named_fields_json};
pub(crate) use crate::entity_render::compact_entity_json_string;
use crate::json::Value as JsonValue;
use crate::query_payload_render::exact_u64_to_json;
#[cfg(test)]
use crate::query_payload_render::single_key_object;
pub(crate) use crate::query_payload_render::{storage_json_bytes_to_json, storage_value_to_json};
use crate::runtime::ScanPage;
use crate::storage::{CrossRef, EntityData, EntityKind, UnifiedEntity};

pub(crate) fn created_entity_output_json(output: &CreateEntityOutput) -> JsonValue {
    json_obj! {
        "ok": true,
        "rid": exact_u64_to_json(output.id.raw()),
        "id": exact_u64_to_json(output.id.raw()),
        "entity": output.entity.as_ref().map(entity_json),
    }
}

pub(crate) fn scan_page_json(page: &ScanPage) -> JsonValue {
    json_obj! {
        "collection": &page.collection,
        "total": page.total,
        "next_offset": page.next.map(|cursor| cursor.offset),
        "items": json_array(&page.items, entity_json),
    }
}

pub(crate) fn entity_json(entity: &UnifiedEntity) -> JsonValue {
    let mut object = base_entity_object(entity);
    object.insert("identity".to_string(), entity_kind_json(&entity.kind));
    object.insert("data".to_string(), entity_data_json(&entity.data));
    object.insert(
        "cross_refs".to_string(),
        json_array(entity.cross_refs(), cross_ref_json),
    );
    JsonValue::Object(object)
}

fn entity_kind_json(kind: &EntityKind) -> JsonValue {
    match kind {
        EntityKind::TableRow { table, row_id } => json_obj! {
            "table": table.to_string(),
            "row_id": *row_id,
        },
        EntityKind::GraphNode(node) => json_obj! {
            "label": &node.label,
            "node_type": &node.node_type,
        },
        EntityKind::GraphEdge(edge) => json_obj! {
            "label": &edge.label,
            "from_node": &edge.from_node,
            "to_node": &edge.to_node,
            "weight": edge.weight,
        },
        EntityKind::Vector { collection } => json_obj! { "collection": collection },
        EntityKind::TimeSeriesPoint(ts) => json_obj! {
            "series": &ts.series,
            "metric": &ts.metric,
        },
        EntityKind::QueueMessage { queue, position } => json_obj! {
            "queue": queue,
            "position": *position,
        },
    }
}

fn entity_data_json(data: &EntityData) -> JsonValue {
    let properties_json = |props: &std::collections::HashMap<String, reddb_types::Value>| {
        JsonValue::Object(
            props
                .iter()
                .map(|(k, v)| (k.clone(), storage_value_to_json(v)))
                .collect(),
        )
    };
    match data {
        EntityData::Row(row) => json_obj! {
            "columns": json_array(&row.columns, storage_value_to_json),
            "named": row.named.as_deref().map(named_fields_json),
        },
        EntityData::Node(node) => json_obj! { "properties": properties_json(&node.properties) },
        EntityData::Edge(edge) => json_obj! {
            "weight": edge.weight,
            "properties": properties_json(&edge.properties),
        },
        EntityData::Vector(vector) => json_obj! {
            "dense": vector.dense.as_slice(),
            "sparse": vector.sparse.as_ref().map(|sparse| json_obj! {
                "indices": sparse.indices.as_slice(),
                "values": sparse.values.as_slice(),
            }),
            "content": &vector.content,
        },
        EntityData::TimeSeries(ts) => json_obj! {
            "metric": &ts.metric,
            "timestamp_ns": ts.timestamp_ns,
            "value": ts.value,
            "tags": JsonValue::Object(
                ts.tags
                    .iter()
                    .map(|(k, v)| {
                        (k.clone(), crate::runtime::query_exec::decode_stored_tag_value(v))
                    })
                    .collect(),
            ),
        },
        EntityData::QueueMessage(msg) => json_obj! {
            "payload": storage_value_to_json(&msg.payload),
            ?"priority": msg.priority,
            "enqueued_at_ns": msg.enqueued_at_ns,
            "attempts": msg.attempts,
            "max_attempts": msg.max_attempts,
            "acked": msg.acked,
        },
    }
}

fn cross_ref_json(cross_ref: &CrossRef) -> JsonValue {
    let ref_type = format!("{:?}", cross_ref.ref_type);
    json_obj! {
        "source": cross_ref.source.raw(),
        "target": cross_ref.target.raw(),
        "target_collection": &cross_ref.target_collection,
        "ref_type": ref_type,
        "weight": cross_ref.weight,
        "created_at": cross_ref.created_at,
    }
}

#[cfg(test)]
mod tests {
    use std::net::{IpAddr, Ipv4Addr};

    use reddb_types::Value;

    use super::*;

    #[test]
    fn storage_value_to_json_preserves_exact_numbers() {
        assert_eq!(
            storage_value_to_json(&Value::Integer(9_007_199_254_740_993)),
            single_key_object("$int", JsonValue::String("9007199254740993".to_string()))
        );
        assert_eq!(
            storage_value_to_json(&Value::UnsignedInteger(i64::MAX as u64 + 1)),
            single_key_object(
                "$uint",
                JsonValue::String("9223372036854775808".to_string())
            )
        );
        assert_eq!(
            storage_value_to_json(&Value::Decimal(1_234_567)),
            single_key_object("$decimal", JsonValue::String("123.4567".to_string()))
        );
        assert_eq!(
            storage_value_to_json(&Value::DecimalText(
                "3.141592653589793238462643383279".to_string()
            )),
            single_key_object(
                "$decimal",
                JsonValue::String("3.141592653589793238462643383279".to_string())
            )
        );
    }

    #[test]
    fn keystone_json_is_byte_identical_to_presentation_json() {
        let document_fields = [
            Value::Integer(7),
            Value::DecimalText("18446744073709551616.0001".to_string()),
        ];
        let mut document_body = Vec::new();
        reddb_types::document_body_codec::encode(
            &[
                ("integer", &document_fields[0]),
                ("decimal", &document_fields[1]),
            ],
            &mut document_body,
        )
        .expect("representative document body should encode");

        let corpus = [
            Value::Null,
            Value::Integer(9_007_199_254_740_992),
            Value::UnsignedInteger(u64::MAX),
            Value::Float(1.25),
            Value::text("hello"),
            Value::Blob(vec![0x00, 0xff]),
            Value::Boolean(true),
            Value::Timestamp(1_700_000_000),
            Value::TimestampMs(1_700_000_000_123),
            Value::Duration(-500),
            Value::IpAddr(IpAddr::V4(Ipv4Addr::LOCALHOST)),
            Value::MacAddr([0, 1, 2, 3, 4, 5]),
            Value::Vector(vec![1.5, -2.0]),
            Value::Json(br#"{"nested":[1,2.5]}"#.to_vec()),
            Value::Json(vec![0xff]),
            Value::Json(document_body),
            Value::Uuid([0; 16]),
            Value::VectorRef("embeddings".into(), 7),
            Value::RowRef("users".into(), 8),
            Value::Cidr(0xc0a8_0100, 24),
            Value::Decimal(1_234_567),
            Value::DecimalText("3.141592653589793238462643383279".to_string()),
            Value::Array(vec![
                Value::Boolean(false),
                Value::Array(vec![Value::Integer(2)]),
            ]),
            Value::GeoPoint(12_345_678, -87_654_321),
            Value::money("BRL", 12_345, 2),
            Value::key_ref("settings", "theme"),
            Value::DocRef("profiles".into(), 9),
            Value::Secret(vec![1, 2, 3]),
            Value::Password("hash".to_string()),
        ];

        for value in corpus {
            let legacy = storage_value_to_json(&value).to_string_compact();
            let keystone = value.to_json().to_string_compact();
            assert_eq!(keystone.as_bytes(), legacy.as_bytes(), "{value:?}");
        }
    }
}

#[cfg(test)]
mod historical_copy_qualification;
