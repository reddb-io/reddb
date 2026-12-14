//! Payload estimates shared by segment accounting and mutation admission.
//! Shared values are charged per resident owner: an Arc count changing must
//! not change the amount released when a segment is reclaimed.

use super::entity::{EntityData, UnifiedEntity};
use reddb_types::Value;

/// Amortized hash bucket growth plus the initial four-ID version bucket.
/// Fingerprints retain no key payload; the complete key stays in the entity.
pub fn key_lookup_growth_bytes(value: Option<&Value>) -> usize {
    if matches!(value, Some(Value::Text(_))) {
        std::mem::size_of::<super::segment_key_lookup::SegmentKeyLookup>()
            + 4 * (std::mem::size_of::<(u64, Vec<super::entity::EntityId>)>() + 1)
            + 4 * std::mem::size_of::<super::entity::EntityId>()
    } else {
        0
    }
}

/// A producer key adds a hash posting and an expiry-tree entry. Include an
/// initially sparse tree node as well as the amortized hash growth allowance.
pub fn queue_dedup_growth_bytes(
    kind: Option<&Value>,
    queue: Option<&Value>,
    key: Option<&Value>,
) -> usize {
    if !matches!(kind, Some(Value::Text(value)) if value.as_ref() == "queue_push_dedup")
        || !matches!(queue, Some(Value::Text(_)))
    {
        return 0;
    }
    key_lookup_growth_bytes(key) + 12 * std::mem::size_of::<(u64, u64, super::entity::EntityId)>()
}

pub fn canonical_heap_bytes(key: &reddb_types::CanonicalKey) -> usize {
    use reddb_types::CanonicalKey;
    match key {
        CanonicalKey::Text(_, value) => value.len(),
        CanonicalKey::Bytes(_, value) => value.len(),
        CanonicalKey::PairTextU64(_, pair) => {
            std::mem::size_of::<(String, u64)>().saturating_add(pair.0.len())
        }
        CanonicalKey::PairTextText(_, pair) => std::mem::size_of::<(String, String)>()
            .saturating_add(pair.0.len())
            .saturating_add(pair.1.len()),
        _ => 0,
    }
}

/// Two bounds and their canonical keys may retain the replacement payload.
pub fn zone_growth_bytes(value: &Value) -> usize {
    value_heap_bytes(value).saturating_mul(4)
}

pub fn entity_zone_growth_bytes(entity: &UnifiedEntity) -> usize {
    let EntityData::Row(row) = &entity.data else {
        return 0;
    };
    if let Some(named) = &row.named {
        named
            .values()
            .map(zone_growth_bytes)
            .fold(0, usize::saturating_add)
    } else {
        row.columns
            .iter()
            .map(zone_growth_bytes)
            .fold(0, usize::saturating_add)
    }
}

pub fn value_heap_bytes(value: &Value) -> usize {
    if !matches!(value, Value::Array(_)) {
        return scalar_heap_bytes(value);
    }
    array_heap_bytes(value)
}

#[inline(never)]
fn array_heap_bytes(value: &Value) -> usize {
    // One iterator per permitted parser level, never recursion or heap scratch.
    const LEVELS: usize = reddb_rql::limits::JSON_LITERAL_MAX_DEPTH as usize + 1;
    let mut stack: [std::slice::Iter<'_, Value>; LEVELS] = std::array::from_fn(|_| [].iter());
    let mut depth = 0;
    let mut current = Some(value);
    let mut bytes = 0usize;
    loop {
        if let Some(value) = current.take() {
            if let Value::Array(values) = value {
                if depth == LEVELS {
                    // Values supplied directly by an API can exceed parser
                    // limits. An unrepresentable estimate cannot be admitted.
                    return usize::MAX;
                }
                bytes = bytes.saturating_add(std::mem::size_of_val(values.as_slice()));
                stack[depth] = values.iter();
                depth += 1;
            } else {
                bytes = bytes.saturating_add(scalar_heap_bytes(value));
            }
        }
        if depth == 0 {
            return bytes;
        }
        current = stack[depth - 1].next();
        if current.is_none() {
            depth -= 1;
        }
    }
}

fn scalar_heap_bytes(value: &Value) -> usize {
    match value {
        Value::Text(value) => value.len(),
        Value::Blob(value) | Value::Json(value) | Value::Secret(value) => value.len(),
        Value::Vector(value) => std::mem::size_of_val(value.as_slice()),
        Value::VectorRef(value, _) | Value::RowRef(value, _) | Value::DocRef(value, _) => {
            value.len().saturating_add(2 * std::mem::size_of::<usize>())
        }
        Value::NodeRef(value)
        | Value::EdgeRef(value)
        | Value::TableRef(value)
        | Value::Email(value)
        | Value::Url(value)
        | Value::Password(value)
        | Value::DecimalText(value)
        | Value::AssetCode(value) => value.len(),
        Value::KeyRef(pair) => std::mem::size_of::<(String, String)>()
            .saturating_add(pair.0.len())
            .saturating_add(pair.1.len()),
        Value::Money(money) => {
            std::mem::size_of::<reddb_types::MoneyValue>().saturating_add(money.asset_code.len())
        }
        _ => 0,
    }
}

fn named_fields_bytes(fields: &std::collections::HashMap<String, Value>) -> usize {
    fields.iter().fold(0usize, |bytes, (name, value)| {
        bytes
            .saturating_add(64)
            .saturating_add(name.len())
            .saturating_add(value_heap_bytes(value))
    })
}

pub fn entity_bytes(entity: &UnifiedEntity) -> usize {
    let data = match &entity.data {
        EntityData::Row(row) => {
            let columns = row.columns.iter().fold(0usize, |bytes, value| {
                bytes
                    .saturating_add(64)
                    .saturating_add(value_heap_bytes(value))
            });
            columns.saturating_add(row.named.as_deref().map_or(0, named_fields_bytes))
        }
        EntityData::Node(node) => {
            named_fields_bytes(&node.properties).saturating_add(match &entity.kind {
                super::entity::EntityKind::GraphNode(kind) => kind.node_type.len(),
                _ => 0,
            })
        }
        EntityData::Edge(edge) => named_fields_bytes(&edge.properties),
        EntityData::Vector(vector) => std::mem::size_of_val(vector.dense.as_slice())
            .saturating_add(vector.sparse.as_ref().map_or(0, |sparse| {
                std::mem::size_of_val(sparse.indices.as_slice())
                    .saturating_add(std::mem::size_of_val(sparse.values.as_slice()))
            }))
            .saturating_add(vector.content.as_ref().map_or(0, String::len)),
        EntityData::TimeSeries(point) => 64usize
            .saturating_add(point.metric.len())
            .saturating_add(named_fields_bytes(&point.fields))
            .saturating_add(point.tags.iter().fold(0usize, |bytes, (name, value)| {
                bytes
                    .saturating_add(64)
                    .saturating_add(name.len())
                    .saturating_add(value.len())
            })),
        EntityData::QueueMessage(message) => {
            128usize.saturating_add(value_heap_bytes(&message.payload))
        }
    };
    entity.embeddings().iter().fold(
        std::mem::size_of::<UnifiedEntity>()
            .saturating_add(data)
            .saturating_add(entity.branch_version().map_or(0, |branch| {
                std::mem::size_of::<super::entity::BranchVersion>()
                    .saturating_add(std::mem::size_of_val(branch.deletions.as_slice()))
            }))
            .saturating_add(std::mem::size_of_val(entity.cross_refs())),
        |bytes, embedding| {
            bytes
                .saturating_add(std::mem::size_of_val(embedding.vector.as_slice()))
                .saturating_add(embedding.name.len())
                .saturating_add(embedding.model.len())
        },
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn nested_arrays_charge_slots_and_variable_payloads_per_owner() {
        let shared = Value::text("shared payload");
        let value = Value::Array(vec![shared.clone(), Value::Array(vec![shared])]);
        assert_eq!(
            value_heap_bytes(&value),
            3 * std::mem::size_of::<Value>() + 2 * "shared payload".len()
        );
        let another_owner = value.clone();
        assert_eq!(value_heap_bytes(&value), value_heap_bytes(&another_owner));
    }

    #[test]
    fn excessively_nested_api_values_fail_closed() {
        let mut value = Value::Null;
        for _ in 0..reddb_rql::limits::JSON_LITERAL_MAX_DEPTH + 2 {
            value = Value::Array(vec![value]);
        }
        assert_eq!(value_heap_bytes(&value), usize::MAX);
        assert_eq!(zone_growth_bytes(&value), usize::MAX);
    }
}
