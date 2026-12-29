use std::cmp::Ordering;

use reddb_types::Value;

use super::super::entity::{EntityData, EntityKind, UnifiedEntity};
use super::filters::{Filter, FilterOp, FilterValue};

pub fn apply_filters(entity: &UnifiedEntity, filters: &[Filter]) -> bool {
    for filter in filters {
        let value = get_entity_field(entity, &filter.field);
        if !match_filter(&value, &filter.op, &filter.value) {
            return false;
        }
    }
    true
}

pub fn get_entity_field(entity: &UnifiedEntity, field: &str) -> Option<Value> {
    match field {
        "id" => return Some(Value::Integer(entity.id.raw() as i64)),
        "created_at" => return Some(Value::Integer(entity.created_at as i64)),
        "updated_at" => return Some(Value::Integer(entity.updated_at as i64)),
        _ => {}
    }

    match &entity.data {
        EntityData::Node(node) => node.get(field).cloned(),
        EntityData::Edge(edge) => edge.get(field).cloned(),
        EntityData::Row(row) => row.get_field(field).cloned(),
        EntityData::Vector(vec) => {
            if field == "content" {
                vec.content.as_ref().map(|c| Value::text(c.clone()))
            } else {
                None
            }
        }
        EntityData::TimeSeries(_) => None,
        EntityData::QueueMessage(_) => None,
    }
}

pub fn match_filter(value: &Option<Value>, op: &FilterOp, expected: &FilterValue) -> bool {
    let value = value.as_ref().filter(|value| !matches!(value, Value::Null));
    let Some(value) = value else {
        return *op == FilterOp::IsNull;
    };
    let order = |expected: &FilterValue| compare_with_filter(value, expected);
    let text = |test: fn(&str, &str) -> bool| match (value, expected) {
        (Value::Text(text), FilterValue::String(expected)) => test(text, expected),
        _ => false,
    };
    match op {
        FilterOp::IsNull => false,
        FilterOp::IsNotNull => true,
        FilterOp::Equals => order(expected) == Some(Ordering::Equal),
        FilterOp::NotEquals => {
            !matches!(expected, FilterValue::Null) && order(expected) != Some(Ordering::Equal)
        }
        FilterOp::GreaterThan => order(expected) == Some(Ordering::Greater),
        FilterOp::GreaterThanOrEquals => order(expected).is_some_and(Ordering::is_ge),
        FilterOp::LessThan => order(expected) == Some(Ordering::Less),
        FilterOp::LessThanOrEquals => order(expected).is_some_and(Ordering::is_le),
        FilterOp::Contains => text(|text, part| text.contains(part)),
        FilterOp::StartsWith => text(|text, part| text.starts_with(part)),
        FilterOp::EndsWith => text(|text, part| text.ends_with(part)),
        FilterOp::In => match expected {
            FilterValue::List(items) => items
                .iter()
                .any(|item| order(item) == Some(Ordering::Equal)),
            _ => false,
        },
        FilterOp::Between => match expected {
            FilterValue::Range(low, high) => {
                order(low).is_some_and(Ordering::is_ge) && order(high).is_some_and(Ordering::is_le)
            }
            _ => false,
        },
    }
}

fn compare_with_filter(value: &Value, expected: &FilterValue) -> Option<Ordering> {
    let whole = match value {
        Value::Integer(number) | Value::BigInt(number) => Some(i128::from(*number)),
        Value::UnsignedInteger(number) => Some(i128::from(*number)),
        _ => None,
    };
    let number = || match value {
        Value::Float(number) => Some(*number),
        Value::Decimal(_) | Value::DecimalText(_) => value.display_string().parse().ok(),
        _ => whole.map(|number| number as f64),
    };
    match (value, expected) {
        (Value::Text(text), FilterValue::String(expected)) => Some((**text).cmp(expected.as_str())),
        (Value::Boolean(value), FilterValue::Bool(expected)) => Some(value.cmp(expected)),
        (_, FilterValue::Int(expected)) => match whole {
            Some(whole) => Some(whole.cmp(&i128::from(*expected))),
            None => number()?.partial_cmp(&(*expected as f64)),
        },
        (_, FilterValue::Float(expected)) => number()?.partial_cmp(expected),
        _ => None,
    }
}

pub fn calculate_entity_similarity(
    entity: &UnifiedEntity,
    query: &[f32],
    slot: &Option<String>,
) -> f32 {
    let mut best_similarity = 0.0f32;

    for emb in entity.embeddings() {
        if let Some(ref slot_name) = slot {
            if &emb.name != slot_name {
                continue;
            }
        }
        let sim = cosine_similarity(query, &emb.vector);
        best_similarity = best_similarity.max(sim);
    }

    if let EntityData::Vector(ref vec_data) = entity.data {
        let sim = cosine_similarity(query, &vec_data.dense);
        best_similarity = best_similarity.max(sim);
    }

    best_similarity
}

pub fn cosine_similarity(a: &[f32], b: &[f32]) -> f32 {
    if a.len() != b.len() || a.is_empty() {
        return 0.0;
    }

    let mut dot = 0.0f32;
    let mut norm_a = 0.0f32;
    let mut norm_b = 0.0f32;

    for i in 0..a.len() {
        dot += a[i] * b[i];
        norm_a += a[i] * a[i];
        norm_b += b[i] * b[i];
    }

    let denom = (norm_a * norm_b).sqrt();
    if denom > 0.0 {
        dot / denom
    } else {
        0.0
    }
}

fn push_text(value: &Value, parts: &mut Vec<String>) {
    match value {
        Value::Text(text) => parts.push(text.to_string()),
        Value::Array(items) => items.iter().for_each(|item| push_text(item, parts)),
        Value::Json(bytes) => {
            let json = crate::document_body::decode_container_to_json(bytes)
                .or_else(|| crate::json::from_slice(bytes).ok());
            if let Some(json) = json {
                push_json_text(&json, parts);
            }
        }
        _ => {}
    }
}

fn push_json_text(json: &crate::json::Value, parts: &mut Vec<String>) {
    match json {
        crate::json::Value::String(text) => parts.push(text.clone()),
        crate::json::Value::Array(items) => {
            items.iter().for_each(|item| push_json_text(item, parts));
        }
        crate::json::Value::Object(fields) => {
            fields.values().for_each(|item| push_json_text(item, parts));
        }
        _ => {}
    }
}

pub fn extract_field_text(
    entity: &UnifiedEntity,
    columns: Option<&[String]>,
    fields: &[String],
) -> String {
    let mut parts = Vec::new();
    for field in fields {
        if let Some(value) = crate::runtime::search_field_value(entity, columns, field) {
            push_text(&value, &mut parts);
        }
    }
    parts.join(" ")
}

pub fn is_similar_word(word: &str, term: &str) -> bool {
    let term = term.trim_matches(|letter: char| !letter.is_alphanumeric());
    let length = term.chars().count();
    let wrong_letters = match length {
        0..=3 => return false,
        4..=7 => 1,
        _ => 2,
    };
    word.chars().count().abs_diff(length) <= wrong_letters
        && reddb_types::text::levenshtein(word, term) <= wrong_letters
}

pub fn extract_searchable_text(entity: &UnifiedEntity) -> String {
    let mut parts = Vec::new();

    match &entity.kind {
        EntityKind::GraphNode(ref node) => {
            parts.push(node.label.clone());
            parts.push(node.node_type.clone());
        }
        EntityKind::GraphEdge(ref edge) => {
            parts.push(edge.label.clone());
        }
        EntityKind::TableRow { table, .. } => {
            parts.push(table.to_string());
        }
        EntityKind::Vector { collection } => {
            parts.push(collection.clone());
        }
        EntityKind::TimeSeriesPoint(ref ts) => {
            parts.push(ts.series.clone());
            parts.push(ts.metric.clone());
        }
        EntityKind::QueueMessage { queue, .. } => {
            parts.push(queue.clone());
        }
    }

    match &entity.data {
        EntityData::Node(node) => {
            for (k, v) in &node.properties {
                parts.push(k.clone());
                push_text(v, &mut parts);
            }
        }
        EntityData::Edge(edge) => {
            for (k, v) in &edge.properties {
                parts.push(k.clone());
                push_text(v, &mut parts);
            }
        }
        EntityData::Row(row) => {
            if !row.columns.is_empty() {
                for col in &row.columns {
                    push_text(col, &mut parts);
                }
            } else if let Some(named) = &row.named {
                for (k, v) in named.iter() {
                    parts.push(k.clone());
                    push_text(v, &mut parts);
                }
            }
        }
        EntityData::Vector(vec) => {
            if let Some(ref content) = vec.content {
                parts.push(content.clone());
            }
        }
        EntityData::TimeSeries(ts) => {
            parts.push(ts.metric.clone());
        }
        EntityData::QueueMessage(_) => {}
    }

    parts.join(" ")
}
