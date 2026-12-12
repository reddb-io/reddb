use super::{json_array, json_obj};
use crate::json::Value as JsonValue;
use crate::runtime::RuntimeIvfSearchResult;
use crate::storage::unified::devx::SimilarResult;
use crate::storage::unified::dsl::QueryResult as DslQueryResult;
use crate::storage::{MatchComponents, ScoredMatch, UnifiedEntity};
use std::cmp::Ordering;

pub(crate) fn similar_results_json<F>(
    collection: &str,
    k: usize,
    min_score: f32,
    results: &[SimilarResult],
    entity_to_json: F,
) -> JsonValue
where
    F: Fn(&UnifiedEntity) -> JsonValue,
{
    json_obj! {
        "collection": collection,
        "k": k,
        "min_score": min_score,
        "results": json_array(results, |result| {
            let (entity_type, capabilities) = entity_capability_profile(&result.entity);
            let id = result.entity_id.raw();
            json_obj! {
                "entity_id": id,
                "rid": id,
                "score": result.score,
                "_score": result.score,
                "final_score": result.score,
                "distance": result.distance,
                "_distance": result.distance,
                "vector_distance": result.distance,
                "red_collection": collection,
                "red_kind": "vector",
                "red_entity_type": entity_type,
                "red_capabilities": capabilities,
                "entity": entity_to_json(&result.entity),
            }
        }),
    }
}

pub(crate) fn runtime_ivf_json<F>(result: &RuntimeIvfSearchResult, entity_to_json: F) -> JsonValue
where
    F: Fn(&UnifiedEntity) -> JsonValue,
{
    json_obj! {
        "collection": &result.collection,
        "k": result.k,
        "n_lists": result.n_lists,
        "n_probes": result.n_probes,
        "stats": json_obj! {
            "total_vectors": result.stats.total_vectors,
            "n_lists": result.stats.n_lists,
            "non_empty_lists": result.stats.non_empty_lists,
            "avg_list_size": result.stats.avg_list_size,
            "max_list_size": result.stats.max_list_size,
            "min_list_size": result.stats.min_list_size,
            "dimension": result.stats.dimension,
            "trained": result.stats.trained,
        },
        "matches": json_array(&result.matches, |item| {
            let score = 1.0 / (1.0 + item.distance);
            json_obj! {
                "entity_id": item.entity_id,
                "rid": item.entity_id,
                "distance": item.distance,
                "_distance": item.distance,
                "vector_distance": item.distance,
                "_score": score,
                "score": score,
                "final_score": score,
                "red_collection": &result.collection,
                "red_kind": "vector",
                "red_entity_type": "vector",
                "red_capabilities": "vector,similarity,embedding",
                "entity": item.entity.as_ref().map(&entity_to_json),
            }
        }),
    }
}

pub(crate) fn dsl_query_result_json<F>(
    result: &DslQueryResult,
    selection: JsonValue,
    scored_match_to_json: F,
) -> JsonValue
where
    F: Fn(&ScoredMatch) -> JsonValue,
{
    let mut matches: Vec<&ScoredMatch> = result.matches.iter().collect();
    matches.sort_by(|left, right| {
        let left_score = left
            .components
            .final_score
            .filter(|value| value.is_finite())
            .unwrap_or(left.score);
        let right_score = right
            .components
            .final_score
            .filter(|value| value.is_finite())
            .unwrap_or(right.score);
        right_score
            .partial_cmp(&left_score)
            .unwrap_or(Ordering::Equal)
            .then_with(|| left.entity.id.raw().cmp(&right.entity.id.raw()))
    });

    json_obj! {
        "matches": matches.into_iter().map(scored_match_to_json).collect::<Vec<_>>(),
        "scanned": result.scanned,
        "execution_time_us": result.execution_time_us,
        "explanation": &result.explanation,
        "selection": selection,
    }
}

pub(crate) fn scored_match_json<F>(item: &ScoredMatch, entity_to_json: F) -> JsonValue
where
    F: Fn(&UnifiedEntity) -> JsonValue,
{
    let score = item
        .components
        .final_score
        .filter(|value| value.is_finite())
        .unwrap_or(item.score);
    let (entity_type, capabilities) = entity_capability_profile(&item.entity);
    let distance = item
        .components
        .vector_similarity
        .and_then(|value| value.is_finite().then_some((1.0 - value).max(0.0)));
    let id = item.entity.logical_id().raw();

    json_obj! {
        "entity": entity_to_json(&item.entity),
        "score": item.score,
        "final_score": score,
        "_score": score,
        "entity_id": id,
        "rid": id,
        "red_collection": item.entity.kind.collection(),
        "red_kind": item.entity.kind.storage_type(),
        "red_entity_type": entity_type,
        "red_capabilities": capabilities,
        "created_at": item.entity.created_at,
        "updated_at": item.entity.updated_at,
        "red_sequence_id": item.entity.sequence_id,
        "distance": distance,
        "_distance": distance,
        "vector_distance": distance,
        "components": match_components_json(&item.components),
        "path": item.path.as_ref().map(|path| {
            JsonValue::Array(path.iter().map(|id| JsonValue::Number(id.raw() as f64)).collect())
        }),
    }
}

fn entity_capability_profile(entity: &UnifiedEntity) -> (String, String) {
    match (&entity.kind, &entity.data) {
        (crate::storage::EntityKind::TableRow { .. }, crate::storage::EntityData::Row(row)) => {
            let entity_type = if row_is_kv(row) { "kv" } else { "table" };
            let mut capabilities = vec!["table".to_string(), "structured".to_string()];

            if row_is_kv(row) {
                capabilities.push("kv".to_string());
            }
            if row_has_document_capability(row) {
                capabilities.push("document".to_string());
            }

            (entity_type.to_string(), capabilities.join(","))
        }
        (crate::storage::EntityKind::GraphNode(_), crate::storage::EntityData::Node(_)) => {
            ("graph_node".to_string(), "graph,graph_node".to_string())
        }
        (crate::storage::EntityKind::GraphEdge(_), crate::storage::EntityData::Edge(_)) => {
            ("graph_edge".to_string(), "graph,graph_edge".to_string())
        }
        (crate::storage::EntityKind::Vector { .. }, crate::storage::EntityData::Vector(_)) => (
            "vector".to_string(),
            "vector,similarity,embedding".to_string(),
        ),
        _ => ("unknown".to_string(), "unknown".to_string()),
    }
}

fn row_is_kv(row: &crate::storage::RowData) -> bool {
    let Some(named) = row.named.as_ref() else {
        return false;
    };

    if named.len() == 2 {
        named.contains_key("key") && named.contains_key("value")
    } else if named.len() == 1 {
        named.contains_key("key") || named.contains_key("value")
    } else {
        false
    }
}

fn row_has_document_capability(row: &crate::storage::RowData) -> bool {
    row.named
        .as_ref()
        .map(|named| named.values().any(value_is_document_like))
        .unwrap_or(false)
        || row.columns.iter().any(value_is_document_like)
}

fn value_is_document_like(value: &reddb_types::Value) -> bool {
    matches!(
        value,
        reddb_types::Value::Json(_) | reddb_types::Value::Blob(_)
    )
}

pub(crate) fn match_components_json(components: &MatchComponents) -> JsonValue {
    json_obj! {
        "vector_similarity": components.vector_similarity,
        "text_relevance": components.text_relevance,
        "graph_match": components.graph_match,
        "structured_match": components.structured_match,
        "filter_match": components.filter_match,
        "hop_distance": components.hop_distance,
        "final_score": components.final_score,
    }
}

pub(crate) fn context_search_result_json(
    result: &crate::runtime::ContextSearchResult,
) -> JsonValue {
    use crate::runtime::{
        ContextConnection, ContextConnectionType, ContextEntity, DiscoveryMethod,
    };

    fn entity_item_json(item: &ContextEntity) -> JsonValue {
        let (entity_type, capabilities) =
            crate::runtime::record_search_helpers::entity_type_and_capabilities(&item.entity);
        let discovery = match &item.discovery {
            DiscoveryMethod::Indexed { field } => json_obj! { "type": "indexed", "field": field },
            DiscoveryMethod::GlobalScan => JsonValue::String("global_scan".to_string()),
            DiscoveryMethod::CrossReference {
                source_id,
                ref_type,
            } => json_obj! {
                "type": "cross_reference",
                "source_id": *source_id,
                "ref_type": ref_type,
            },
            DiscoveryMethod::GraphTraversal {
                source_id,
                edge_type,
                depth,
            } => json_obj! {
                "type": "graph_traversal",
                "source_id": *source_id,
                "edge_type": edge_type,
                "depth": *depth,
            },
            DiscoveryMethod::VectorQuery { similarity } => json_obj! {
                "type": "vector_query",
                "similarity": *similarity,
            },
        };
        json_obj! {
            "entity": crate::presentation::entity_json::entity_json(&item.entity),
            "score": item.score,
            "red_entity_type": entity_type,
            "red_capabilities": capabilities.into_iter().collect::<Vec<_>>(),
            "discovery": discovery,
            "collection": &item.collection,
        }
    }

    fn connection_json(conn: &ContextConnection) -> JsonValue {
        let mut obj = super::json_map! {
            "from_id": conn.from_id,
            "to_id": conn.to_id,
            "weight": conn.weight,
        };
        let (kind, extra_key, extra_val) = match &conn.connection_type {
            ContextConnectionType::CrossRef(ref_type) => {
                ("cross_ref", "ref_type", JsonValue::String(ref_type.clone()))
            }
            ContextConnectionType::GraphEdge(edge_type) => (
                "graph_edge",
                "edge_type",
                JsonValue::String(edge_type.clone()),
            ),
            ContextConnectionType::VectorSimilarity(sim) => {
                ("vector_similarity", "similarity", JsonValue::Number(*sim as f64))
            }
        };
        obj.insert("type".to_string(), JsonValue::String(kind.to_string()));
        obj.insert(extra_key.to_string(), extra_val);
        JsonValue::Object(obj)
    }

    json_obj! {
        "query": &result.query,
        "tables": json_array(&result.tables, entity_item_json),
        "graph": json_obj! {
            "nodes": json_array(&result.graph.nodes, entity_item_json),
            "edges": json_array(&result.graph.edges, entity_item_json),
        },
        "vectors": json_array(&result.vectors, entity_item_json),
        "documents": json_array(&result.documents, entity_item_json),
        "key_values": json_array(&result.key_values, entity_item_json),
        "connections": json_array(&result.connections, connection_json),
        "summary": json_obj! {
            "total_entities": result.summary.total_entities,
            "direct_matches": result.summary.direct_matches,
            "expanded_via_graph": result.summary.expanded_via_graph,
            "expanded_via_cross_refs": result.summary.expanded_via_cross_refs,
            "expanded_via_vector_query": result.summary.expanded_via_vector_query,
            "collections_searched": result.summary.collections_searched,
            "execution_time_us": result.summary.execution_time_us,
            "tiers_used": &result.summary.tiers_used,
            "entities_reindexed": result.summary.entities_reindexed,
        },
    }
}
