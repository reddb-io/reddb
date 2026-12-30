use crate::json::{Map, Value as JsonValue};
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
    crate::json!({
        "collection": collection.to_string(),
        "k": k as f64,
        "min_score": min_score as f64,
        "results": JsonValue::Array(
            results
                .iter()
                .map(|result| {
                    let mut item = Map::new();
                    let (entity_type, capabilities) = entity_capability_profile(&result.entity);
                    item.insert(
                        "entity_id".to_string(),
                        JsonValue::Number(result.entity_id.raw() as f64),
                    );
                    item.insert(
                        "rid".to_string(),
                        JsonValue::Number(result.entity_id.raw() as f64),
                    );
                    item.insert("score".to_string(), JsonValue::Number(result.score as f64));
                    item.insert("_score".to_string(), JsonValue::Number(result.score as f64));
                    item.insert(
                        "final_score".to_string(),
                        JsonValue::Number(result.score as f64),
                    );
                    item.insert(
                        "distance".to_string(),
                        JsonValue::Number(result.distance as f64),
                    );
                    item.insert(
                        "_distance".to_string(),
                        JsonValue::Number(result.distance as f64),
                    );
                    item.insert(
                        "vector_distance".to_string(),
                        JsonValue::Number(result.distance as f64),
                    );
                    item.insert(
                        "red_collection".to_string(),
                        JsonValue::String(collection.to_string()),
                    );
                    item.insert(
                        "red_kind".to_string(),
                        JsonValue::String("vector".into()),
                    );
                    item.insert(
                        "red_entity_type".to_string(),
                        JsonValue::String(entity_type),
                    );
                    item.insert(
                        "red_capabilities".to_string(),
                        JsonValue::String(capabilities),
                    );
                    item.insert("entity".to_string(), entity_to_json(&result.entity));
                    JsonValue::Object(item)
                })
                .collect(),
        ),
    })
}

pub(crate) fn runtime_ivf_json<F>(result: &RuntimeIvfSearchResult, entity_to_json: F) -> JsonValue
where
    F: Fn(&UnifiedEntity) -> JsonValue,
{
    let mut stats = Map::new();
    stats.insert(
        "total_vectors".to_string(),
        JsonValue::Number(result.stats.total_vectors as f64),
    );
    stats.insert(
        "n_lists".to_string(),
        JsonValue::Number(result.stats.n_lists as f64),
    );
    stats.insert(
        "non_empty_lists".to_string(),
        JsonValue::Number(result.stats.non_empty_lists as f64),
    );
    stats.insert(
        "avg_list_size".to_string(),
        JsonValue::Number(result.stats.avg_list_size),
    );
    stats.insert(
        "max_list_size".to_string(),
        JsonValue::Number(result.stats.max_list_size as f64),
    );
    stats.insert(
        "min_list_size".to_string(),
        JsonValue::Number(result.stats.min_list_size as f64),
    );
    stats.insert(
        "dimension".to_string(),
        JsonValue::Number(result.stats.dimension as f64),
    );
    stats.insert("trained".to_string(), JsonValue::Bool(result.stats.trained));

    crate::json!({
        "collection": result.collection.clone(),
        "k": result.k as f64,
        "n_lists": result.n_lists as f64,
        "n_probes": result.n_probes as f64,
        "stats": JsonValue::Object(stats),
        "matches": JsonValue::Array(
            result
                .matches
                .iter()
                .map(|item| {
                    let mut entry = Map::new();
                    let score = 1.0 / (1.0 + item.distance);
                    entry.insert(
                        "entity_id".to_string(),
                        JsonValue::Number(item.entity_id as f64),
                    );
                    entry.insert("rid".to_string(), JsonValue::Number(item.entity_id as f64));
                    entry.insert(
                        "distance".to_string(),
                        JsonValue::Number(item.distance as f64),
                    );
                    entry.insert(
                        "_distance".to_string(),
                        JsonValue::Number(item.distance as f64),
                    );
                    entry.insert(
                        "vector_distance".to_string(),
                        JsonValue::Number(item.distance as f64),
                    );
                    entry.insert("_score".to_string(), JsonValue::Number(score as f64));
                    entry.insert("score".to_string(), JsonValue::Number(score as f64));
                    entry.insert("final_score".to_string(), JsonValue::Number(score as f64));
                    entry.insert(
                        "red_collection".to_string(),
                        JsonValue::String(result.collection.clone()),
                    );
                    entry.insert(
                        "red_kind".to_string(),
                        JsonValue::String("vector".into()),
                    );
                    entry.insert(
                        "red_entity_type".to_string(),
                        JsonValue::String("vector".into()),
                    );
                    entry.insert(
                        "red_capabilities".to_string(),
                        JsonValue::String("vector,similarity,embedding".into()),
                    );
                    entry.insert(
                        "entity".to_string(),
                        match &item.entity {
                            Some(entity) => entity_to_json(entity),
                            None => JsonValue::Null,
                        },
                    );
                    JsonValue::Object(entry)
                })
                .collect(),
        ),
    })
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

    crate::json!({
        "matches": JsonValue::Array(matches.into_iter().map(scored_match_to_json).collect()),
        "scanned": result.scanned as f64,
        "execution_time_us": result.execution_time_us as f64,
        "explanation": result.explanation.clone(),
        "selection": selection,
    })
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
        .and_then(|value| (value.is_finite()).then_some((1.0 - value).max(0.0)));

    crate::json!({
        "entity": entity_to_json(&item.entity),
        "score": item.score as f64,
        "final_score": score as f64,
        "_score": score as f64,
        "entity_id": item.entity.logical_id().raw() as f64,
        "rid": item.entity.logical_id().raw() as f64,
        "red_collection": item.entity.kind.collection().to_string(),
        "red_kind": item.entity.kind.storage_type().to_string(),
        "red_entity_type": entity_type,
        "red_capabilities": capabilities,
        "created_at": item.entity.created_at as f64,
        "updated_at": item.entity.updated_at as f64,
        "red_sequence_id": item.entity.sequence_id as f64,
        "distance": distance
            .map(|value| JsonValue::Number(value as f64))
            .unwrap_or(JsonValue::Null),
        "_distance": distance
            .map(|value| JsonValue::Number(value as f64))
            .unwrap_or(JsonValue::Null),
        "vector_distance": distance
            .map(|value| JsonValue::Number(value as f64))
            .unwrap_or(JsonValue::Null),
        "components": match_components_json(&item.components),
        "path": match &item.path {
            Some(path) => JsonValue::Array(
                path.iter()
                    .map(|id| JsonValue::Number(id.raw() as f64))
                    .collect(),
            ),
            None => JsonValue::Null,
        },
    })
}

fn entity_capability_profile(entity: &UnifiedEntity) -> (String, String) {
    match (&entity.kind, &entity.data) {
        (crate::storage::EntityKind::TableRow { .. }, crate::storage::EntityData::Row(row)) => {
            let entity_type = if row.has_kv_shape() { "kv" } else { "table" };
            let mut capabilities = vec!["table".to_string(), "structured".to_string()];

            if row.has_kv_shape() {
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
    crate::json!({
        "vector_similarity": match components.vector_similarity {
            Some(value) => JsonValue::Number(value as f64),
            None => JsonValue::Null,
        },
        "text_relevance": match components.text_relevance {
            Some(value) => JsonValue::Number(value as f64),
            None => JsonValue::Null,
        },
        "graph_match": match components.graph_match {
            Some(value) => JsonValue::Number(value as f64),
            None => JsonValue::Null,
        },
        "structured_match": match components.structured_match {
            Some(value) => JsonValue::Number(value as f64),
            None => JsonValue::Null,
        },
        "filter_match": components.filter_match,
        "hop_distance": match components.hop_distance {
            Some(value) => JsonValue::Number(value as f64),
            None => JsonValue::Null,
        },
        "final_score": match components.final_score {
            Some(value) => JsonValue::Number(value as f64),
            None => JsonValue::Null,
        },
    })
}

pub(crate) fn context_search_result_json(
    result: &crate::runtime::ContextSearchResult,
) -> JsonValue {
    use crate::runtime::{
        ContextConnection, ContextConnectionType, ContextEntity, ContextSearchResult,
        ContextSummary, DiscoveryMethod,
    };

    fn entity_item_json(item: &ContextEntity) -> JsonValue {
        let (entity_type, capabilities) =
            crate::runtime::record_search_helpers::entity_type_and_capabilities(&item.entity);

        crate::json!({
            "entity": crate::presentation::entity_json::entity_json(&item.entity),
            "score": item.score as f64,
            "red_entity_type": entity_type.to_string(),
            "red_capabilities": JsonValue::Array(capabilities.into_iter().map(JsonValue::String).collect()),
            "discovery": match &item.discovery {
                DiscoveryMethod::Indexed { field } => {
                    let mut d = Map::new();
                    d.insert("type".to_string(), JsonValue::String("indexed".into()));
                    d.insert("field".to_string(), JsonValue::String(field.clone()));
                    JsonValue::Object(d)
                }
                DiscoveryMethod::GlobalScan => JsonValue::String("global_scan".into()),
                DiscoveryMethod::CrossReference {
                    source_id,
                    ref_type,
                } => {
                    let mut d = Map::new();
                    d.insert(
                        "type".to_string(),
                        JsonValue::String("cross_reference".into()),
                    );
                    d.insert(
                        "source_id".to_string(),
                        JsonValue::Number(*source_id as f64),
                    );
                    d.insert("ref_type".to_string(), JsonValue::String(ref_type.clone()));
                    JsonValue::Object(d)
                }
                DiscoveryMethod::GraphTraversal {
                    source_id,
                    edge_type,
                    depth,
                } => {
                    let mut d = Map::new();
                    d.insert(
                        "type".to_string(),
                        JsonValue::String("graph_traversal".into()),
                    );
                    d.insert(
                        "source_id".to_string(),
                        JsonValue::Number(*source_id as f64),
                    );
                    d.insert(
                        "edge_type".to_string(),
                        JsonValue::String(edge_type.clone()),
                    );
                    d.insert("depth".to_string(), JsonValue::Number(*depth as f64));
                    JsonValue::Object(d)
                }
                DiscoveryMethod::VectorQuery { similarity } => {
                    let mut d = Map::new();
                    d.insert(
                        "type".to_string(),
                        JsonValue::String("vector_query".into()),
                    );
                    d.insert(
                        "similarity".to_string(),
                        JsonValue::Number(*similarity as f64),
                    );
                    JsonValue::Object(d)
                }
            },
            "collection": item.collection.clone(),
        })
    }

    fn connection_json(conn: &ContextConnection) -> JsonValue {
        let mut obj =
            crate::json_map!({ "from_id": conn.from_id as f64, "to_id": conn.to_id as f64 });
        match &conn.connection_type {
            ContextConnectionType::CrossRef(ref_type) => {
                obj.insert("type".to_string(), JsonValue::String("cross_ref".into()));
                obj.insert("ref_type".to_string(), JsonValue::String(ref_type.clone()));
            }
            ContextConnectionType::GraphEdge(edge_type) => {
                obj.insert("type".to_string(), JsonValue::String("graph_edge".into()));
                obj.insert(
                    "edge_type".to_string(),
                    JsonValue::String(edge_type.clone()),
                );
            }
            ContextConnectionType::VectorSimilarity(sim) => {
                obj.insert(
                    "type".to_string(),
                    JsonValue::String("vector_similarity".into()),
                );
                obj.insert("similarity".to_string(), JsonValue::Number(*sim as f64));
            }
        }
        obj.insert("weight".to_string(), JsonValue::Number(conn.weight as f64));
        JsonValue::Object(obj)
    }

    let mut root = crate::json_map!({
        "query": result.query.clone(),
        "tables": JsonValue::Array(result.tables.iter().map(entity_item_json).collect()),
    });

    let mut graph = Map::new();
    graph.insert(
        "nodes".to_string(),
        JsonValue::Array(result.graph.nodes.iter().map(entity_item_json).collect()),
    );
    graph.insert(
        "edges".to_string(),
        JsonValue::Array(result.graph.edges.iter().map(entity_item_json).collect()),
    );
    root.insert("graph".to_string(), JsonValue::Object(graph));

    root.insert(
        "vectors".to_string(),
        JsonValue::Array(result.vectors.iter().map(entity_item_json).collect()),
    );
    root.insert(
        "documents".to_string(),
        JsonValue::Array(result.documents.iter().map(entity_item_json).collect()),
    );
    root.insert(
        "key_values".to_string(),
        JsonValue::Array(result.key_values.iter().map(entity_item_json).collect()),
    );
    root.insert(
        "connections".to_string(),
        JsonValue::Array(result.connections.iter().map(connection_json).collect()),
    );

    let mut summary = Map::new();
    summary.insert(
        "total_entities".to_string(),
        JsonValue::Number(result.summary.total_entities as f64),
    );
    summary.insert(
        "direct_matches".to_string(),
        JsonValue::Number(result.summary.direct_matches as f64),
    );
    summary.insert(
        "expanded_via_graph".to_string(),
        JsonValue::Number(result.summary.expanded_via_graph as f64),
    );
    summary.insert(
        "expanded_via_cross_refs".to_string(),
        JsonValue::Number(result.summary.expanded_via_cross_refs as f64),
    );
    summary.insert(
        "expanded_via_vector_query".to_string(),
        JsonValue::Number(result.summary.expanded_via_vector_query as f64),
    );
    summary.insert(
        "collections_searched".to_string(),
        JsonValue::Number(result.summary.collections_searched as f64),
    );
    summary.insert(
        "execution_time_us".to_string(),
        JsonValue::Number(result.summary.execution_time_us as f64),
    );
    summary.insert(
        "tiers_used".to_string(),
        JsonValue::Array(
            result
                .summary
                .tiers_used
                .iter()
                .map(|s| JsonValue::String(s.clone()))
                .collect(),
        ),
    );
    summary.insert(
        "entities_reindexed".to_string(),
        JsonValue::Number(result.summary.entities_reindexed as f64),
    );
    root.insert("summary".to_string(), JsonValue::Object(summary));

    JsonValue::Object(root)
}
