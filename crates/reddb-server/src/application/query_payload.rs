use crate::application::{
    json_input::{
        json_bool_field, json_f32_field, json_required_nonempty_str, json_string_list_field,
        json_trimmed_string_field, json_usize_field, normalize_ascii_token,
        parse_f32_array_json_value,
    },
    SearchContextInput, SearchHybridInput, SearchIndexInput, SearchIvfInput, SearchMultimodalInput,
    SearchSimilarInput, SearchTextInput,
};
use crate::json::Value as JsonValue;
use crate::runtime::{RuntimeFilter, RuntimeFilterValue, RuntimeGraphPattern, RuntimeQueryWeights};
use crate::{RedDBError, RedDBResult};

pub(crate) enum UnifiedSearchInput {
    Hybrid(SearchHybridInput),
    Multimodal(SearchMultimodalInput),
    Index(SearchIndexInput),
}

pub(crate) fn parse_text_search_input(payload: &JsonValue) -> RedDBResult<SearchTextInput> {
    let query = json_required_nonempty_str(payload, "query")?;
    let (entity_types, capabilities) = parse_search_filters(payload)?;

    Ok(SearchTextInput {
        query,
        collections: json_string_list_field(payload, "collections"),
        entity_types,
        capabilities,
        fields: json_string_list_field(payload, "fields"),
        limit: json_usize_field(payload, "limit"),
        fuzzy: json_bool_field(payload, "fuzzy").unwrap_or(false),
    })
}

pub(crate) fn parse_multimodal_search_input(
    payload: &JsonValue,
) -> RedDBResult<SearchMultimodalInput> {
    let query = parse_required_query_or_key(payload)?;
    let (entity_types, capabilities) = parse_search_filters(payload)?;

    Ok(SearchMultimodalInput {
        query,
        collections: json_string_list_field(payload, "collections"),
        entity_types,
        capabilities,
        limit: json_usize_field(payload, "limit"),
    })
}

pub(crate) fn parse_unified_search_input(payload: &JsonValue) -> RedDBResult<UnifiedSearchInput> {
    if payload_requests_index(payload) {
        return parse_index_search_input(payload).map(UnifiedSearchInput::Index);
    }

    match parse_search_mode(payload)? {
        SearchMode::Index => parse_index_search_input(payload).map(UnifiedSearchInput::Index),
        SearchMode::Hybrid => {
            parse_hybrid_search_input(payload, "unified search").map(UnifiedSearchInput::Hybrid)
        }
        SearchMode::Multimodal => {
            parse_multimodal_search_input(payload).map(UnifiedSearchInput::Multimodal)
        }
        SearchMode::Auto if payload_requests_hybrid(payload) => {
            parse_hybrid_search_input(payload, "unified search").map(UnifiedSearchInput::Hybrid)
        }
        SearchMode::Auto => {
            parse_multimodal_search_input(payload).map(UnifiedSearchInput::Multimodal)
        }
    }
}

pub(crate) fn parse_index_search_input(payload: &JsonValue) -> RedDBResult<SearchIndexInput> {
    let (entity_types, capabilities) = parse_search_filters(payload)?;
    let lookup = parse_lookup_object(payload)?;

    Ok(SearchIndexInput {
        index: lookup_or_payload_string(payload, lookup, "index")?,
        value: lookup_or_payload_string(payload, lookup, "value")?,
        exact: lookup_or_payload_bool(payload, lookup, "exact")?.unwrap_or(true),
        collections: json_string_list_field(payload, "collections"),
        entity_types,
        capabilities,
        limit: json_usize_field(payload, "limit"),
    })
}

pub(crate) fn parse_hybrid_search_input(
    payload: &JsonValue,
    search_kind: &str,
) -> RedDBResult<SearchHybridInput> {
    let query = parse_optional_query(payload)?;
    let vector = optional_json_vector_field(payload, "vector")?;
    if vector.is_none() && query.is_none() {
        return Err(RedDBError::Query(format!(
            "field 'query' or 'vector' is required for {search_kind}"
        )));
    }
    let (entity_types, capabilities) = parse_search_filters(payload)?;

    Ok(SearchHybridInput {
        vector,
        query,
        k: json_usize_field(payload, "k"),
        collections: json_string_list_field(payload, "collections"),
        entity_types,
        capabilities,
        graph_pattern: json_graph_pattern(payload)?,
        filters: json_filters(payload)?,
        weights: json_weights(payload),
        min_score: json_f32_field(payload, "min_score"),
        limit: json_usize_field(payload, "limit"),
    })
}

pub(crate) fn parse_similar_search_input(
    collection: String,
    payload: &JsonValue,
) -> RedDBResult<SearchSimilarInput> {
    if collection.trim().is_empty() {
        return Err(RedDBError::Query("collection cannot be empty".to_string()));
    }

    let text = json_trimmed_string_field(payload, "text");
    let provider = json_trimmed_string_field(payload, "provider");
    let vector = if text.is_some() {
        Vec::new()
    } else {
        json_vector_field(payload, "vector")?
    };

    Ok(SearchSimilarInput {
        collection,
        vector,
        k: json_usize_field(payload, "k").unwrap_or(10).max(1),
        min_score: json_f32_field(payload, "min_score").unwrap_or(0.0),
        text,
        provider,
    })
}

pub(crate) fn parse_ivf_search_input(
    collection: String,
    payload: &JsonValue,
) -> RedDBResult<SearchIvfInput> {
    if collection.trim().is_empty() {
        return Err(RedDBError::Query("collection cannot be empty".to_string()));
    }
    Ok(SearchIvfInput {
        collection,
        vector: json_vector_field(payload, "vector")?,
        k: json_usize_field(payload, "k").unwrap_or(10).max(1),
        n_lists: json_usize_field(payload, "n_lists").unwrap_or(32).max(1),
        n_probes: json_usize_field(payload, "n_probes"),
    })
}

pub(crate) fn normalize_search_selection(
    entity_type_values: &[String],
    capability_values: &[String],
) -> RedDBResult<(Option<Vec<String>>, Option<Vec<String>>)> {
    collect_search_filters(
        entity_type_values.iter().flat_map(|raw| split_filter_values(raw)),
        capability_values.iter().flat_map(|raw| split_filter_values(raw)),
    )
}

pub(crate) fn parse_json_search_selection(
    payload: &JsonValue,
) -> RedDBResult<(Option<Vec<String>>, Option<Vec<String>>)> {
    parse_search_filters(payload)
}

fn parse_search_filters(
    payload: &JsonValue,
) -> RedDBResult<(Option<Vec<String>>, Option<Vec<String>>)> {
    let entity_values = parse_string_array_or_scalar(payload, "entity_types")?.unwrap_or_default();
    let cap_values = parse_string_array_or_scalar(payload, "capabilities")?.unwrap_or_default();
    collect_search_filters(entity_values, cap_values)
}

fn collect_search_filters(
    entity_values: impl IntoIterator<Item = String>,
    capability_values: impl IntoIterator<Item = String>,
) -> RedDBResult<(Option<Vec<String>>, Option<Vec<String>>)> {
    let mut entity_types = Vec::new();
    let mut capabilities = Vec::new();

    for value in entity_values {
        if !apply_entity_type_alias(&value, &mut entity_types, &mut capabilities)? {
            return Ok((None, None));
        }
    }
    for value in capability_values {
        if !normalize_capability_filter(&value, &mut capabilities)? {
            return Ok((None, None));
        }
    }

    Ok((
        normalize_search_filter_list(entity_types),
        normalize_search_filter_list(capabilities),
    ))
}

fn parse_string_array_or_scalar(
    payload: &JsonValue,
    field: &str,
) -> RedDBResult<Option<Vec<String>>> {
    match payload.get(field) {
        None | Some(JsonValue::Null) => Ok(None),
        Some(JsonValue::String(value)) => {
            let values = split_filter_values(value);
            Ok((!values.is_empty()).then_some(values))
        }
        Some(JsonValue::Array(values)) => {
            let mut out = Vec::with_capacity(values.len());
            for value in values {
                let Some(text) = value.as_str() else {
                    return Err(RedDBError::Query(format!(
                        "field '{field}' must be a string or array of strings"
                    )));
                };
                out.extend(split_filter_values(text));
            }
            Ok((!out.is_empty()).then_some(out))
        }
        Some(_) => Err(RedDBError::Query(format!(
            "field '{field}' must be a string, array of strings, or omitted"
        ))),
    }
}

fn split_filter_values(raw: &str) -> Vec<String> {
    raw.split(',')
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(ToString::to_string)
        .collect()
}

fn apply_entity_type_alias(
    value: &str,
    entity_types: &mut Vec<String>,
    capabilities: &mut Vec<String>,
) -> RedDBResult<bool> {
    let token = normalize_ascii_token(value);
    match token.as_str() {
        "all" | "any" | "*" | "entity" | "entities" => return Ok(false),
        "table" | "row" | "rows" | "structured" => entity_types.push("table".to_string()),
        "kv" | "kvs" | "keyvalue" | "keyvalues" => entity_types.push("kv".to_string()),
        "document" | "doc" | "documents" => capabilities.push("document".to_string()),
        "vector" | "vectors" | "embedding" | "embeddings" | "similarity" | "similarities" => {
            entity_types.push("vector".to_string());
        }
        "graph" | "graphs" | "node" | "nodes" => {
            entity_types.push("graph_node".to_string());
            entity_types.push("graph_edge".to_string());
        }
        "graph_node" | "graphnode" | "graph_node_type" => {
            entity_types.push("graph_node".to_string());
        }
        "graph_edge" | "graphedge" | "graph_edge_type" => {
            entity_types.push("graph_edge".to_string());
        }
        other => {
            return Err(RedDBError::Query(format!(
                "invalid entity_types value '{other}'"
            )));
        }
    }
    Ok(true)
}

fn normalize_capability_filter(value: &str, capabilities: &mut Vec<String>) -> RedDBResult<bool> {
    let token = normalize_ascii_token(value);
    let canonical = match token.as_str() {
        "all" | "any" | "*" => return Ok(false),
        "table" => "table",
        "kv" | "kvs" | "keyvalue" | "keyvalues" => "kv",
        "structured" => "structured",
        "document" | "doc" | "documents" => "document",
        "vector" | "vectors" => "vector",
        "similarity" | "similarities" => "similarity",
        "embedding" | "embeddings" => "embedding",
        "graph" => "graph",
        "graph_node" | "graphnode" => "graph_node",
        "graph_edge" | "graphedge" => "graph_edge",
        other => {
            return Err(RedDBError::Query(format!(
                "invalid capabilities value '{other}'"
            )));
        }
    };
    capabilities.push(canonical.to_string());
    Ok(true)
}

fn normalize_search_filter_list(mut values: Vec<String>) -> Option<Vec<String>> {
    values.sort();
    values.dedup();
    (!values.is_empty()).then_some(values)
}

#[derive(Debug, Clone, Copy)]
enum SearchMode {
    Auto,
    Hybrid,
    Multimodal,
    Index,
}

fn parse_search_mode(payload: &JsonValue) -> RedDBResult<SearchMode> {
    let Some(mode) = payload
        .get("mode")
        .or_else(|| payload.get("search_mode"))
        .and_then(JsonValue::as_str)
    else {
        return Ok(SearchMode::Auto);
    };

    match mode.trim().to_ascii_lowercase().as_str() {
        "auto" => Ok(SearchMode::Auto),
        "hybrid" | "semantic" | "universal" => Ok(SearchMode::Hybrid),
        "multimodal" | "lookup" | "global" => Ok(SearchMode::Multimodal),
        "index" | "indexed" => Ok(SearchMode::Index),
        other => Err(RedDBError::Query(format!(
            "invalid search mode '{other}'. expected auto, hybrid, multimodal, or index"
        ))),
    }
}

fn payload_requests_hybrid(payload: &JsonValue) -> bool {
    ["vector", "graph", "filters", "weights", "min_score", "k"]
        .into_iter()
        .any(|key| payload.get(key).is_some())
}

fn payload_requests_index(payload: &JsonValue) -> bool {
    ["lookup", "index", "value"]
        .into_iter()
        .any(|key| payload.get(key).is_some())
}

fn parse_lookup_object(
    payload: &JsonValue,
) -> RedDBResult<Option<&crate::serde_json::Map<String, JsonValue>>> {
    match payload.get("lookup") {
        None | Some(JsonValue::Null) => Ok(None),
        Some(value) => value.as_object().map(Some).ok_or_else(|| {
            RedDBError::Query("field 'lookup' must be an object when present".to_string())
        }),
    }
}

fn require_nonempty_str_value(value: &JsonValue, field: &str) -> RedDBResult<String> {
    let text = value
        .as_str()
        .ok_or_else(|| RedDBError::Query(format!("field '{field}' must be a string")))?
        .trim();
    if text.is_empty() {
        return Err(RedDBError::Query(format!("field '{field}' cannot be empty")));
    }
    Ok(text.to_string())
}

fn lookup_or_payload_string(
    payload: &JsonValue,
    lookup: Option<&crate::serde_json::Map<String, JsonValue>>,
    field: &str,
) -> RedDBResult<String> {
    let value = lookup
        .and_then(|item| item.get(field))
        .or_else(|| payload.get(field))
        .ok_or_else(|| RedDBError::Query(format!("field '{field}' must be a string")))?;
    require_nonempty_str_value(value, field)
}

fn lookup_or_payload_bool(
    payload: &JsonValue,
    lookup: Option<&crate::serde_json::Map<String, JsonValue>>,
    field: &str,
) -> RedDBResult<Option<bool>> {
    match lookup
        .and_then(|item| item.get(field))
        .or_else(|| payload.get(field))
    {
        None | Some(JsonValue::Null) => Ok(None),
        Some(value) => value
            .as_bool()
            .map(Some)
            .ok_or_else(|| RedDBError::Query(format!("field '{field}' must be a boolean"))),
    }
}

fn parse_required_query_or_key(payload: &JsonValue) -> RedDBResult<String> {
    for field in ["query", "key"] {
        if let Some(value) = payload.get(field).filter(|v| v.as_str().is_some()) {
            return require_nonempty_str_value(value, field);
        }
    }
    Err(RedDBError::Query(
        "field 'query' or 'key' must be a string".to_string(),
    ))
}

fn parse_optional_query(payload: &JsonValue) -> RedDBResult<Option<String>> {
    match payload.get("query") {
        None | Some(JsonValue::Null) => Ok(None),
        Some(value) => require_nonempty_str_value(value, "query").map(Some),
    }
}

pub(crate) fn parse_context_search_input(payload: &JsonValue) -> RedDBResult<SearchContextInput> {
    Ok(SearchContextInput {
        query: json_required_nonempty_str(payload, "query")?,
        field: json_trimmed_string_field(payload, "field"),
        vector: optional_json_vector_field(payload, "vector")?,
        collections: json_string_list_field(payload, "collections"),
        graph_depth: json_usize_field(payload, "graph_depth"),
        graph_max_edges: json_usize_field(payload, "graph_max_edges"),
        max_cross_refs: json_usize_field(payload, "max_cross_refs"),
        follow_cross_refs: json_bool_field(payload, "follow_cross_refs"),
        expand_graph: json_bool_field(payload, "expand_graph"),
        global_scan: json_bool_field(payload, "global_scan"),
        reindex: json_bool_field(payload, "reindex"),
        limit: json_usize_field(payload, "limit"),
        min_score: json_f32_field(payload, "min_score"),
    })
}

fn json_vector_field(payload: &JsonValue, field: &str) -> RedDBResult<Vec<f32>> {
    let value = payload
        .get(field)
        .ok_or_else(|| RedDBError::Query(format!("field '{field}' must be an array")))?;
    parse_f32_array_json_value(value, field, true)
}

fn optional_json_vector_field(payload: &JsonValue, field: &str) -> RedDBResult<Option<Vec<f32>>> {
    match payload.get(field) {
        Some(JsonValue::Null) | None => Ok(None),
        Some(_) => json_vector_field(payload, field).map(Some),
    }
}

fn json_graph_pattern(payload: &JsonValue) -> RedDBResult<Option<RuntimeGraphPattern>> {
    let Some(graph) = payload.get("graph") else {
        return Ok(None);
    };
    let Some(graph) = graph.as_object() else {
        return Err(RedDBError::Query(
            "field 'graph' must be an object".to_string(),
        ));
    };

    Ok(Some(RuntimeGraphPattern {
        node_label: graph.get("label").and_then(JsonValue::as_str).map(str::to_string),
        node_type: graph
            .get("node_type")
            .and_then(JsonValue::as_str)
            .map(str::to_string),
        edge_labels: graph
            .get("edge_labels")
            .and_then(JsonValue::as_array)
            .map(|values| {
                values
                    .iter()
                    .filter_map(JsonValue::as_str)
                    .map(str::to_string)
                    .collect()
            })
            .unwrap_or_default(),
    }))
}

fn json_weights(payload: &JsonValue) -> Option<RuntimeQueryWeights> {
    let weights = payload.get("weights")?.as_object()?;
    let weight = |key: &str, default: f64| {
        weights.get(key).and_then(JsonValue::as_f64).unwrap_or(default) as f32
    };
    Some(RuntimeQueryWeights {
        vector: weight("vector", 0.5),
        graph: weight("graph", 0.3),
        filter: weight("filter", 0.2),
    })
}

fn json_filters(payload: &JsonValue) -> RedDBResult<Vec<RuntimeFilter>> {
    let Some(values) = payload.get("filters") else {
        return Ok(Vec::new());
    };
    let Some(values) = values.as_array() else {
        return Err(RedDBError::Query(
            "field 'filters' must be an array".to_string(),
        ));
    };

    let mut filters = Vec::with_capacity(values.len());
    for value in values {
        let Some(object) = value.as_object() else {
            return Err(RedDBError::Query("every filter must be an object".to_string()));
        };
        let req_str = |k: &str| {
            object.get(k).and_then(JsonValue::as_str).ok_or_else(|| {
                RedDBError::Query(format!("every filter must contain a string field named '{k}'"))
            })
        };
        filters.push(RuntimeFilter {
            field: req_str("field")?.to_string(),
            op: req_str("op")?.to_string(),
            value: object.get("value").map(json_filter_value).transpose()?,
        });
    }

    Ok(filters)
}

fn json_filter_value(value: &JsonValue) -> RedDBResult<RuntimeFilterValue> {
    Ok(match value {
        JsonValue::Null => RuntimeFilterValue::Null,
        JsonValue::Bool(value) => RuntimeFilterValue::Bool(*value),
        JsonValue::Integer(value) => RuntimeFilterValue::Int(*value),
        JsonValue::Number(value) if value.fract().abs() < f64::EPSILON => {
            RuntimeFilterValue::Int(*value as i64)
        }
        JsonValue::Number(value) => RuntimeFilterValue::Float(*value),
        JsonValue::Decimal(value) | JsonValue::String(value) => {
            RuntimeFilterValue::String(value.clone())
        }
        JsonValue::Array(values) => RuntimeFilterValue::List(
            values
                .iter()
                .map(json_filter_value)
                .collect::<Result<Vec<_>, _>>()?,
        ),
        JsonValue::Object(object) => {
            if let (Some(start), Some(end)) = (object.get("start"), object.get("end")) {
                RuntimeFilterValue::Range(
                    Box::new(json_filter_value(start)?),
                    Box::new(json_filter_value(end)?),
                )
            } else {
                return Err(RedDBError::Query(
                    "filter object values must be either scalars, arrays, or {start,end} ranges"
                        .to_string(),
                ));
            }
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_entity_type_alias_accepts_kv_shortcuts() {
        let (mut entity_types, mut capabilities) = (Vec::new(), Vec::new());
        assert!(apply_entity_type_alias("kv", &mut entity_types, &mut capabilities).is_ok());
        assert_eq!(entity_types, vec!["kv".to_string()]);
        assert!(capabilities.is_empty());
    }

    #[test]
    fn parse_capability_alias_accepts_kv_shortcuts() {
        let mut capabilities = Vec::new();
        assert!(normalize_capability_filter("key-value", &mut capabilities).is_ok());
        assert_eq!(capabilities, vec!["kv".to_string()]);
    }

    #[test]
    fn parse_unified_prefers_lookup_payload() {
        let payload: JsonValue = crate::json::from_str(
            r#"{"lookup":{"index":"cpf","value":"000.000.000-00"},"mode":"hybrid"}"#,
        )
        .expect("valid json");
        let input = parse_unified_search_input(&payload).expect("lookup should parse");
        assert!(matches!(input, UnifiedSearchInput::Index(_)));
    }

    #[test]
    fn parse_index_payload_supports_top_level_fields() {
        let payload: JsonValue = crate::json::from_str(
            r#"{"mode":"index","index":"cpf","value":"000.000.000-00","exact":false}"#,
        )
        .expect("valid json");
        let UnifiedSearchInput::Index(input) =
            parse_unified_search_input(&payload).expect("index payload should parse")
        else {
            panic!("expected index input");
        };
        assert_eq!(input.index, "cpf");
        assert_eq!(input.value, "000.000.000-00");
        assert!(!input.exact);
    }
}
