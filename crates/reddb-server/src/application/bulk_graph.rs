use super::entity_payload::{parse_create_edge_input, parse_create_node_input};
use super::ttl_payload::LIFETIME_NAMES;
use super::{
    CreateEdgeInput, CreateEntityOutput, CreateNodeInput, EntityUseCases, OperationContext,
    RuntimeEntityPortCtx,
};
use crate::json::{self, Map, Value};
use crate::{RedDBError, RedDBResult, RedDBRuntime};

#[derive(Clone, Copy)]
pub(crate) enum GraphKind {
    Node,
    Edge,
}

pub(crate) enum GraphInput {
    Node(CreateNodeInput),
    Edge(CreateEdgeInput),
}

impl GraphKind {
    pub(crate) fn parse(self, collection: &str, payload: &Value) -> RedDBResult<GraphInput> {
        match self {
            Self::Node => {
                parse_create_node_input(collection.to_owned(), payload).map(GraphInput::Node)
            }
            Self::Edge => {
                parse_create_edge_input(collection.to_owned(), payload).map(GraphInput::Edge)
            }
        }
    }
}

pub(crate) fn create<T, E>(
    runtime: &RedDBRuntime,
    items: impl ExactSizeIterator<Item = Result<GraphInput, E>>,
    node_context: Option<&dyn Fn() -> Result<OperationContext, E>>,
    write_error: impl Fn(RedDBError) -> E,
    present: impl Fn(CreateEntityOutput) -> T,
) -> RedDBResult<Result<Vec<T>, (usize, E)>> {
    let entities = EntityUseCases::new(runtime);
    runtime.store_whole_entity_list(items.len(), || {
        let mut outputs = Vec::with_capacity(items.len());
        for (index, item) in items.enumerate() {
            let indexed = |error| (index, error);
            let output = match item.map_err(indexed)? {
                GraphInput::Node(input) => match node_context {
                    Some(context) => {
                        let context = context().map_err(indexed)?;
                        runtime
                            .check_direct_write()
                            .and_then(|()| runtime.create_node_ctx(&context, input))
                    }
                    None => entities.create_node(input),
                },
                GraphInput::Edge(input) => entities.create_edge(input),
            };
            outputs.push(present(output.map_err(&write_error).map_err(indexed)?));
        }
        Ok(outputs)
    })
}

pub(crate) fn is_graph(
    runtime: &RedDBRuntime,
    collection: &str,
    payloads: &[&Map<String, Value>],
) -> bool {
    payloads
        .iter()
        .all(|payload| payload.get("label").and_then(Value::as_str).is_some())
        && matches!(
            runtime
                .db()
                .catalog_model_snapshot()
                .collections
                .iter()
                .find(|descriptor| descriptor.name == collection)
                .map(|descriptor| descriptor.declared_model.unwrap_or(descriptor.model)),
            Some(crate::catalog::CollectionModel::GRAPH)
        )
}

pub(crate) fn create_flat(
    runtime: &RedDBRuntime,
    collection: &str,
    payloads: &[&Map<String, Value>],
) -> RedDBResult<Value> {
    let items = payloads.iter().map(|payload| {
        let kind = if payload.contains_key("from") || payload.contains_key("to") {
            GraphKind::Edge
        } else {
            GraphKind::Node
        };
        kind.parse(collection, &normalize_flat_payload(kind, payload))
    });
    let ids = create(runtime, items, None, std::convert::identity, |out| {
        json::to_value(&out.id.raw())
    })?
    .map_err(|(_, error)| error)?;
    Ok(crate::json!({ "affected": ids.len() as f64, "ids": Value::Array(ids) }))
}

fn normalize_flat_payload(kind: GraphKind, payload: &Map<String, Value>) -> Value {
    if payload.contains_key("properties") || payload.contains_key("fields") {
        return Value::Object(payload.clone());
    }
    let mut normalized = Map::new();
    let mut properties = Map::new();
    for (key, value) in payload {
        let reserved = match key.as_str() {
            "label" | "metadata" | "_ttl_ms" | "_expires_at" => true,
            "from" | "to" | "weight" => matches!(kind, GraphKind::Edge),
            "node_type" | "links" | "embeddings" => matches!(kind, GraphKind::Node),
            _ => false,
        };
        if reserved || LIFETIME_NAMES.contains(&key.as_str()) {
            normalized.insert(key.clone(), value.clone());
        }
        if !reserved {
            properties.insert(key.clone(), value.clone());
        }
    }
    if !properties.is_empty() {
        normalized.insert("properties".to_string(), Value::Object(properties));
    }
    Value::Object(normalized)
}
