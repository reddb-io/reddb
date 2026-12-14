use super::*;
use crate::runtime::execution_context::current_auth_identity;
use crate::runtime::graph_dsl::{
    edge_allowed, graph_adjacent_edges, graph_edge_label, graph_node_label,
    materialize_graph_with_projection, merge_edge_filters, native_graph_read_scope,
    resolve_graph_node_id, stored_node_to_runtime,
};
use crate::runtime::rls_injection::{edge_passes_rls, node_passes_rls};

impl RedDBRuntime {
    /// Finds a minimum-hop path with two BFS frontiers. The result reports the
    /// BFS algorithm family through [`RuntimeGraphPathResult::algorithm`].
    pub fn graph_bidirectional_shortest_path(
        &self,
        source: &str,
        target: &str,
        direction: RuntimeGraphDirection,
        edge_labels: Option<Vec<String>>,
        projection: Option<RuntimeGraphProjection>,
    ) -> RedDBResult<RuntimeGraphPathResult> {
        let projection = projection.as_ref();
        let _scope = native_graph_read_scope(self)?;
        let edge_filters = merge_edge_filters(edge_labels, projection);
        let mut memory = GraphMemory::new(self);
        if projection.is_none() {
            if let (Some(source), Some(target)) = (logical_id(source), logical_id(target)) {
                let store = self.db().store();
                let mut index = SearchGraphRead {
                    runtime: self,
                    store: store.as_ref(),
                    snapshot: capture_current_snapshot(),
                    collections: store.list_collections(),
                    nodes: HashMap::new(),
                    endpoints: HashMap::new(),
                    adjacency: HashMap::new(),
                };
                let mut access = PathAccess {
                    role: current_auth_identity().map(|(_, role)| role),
                    ..PathAccess::default()
                };
                if access.node_allowed(&mut index, source, &mut memory)?
                    && access.node_allowed(&mut index, target, &mut memory)?
                {
                    let (path, nodes_visited) = bidirectional_search(
                        source,
                        target,
                        direction,
                        &mut memory,
                        |node, direction, memory, consume| {
                            access.visit_adjacent(
                                &mut index,
                                node,
                                direction,
                                edge_filters.as_ref(),
                                memory,
                                consume,
                            )
                        },
                    )?;
                    let path = path.map(|path| {
                        path.into_runtime(|id| {
                            access
                                .nodes
                                .remove(&id)
                                .flatten()
                                .expect("path node passed policy")
                        })
                    });
                    return Ok(path_result(source, target, direction, path, nodes_visited));
                }
                // A numeric input can also be a label. Preserve normal endpoint resolution.
            }
        }

        let graph = materialize_graph_with_projection(self, projection)?;
        let source = materialized_id(&resolve_graph_node_id(&graph, source)?);
        let target = materialized_id(&resolve_graph_node_id(&graph, target)?);
        let (path, nodes_visited) = bidirectional_search(
            source,
            target,
            direction,
            &mut memory,
            |node, direction, memory, consume| {
                for (neighbor, edge) in graph_adjacent_edges(
                    &graph,
                    &node.raw().to_string(),
                    direction,
                    edge_filters.as_ref(),
                ) {
                    function_budget::charge(1)?;
                    if !consume(materialized_id(&neighbor), edge, memory)? {
                        break;
                    }
                }
                Ok(())
            },
        )?;
        let path = path.map(|path| {
            path.into_runtime(|id| {
                stored_node_to_runtime(
                    graph
                        .get_node(&id.raw().to_string())
                        .expect("path node exists"),
                )
            })
        });
        Ok(path_result(source, target, direction, path, nodes_visited))
    }
}

fn logical_id(input: &str) -> Option<EntityId> {
    let id: u64 = input.parse().ok()?;
    (id.to_string() == input).then(|| EntityId::new(id))
}

fn materialized_id(id: &str) -> EntityId {
    EntityId::new(
        id.parse()
            .expect("materialized graph keys are numeric logical IDs"),
    )
}

fn path_result(
    source: EntityId,
    target: EntityId,
    direction: RuntimeGraphDirection,
    path: Option<RuntimeGraphPath>,
    nodes_visited: usize,
) -> RuntimeGraphPathResult {
    RuntimeGraphPathResult {
        source: source.raw().to_string(),
        target: target.raw().to_string(),
        direction,
        algorithm: RuntimeGraphPathAlgorithm::Bfs,
        nodes_visited,
        negative_cycle_detected: None,
        path,
    }
}

#[derive(Default)]
struct PathAccess {
    role: Option<crate::auth::Role>,
    nodes: HashMap<EntityId, Option<RuntimeGraphNode>>,
    node_policies: HashMap<String, Option<reddb_rql::ast::Filter>>,
    edge_policies: HashMap<String, Option<reddb_rql::ast::Filter>>,
}

impl PathAccess {
    fn node_allowed(
        &mut self,
        graph: &mut SearchGraphRead<'_>,
        id: EntityId,
        memory: &mut GraphMemory<'_>,
    ) -> RedDBResult<bool> {
        use std::collections::hash_map::Entry;

        let slot = match self.nodes.entry(id) {
            Entry::Occupied(slot) => return Ok(slot.get().is_some()),
            Entry::Vacant(slot) => slot,
        };
        graph.node(id, memory)?;
        let mut scratch = memory.scratch();
        let mut node = None;
        if let Some(location) = graph.nodes.get(&id).and_then(Option::as_ref) {
            let entity = scratch.entity_if(
                graph.store,
                &location.collection,
                location.physical_id,
                |entity| graph.visible(entity) && entity.logical_id() == id,
            )?;
            if let Some(entity) = entity {
                if let EntityKind::GraphNode(data) = &entity.kind {
                    if node_passes_rls(
                        graph.runtime,
                        &location.collection,
                        self.role.as_ref().map(|role| role.as_str()),
                        &mut self.node_policies,
                        &entity,
                    ) {
                        memory.admit(2 * (20 + data.label.len() + data.node_type.len()))?;
                        node = Some(RuntimeGraphNode {
                            id: id.raw().to_string(),
                            label: data.label.clone(),
                            node_type: graph_node_label(&data.node_type),
                            out_edge_count: 0,
                            in_edge_count: 0,
                        });
                    }
                }
            }
        }
        memory.entry::<(EntityId, Option<RuntimeGraphNode>)>(0)?;
        Ok(slot.insert(node).is_some())
    }

    fn visit_adjacent<'a>(
        &mut self,
        graph: &mut SearchGraphRead<'_>,
        current: EntityId,
        direction: RuntimeGraphDirection,
        filters: Option<&BTreeSet<String>>,
        memory: &mut GraphMemory<'a>,
        consume: &mut VisitNeighbor<'a, '_>,
    ) -> RedDBResult<()> {
        let mut last_seen = None;
        graph.visit_incident_edge_candidates(current, memory, |graph, batch, memory| {
            for (id, collection_index) in batch {
                function_budget::charge(1)?;
                if last_seen == Some(*id) {
                    continue;
                }
                let mut entity_memory = memory.scratch();
                let collection = &graph.collections[*collection_index];
                let Some(entity) =
                    entity_memory
                        .entity_if(graph.store, collection, *id, |entity| graph.visible(entity))?
                else {
                    continue;
                };
                // The first visible physical copy wins even when policy denies it.
                last_seen = Some(*id);
                let EntityKind::GraphEdge(edge) = &entity.kind else {
                    continue;
                };
                let edge_type = graph_edge_label(&edge.label);
                if !edge_allowed(&edge_type, filters)
                    || !edge_passes_rls(
                        graph.runtime,
                        collection,
                        self.role.as_ref().map(|role| role.as_str()),
                        &mut self.edge_policies,
                        &entity,
                    )
                {
                    continue;
                }
                let Some(from) = graph.endpoint(&edge.from_node, memory)? else {
                    continue;
                };
                let Some(to) = graph.endpoint(&edge.to_node, memory)? else {
                    continue;
                };
                let neighbor = match direction {
                    RuntimeGraphDirection::Outgoing | RuntimeGraphDirection::Both
                        if from == current =>
                    {
                        to
                    }
                    RuntimeGraphDirection::Incoming | RuntimeGraphDirection::Both
                        if to == current =>
                    {
                        from
                    }
                    _ => continue,
                };
                if !self.node_allowed(graph, neighbor, memory)? {
                    continue;
                }
                entity_memory.entry::<RuntimeGraphEdge>(40 + edge_type.len())?;
                let edge = RuntimeGraphEdge {
                    source: from.raw().to_string(),
                    target: to.raw().to_string(),
                    edge_type,
                    weight: match &entity.data {
                        EntityData::Edge(data) => data.weight,
                        _ => edge.weight as f32 / 1000.0,
                    },
                };
                if !consume(neighbor, edge, memory)? {
                    return Ok(false);
                }
            }
            Ok(true)
        })
    }
}

#[derive(Debug)]
struct HopPath {
    nodes: Vec<EntityId>,
    edges: Vec<RuntimeGraphEdge>,
}

impl HopPath {
    fn into_runtime(self, node: impl FnMut(EntityId) -> RuntimeGraphNode) -> RuntimeGraphPath {
        RuntimeGraphPath {
            hop_count: self.edges.len(),
            total_weight: self.edges.iter().map(|edge| f64::from(edge.weight)).sum(),
            nodes: self.nodes.into_iter().map(node).collect(),
            edges: self.edges,
        }
    }
}

type Previous = HashMap<EntityId, Option<(EntityId, RuntimeGraphEdge)>>;

struct SearchSide {
    previous: Previous,
    frontier: Vec<EntityId>,
    depth: usize,
}

impl SearchSide {
    fn new(start: EntityId) -> Self {
        Self {
            previous: HashMap::from([(start, None)]),
            frontier: vec![start],
            depth: 0,
        }
    }
}

type VisitNeighbor<'a, 'callback> =
    dyn FnMut(EntityId, RuntimeGraphEdge, &mut GraphMemory<'a>) -> RedDBResult<bool> + 'callback;

fn bidirectional_search<'a>(
    source: EntityId,
    target: EntityId,
    direction: RuntimeGraphDirection,
    memory: &mut GraphMemory<'a>,
    mut adjacent: impl FnMut(
        EntityId,
        RuntimeGraphDirection,
        &mut GraphMemory<'a>,
        &mut VisitNeighbor<'a, '_>,
    ) -> RedDBResult<()>,
) -> RedDBResult<(Option<HopPath>, usize)> {
    if source == target {
        return Ok((
            Some(HopPath {
                nodes: vec![source],
                edges: Vec::new(),
            }),
            1,
        ));
    }
    let reverse = match direction {
        RuntimeGraphDirection::Outgoing => RuntimeGraphDirection::Incoming,
        RuntimeGraphDirection::Incoming => RuntimeGraphDirection::Outgoing,
        RuntimeGraphDirection::Both => RuntimeGraphDirection::Both,
    };
    memory.entry::<(EntityId, Option<(EntityId, RuntimeGraphEdge)>)>(0)?;
    memory.entry::<(EntityId, Option<(EntityId, RuntimeGraphEdge)>)>(0)?;
    let mut forward = SearchSide::new(source);
    let mut backward = SearchSide::new(target);
    let mut nodes_visited = 0;
    while !forward.frontier.is_empty() && !backward.frontier.is_empty() {
        let (side, other, direction) = if (forward.frontier.len(), forward.depth)
            <= (backward.frontier.len(), backward.depth)
        {
            (&mut forward, &backward, direction)
        } else {
            (&mut backward, &forward, reverse)
        };
        let mut next = Vec::new();
        // Both visited sets contain complete BFS layers. Before they meet,
        // expanding either full frontier preserves the minimum-hop distance.
        for &current in &side.frontier {
            function_budget::charge(1)?;
            nodes_visited += 1;
            let mut meeting = None;
            adjacent(current, direction, memory, &mut |neighbor, edge, memory| {
                if let std::collections::hash_map::Entry::Vacant(slot) =
                    side.previous.entry(neighbor)
                {
                    admit_path_edge(memory, &edge)?;
                    slot.insert(Some((current, edge)));
                    if other.previous.contains_key(&neighbor) {
                        meeting = Some(neighbor);
                        return Ok(false);
                    }
                    next.push(neighbor);
                }
                Ok(true)
            })?;
            if let Some(meeting) = meeting {
                return Ok((
                    Some(join_paths(meeting, forward.previous, backward.previous)),
                    nodes_visited,
                ));
            }
        }
        side.frontier = next;
        side.depth += 1;
    }
    Ok((None, nodes_visited))
}

fn admit_path_edge(memory: &mut GraphMemory<'_>, edge: &RuntimeGraphEdge) -> RedDBResult<()> {
    memory.entry::<(EntityId, Option<(EntityId, RuntimeGraphEdge)>)>(
        edge.source.len() + edge.target.len() + edge.edge_type.len(),
    )
}

fn join_paths(meeting: EntityId, mut forward: Previous, mut backward: Previous) -> HopPath {
    let mut nodes = vec![meeting];
    let mut edges = Vec::new();
    let mut current = meeting;
    while let Some((parent, edge)) = forward
        .remove(&current)
        .expect("forward predecessor exists")
    {
        nodes.push(parent);
        edges.push(edge);
        current = parent;
    }
    nodes.reverse();
    edges.reverse();
    current = meeting;
    while let Some((parent, edge)) = backward
        .remove(&current)
        .expect("backward predecessor exists")
    {
        nodes.push(parent);
        edges.push(edge);
        current = parent;
    }
    HopPath { nodes, edges }
}
