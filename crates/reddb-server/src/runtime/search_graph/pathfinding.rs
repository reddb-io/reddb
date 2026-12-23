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
        if projection.is_none() {
            if let (Some(source), Some(target)) = (logical_id(source), logical_id(target)) {
                if let Some(result) =
                    self.indexed_shortest_path(source, target, direction, edge_filters.as_ref())?
                {
                    return Ok(result);
                }
            }
        }

        let mut memory = GraphMemory::new(self);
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
        let path = path
            .map(|path| {
                path.into_runtime(&mut memory, |id| {
                    stored_node_to_runtime(
                        graph
                            .get_node(&id.raw().to_string())
                            .expect("path node exists"),
                    )
                })
            })
            .transpose()?;
        Ok(path_result(source, target, direction, path, nodes_visited))
    }

    /// Search the in-memory graph indexes. `None` sends the caller to the
    /// materialized graph: an endpoint is not a readable node ID (it can still
    /// be a label), or the indexes do not hold every readable row.
    fn indexed_shortest_path(
        &self,
        source: EntityId,
        target: EntityId,
        direction: RuntimeGraphDirection,
        edge_filters: Option<&BTreeSet<String>>,
    ) -> RedDBResult<Option<RuntimeGraphPathResult>> {
        let store = self.db().store();
        let mut collections = store.list_collections();
        self.retain_graph_readable(&mut collections);
        let _row_policies = self.prepare_read_policies(None)?;
        let mut memory = GraphMemory::new(self);
        let Some(coverage) = indexed_coverage(&store, &collections, &memory)? else {
            return Ok(None);
        };
        let mut index = SearchGraphRead {
            runtime: self,
            store: store.as_ref(),
            snapshot: capture_current_snapshot(),
            collections,
            nodes: HashMap::new(),
            endpoints: HashMap::new(),
            adjacency: HashMap::new(),
        };
        let mut access = PathAccess {
            role: current_auth_identity().map(|(_, role)| role),
            ..PathAccess::default()
        };
        if !access.node_allowed(&mut index, source, &mut memory)?
            || !access.node_allowed(&mut index, target, &mut memory)?
        {
            return Ok(None);
        }
        #[cfg(test)]
        tests::run_during_indexed_search();
        let (path, nodes_visited) = bidirectional_search(
            source,
            target,
            direction,
            &mut memory,
            |node, direction, memory, consume| {
                access.visit_adjacent(&mut index, node, direction, edge_filters, memory, consume)
            },
        )?;
        // A checkpoint may have moved rows out of the indexes meanwhile. Both a
        // missing path and a found one can then be wrong.
        let unchanged = index
            .collections
            .iter()
            .zip(&coverage)
            .all(|(collection, source)| source.is_current(&store, collection));
        if !unchanged {
            return Ok(None);
        }
        let path = path
            .map(|path| {
                path.into_runtime(&mut memory, |id| {
                    access
                        .nodes
                        .remove(&id)
                        .flatten()
                        .expect("path node passed policy")
                })
            })
            .transpose()?;
        Ok(Some(path_result(
            source,
            target,
            direction,
            path,
            nodes_visited,
        )))
    }
}

/// Rows read from disk, over all collections, to prove that they are not graph
/// rows. Enough for the system collections; more is left to the full search.
const COVERAGE_ROWS_MAX: u64 = 1024;
const COVERAGE_ROW_BYTES_MAX: usize = 64 * 1024;

/// One collection whose graph rows were all in the in-memory indexes.
struct IndexedSource {
    manager: std::sync::Arc<SegmentManager>,
    backing_revision: Option<u64>,
}

impl IndexedSource {
    /// Whether no rows moved to disk since. A checkpoint changes the revision
    /// before it drops rows from memory.
    fn is_current(&self, store: &UnifiedStore, collection: &str) -> bool {
        store
            .get_collection(collection)
            .is_some_and(|manager| std::sync::Arc::ptr_eq(&manager, &self.manager))
            && self
                .manager
                .try_with_pinned_backing(|base| Ok(base.backing_revision()))
                .is_ok_and(|revision| revision == self.backing_revision)
    }
}

/// `None` unless the in-memory graph indexes provably hold every graph row of
/// `collections`. The indexes never include rows on disk, and one edge there
/// can create or shorten a path. Collection contracts prove nothing here: a
/// table can hold graph rows, so the rows themselves are checked.
fn indexed_coverage(
    store: &UnifiedStore,
    collections: &[String],
    memory: &GraphMemory<'_>,
) -> RedDBResult<Option<Vec<IndexedSource>>> {
    let mut scratch = memory.scratch();
    scratch.admit(COVERAGE_ROW_BYTES_MAX)?;
    let mut rows_left = COVERAGE_ROWS_MAX;
    let mut sources = Vec::with_capacity(collections.len());
    for collection in collections {
        let Some(manager) = store.get_collection(collection) else {
            return Ok(None);
        };
        let rows_before = rows_left;
        let checked = manager.try_with_pinned_backing(|base| {
            if base.total_entities() > rows_left {
                return Ok(None);
            }
            let mut cursor = base.source().cursor()?;
            while let Some(record) = cursor.next_record(COVERAGE_ROW_BYTES_MAX)? {
                let entity = base.decode_base_record(&record, COVERAGE_ROW_BYTES_MAX)?;
                let is_graph_row = matches!(
                    entity.kind,
                    EntityKind::GraphNode(_) | EntityKind::GraphEdge(_)
                );
                if is_graph_row || rows_left == 0 {
                    return Ok(None);
                }
                rows_left -= 1;
            }
            Ok(Some(base.backing_revision()))
        });
        function_budget::charge(rows_before - rows_left)?;
        let backing_revision = match checked {
            Ok(None) => None,
            Ok(Some(Some(revision))) => Some(revision),
            // Graph rows on disk, too many rows, or one that cannot be read here.
            Ok(Some(None)) | Err(_) => return Ok(None),
        };
        sources.push(IndexedSource {
            manager,
            backing_revision,
        });
    }
    Ok(Some(sources))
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
                    )? {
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
        consume: &mut VisitNeighbor<'a, '_, NumericPathEdge>,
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
                    )?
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
                entity_memory.entry::<NumericPathEdge>(edge_type.len())?;
                let edge = NumericPathEdge {
                    source: from,
                    target: to,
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

/// Edge representation stored in BFS predecessor maps.
///
/// The indexed numeric path keeps compact `EntityId` endpoints (`NumericPathEdge`,
/// 48 bytes) and defers decimal string formatting until the single winning path is
/// joined, while the materialized projection path keeps its pre-built
/// `RuntimeGraphEdge` unchanged.
trait PathEdge: Sized {
    fn dynamic_bytes(&self) -> usize;
    fn into_runtime(self, memory: &mut GraphMemory<'_>) -> RedDBResult<RuntimeGraphEdge>;
}

impl PathEdge for RuntimeGraphEdge {
    fn dynamic_bytes(&self) -> usize {
        self.source.len() + self.target.len() + self.edge_type.len()
    }

    fn into_runtime(self, _memory: &mut GraphMemory<'_>) -> RedDBResult<RuntimeGraphEdge> {
        Ok(self)
    }
}

#[derive(Debug)]
struct NumericPathEdge {
    source: EntityId,
    target: EntityId,
    edge_type: String,
    weight: f32,
}

impl PathEdge for NumericPathEdge {
    fn dynamic_bytes(&self) -> usize {
        self.edge_type.len()
    }

    fn into_runtime(self, memory: &mut GraphMemory<'_>) -> RedDBResult<RuntimeGraphEdge> {
        // Charge peak output admission (struct + up to two 20-byte decimal u64
        // strings + label) before formatting the winning path's endpoints.
        memory.entry::<RuntimeGraphEdge>(40 + self.edge_type.len())?;
        Ok(RuntimeGraphEdge {
            source: self.source.raw().to_string(),
            target: self.target.raw().to_string(),
            edge_type: self.edge_type,
            weight: self.weight,
        })
    }
}

#[derive(Debug)]
struct HopPath<E> {
    nodes: Vec<EntityId>,
    edges: Vec<E>,
}

impl<E: PathEdge> HopPath<E> {
    fn into_runtime(
        self,
        memory: &mut GraphMemory<'_>,
        node: impl FnMut(EntityId) -> RuntimeGraphNode,
    ) -> RedDBResult<RuntimeGraphPath> {
        let mut edges = Vec::with_capacity(self.edges.len());
        for edge in self.edges {
            edges.push(edge.into_runtime(memory)?);
        }
        Ok(RuntimeGraphPath {
            hop_count: edges.len(),
            total_weight: edges.iter().map(|edge| f64::from(edge.weight)).sum(),
            nodes: self.nodes.into_iter().map(node).collect(),
            edges,
        })
    }
}

type Previous<E> = HashMap<EntityId, Option<(EntityId, E)>>;

struct SearchSide<E> {
    previous: Previous<E>,
    frontier: Vec<EntityId>,
    depth: usize,
}

impl<E> SearchSide<E> {
    fn new(start: EntityId) -> Self {
        Self {
            previous: HashMap::from([(start, None)]),
            frontier: vec![start],
            depth: 0,
        }
    }
}

type VisitNeighbor<'a, 'callback, E> =
    dyn FnMut(EntityId, E, &mut GraphMemory<'a>) -> RedDBResult<bool> + 'callback;

fn bidirectional_search<'a, E: PathEdge>(
    source: EntityId,
    target: EntityId,
    direction: RuntimeGraphDirection,
    memory: &mut GraphMemory<'a>,
    mut adjacent: impl FnMut(
        EntityId,
        RuntimeGraphDirection,
        &mut GraphMemory<'a>,
        &mut VisitNeighbor<'a, '_, E>,
    ) -> RedDBResult<()>,
) -> RedDBResult<(Option<HopPath<E>>, usize)> {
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
    memory.entry::<(EntityId, Option<(EntityId, E)>)>(0)?;
    memory.entry::<(EntityId, Option<(EntityId, E)>)>(0)?;
    let mut forward = SearchSide::<E>::new(source);
    let mut backward = SearchSide::<E>::new(target);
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

fn admit_path_edge<E: PathEdge>(memory: &mut GraphMemory<'_>, edge: &E) -> RedDBResult<()> {
    memory.entry::<(EntityId, Option<(EntityId, E)>)>(edge.dynamic_bytes())
}

fn join_paths<E>(
    meeting: EntityId,
    mut forward: Previous<E>,
    mut backward: Previous<E>,
) -> HopPath<E> {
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

#[cfg(test)]
mod tests {
    use super::*;

    thread_local! {
        static DURING_INDEXED_SEARCH: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
            const { std::cell::RefCell::new(None) };
    }

    /// Lets a test change storage after the endpoints resolved in memory.
    pub(super) fn run_during_indexed_search() {
        if let Some(action) = DURING_INDEXED_SEARCH.take() {
            action();
        }
    }

    fn open_paged(path: &std::path::Path) -> RedDBRuntime {
        RedDBRuntime::with_options(
            crate::RedDBOptions::persistent(path)
                .with_storage_profile(crate::StorageDeployPreset::Embedded.selection())
                .expect("paged storage profile")
                .with_bounded_disk_residency(true)
                .with_memory_budget(1 << 30),
        )
        .expect("persistent graph runtime")
    }

    fn execute(runtime: &RedDBRuntime, query: &str) {
        runtime
            .execute_query(query)
            .unwrap_or_else(|error| panic!("{query}: {error}"));
    }

    fn insert_nodes(runtime: &RedDBRuntime, collection: &str, labels: &[&str]) {
        for label in labels {
            execute(
                runtime,
                &format!(
                    "INSERT INTO {collection} NODE (label, node_type) VALUES ('{label}', 'n')"
                ),
            );
        }
    }

    fn insert_edges(runtime: &RedDBRuntime, collection: &str, edges: &[(&str, &str)]) {
        for (from, to) in edges {
            let (from, to) = (node_id(runtime, from), node_id(runtime, to));
            execute(
                runtime,
                &format!("INSERT INTO {collection} EDGE (label, from, to, weight) VALUES ('step', {from}, {to}, 1.0)"),
            );
        }
    }

    fn node_id(runtime: &RedDBRuntime, label: &str) -> String {
        crate::runtime::graph_dsl::resolve_graph_node_properties(runtime, label)
            .expect(label)
            .logical_id()
            .raw()
            .to_string()
    }

    /// Node labels on the path from `a` to `b`, looked up by numeric ID.
    fn route(runtime: &RedDBRuntime) -> Option<Vec<String>> {
        let (a, b) = (node_id(runtime, "a"), node_id(runtime, "b"));
        route_between(runtime, &a, &b).expect("path query")
    }

    fn route_between(
        runtime: &RedDBRuntime,
        source: &str,
        target: &str,
    ) -> RedDBResult<Option<Vec<String>>> {
        let search = |source: &str, target: &str, direction| {
            runtime
                .graph_bidirectional_shortest_path(source, target, direction, None, None)
                .map(|result| {
                    result.path.map(|path| {
                        assert_eq!(path.hop_count, path.nodes.len() - 1);
                        assert_eq!(path.total_weight, path.hop_count as f64);
                        path.nodes
                            .into_iter()
                            .map(|node| node.label)
                            .collect::<Vec<_>>()
                    })
                })
        };
        let route = search(source, target, RuntimeGraphDirection::Outgoing)?;
        let mut incoming = search(target, source, RuntimeGraphDirection::Incoming)?;
        if let Some(incoming) = &mut incoming {
            incoming.reverse();
        }
        assert_eq!(route, incoming, "both directions agree");
        Ok(route)
    }

    fn is_paged(runtime: &RedDBRuntime, collection: &str) -> bool {
        runtime
            .db()
            .store()
            .get_collection(collection)
            .expect(collection)
            .has_backing()
    }

    /// `n0 -> n1` on disk, then `a -> n0` and `n1 -> b` in memory.
    fn bridge_through_disk(path: &std::path::Path, memory_collection: &str) -> RedDBRuntime {
        let runtime = open_paged(path);
        execute(&runtime, "CREATE GRAPH disk");
        insert_nodes(&runtime, "disk", &["n0", "n1"]);
        insert_edges(&runtime, "disk", &[("n0", "n1")]);
        runtime.checkpoint().expect("move the first edge to disk");
        drop(runtime);
        let runtime = open_paged(path);
        assert!(is_paged(&runtime, "disk"));
        if memory_collection != "disk" {
            execute(&runtime, &format!("CREATE GRAPH {memory_collection}"));
        }
        insert_nodes(&runtime, memory_collection, &["a", "b"]);
        insert_edges(&runtime, memory_collection, &[("a", "n0"), ("n1", "b")]);
        runtime
    }

    const THROUGH_DISK: [&str; 4] = ["a", "n0", "n1", "b"];

    #[test]
    fn b166_path_by_id_crosses_edges_on_disk() {
        for memory_collection in ["disk", "memory"] {
            let directory = tempfile::tempdir().expect("temporary database");
            let path = directory.path().join("graph.rdb");
            let runtime = bridge_through_disk(&path, memory_collection);
            assert_eq!(
                route(&runtime).expect("path through disk"),
                THROUGH_DISK,
                "{memory_collection}"
            );
            let (a, b) = (node_id(&runtime, "a"), node_id(&runtime, "b"));
            let reply = runtime
                .execute_query(&format!(
                    "GRAPH SHORTEST_PATH '{a}' TO '{b}' ALGORITHM bidirectional_bfs DIRECTION outgoing"
                ))
                .expect("SQL path");
            assert_eq!(
                reply.result.records[0].get("path_found"),
                Some(&Value::Boolean(true))
            );

            runtime.checkpoint().expect("move everything to disk");
            assert_eq!(route(&runtime).expect("after checkpoint"), THROUGH_DISK);
            drop(runtime);
            let reopened = open_paged(&path);
            assert_eq!(route(&reopened).expect("after reopen"), THROUGH_DISK);
        }
    }

    #[test]
    fn b166_longer_path_in_memory_does_not_hide_a_shorter_one_on_disk() {
        for memory_collection in ["disk", "memory"] {
            let directory = tempfile::tempdir().expect("temporary database");
            let path = directory.path().join("graph.rdb");
            let runtime = bridge_through_disk(&path, memory_collection);
            insert_nodes(&runtime, memory_collection, &["x", "y", "z"]);
            insert_edges(
                &runtime,
                memory_collection,
                &[("a", "x"), ("x", "y"), ("y", "z"), ("z", "b")],
            );
            assert_eq!(
                route(&runtime).expect("shortest path"),
                THROUGH_DISK,
                "{memory_collection}"
            );
            drop(runtime);
            let reopened = open_paged(&path);
            assert_eq!(route(&reopened).expect("after reopen"), THROUGH_DISK);
        }
    }

    /// Whether the search for `a` to `b` got past the coverage check.
    fn uses_indexes(runtime: &RedDBRuntime, expected: &[&str]) -> bool {
        DURING_INDEXED_SEARCH.set(Some(Box::new(|| {})));
        assert_eq!(route(runtime).expect("path"), expected);
        DURING_INDEXED_SEARCH.take().is_none()
    }

    #[test]
    fn b166_only_graph_rows_on_disk_leave_the_indexes() {
        let directory = tempfile::tempdir().expect("temporary database");
        let path = directory.path().join("graph.rdb");
        let runtime = open_paged(&path);
        execute(&runtime, "CREATE TABLE people (name TEXT)");
        execute(&runtime, "INSERT INTO people (name) VALUES ('ana')");
        runtime.checkpoint().expect("move the table to disk");
        drop(runtime);
        let runtime = open_paged(&path);
        assert!(is_paged(&runtime, "people"));
        execute(&runtime, "CREATE GRAPH links");
        insert_nodes(&runtime, "links", &["a", "b"]);
        insert_edges(&runtime, "links", &[("a", "b")]);
        assert!(
            uses_indexes(&runtime, &["a", "b"]),
            "only table rows on disk"
        );

        runtime.checkpoint().expect("move the graph to disk");
        assert!(!uses_indexes(&runtime, &["a", "b"]), "graph rows on disk");
    }

    #[test]
    fn b166_many_rows_on_disk_leave_the_indexes() {
        let directory = tempfile::tempdir().expect("temporary database");
        let path = directory.path().join("graph.rdb");
        let runtime = open_paged(&path);
        execute(&runtime, "CREATE TABLE people (name TEXT)");
        let values = vec!["('ana')"; COVERAGE_ROWS_MAX as usize + 1].join(", ");
        execute(
            &runtime,
            &format!("INSERT INTO people (name) VALUES {values}"),
        );
        runtime.checkpoint().expect("move the table to disk");
        execute(&runtime, "CREATE GRAPH links");
        insert_nodes(&runtime, "links", &["a", "b"]);
        insert_edges(&runtime, "links", &[("a", "b")]);
        assert!(!uses_indexes(&runtime, &["a", "b"]), "too many to check");
    }

    #[test]
    fn b166_checkpoint_during_the_search_does_not_lose_edges() {
        let directory = tempfile::tempdir().expect("temporary database");
        let runtime = open_paged(&directory.path().join("graph.rdb"));
        execute(&runtime, "CREATE GRAPH endpoints");
        execute(&runtime, "CREATE GRAPH links");
        insert_nodes(&runtime, "endpoints", &["a", "b"]);
        insert_nodes(&runtime, "links", &["n0", "n1"]);
        insert_edges(&runtime, "links", &[("a", "n0"), ("n0", "n1"), ("n1", "b")]);
        let (a, b) = (node_id(&runtime, "a"), node_id(&runtime, "b"));
        assert!(!is_paged(&runtime, "endpoints") && !is_paged(&runtime, "links"));

        let checkpointing = runtime.clone();
        DURING_INDEXED_SEARCH.set(Some(Box::new(move || {
            checkpointing
                .checkpoint()
                .expect("checkpoint during search");
        })));
        let route = route_between(&runtime, &a, &b).expect("path query");
        assert!(
            DURING_INDEXED_SEARCH.take().is_none(),
            "the indexed search ran"
        );
        assert!(
            is_paged(&runtime, "links"),
            "the checkpoint moved the edges"
        );
        assert_eq!(route.expect("path after checkpoint"), THROUGH_DISK);
    }

    #[test]
    fn b166_disk_fallback_keeps_collection_and_row_policies() {
        use crate::auth::policies::Policy;
        use crate::auth::store::PrincipalRef;
        use crate::auth::{AuthConfig, AuthStore, Role, UserId};
        use crate::runtime::execution_context::{with_snapshot_bundle, SnapshotBundle};

        let directory = tempfile::tempdir().expect("temporary database");
        let runtime = bridge_through_disk(&directory.path().join("graph.rdb"), "memory");
        insert_nodes(&runtime, "memory", &["x", "y", "z"]);
        insert_edges(
            &runtime,
            "memory",
            &[("a", "x"), ("x", "y"), ("y", "z"), ("z", "b")],
        );
        let (a, b) = (node_id(&runtime, "a"), node_id(&runtime, "b"));
        let n0 = node_id(&runtime, "n0");

        let auth = std::sync::Arc::new(AuthStore::new(AuthConfig {
            enabled: true,
            require_auth: true,
            ..AuthConfig::default()
        }));
        const ALLOW: &str = r#"{"effect":"allow","actions":["*"],"resources":["*"]}"#;
        for (user, statements) in [
            ("full", ALLOW.to_string()),
            (
                "no_disk",
                format!(
                    r#"{ALLOW},{{"effect":"deny","actions":["select"],"resources":["collection:disk"]}}"#
                ),
            ),
        ] {
            auth.create_user(user, "password", Role::Write)
                .expect("user");
            let policy = format!(r#"{{"id":"p_{user}","version":1,"statements":[{statements}]}}"#);
            auth.put_policy(Policy::from_json_str(&policy).expect("policy"))
                .expect("put policy");
            auth.attach_policy(
                PrincipalRef::User(UserId::platform(user)),
                &format!("p_{user}"),
            )
            .expect("attach policy");
        }
        auth.set_enforcement_mode(crate::auth::enforcement_mode::PolicyEnforcementMode::PolicyOnly);
        runtime.set_auth_store(auth);
        let as_user = |user: &str, source: &str| {
            let bundle = SnapshotBundle {
                anonymous: false,
                snapshot: None,
                auth: Some((user.to_string(), Role::Write)),
                auth_principal: Some(UserId::from_parts(None, user)),
                tenant: None,
                peer: Default::default(),
            };
            with_snapshot_bundle(&bundle, || route_between(&runtime, source, &b))
        };
        let memory_only = ["a", "x", "y", "z", "b"];
        assert_eq!(as_user("full", &a).unwrap().unwrap(), THROUGH_DISK);
        assert_eq!(as_user("no_disk", &a).unwrap().unwrap(), memory_only);
        assert!(as_user("no_disk", &n0).is_err(), "hidden endpoint");

        // A row policy on the paged collection has the same effect.
        for query in [
            "CREATE POLICY nodes ON NODES OF disk USING (label != 'n1')",
            "CREATE POLICY edges ON EDGES OF disk USING (true)",
            "ALTER TABLE disk ENABLE ROW LEVEL SECURITY",
        ] {
            execute(&runtime, query);
        }
        assert_eq!(as_user("full", &a).unwrap().unwrap(), memory_only);
    }

    type SynthGraph = Vec<Vec<(usize, bool, bool, u32)>>;
    const HIGH_ID_OFFSET: u64 = u64::MAX - 65_535;

    fn high_id(idx: usize) -> EntityId {
        EntityId::new(HIGH_ID_OFFSET + idx as u64)
    }

    fn add_synth_edge(g: &mut SynthGraph, u: usize, v: usize, allowed: bool, salt: u32) {
        g[u].push((v, true, allowed, salt));
        g[v].push((u, false, allowed, salt));
    }

    #[derive(Debug, PartialEq, Eq)]
    struct CanonicalPathOutput {
        nodes: Vec<EntityId>,
        edges: Vec<(String, String, String, u32)>,
        nodes_visited: usize,
        accepted_callbacks: usize,
    }

    fn run_eager_kernel(
        runtime: &RedDBRuntime,
        g: &SynthGraph,
        s: usize,
        t: usize,
        dir: RuntimeGraphDirection,
    ) -> (CanonicalPathOutput, usize, u64) {
        let mut memory = GraphMemory::new(runtime);
        let mut accepted = 0usize;
        let mut formats = 0usize;
        let (path, nodes_visited) = bidirectional_search::<RuntimeGraphEdge>(
            high_id(s),
            high_id(t),
            dir,
            &mut memory,
            |v, d, m, f| {
                let idx = (v.raw() - HIGH_ID_OFFSET) as usize;
                for &(u, out, ok, salt) in &g[idx] {
                    if !ok
                        || !match d {
                            RuntimeGraphDirection::Outgoing => out,
                            RuntimeGraphDirection::Incoming => !out,
                            RuntimeGraphDirection::Both => true,
                        }
                    {
                        continue;
                    }
                    let (a, b) = if out {
                        (v, high_id(u))
                    } else {
                        (high_id(u), v)
                    };
                    formats += 2;
                    let edge = RuntimeGraphEdge {
                        source: a.raw().to_string(),
                        target: b.raw().to_string(),
                        edge_type: if salt % 2 == 1 { "FRIEND" } else { "FOLLOWS" }.to_owned(),
                        weight: if salt % 17 == 0 {
                            -0.0
                        } else {
                            salt as f32 * 0.125
                        },
                    };
                    accepted += 1;
                    if !f(high_id(u), edge, m)? {
                        break;
                    }
                }
                Ok(())
            },
        )
        .expect("eager kernel");
        let pred_bytes = memory.net_admitted_bytes_for_test();
        let (nodes, edges) = match path {
            Some(p) => {
                let edges = p
                    .edges
                    .into_iter()
                    .map(|e| (e.source, e.target, e.edge_type, e.weight.to_bits()))
                    .collect();
                (p.nodes, edges)
            }
            None => (Vec::new(), Vec::new()),
        };
        (
            CanonicalPathOutput {
                nodes,
                edges,
                nodes_visited,
                accepted_callbacks: accepted,
            },
            formats,
            pred_bytes,
        )
    }

    fn run_late_kernel(
        runtime: &RedDBRuntime,
        g: &SynthGraph,
        s: usize,
        t: usize,
        dir: RuntimeGraphDirection,
    ) -> (CanonicalPathOutput, usize, u64) {
        let mut memory = GraphMemory::new(runtime);
        let mut accepted = 0usize;
        let (path, nodes_visited) = bidirectional_search::<NumericPathEdge>(
            high_id(s),
            high_id(t),
            dir,
            &mut memory,
            |v, d, m, f| {
                let idx = (v.raw() - HIGH_ID_OFFSET) as usize;
                for &(u, out, ok, salt) in &g[idx] {
                    if !ok
                        || !match d {
                            RuntimeGraphDirection::Outgoing => out,
                            RuntimeGraphDirection::Incoming => !out,
                            RuntimeGraphDirection::Both => true,
                        }
                    {
                        continue;
                    }
                    let (a, b) = if out {
                        (v, high_id(u))
                    } else {
                        (high_id(u), v)
                    };
                    let edge = NumericPathEdge {
                        source: a,
                        target: b,
                        edge_type: if salt % 2 == 1 { "FRIEND" } else { "FOLLOWS" }.to_owned(),
                        weight: if salt % 17 == 0 {
                            -0.0
                        } else {
                            salt as f32 * 0.125
                        },
                    };
                    accepted += 1;
                    if !f(high_id(u), edge, m)? {
                        break;
                    }
                }
                Ok(())
            },
        )
        .expect("late kernel");
        let pred_bytes = memory.net_admitted_bytes_for_test();
        let mut formats = 0usize;
        let (nodes, edges) = match path {
            Some(p) => {
                let mut out_edges = Vec::with_capacity(p.edges.len());
                for e in p.edges {
                    let rt = e.into_runtime(&mut memory).expect("admit output edge");
                    formats += 2;
                    out_edges.push((rt.source, rt.target, rt.edge_type, rt.weight.to_bits()));
                }
                (p.nodes, out_edges)
            }
            None => (Vec::new(), Vec::new()),
        };
        (
            CanonicalPathOutput {
                nodes,
                edges,
                nodes_visited,
                accepted_callbacks: accepted,
            },
            formats,
            pred_bytes,
        )
    }

    #[test]
    fn selection_pilot1_numeric_edge_layout_is_compact() {
        assert!(
            std::mem::size_of::<NumericPathEdge>() < std::mem::size_of::<RuntimeGraphEdge>(),
            "NumericPathEdge ({}) must be strictly smaller than RuntimeGraphEdge ({})",
            std::mem::size_of::<NumericPathEdge>(),
            std::mem::size_of::<RuntimeGraphEdge>()
        );
        #[cfg(target_pointer_width = "64")]
        assert_eq!(std::mem::size_of::<NumericPathEdge>(), 48);
    }

    #[test]
    fn selection_pilot1_late_endpoint_formatting_matches_eager_reference_across_shapes() {
        let runtime = RedDBRuntime::in_memory().expect("runtime");

        // 1. Differential equivalence across 12,000 generated queries (self-loops,
        //    parallel edges, denied edges, 3 directions, high u64 IDs, -0.0 weights).
        let mut seed = 9175_u64;
        let mut rnd = || {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed as usize
        };
        let mut checked = 0usize;
        for _ in 0..160 {
            let mut g = vec![Vec::new(); 24];
            for _ in 0..80 {
                add_synth_edge(&mut g, rnd() % 24, rnd() % 24, rnd() % 3 != 0, rnd() as u32);
            }
            for _ in 0..25 {
                let (s, t) = (rnd() % 24, rnd() % 24);
                for dir in [
                    RuntimeGraphDirection::Outgoing,
                    RuntimeGraphDirection::Incoming,
                    RuntimeGraphDirection::Both,
                ] {
                    let (eager_out, _, _) = run_eager_kernel(&runtime, &g, s, t, dir);
                    let (late_out, _, _) = run_late_kernel(&runtime, &g, s, t, dir);
                    assert_eq!(
                        eager_out, late_out,
                        "eager vs late mismatch on seed graph s={s} t={t} dir={dir:?}"
                    );
                    checked += 1;
                }
            }
        }
        assert_eq!(checked, 12_000);

        // 2. Hub (3 hops, 2048 spokes): proves drastic format reduction (4096+ -> 6)
        //    and ~2x lower predecessor memory charge with identical path output.
        {
            let mut g = vec![Vec::new(); 2052];
            for i in 4..g.len() {
                add_synth_edge(&mut g, 0, i, true, i as u32);
            }
            for i in 0..3 {
                add_synth_edge(&mut g, i, i + 1, true, 17 * (i as u32));
            }
            let (eager_out, eager_fmt, eager_mem) =
                run_eager_kernel(&runtime, &g, 0, 3, RuntimeGraphDirection::Outgoing);
            let (late_out, late_fmt, late_mem) =
                run_late_kernel(&runtime, &g, 0, 3, RuntimeGraphDirection::Outgoing);
            assert_eq!(eager_out, late_out);
            assert_eq!(late_fmt, 6, "3-hop path must format exactly 6 endpoints");
            assert!(
                eager_fmt >= 4_096,
                "hub eager baseline expected >=4096 formats, got {eager_fmt}"
            );
            assert!(
                late_mem * 3 < eager_mem * 2,
                "expected substantial predecessor memory drop: eager={eager_mem} late={late_mem}"
            );
        }

        // 3. Many duplicate neighbors: proves rejected-duplicate neighbors pay zero formats.
        {
            let mut g = vec![Vec::new(); 1024];
            for i in 0..128 {
                add_synth_edge(&mut g, 0, i + 4, true, i as u32);
                add_synth_edge(&mut g, 256 + i, 3, true, i as u32);
                for j in 0..16 {
                    add_synth_edge(&mut g, i + 4, 512 + j, true, j as u32);
                }
            }
            add_synth_edge(&mut g, 512, 256, true, 16);
            let (eager_out, eager_fmt, eager_mem) =
                run_eager_kernel(&runtime, &g, 0, 3, RuntimeGraphDirection::Outgoing);
            let (late_out, late_fmt, late_mem) =
                run_late_kernel(&runtime, &g, 0, 3, RuntimeGraphDirection::Outgoing);
            assert_eq!(eager_out, late_out);
            assert_eq!(late_fmt, 8, "4-hop layered path formats only 8 endpoints");
            assert!(
                eager_fmt > 1_000,
                "expected >1000 eager formats, got {eager_fmt}"
            );
            assert!(late_mem < eager_mem);
        }

        // 4. Chain (512 hops): identical output and ~2x smaller predecessor charge.
        {
            let target = 512;
            let mut g = vec![Vec::new(); target + 1];
            for i in 0..target {
                add_synth_edge(&mut g, i, i + 1, true, i as u32);
            }
            let (eager_out, eager_fmt, eager_mem) =
                run_eager_kernel(&runtime, &g, 0, target, RuntimeGraphDirection::Outgoing);
            let (late_out, late_fmt, late_mem) =
                run_late_kernel(&runtime, &g, 0, target, RuntimeGraphDirection::Outgoing);
            assert_eq!(eager_out, late_out);
            assert_eq!(eager_fmt, late_fmt);
            assert!(late_mem * 3 < eager_mem * 2);
        }

        // 5. Diamond tied shortest paths across all 3 directions: exact tie-breaking preserved.
        {
            let mut g = vec![Vec::new(); 4];
            add_synth_edge(&mut g, 0, 1, true, 1);
            add_synth_edge(&mut g, 0, 2, true, 2);
            add_synth_edge(&mut g, 1, 3, true, 3);
            add_synth_edge(&mut g, 2, 3, true, 4);
            for dir in [
                RuntimeGraphDirection::Outgoing,
                RuntimeGraphDirection::Incoming,
                RuntimeGraphDirection::Both,
            ] {
                let (eager_out, _, _) = run_eager_kernel(&runtime, &g, 0, 3, dir);
                let (late_out, _, _) = run_late_kernel(&runtime, &g, 0, 3, dir);
                assert_eq!(eager_out, late_out, "diamond tie mismatch for {dir:?}");
            }
        }
    }

    #[test]
    fn selection_pilot1_runtime_indexed_matches_materialized_with_rls_and_budgets() {
        let runtime = RedDBRuntime::in_memory().expect("runtime");
        let store = runtime.db().store();
        store.get_or_create_collection("links");

        let mut node_ids = Vec::new();
        for idx in 0..40usize {
            let id = store.next_entity_id();
            store
                .insert(
                    "links",
                    UnifiedEntity::graph_node(id, format!("n{idx}"), "Node", HashMap::new()),
                )
                .expect("insert node");
            node_ids.push(id);
        }
        let add_edge = |from_idx: usize, to_idx: usize, label: &str, weight: f32| {
            store
                .insert(
                    "links",
                    UnifiedEntity::graph_edge(
                        store.next_entity_id(),
                        label,
                        node_ids[from_idx].raw().to_string(),
                        node_ids[to_idx].raw().to_string(),
                        weight,
                        HashMap::new(),
                    ),
                )
                .expect("insert edge");
        };

        // Hub spokes at node 0 + diamond 0 -> {1, 2} -> 3 + chain 3 -> 4 -> 5.
        for spoke in 6..40usize {
            add_edge(0, spoke, "SPOKE", spoke as f32 * 0.25);
        }
        add_edge(0, 1, "ROAD", -0.0);
        add_edge(0, 2, "ROAD", 1.5);
        add_edge(1, 3, "ROAD", 2.25);
        add_edge(2, 3, "ROAD", 0.5);
        add_edge(3, 4, "RAIL", 3.0);
        add_edge(4, 5, "RAIL", 4.0);

        let all_collections_proj = RuntimeGraphProjection {
            node_labels: None,
            node_types: None,
            edge_labels: None,
        };

        let src = node_ids[0].raw().to_string();
        let dst = node_ids[5].raw().to_string();
        for (dir, labels) in [
            (RuntimeGraphDirection::Outgoing, None),
            (RuntimeGraphDirection::Both, None),
            (
                RuntimeGraphDirection::Outgoing,
                Some(vec!["ROAD".to_string(), "RAIL".to_string()]),
            ),
            (
                RuntimeGraphDirection::Incoming,
                Some(vec!["ROAD".to_string(), "RAIL".to_string()]),
            ),
        ] {
            let (q_src, q_dst) = if dir == RuntimeGraphDirection::Incoming {
                (&dst, &src)
            } else {
                (&src, &dst)
            };
            let indexed = runtime
                .graph_bidirectional_shortest_path(q_src, q_dst, dir, labels.clone(), None)
                .expect("indexed path");
            let materialized = runtime
                .graph_bidirectional_shortest_path(
                    q_src,
                    q_dst,
                    dir,
                    labels,
                    Some(all_collections_proj.clone()),
                )
                .expect("materialized path");
            assert_eq!(indexed.source, materialized.source);
            assert_eq!(indexed.target, materialized.target);
            assert_eq!(indexed.nodes_visited, materialized.nodes_visited);
            let idx_path = indexed.path.expect("indexed path found");
            let mat_path = materialized.path.expect("materialized path found");
            assert_eq!(idx_path.hop_count, mat_path.hop_count);
            assert_eq!(
                idx_path.total_weight.to_bits(),
                mat_path.total_weight.to_bits()
            );
            let idx_nodes: Vec<&str> = idx_path.nodes.iter().map(|n| n.id.as_str()).collect();
            let mat_nodes: Vec<&str> = mat_path.nodes.iter().map(|n| n.id.as_str()).collect();
            assert_eq!(idx_nodes, mat_nodes);
            let idx_edges: Vec<(&str, &str, &str, u32)> = idx_path
                .edges
                .iter()
                .map(|e| {
                    (
                        e.source.as_str(),
                        e.target.as_str(),
                        e.edge_type.as_str(),
                        e.weight.to_bits(),
                    )
                })
                .collect();
            let mat_edges: Vec<(&str, &str, &str, u32)> = mat_path
                .edges
                .iter()
                .map(|e| {
                    (
                        e.source.as_str(),
                        e.target.as_str(),
                        e.edge_type.as_str(),
                        e.weight.to_bits(),
                    )
                })
                .collect();
            assert_eq!(idx_edges, mat_edges);
        }

        // Tight function budget still rejects cleanly.
        {
            let _budget = function_budget::Scope::enter(2, 10_000).expect("budget");
            let err = runtime
                .graph_bidirectional_shortest_path(
                    &src,
                    &dst,
                    RuntimeGraphDirection::Outgoing,
                    None,
                    None,
                )
                .expect_err("tight work budget must fail");
            assert!(
                err.to_string().contains("execution work_max exceeded"),
                "unexpected budget error: {err}"
            );
        }

        // Real RLS policy denying one branch of the diamond (`n1`) forces both
        // indexed and materialized paths onto `0 -> 2 -> 3 -> 4 -> 5` identically.
        for query in [
            "CREATE POLICY nodes ON NODES OF links USING (label != 'n1')",
            "CREATE POLICY edges ON EDGES OF links USING (true)",
            "ALTER TABLE links ENABLE ROW LEVEL SECURITY",
        ] {
            runtime.execute_query(query).expect("rls policy");
        }
        let indexed_rls = runtime
            .graph_bidirectional_shortest_path(
                &src,
                &dst,
                RuntimeGraphDirection::Outgoing,
                None,
                None,
            )
            .expect("indexed rls path");
        let materialized_rls = runtime
            .graph_bidirectional_shortest_path(
                &src,
                &dst,
                RuntimeGraphDirection::Outgoing,
                None,
                Some(all_collections_proj),
            )
            .expect("materialized rls path");
        let idx_rls_path = indexed_rls.path.expect("indexed rls path found");
        let mat_rls_path = materialized_rls.path.expect("materialized rls path found");
        let idx_rls_labels: Vec<&str> = idx_rls_path
            .nodes
            .iter()
            .map(|n| n.label.as_str())
            .collect();
        let mat_rls_labels: Vec<&str> = mat_rls_path
            .nodes
            .iter()
            .map(|n| n.label.as_str())
            .collect();
        assert_eq!(idx_rls_labels, vec!["n0", "n2", "n3", "n4", "n5"]);
        assert_eq!(idx_rls_labels, mat_rls_labels);
        assert_eq!(
            idx_rls_path.total_weight.to_bits(),
            mat_rls_path.total_weight.to_bits()
        );
    }
}
