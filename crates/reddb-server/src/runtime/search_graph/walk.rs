//! Commands that start at a known node read only the rows they reach, as long
//! as the in-memory graph indexes hold the whole graph. Otherwise they read the
//! materialized graph. Both views give the same answer.
use super::pathfinding::{indexed_coverage, NumericPathEdge, PathAccess};
use super::*;
use crate::runtime::execution_context::current_auth_identity;
use crate::runtime::graph_dsl::{
    ambiguous_graph_node, edge_allowed, materialize_graph_with_projection, push_runtime_edge,
    resolve_graph_node_id, stored_node_to_runtime,
};
use std::cmp::{Ordering, Reverse};

type Neighbor = (EntityId, NumericPathEdge);

pub(in crate::runtime) enum GraphView<'v> {
    Indexed(Box<IndexedView<'v>>),
    Materialized(&'v GraphStore),
}

pub(in crate::runtime) struct IndexedView<'v> {
    read: SearchGraphRead<'v>,
    access: PathAccess,
    memory: GraphMemory<'v>,
    /// Pays for the neighbors handed out last.
    neighbors: GraphMemory<'v>,
}

impl RedDBRuntime {
    /// Run `command` on the rows that the caller may see. It can run twice: a
    /// checkpoint may move rows out of the indexes meanwhile, and then neither
    /// a result nor an error of the first run counts.
    pub(in crate::runtime) fn read_graph<T>(
        &self,
        projection: Option<&RuntimeGraphProjection>,
        mut command: impl FnMut(&mut GraphView<'_>) -> RedDBResult<T>,
    ) -> RedDBResult<T> {
        let _view = self.read_view()?;
        if let Some(result) = self.read_indexed_graph(projection, &mut command)? {
            return result;
        }
        let graph = materialize_graph_with_projection(self, projection)?;
        let mut view = GraphView::Materialized(&graph);
        command(&mut view)
    }

    /// `None` sends the caller to the materialized graph: the indexes do not
    /// hold every readable row, or the caller sees a collection through a mask,
    /// which only that graph applies.
    fn read_indexed_graph<T>(
        &self,
        projection: Option<&RuntimeGraphProjection>,
        command: &mut impl FnMut(&mut GraphView<'_>) -> RedDBResult<T>,
    ) -> RedDBResult<Option<RedDBResult<T>>> {
        let store = self.db().store();
        let mut collections = store.list_collections();
        self.retain_graph_readable(&mut collections);
        if collections
            .iter()
            .any(|collection| self.masking_plan_for_caller(collection).is_some())
        {
            return Ok(None);
        }
        let _row_policies = self.prepare_read_policies(None)?;
        let memory = GraphMemory::new(self);
        let Some(coverage) = indexed_coverage(&store, &collections, &memory)? else {
            return Ok(None);
        };
        let mut view = GraphView::Indexed(Box::new(IndexedView {
            read: SearchGraphRead {
                runtime: self,
                store: store.as_ref(),
                snapshot: self.read_view()?.snapshot,
                collections: collections.clone(),
                nodes: HashMap::new(),
                endpoints: HashMap::new(),
                adjacency: HashMap::new(),
            },
            access: PathAccess::new(current_auth_identity().map(|(_, role)| role), projection),
            neighbors: memory.scratch(),
            memory,
        }));
        let result = command(&mut view);
        let unchanged = collections
            .iter()
            .zip(&coverage)
            .all(|(collection, source)| source.is_current(&store, collection));
        Ok(unchanged.then_some(result))
    }
}

impl IndexedView<'_> {
    fn resolve(&mut self, input: &str) -> RedDBResult<EntityId> {
        if let Some(id) = logical_id(input) {
            if self
                .access
                .node_allowed(&mut self.read, id, &mut self.memory)?
            {
                return Ok(id);
            }
        }
        let store = self.read.store;
        let mut found = BTreeSet::new();
        for collection in self.read.collections.clone() {
            function_budget::charge(1)?;
            let Some(manager) = store.get_collection(&collection) else {
                continue;
            };
            crate::runtime::impl_dml_support::complete_graph_labels(store, &manager, &collection)?;
            for physical in store.lookup_graph_nodes_by_label_in(&collection, input) {
                let logical = manager
                    .graph_node_logical_id(physical, || function_budget::charge(1).is_ok())?;
                function_budget::charge(0)?;
                let Some((logical, ..)) = logical else {
                    continue;
                };
                if self
                    .access
                    .node_allowed(&mut self.read, logical, &mut self.memory)?
                    && self
                        .access
                        .node(logical)
                        .is_some_and(|node| node.label == input)
                {
                    self.memory.entry::<EntityId>(0)?;
                    found.insert(logical);
                }
            }
        }
        match found.len() {
            0 => Err(RedDBError::NotFound(input.to_string())),
            1 => Ok(found.pop_first().expect("one node")),
            count => Err(ambiguous_graph_node(input, count)),
        }
    }

    fn adjacent(
        &mut self,
        node: EntityId,
        direction: RuntimeGraphDirection,
        filters: Option<&BTreeSet<String>>,
    ) -> RedDBResult<Vec<Neighbor>> {
        #[cfg(test)]
        super::pathfinding::tests::run_during_indexed_search();
        let mut held = self.memory.scratch();
        let mut found = Vec::new();
        self.access.visit_adjacent(
            &mut self.read,
            node,
            direction,
            filters,
            &mut self.memory,
            |neighbor, edge| {
                held.entry::<Neighbor>(edge.edge_type.len())?;
                found.push((neighbor, edge));
                Ok(())
            },
        )?;
        self.neighbors = held;
        Ok(found)
    }
}

impl GraphView<'_> {
    /// The node with this number, or else the only one with this label.
    pub(in crate::runtime) fn resolve(&mut self, input: &str) -> RedDBResult<EntityId> {
        match self {
            Self::Indexed(view) => view.resolve(input),
            Self::Materialized(graph) => {
                resolve_graph_node_id(graph, input).map(|id| materialized_id(&id))
            }
        }
    }

    /// A node that [`Self::resolve`] or [`Self::adjacent`] returned.
    fn node(&self, id: EntityId) -> RuntimeGraphNode {
        match self {
            Self::Indexed(view) => view.access.node(id).cloned(),
            Self::Materialized(graph) => graph
                .get_node(&id.raw().to_string())
                .map(stored_node_to_runtime),
        }
        .expect("a reached node is readable")
    }

    /// The edges at `node`, in an order that does not depend on how or where
    /// they are stored. An edge from the node to itself appears once.
    fn adjacent(
        &mut self,
        node: EntityId,
        direction: RuntimeGraphDirection,
        filters: Option<&BTreeSet<String>>,
    ) -> RedDBResult<Vec<Neighbor>> {
        let mut found = match self {
            Self::Indexed(view) => view.adjacent(node, direction, filters)?,
            Self::Materialized(graph) => materialized_edges(graph, node, direction, filters)?,
        };
        found.sort_by(|(left, a), (right, b)| {
            (left, a.source, &a.edge_type)
                .cmp(&(right, b.source, &b.edge_type))
                .then_with(|| a.weight.total_cmp(&b.weight))
        });
        Ok(found)
    }

    /// Nodes up to `max_depth` steps away, each with its smallest number of
    /// steps, and the edges followed.
    pub(in crate::runtime) fn breadth_first(
        &mut self,
        start: EntityId,
        direction: RuntimeGraphDirection,
        max_depth: usize,
        filters: Option<&BTreeSet<String>>,
    ) -> RedDBResult<(Vec<RuntimeGraphVisit>, Vec<RuntimeGraphEdge>)> {
        let mut visits = Vec::new();
        let mut edges = Vec::new();
        let mut seen_edges = HashSet::new();
        let mut seen = HashSet::from([start]);
        let mut queue = VecDeque::from([(start, 0usize)]);
        while let Some((current, depth)) = queue.pop_front() {
            function_budget::charge(1)?;
            visits.push(RuntimeGraphVisit {
                depth,
                node: self.node(current),
            });
            if depth >= max_depth {
                continue;
            }
            for (neighbor, edge) in self.adjacent_by_name(current, direction, filters)? {
                push_runtime_edge(&mut edges, &mut seen_edges, runtime_edge(edge));
                if seen.insert(neighbor) {
                    queue.push_back((neighbor, depth + 1));
                }
            }
        }
        Ok((visits, edges))
    }

    pub(in crate::runtime) fn depth_first(
        &mut self,
        start: EntityId,
        direction: RuntimeGraphDirection,
        max_depth: usize,
        filters: Option<&BTreeSet<String>>,
    ) -> RedDBResult<(Vec<RuntimeGraphVisit>, Vec<RuntimeGraphEdge>)> {
        let mut visits = Vec::new();
        let mut edges = Vec::new();
        let mut seen_edges = HashSet::new();
        let mut seen = HashSet::new();
        let mut stack = vec![(start, 0usize)];
        while let Some((current, depth)) = stack.pop() {
            function_budget::charge(1)?;
            if !seen.insert(current) {
                continue;
            }
            visits.push(RuntimeGraphVisit {
                depth,
                node: self.node(current),
            });
            if depth >= max_depth {
                continue;
            }
            for (neighbor, edge) in self
                .adjacent_by_name(current, direction, filters)?
                .into_iter()
                .rev()
            {
                push_runtime_edge(&mut edges, &mut seen_edges, runtime_edge(edge));
                if !seen.contains(&neighbor) {
                    stack.push((neighbor, depth + 1));
                }
            }
        }
        Ok((visits, edges))
    }

    /// Answers list neighbors by the text of their number, as they always did.
    fn adjacent_by_name(
        &mut self,
        node: EntityId,
        direction: RuntimeGraphDirection,
        filters: Option<&BTreeSet<String>>,
    ) -> RedDBResult<Vec<Neighbor>> {
        let mut found = self.adjacent(node, direction, filters)?;
        found.sort_by_cached_key(|(neighbor, _)| neighbor.raw().to_string());
        Ok(found)
    }

    pub(in crate::runtime) fn shortest_path(
        &mut self,
        runtime: &RedDBRuntime,
        source: &str,
        target: &str,
        direction: RuntimeGraphDirection,
        algorithm: RuntimeGraphPathAlgorithm,
        filters: Option<&BTreeSet<String>>,
    ) -> RedDBResult<RuntimeGraphPathResult> {
        let mut memory = GraphMemory::new(runtime);
        let source = self.resolve(source)?;
        let target = self.resolve(target)?;
        let (path, nodes_visited) = match algorithm {
            RuntimeGraphPathAlgorithm::Bfs => {
                self.fewest_edges(source, target, direction, filters, &mut memory)?
            }
            RuntimeGraphPathAlgorithm::Dijkstra | RuntimeGraphPathAlgorithm::AStar => {
                self.smallest_weight(source, target, direction, filters, &mut memory)?
            }
            RuntimeGraphPathAlgorithm::BellmanFord => {
                unreachable!("Bellman-Ford relaxes every edge of the graph")
            }
        };
        let path = path
            .map(|path| self.runtime_path(path, &mut memory))
            .transpose()?;
        Ok(RuntimeGraphPathResult {
            source: source.raw().to_string(),
            target: target.raw().to_string(),
            direction,
            algorithm,
            nodes_visited,
            negative_cycle_detected: None,
            path,
        })
    }

    fn runtime_path(
        &self,
        path: HopPath,
        memory: &mut GraphMemory<'_>,
    ) -> RedDBResult<RuntimeGraphPath> {
        for edge in &path.edges {
            // Two numbers of up to 20 digits.
            memory.entry::<RuntimeGraphEdge>(40 + edge.edge_type.len())?;
        }
        Ok(RuntimeGraphPath {
            hop_count: path.edges.len(),
            total_weight: path.edges.iter().map(|edge| f64::from(edge.weight)).sum(),
            nodes: path.nodes.into_iter().map(|id| self.node(id)).collect(),
            edges: path.edges.into_iter().map(runtime_edge).collect(),
        })
    }

    /// The path with the fewest edges, searched from both ends. Between equal
    /// ones, the numbers of the nodes decide, so the same data always gives the
    /// same path.
    fn fewest_edges(
        &mut self,
        source: EntityId,
        target: EntityId,
        direction: RuntimeGraphDirection,
        filters: Option<&BTreeSet<String>>,
        memory: &mut GraphMemory<'_>,
    ) -> RedDBResult<(Option<HopPath>, usize)> {
        if source == target {
            let path = HopPath {
                nodes: vec![source],
                edges: Vec::new(),
            };
            return Ok((Some(path), 1));
        }
        let reverse = match direction {
            RuntimeGraphDirection::Outgoing => RuntimeGraphDirection::Incoming,
            RuntimeGraphDirection::Incoming => RuntimeGraphDirection::Outgoing,
            RuntimeGraphDirection::Both => RuntimeGraphDirection::Both,
        };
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
            // Both sides hold complete levels, so the first level that reaches
            // the other side has the shortest paths. It is read to its end:
            // the smallest meeting node wins.
            let mut frontier = std::mem::take(&mut side.frontier);
            frontier.sort_unstable();
            let mut meeting = None;
            for current in frontier {
                function_budget::charge(1)?;
                nodes_visited += 1;
                for (neighbor, edge) in self.adjacent(current, direction, filters)? {
                    if side.previous.contains_key(&neighbor) {
                        continue;
                    }
                    memory.entry::<(EntityId, Option<(EntityId, NumericPathEdge)>)>(
                        edge.edge_type.len(),
                    )?;
                    side.previous.insert(neighbor, Some((current, edge)));
                    side.frontier.push(neighbor);
                    if other.previous.contains_key(&neighbor) {
                        meeting =
                            Some(meeting.map_or(neighbor, |least: EntityId| least.min(neighbor)));
                    }
                }
            }
            side.depth += 1;
            if let Some(meeting) = meeting {
                let path = join_paths(meeting, forward.previous, backward.previous);
                return Ok((Some(path), nodes_visited));
            }
        }
        Ok((None, nodes_visited))
    }

    /// The path with the smallest sum of weights (Dijkstra). Weights must not
    /// be negative.
    fn smallest_weight(
        &mut self,
        source: EntityId,
        target: EntityId,
        direction: RuntimeGraphDirection,
        filters: Option<&BTreeSet<String>>,
        memory: &mut GraphMemory<'_>,
    ) -> RedDBResult<(Option<HopPath>, usize)> {
        let mut costs = HashMap::from([(source, 0.0f64)]);
        let mut previous: Previous = HashMap::from([(source, None)]);
        let mut done = HashSet::new();
        let mut heap = BinaryHeap::from([Reverse(Step {
            cost: 0.0,
            node: source,
        })]);
        while let Some(Reverse(Step { cost, node })) = heap.pop() {
            function_budget::charge(1)?;
            if !done.insert(node) {
                continue;
            }
            if node == target {
                let path = join_paths(target, previous, HashMap::from([(target, None)]));
                return Ok((Some(path), done.len()));
            }
            for (neighbor, edge) in self.adjacent(node, direction, filters)? {
                let next = cost + f64::from(edge.weight);
                if done.contains(&neighbor)
                    || costs.get(&neighbor).is_some_and(|known| next >= *known)
                {
                    continue;
                }
                memory.entry::<(EntityId, Option<(EntityId, NumericPathEdge)>, Step)>(
                    edge.edge_type.len(),
                )?;
                costs.insert(neighbor, next);
                previous.insert(neighbor, Some((node, edge)));
                heap.push(Reverse(Step {
                    cost: next,
                    node: neighbor,
                }));
            }
        }
        Ok((None, done.len()))
    }
}

struct HopPath {
    nodes: Vec<EntityId>,
    edges: Vec<NumericPathEdge>,
}

/// For each node reached, the one before it and the edge between them.
type Previous = HashMap<EntityId, Option<(EntityId, NumericPathEdge)>>;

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

struct Step {
    cost: f64,
    node: EntityId,
}

impl Ord for Step {
    fn cmp(&self, other: &Self) -> Ordering {
        self.cost
            .total_cmp(&other.cost)
            .then_with(|| self.node.cmp(&other.node))
    }
}

impl PartialOrd for Step {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl PartialEq for Step {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}

impl Eq for Step {}

/// The number that `input` spells exactly.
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

fn runtime_edge(edge: NumericPathEdge) -> RuntimeGraphEdge {
    RuntimeGraphEdge {
        source: edge.source.raw().to_string(),
        target: edge.target.raw().to_string(),
        edge_type: edge.edge_type,
        weight: edge.weight,
    }
}

fn materialized_edges(
    graph: &GraphStore,
    node: EntityId,
    direction: RuntimeGraphDirection,
    filters: Option<&BTreeSet<String>>,
) -> RedDBResult<Vec<Neighbor>> {
    let key = node.raw().to_string();
    let mut found = Vec::new();
    let outgoing = !matches!(direction, RuntimeGraphDirection::Incoming);
    let incoming = !matches!(direction, RuntimeGraphDirection::Outgoing);
    if outgoing {
        for (edge_type, target, weight) in graph.outgoing_edges(&key) {
            function_budget::charge(1)?;
            if edge_allowed(&edge_type, filters) {
                let target = materialized_id(&target);
                found.push((
                    target,
                    NumericPathEdge {
                        source: node,
                        target,
                        edge_type,
                        weight,
                    },
                ));
            }
        }
    }
    if incoming {
        for (edge_type, source, weight) in graph.incoming_edges(&key) {
            function_budget::charge(1)?;
            let source = materialized_id(&source);
            if edge_allowed(&edge_type, filters) && !(outgoing && source == node) {
                found.push((
                    source,
                    NumericPathEdge {
                        source,
                        target: node,
                        edge_type,
                        weight,
                    },
                ));
            }
        }
    }
    Ok(found)
}

#[cfg(test)]
mod tests {
    use super::*;

    const LABELS: [&str; 3] = ["ROAD", "RAIL", "follows"];

    fn numbers(seed: u64) -> impl FnMut(usize) -> usize {
        let mut state = seed;
        move |limit| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            (state % limit as u64) as usize
        }
    }

    /// 24 nodes in two collections with parallel edges, edges from a node to
    /// itself, a label that two nodes share and deleted rows.
    fn random_graph(seed: u64) -> (RedDBRuntime, Vec<String>) {
        let mut random = numbers(seed);
        let runtime = RedDBRuntime::in_memory().expect("runtime");
        let store = runtime.db().store();
        let collections = ["links", "places"];
        for collection in collections {
            store.get_or_create_collection(collection);
        }
        let mut nodes = Vec::new();
        for index in 0..24 {
            let id = store.next_entity_id();
            let label = if index == 23 {
                "n0".to_string()
            } else {
                format!("n{index}")
            };
            let kind = ["Person", "Place"][random(2)];
            store
                .insert(
                    collections[random(2)],
                    UnifiedEntity::graph_node(id, label, kind, HashMap::new()),
                )
                .expect("insert node");
            nodes.push(id);
        }
        let mut edges = Vec::new();
        for _ in 0..70 {
            let (from, to) = (nodes[random(24)], nodes[random(24)]);
            let id = store.next_entity_id();
            let collection = collections[random(2)];
            store
                .insert(
                    collection,
                    UnifiedEntity::graph_edge(
                        id,
                        LABELS[random(3)],
                        from.raw().to_string(),
                        to.raw().to_string(),
                        random(5) as f32 * 0.5,
                        HashMap::new(),
                    ),
                )
                .expect("insert edge");
            edges.push((collection, id));
        }
        for (collection, id) in edges.into_iter().step_by(9) {
            store.delete(collection, id).expect("delete edge");
        }
        (
            runtime,
            nodes.iter().map(|id| id.raw().to_string()).collect(),
        )
    }

    /// Every command from `source`, from the indexes or from the full read.
    fn answers(
        runtime: &RedDBRuntime,
        indexed: bool,
        source: &str,
        target: &str,
        direction: RuntimeGraphDirection,
        labels: Option<Vec<String>>,
        projection: Option<&RuntimeGraphProjection>,
    ) -> Vec<String> {
        let filters = crate::runtime::graph_dsl::merge_edge_filters(labels, projection);
        let filters = filters.as_ref();
        let _view = runtime.read_view().expect("read view");
        let graph = materialize_graph_with_projection(runtime, projection).expect("full read");
        let mut answers = Vec::new();
        for command in 0..5 {
            let mut run = |view: &mut GraphView<'_>| -> RedDBResult<String> {
                let start = view.resolve(source)?;
                Ok(match command {
                    0 => format!("{:?}", view.breadth_first(start, direction, 2, filters)?),
                    1 => format!("{:?}", view.breadth_first(start, direction, 9, filters)?),
                    2 => format!("{:?}", view.depth_first(start, direction, 4, filters)?),
                    3 => format!(
                        "{:?}",
                        view.shortest_path(
                            runtime,
                            source,
                            target,
                            direction,
                            RuntimeGraphPathAlgorithm::Bfs,
                            filters
                        )?
                    ),
                    _ => format!(
                        "{:?}",
                        view.shortest_path(
                            runtime,
                            source,
                            target,
                            direction,
                            RuntimeGraphPathAlgorithm::Dijkstra,
                            filters
                        )?
                    ),
                })
            };
            let answer = if indexed {
                runtime
                    .read_indexed_graph(projection, &mut run)
                    .expect("indexed read")
                    .expect("the indexes hold the whole graph")
            } else {
                run(&mut GraphView::Materialized(&graph))
            };
            answers.push(answer.unwrap_or_else(|error| format!("error: {error}")));
        }
        answers
    }

    fn compare(runtime: &RedDBRuntime, nodes: &[String], seed: u64) {
        let mut random = numbers(seed + 1);
        for _ in 0..12 {
            // Numbers, labels, the label of two nodes and a missing one.
            let mut end = || match random(6) {
                0 => format!("n{}", random(25)),
                1 => "n0".to_string(),
                _ => nodes[random(24)].clone(),
            };
            let (source, target) = (end(), end());
            let labels =
                [None, Some(vec!["road".to_string(), "RAIL".to_string()])][random(2)].clone();
            let projection = [
                None,
                Some(RuntimeGraphProjection {
                    node_types: Some(vec!["person".into()]),
                    ..Default::default()
                }),
                Some(RuntimeGraphProjection {
                    edge_labels: Some(vec!["road".into(), "follows".into()]),
                    ..Default::default()
                }),
            ][random(3)]
            .clone();
            for direction in [
                RuntimeGraphDirection::Outgoing,
                RuntimeGraphDirection::Incoming,
                RuntimeGraphDirection::Both,
            ] {
                let read = |indexed| {
                    answers(
                        runtime,
                        indexed,
                        &source,
                        &target,
                        direction,
                        labels.clone(),
                        projection.as_ref(),
                    )
                };
                assert_eq!(
                    read(true),
                    read(false),
                    "seed {seed}: {source} to {target}, {direction:?}, {labels:?}, {projection:?}"
                );
            }
        }
    }

    #[test]
    fn the_indexes_and_the_full_read_give_the_same_answer() {
        for seed in 1..=25 {
            let (runtime, nodes) = random_graph(seed);
            compare(&runtime, &nodes, seed);
            for query in [
                "CREATE POLICY nodes ON NODES OF links USING (label != 'n1' AND label != 'n23')",
                "CREATE POLICY edges ON EDGES OF links USING (label != 'RAIL')",
                "ALTER TABLE links ENABLE ROW LEVEL SECURITY",
            ] {
                runtime.execute_query(query).expect(query);
            }
            compare(&runtime, &nodes, seed + 1000);
        }
    }

    /// The fewest edges and the smallest weight, checked against every path.
    #[test]
    fn a_path_is_the_shortest_one() {
        for seed in 1..=25 {
            let (runtime, nodes) = random_graph(seed);
            let graph = materialize_graph_with_projection(&runtime, None).expect("full read");
            let edges: Vec<_> = nodes
                .iter()
                .flat_map(|from| {
                    graph
                        .outgoing_edges(from)
                        .into_iter()
                        .map(move |(_, to, weight)| (from.clone(), to, f64::from(weight)))
                })
                .collect();
            // The smallest sum for each node after enough rounds over all edges.
            let distances = |source: &str, cost: fn(f64) -> f64| {
                let mut known = HashMap::from([(source.to_string(), 0.0)]);
                for _ in 0..nodes.len() {
                    for (from, to, weight) in &edges {
                        let Some(start) = known.get(from).copied() else {
                            continue;
                        };
                        let next = start + cost(*weight);
                        if known.get(to).is_none_or(|best| next < *best) {
                            known.insert(to.clone(), next);
                        }
                    }
                }
                known
            };
            for source in nodes.iter().step_by(5) {
                let hops = distances(source, |_| 1.0);
                let weights = distances(source, |weight| weight);
                for target in &nodes {
                    let path = |algorithm| {
                        runtime
                            .graph_shortest_path(
                                source,
                                target,
                                RuntimeGraphDirection::Outgoing,
                                algorithm,
                                None,
                                None,
                            )
                            .expect("path")
                            .path
                    };
                    assert_eq!(
                        path(RuntimeGraphPathAlgorithm::Bfs).map(|path| path.hop_count as f64),
                        hops.get(target).copied(),
                        "seed {seed}: edges from {source} to {target}"
                    );
                    assert_eq!(
                        path(RuntimeGraphPathAlgorithm::Dijkstra).map(|path| path.total_weight),
                        weights.get(target).copied(),
                        "seed {seed}: weight from {source} to {target}"
                    );
                }
            }
        }
    }

    /// Four equal paths: the answer does not depend on the order of the inserts.
    #[test]
    fn equal_paths_give_the_one_with_the_smallest_numbers() {
        for order in [[0, 1, 2, 3], [3, 2, 1, 0], [2, 0, 3, 1]] {
            let runtime = RedDBRuntime::in_memory().expect("runtime");
            let store = runtime.db().store();
            store.get_or_create_collection("links");
            let nodes: Vec<_> = (0..6).map(|_| store.next_entity_id()).collect();
            for (index, id) in nodes.iter().enumerate() {
                let node =
                    UnifiedEntity::graph_node(*id, format!("n{index}"), "Node", HashMap::new());
                store.insert("links", node).expect("insert node");
            }
            for middle in order {
                for (from, to) in [(0, middle + 1), (middle + 1, 5)] {
                    let edge = UnifiedEntity::graph_edge(
                        store.next_entity_id(),
                        "step",
                        nodes[from].raw().to_string(),
                        nodes[to].raw().to_string(),
                        1.0,
                        HashMap::new(),
                    );
                    store.insert("links", edge).expect("insert edge");
                }
            }
            for algorithm in [
                RuntimeGraphPathAlgorithm::Bfs,
                RuntimeGraphPathAlgorithm::Dijkstra,
            ] {
                let path = runtime
                    .graph_shortest_path(
                        "n0",
                        "n5",
                        RuntimeGraphDirection::Outgoing,
                        algorithm,
                        None,
                        None,
                    )
                    .expect("path")
                    .path
                    .expect("connected");
                let labels: Vec<_> = path.nodes.iter().map(|node| node.label.as_str()).collect();
                assert_eq!(labels, ["n0", "n1", "n5"], "{algorithm:?}, {order:?}");
            }
        }
    }

    /// One step reads the rows at the node, not the graph.
    #[test]
    fn the_work_for_one_step_does_not_grow_with_the_graph() {
        let runtime = RedDBRuntime::in_memory().expect("runtime");
        let store = runtime.db().store();
        store.get_or_create_collection("links");
        let nodes: Vec<_> = (0..2_000).map(|_| store.next_entity_id()).collect();
        for (index, id) in nodes.iter().enumerate() {
            let node = UnifiedEntity::graph_node(*id, format!("n{index}"), "Node", HashMap::new());
            store.insert("links", node).expect("insert node");
        }
        for pair in nodes.windows(2) {
            let edge = UnifiedEntity::graph_edge(
                store.next_entity_id(),
                "step",
                pair[0].raw().to_string(),
                pair[1].raw().to_string(),
                1.0,
                HashMap::new(),
            );
            store.insert("links", edge).expect("insert edge");
        }
        // The first name reads all of them, once after a start.
        runtime
            .graph_neighborhood("n0", RuntimeGraphDirection::Both, 1, None, None)
            .expect("by name");
        let _budget = function_budget::Scope::enter(1_000, 10_000).expect("budget");
        for start in [nodes[500].raw().to_string(), "n500".to_string()] {
            let found = runtime
                .graph_neighborhood(&start, RuntimeGraphDirection::Both, 1, None, None)
                .expect("less work than one full read");
            assert_eq!(found.nodes.len(), 3);
        }
    }
}
