//! Context-search graph expansion under the enclosing statement's read view.
use super::execution_context::capture_current_snapshot;
use super::function_budget;
use super::*;
use crate::storage::unified::manager::SegmentManager;
use crate::storage::unified::segment::GraphEntityKind;
pub(super) mod memory;
mod pathfinding;
mod walk;
use memory::GraphMemory;

struct SearchGraphNodeLocation {
    collection: String,
    physical_id: EntityId,
    aliases: Vec<EntityId>,
}

struct SearchGraphNeighbor {
    logical_id: String,
    edge_id: u64,
    collection: String,
    physical_id: EntityId,
}

/// Only ranked candidates own these credits. Eviction drops their strings and
/// refunds the slot; candidate count never follows incident degree.
struct SearchGraphCandidate<'a> {
    neighbor: SearchGraphNeighbor,
    _memory: GraphMemory<'a>,
}

/// Policy evaluation happens outside storage locks. Keep the exact authorized
/// payload while any selected parallel edge needs it; eviction releases it.
struct SearchGraphCandidateNode<'a> {
    entity: UnifiedEntity,
    edges: usize,
    _memory: GraphMemory<'a>,
}

struct SearchGraphSelection<'a> {
    max_edges: usize,
    candidates: BTreeMap<(String, u64, EntityId), SearchGraphCandidate<'a>>,
    nodes: HashMap<String, SearchGraphCandidateNode<'a>>,
    slots: usize,
    _slots_memory: GraphMemory<'a>,
}

impl<'a> SearchGraphSelection<'a> {
    fn new(max_edges: usize, memory: &GraphMemory<'a>) -> Self {
        Self {
            max_edges,
            candidates: BTreeMap::new(),
            nodes: HashMap::new(),
            slots: 0,
            _slots_memory: memory.scratch(),
        }
    }

    fn admit_slot(&mut self) -> RedDBResult<()> {
        if self.candidates.len() < self.slots {
            return Ok(());
        }
        // Hash-table capacity can outlive individual payloads. Retain backing
        // credits until both containers drop, including one replacement slot.
        self._slots_memory
            .entry::<((String, u64, EntityId), SearchGraphCandidate<'_>)>(40)?;
        self._slots_memory
            .entry::<(String, SearchGraphCandidateNode<'_>)>(20)?;
        self.slots += 1;
        Ok(())
    }

    fn accepts(&self, logical: &str, edge: u64, physical: EntityId) -> bool {
        if self.max_edges == 0 {
            return false;
        }
        if self.candidates.len() < self.max_edges {
            return true;
        }
        let (last, _) = self
            .candidates
            .last_key_value()
            .expect("full nonempty selection");
        (logical, edge, physical) < (last.0.as_str(), last.1, last.2)
    }

    fn consider(
        &mut self,
        graph: &SearchGraphRead<'_>,
        candidate: SearchGraphCandidate<'a>,
        physical_edge: EntityId,
        hydrated: &mut HashMap<String, Option<UnifiedEntity>>,
        memory: &mut GraphMemory<'a>,
        policies: &mut HashMap<String, Option<reddb_rql::ast::Filter>>,
    ) -> RedDBResult<()> {
        let neighbor = &candidate.neighbor;
        let logical = &neighbor.logical_id;
        if let Some(entity) = hydrated.get(logical) {
            if entity.is_none() {
                return Ok(());
            }
        } else if !self.nodes.contains_key(logical)
            && graph.runtime.is_rls_enabled(&neighbor.collection)
        {
            let mut node_memory = memory.scratch();
            node_memory.entry::<()>(logical.len())?;
            let entity =
                graph.entity(&neighbor.collection, neighbor.physical_id, &mut node_memory)?;
            let entity = entity.filter(|entity| {
                graph.runtime.search_entity_allowed(
                    &neighbor.collection,
                    entity,
                    graph.snapshot.as_ref(),
                    policies,
                )
            });
            let Some(entity) = entity else {
                memory.entry::<(String, Option<UnifiedEntity>)>(logical.len())?;
                hydrated.insert(logical.clone(), None);
                return Ok(());
            };
            self.nodes.insert(
                logical.clone(),
                SearchGraphCandidateNode {
                    entity,
                    edges: 0,
                    _memory: node_memory,
                },
            );
        }
        if let Some(node) = self.nodes.get_mut(logical) {
            node.edges += 1;
        }
        let key = (logical.clone(), neighbor.edge_id, physical_edge);
        assert!(
            self.candidates.insert(key, candidate).is_none(),
            "physical edge deduplicated"
        );
        if self.candidates.len() > self.max_edges {
            let (_, evicted) = self.candidates.pop_last().expect("selection over limit");
            let logical = &evicted.neighbor.logical_id;
            if let Some(node) = self.nodes.get_mut(logical) {
                assert!(node.edges > 0, "selected node has an incident candidate");
                node.edges -= 1;
                if node.edges == 0 {
                    self.nodes.remove(logical);
                }
            }
        }
        Ok(())
    }

    fn finish(
        self,
        graph: &SearchGraphRead<'_>,
        hydrated: &mut HashMap<String, Option<UnifiedEntity>>,
        memory: &mut GraphMemory<'_>,
        policies: &mut HashMap<String, Option<reddb_rql::ast::Filter>>,
    ) -> RedDBResult<Vec<SearchGraphNeighbor>> {
        let _slots_memory = self._slots_memory;
        let mut nodes = self.nodes;
        let mut admitted = Vec::new();
        for (_, candidate) in self.candidates {
            function_budget::charge(1)?;
            let neighbor = &candidate.neighbor;
            let logical = &neighbor.logical_id;
            if !hydrated.contains_key(logical) {
                memory.entry::<(String, Option<UnifiedEntity>)>(logical.len())?;
                let entity = if let Some(node) = nodes.remove(logical) {
                    // The payload moves without a clone. Keep its existing
                    // credits for the query instead of charging it twice.
                    node._memory.retain_for_query();
                    Some(node.entity)
                } else {
                    // Unrestricted destinations stay lazy: an early, large
                    // payload that loses the ranking is never cloned.
                    graph
                        .entity(&neighbor.collection, neighbor.physical_id, memory)?
                        .filter(|entity| {
                            graph.runtime.search_entity_allowed(
                                &neighbor.collection,
                                entity,
                                graph.snapshot.as_ref(),
                                policies,
                            )
                        })
                };
                if entity.is_none() {
                    // A policy/catalog change or an unframed low-level mutation
                    // invalidated selection. Never report a truncated success.
                    return Err(RedDBError::InvalidOperation(
                        "graph candidate changed during context expansion; retry the query".into(),
                    ));
                }
                hydrated.insert(logical.clone(), entity);
            }
            memory.entry::<SearchGraphNeighbor>(logical.len() + neighbor.collection.len())?;
            admitted.push(candidate.neighbor);
        }
        Ok(admitted)
    }
}

/// Query-local caches contain only probed identities and reached adjacency.
struct SearchGraphRead<'a> {
    runtime: &'a RedDBRuntime,
    store: &'a UnifiedStore,
    snapshot: Option<super::impl_core::SnapshotContext>,
    collections: Vec<String>,
    nodes: HashMap<EntityId, Option<SearchGraphNodeLocation>>,
    endpoints: HashMap<String, Option<EntityId>>,
    adjacency: HashMap<String, Vec<SearchGraphNeighbor>>,
}

const EDGE_BATCH: usize = 256;

/// Edges by node: `(node, edge, collection)`, sorted, both ends of each edge.
#[derive(Default)]
struct GraphEdgeList(Vec<(EntityId, (EntityId, usize))>);

impl GraphEdgeList {
    fn push(
        &mut self,
        node: EntityId,
        edge: EntityId,
        collection: usize,
        memory: &mut GraphMemory<'_>,
    ) -> RedDBResult<()> {
        if self.0.len() == self.0.capacity() {
            let extra = self.0.capacity().max(256);
            // The old buffer lives until its rows are copied to the new one.
            memory.admit(
                extra.saturating_mul(2 * std::mem::size_of_val(&(node, (edge, collection)))),
            )?;
            self.0.reserve_exact(extra);
        }
        self.0.push((node, (edge, collection)));
        Ok(())
    }

    /// Replace stored endpoints by the nodes they mean now, without edges to
    /// nodes that are gone.
    fn resolve_nodes(
        &mut self,
        mut resolve: impl FnMut(EntityId) -> RedDBResult<Option<EntityId>>,
    ) -> RedDBResult<()> {
        self.0.sort_unstable();
        let mut last = None;
        let mut failure = None;
        self.0.retain_mut(|(node, _)| {
            if failure.is_some() {
                return false;
            }
            let resolved = match last {
                Some((endpoint, resolved)) if endpoint == *node => resolved,
                _ => match resolve(*node) {
                    Ok(resolved) => resolved,
                    Err(cause) => {
                        failure = Some(cause);
                        return false;
                    }
                },
            };
            last = Some((*node, resolved));
            if let Some(resolved) = resolved {
                *node = resolved;
            }
            resolved.is_some()
        });
        self.0.sort_unstable();
        failure.map_or(Ok(()), Err)
    }

    /// Edges at `node` in physical-ID, then collection order.
    fn of(&self, node: EntityId) -> impl Iterator<Item = (EntityId, usize)> + '_ {
        let start = self.0.partition_point(|(other, _)| *other < node);
        self.0[start..]
            .iter()
            .take_while(move |(other, _)| *other == node)
            .map(|(_, edge)| *edge)
    }
}

impl SearchGraphRead<'_> {
    fn visible(&self, entity: &UnifiedEntity) -> bool {
        // Preserve the scalar scan fallback for internal callers without a frame.
        (self.snapshot.is_some() || entity.xmax == 0)
            && super::impl_core::entity_visible_with_context(self.snapshot.as_ref(), entity)
    }

    /// The visible row `id`, from memory or disk.
    fn entity(
        &self,
        collection: &str,
        id: EntityId,
        memory: &mut GraphMemory<'_>,
    ) -> RedDBResult<Option<UnifiedEntity>> {
        let resident =
            memory.entity_if(self.store, collection, id, |entity| self.visible(entity))?;
        if resident.is_some() {
            return Ok(resident);
        }
        let Some(manager) = self.store.get_collection(collection) else {
            return Ok(None);
        };
        // A hidden version in memory replaces the one on disk.
        if !manager.has_backing() || manager.get_with(id, |_| ()).is_some() {
            return Ok(None);
        }
        let entity = manager
            .try_get(id, usize::MAX)?
            .filter(|entity| self.visible(entity));
        if let Some(entity) = &entity {
            memory.admit(memory::payload_bytes(entity))?;
        }
        Ok(entity)
    }

    /// Whether any collection has rows on disk, where the in-memory graph
    /// indexes do not reach.
    fn has_rows_on_disk(&self) -> RedDBResult<bool> {
        for collection in &self.collections {
            let rows = self
                .store
                .get_collection(collection)
                .map(|manager| manager.try_with_pinned_backing(|base| Ok(base.total_entities())))
                .transpose()?
                .flatten();
            if rows.is_some_and(|rows| rows > 0) {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Read every visible graph row in scope, from disk and memory. Nodes and
    /// endpoints go to the caches of this query, which are complete afterwards.
    fn read_all_edges(&mut self, memory: &mut GraphMemory<'_>) -> RedDBResult<GraphEdgeList> {
        self.nodes.clear();
        self.endpoints.clear();
        let mut edges = GraphEdgeList::default();
        let mut aliases = Vec::new();
        for index in 0..self.collections.len() {
            function_budget::charge(1)?;
            let Some(manager) = self.store.get_collection(&self.collections[index]) else {
                continue;
            };
            let start = edges.0.len();
            if !manager.has_backing() {
                for kind in [GraphEntityKind::Node, GraphEntityKind::Edge] {
                    self.read_resident_rows(&manager, index, kind, &mut edges, memory)?;
                }
                if !manager.has_backing() {
                    continue;
                }
                // A checkpoint moved rows to disk during the scan. Read again.
                edges.0.truncate(start);
            }
            let cursor = {
                let _publication = self.store.vault_publication_lock.lock();
                // Hidden versions still translate old physical node IDs.
                manager.try_paged_physical_cursor()?
            };
            for record in cursor.into_iter().flatten() {
                function_budget::charge(1)?;
                let (entity, _) = record?;
                if matches!(entity.kind, EntityKind::GraphNode(_))
                    && entity.id != entity.logical_id()
                {
                    memory.entry::<(EntityId, EntityId)>(0)?;
                    aliases.push((entity.id, entity.logical_id()));
                }
                self.read_row(&entity, index, &mut edges, memory)?;
            }
        }
        for (alias, logical) in aliases {
            // A visible node with this ID wins over a retained old version.
            if !self.nodes.contains_key(&alias) && self.nodes.contains_key(&logical) {
                memory.entry::<(String, Option<EntityId>)>(20)?;
                self.endpoints
                    .insert(alias.raw().to_string(), Some(logical));
            }
        }
        edges.resolve_nodes(|endpoint| self.endpoint(&endpoint.raw().to_string(), memory))?;
        Ok(edges)
    }

    fn read_resident_rows(
        &mut self,
        manager: &SegmentManager,
        collection: usize,
        kind: GraphEntityKind,
        edges: &mut GraphEdgeList,
        memory: &mut GraphMemory<'_>,
    ) -> RedDBResult<()> {
        let snapshot = self.snapshot.clone();
        let mut failure = None;
        manager.scan_graph_batches(
            snapshot.as_ref(),
            kind,
            || function_budget::charge(1).is_ok(),
            |batch| {
                failure = batch
                    .iter()
                    .try_for_each(|entity| self.read_row(entity, collection, edges, memory))
                    .err();
                failure.is_none()
            },
        );
        if let Some(cause) = failure {
            return Err(cause);
        }
        // A scan stopped by the budget must not look like a complete one.
        function_budget::charge(0)
    }

    fn read_row(
        &mut self,
        entity: &UnifiedEntity,
        collection: usize,
        edges: &mut GraphEdgeList,
        memory: &mut GraphMemory<'_>,
    ) -> RedDBResult<()> {
        if !self.visible(entity) {
            return Ok(());
        }
        match &entity.kind {
            EntityKind::GraphNode(_) => {
                let name = &self.collections[collection];
                memory.entry::<(EntityId, Option<SearchGraphNodeLocation>)>(name.len())?;
                self.nodes.insert(
                    entity.logical_id(),
                    Some(SearchGraphNodeLocation {
                        collection: name.clone(),
                        physical_id: entity.id,
                        aliases: Vec::new(),
                    }),
                );
            }
            EntityKind::GraphEdge(edge) => {
                for endpoint in [&edge.from_node, &edge.to_node] {
                    if let Ok(endpoint) = endpoint.parse() {
                        edges.push(EntityId::new(endpoint), entity.id, collection, memory)?;
                    }
                }
            }
            _ => {}
        }
        Ok(())
    }

    fn node(
        &mut self,
        logical: EntityId,
        memory: &mut GraphMemory<'_>,
    ) -> RedDBResult<Option<&SearchGraphNodeLocation>> {
        if !self.nodes.contains_key(&logical) {
            memory.entry::<(EntityId, Option<SearchGraphNodeLocation>)>(0)?;
            memory.entry::<EntityId>(0)?;
            let mut aliases = vec![logical];
            let mut visible = None;
            for collection in &self.collections {
                function_budget::charge(1)?;
                let Some(manager) = self.store.get_collection(collection) else {
                    continue;
                };
                let mut cursor_memory = memory.scratch();
                manager.visit_graph_index_batches(
                    GraphEntityKind::Node,
                    &[logical],
                    || function_budget::charge(1).is_ok(),
                    |bytes| cursor_memory.admit(bytes),
                    |ids| {
                        for id in ids {
                            function_budget::charge(1)?;
                            let Some(is_visible) = manager
                                .get_with(*id, |entity| {
                                    (matches!(entity.kind, EntityKind::GraphNode(_))
                                        && entity.logical_id() == logical)
                                        .then(|| self.visible(entity))
                                })
                                .flatten()
                            else {
                                continue;
                            };
                            memory.entry::<EntityId>(0)?;
                            aliases.push(*id);
                            if is_visible {
                                memory.admit(collection.len())?;
                                visible = Some((collection.clone(), *id));
                            }
                        }
                        Ok(true)
                    },
                )?;
                function_budget::charge(0)?;
            }
            aliases.sort_unstable();
            aliases.dedup();
            self.nodes.insert(
                logical,
                visible.map(|(collection, physical_id)| SearchGraphNodeLocation {
                    collection,
                    physical_id,
                    aliases,
                }),
            );
        }
        Ok(self.nodes.get(&logical).and_then(Option::as_ref))
    }

    fn endpoint(
        &mut self,
        endpoint: &str,
        memory: &mut GraphMemory<'_>,
    ) -> RedDBResult<Option<EntityId>> {
        if let Some(identity) = self.endpoints.get(endpoint) {
            return Ok(*identity);
        }
        let mut resolved = None;
        if let Ok(id) = endpoint.parse::<u64>() {
            let id = EntityId::new(id);
            if self.node(id, memory)?.is_some() {
                resolved = Some(id);
            } else {
                // Retained physical aliases reveal identity only. A visible
                // logical version must still exist in the requested scope.
                let mut logical = None;
                for collection in &self.collections {
                    function_budget::charge(1)?;
                    let Some(manager) = self.store.get_collection(collection) else {
                        continue;
                    };
                    logical =
                        manager.graph_node_logical_id(id, || function_budget::charge(1).is_ok())?;
                    function_budget::charge(0)?;
                    if logical.is_some() {
                        break;
                    }
                }
                if let Some((logical, ..)) = logical {
                    if self.node(logical, memory)?.is_some() {
                        resolved = Some(logical);
                    }
                }
            }
        }
        memory.entry::<(String, Option<EntityId>)>(endpoint.len())?;
        self.endpoints.insert(endpoint.to_string(), resolved);
        Ok(resolved)
    }

    /// `all_edges` replaces the in-memory indexes once any row is on disk.
    fn neighbors<'a>(
        &mut self,
        current: &str,
        max_edges: usize,
        all_edges: &mut Option<GraphEdgeList>,
        hydrated: &mut HashMap<String, Option<UnifiedEntity>>,
        memory: &mut GraphMemory<'a>,
        policies: &mut HashMap<String, Option<reddb_rql::ast::Filter>>,
    ) -> RedDBResult<&[SearchGraphNeighbor]> {
        if !self.adjacency.contains_key(current) {
            let logical = EntityId::new(current.parse().expect("numeric logical node ID"));
            if all_edges.is_none() && self.has_rows_on_disk()? {
                *all_edges = Some(self.read_all_edges(memory)?);
            }
            let neighbors = loop {
                let mut last_seen = None;
                let mut selection = SearchGraphSelection::new(max_edges, memory);
                let mut consume =
                    |graph: &mut Self, ids: &[(EntityId, usize)], memory: &mut GraphMemory<'a>| {
                        graph.neighbors_batch(
                            logical,
                            ids,
                            &mut last_seen,
                            &mut selection,
                            hydrated,
                            memory,
                            policies,
                        )?;
                        Ok(true)
                    };
                if let Some(edges) = all_edges {
                    let mut edges = edges.of(logical);
                    loop {
                        let batch: Vec<_> = edges.by_ref().take(EDGE_BATCH).collect();
                        if batch.is_empty() {
                            break;
                        }
                        consume(self, &batch, memory)?;
                    }
                    break selection.finish(self, hydrated, memory, policies)?;
                }
                #[cfg(test)]
                tests::run_before_index_read();
                self.visit_incident_edge_candidates(logical, memory, consume)?;
                if !self.has_rows_on_disk()? {
                    break selection.finish(self, hydrated, memory, policies)?;
                }
                // A checkpoint may have moved rows out of the indexes meanwhile.
                *all_edges = Some(self.read_all_edges(memory)?);
            };
            memory.entry::<(String, Vec<SearchGraphNeighbor>)>(current.len())?;
            self.adjacency.insert(current.to_string(), neighbors);
        }
        function_budget::charge(0)?;
        Ok(self.adjacency.get(current).expect("adjacency resolved"))
    }

    fn visit_incident_edge_candidates<'a>(
        &mut self,
        logical: EntityId,
        memory: &mut GraphMemory<'a>,
        mut consume: impl FnMut(
            &mut Self,
            &[(EntityId, usize)],
            &mut GraphMemory<'a>,
        ) -> RedDBResult<bool>,
    ) -> RedDBResult<()> {
        let mut candidates_memory = memory.scratch();
        let Some(node) = self.node(logical, memory)? else {
            return Ok(());
        };
        candidates_memory.admit(std::mem::size_of_val(node.aliases.as_slice()))?;
        let aliases = node.aliases.clone();
        let mut managers = Vec::new();
        for (index, collection) in self.collections.iter().enumerate() {
            function_budget::charge(1)?;
            if let Some(manager) = self.store.get_collection(collection) {
                candidates_memory.entry::<(usize, std::sync::Arc<SegmentManager>)>(0)?;
                managers.push((index, manager));
            }
        }
        let mut cursor_memory = memory.scratch();
        SegmentManager::visit_ordered_graph_index_batches(
            &managers,
            GraphEntityKind::Edge,
            &aliases,
            || function_budget::charge(1).is_ok(),
            |bytes| cursor_memory.admit(bytes),
            |ids| consume(self, ids, memory),
        )?;
        function_budget::charge(0)
    }

    fn neighbors_batch<'a>(
        &mut self,
        logical: EntityId,
        ids: &[(EntityId, usize)],
        last_seen: &mut Option<EntityId>,
        selection: &mut SearchGraphSelection<'a>,
        hydrated: &mut HashMap<String, Option<UnifiedEntity>>,
        memory: &mut GraphMemory<'a>,
        policies: &mut HashMap<String, Option<reddb_rql::ast::Filter>>,
    ) -> RedDBResult<()> {
        let mut scratch = memory.scratch();
        for (id, collection_index) in ids {
            function_budget::charge(1)?;
            assert!(
                last_seen.is_none_or(|last| last <= *id),
                "ordered physical graph candidates"
            );
            if *last_seen == Some(*id) {
                continue;
            }
            let collection = &self.collections[*collection_index];
            let Some(entity) = self.entity(collection, *id, &mut scratch)? else {
                continue;
            };
            // An invisible copy cannot hide a visible copy in a later
            // collection. A visible but RLS-denied copy still wins precedence.
            *last_seen = Some(*id);
            if !self.runtime.search_entity_allowed(
                collection,
                &entity,
                self.snapshot.as_ref(),
                policies,
            ) {
                continue;
            }
            let EntityKind::GraphEdge(edge) = &entity.kind else {
                continue;
            };
            let Some(from) = self.endpoint(&edge.from_node, memory)? else {
                continue;
            };
            let Some(to) = self.endpoint(&edge.to_node, memory)? else {
                continue;
            };
            let neighbor = if from == logical {
                to
            } else if to == logical {
                from
            } else {
                continue;
            };
            scratch.admit(20)?;
            let logical_id = neighbor.raw().to_string();
            let edge_id = entity.logical_id().raw();
            if !selection.accepts(&logical_id, edge_id, *id) {
                continue;
            }
            let node = self
                .node(neighbor, memory)?
                .expect("endpoint has a visible node");
            selection.admit_slot()?;
            let mut candidate_memory = memory.scratch();
            candidate_memory.entry::<()>(40 + node.collection.len())?;
            let candidate = SearchGraphCandidate {
                neighbor: SearchGraphNeighbor {
                    logical_id,
                    edge_id,
                    collection: node.collection.clone(),
                    physical_id: node.physical_id,
                },
                _memory: candidate_memory,
            };
            selection.consider(self, candidate, *id, hydrated, memory, policies)?;
        }
        Ok(())
    }
}

impl RedDBRuntime {
    pub(super) fn search_context_expand_graph(
        &self,
        scored: &mut HashMap<u64, (UnifiedEntity, f32, DiscoveryMethod, String)>,
        scope: Option<&BTreeSet<String>>,
        max_depth: usize,
        max_edges: usize,
        min_score: f32,
        memory: &mut GraphMemory<'_>,
        policies: &mut HashMap<String, Option<reddb_rql::ast::Filter>>,
    ) -> RedDBResult<usize> {
        let snapshot = capture_current_snapshot();
        // Retain these credits through result assembly in the caller. Input
        // payloads are owned by the preceding search stages, not cloned here.
        let graph_count = scored
            .values()
            .filter(|(entity, _, _, collection)| {
                matches!(entity.kind, EntityKind::GraphNode(_))
                    && scope.is_none_or(|scope| scope.contains(collection))
            })
            .count();
        if graph_count == 0 {
            function_budget::charge(0)?;
            return Ok(0);
        }
        memory.admit(graph_count.saturating_mul(256))?;
        let mut seeds: Vec<_> = scored
            .values()
            .filter(|(entity, _, _, collection)| {
                matches!(entity.kind, EntityKind::GraphNode(_))
                    && scope.is_none_or(|scope| scope.contains(collection))
                    && self.search_entity_allowed(collection, entity, snapshot.as_ref(), policies)
            })
            .map(|(entity, score, _, _)| (entity.logical_id().raw().to_string(), *score))
            .collect();
        function_budget::charge(0)?;
        if seeds.is_empty() {
            return Ok(0);
        }
        // Strongest source wins; stable identity resolves ties independently of hash order.
        seeds.sort_unstable_by(|a, b| b.1.total_cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
        let store = self.db().store();
        let collections: Vec<_> = store
            .list_collections()
            .into_iter()
            .filter(|collection| scope.is_none_or(|scope| scope.contains(collection)))
            .filter(|collection| self.search_collection_visible(collection))
            .collect();
        let mut graph = SearchGraphRead {
            runtime: self,
            store: store.as_ref(),
            snapshot: snapshot.clone(),
            collections,
            nodes: HashMap::new(),
            endpoints: HashMap::new(),
            adjacency: HashMap::new(),
        };
        let mut hydrated: HashMap<String, Option<UnifiedEntity>> = HashMap::new();
        let mut all_edges = None;
        let mut expanded = 0;
        // Map logical identity to the existing result slot without changing the
        // physical entity envelope used by the other context-search stages.
        memory.admit(
            scored
                .values()
                .filter(|(entity, _, _, _)| matches!(entity.kind, EntityKind::GraphNode(_)))
                .count()
                .saturating_mul(256),
        )?;
        let mut result_slots: HashMap<_, _> = scored
            .iter()
            .filter(|(_, (entity, _, _, _))| matches!(entity.kind, EntityKind::GraphNode(_)))
            .map(|(slot, (entity, _, _, _))| (entity.logical_id().raw().to_string(), *slot))
            .collect();
        for (source, source_score) in seeds {
            memory.entry::<(String, usize)>(source.len())?;
            memory.entry::<String>(source.len())?;
            let mut visited = HashSet::from([source.clone()]);
            let mut queue = VecDeque::from([(source.clone(), 0usize)]);
            while let Some((current, depth)) = queue.pop_front() {
                function_budget::charge(1)?;
                if depth >= max_depth {
                    continue;
                }
                let neighbors = graph.neighbors(
                    &current,
                    max_edges,
                    &mut all_edges,
                    &mut hydrated,
                    memory,
                    policies,
                )?;
                for adjacent in neighbors {
                    let neighbor = &adjacent.logical_id;
                    function_budget::charge(1)?;
                    let collection = &adjacent.collection;
                    let entity = hydrated
                        .get(neighbor)
                        .and_then(Option::as_ref)
                        .expect("cached adjacency has an authorized hydrated node");
                    if visited.contains(neighbor) {
                        continue;
                    }
                    memory.entry::<String>(neighbor.len())?;
                    visited.insert(neighbor.clone());
                    memory.entry::<(String, usize)>(neighbor.len())?;
                    // A direct match still acts as a bridge to deeper neighbors.
                    queue.push_back((neighbor.clone(), depth + 1));
                    let score = source_score * 0.7f32.powi((depth + 1) as i32);
                    if score < min_score {
                        continue;
                    }
                    memory.admit(8)?;
                    let discovery = DiscoveryMethod::GraphTraversal {
                        source_id: source
                            .parse()
                            .expect("graph source is a numeric logical ID"),
                        edge_type: "adjacent".to_string(),
                        depth: depth + 1,
                    };
                    if let Some(slot) = result_slots.get(neighbor) {
                        let existing = scored.get_mut(slot).expect("graph result slot exists");
                        if matches!(existing.2, DiscoveryMethod::GraphTraversal { .. })
                            && score > existing.1
                        {
                            existing.1 = score;
                            existing.2 = discovery;
                        }
                    } else {
                        memory.entry::<(String, u64)>(neighbor.len())?;
                        memory.entry::<(u64, UnifiedEntity, f32, DiscoveryMethod, String)>(
                            collection.len() + 8,
                        )?;
                        memory.admit(memory::payload_bytes(entity))?;
                        result_slots.insert(neighbor.clone(), entity.id.raw());
                        scored.insert(
                            entity.id.raw(),
                            (entity.clone(), score, discovery, collection.clone()),
                        );
                        expanded += 1;
                    }
                }
            }
        }
        function_budget::charge(0)?;
        Ok(expanded)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::application::SearchContextInput;

    fn memory_fixture(
        degree: usize,
        payload_bytes: usize,
        sealed: bool,
    ) -> (RedDBRuntime, UnifiedEntity) {
        let runtime = RedDBRuntime::with_options(
            RedDBOptions::in_memory().with_memory_budget(64 * 1024 * 1024),
        )
        .expect("runtime");
        let store = runtime.db().store();
        store.get_or_create_collection("links");
        let seed =
            UnifiedEntity::graph_node(store.next_entity_id(), "seed", "Node", HashMap::new());
        store.insert("links", seed.clone()).expect("seed");
        for _ in 0..degree {
            let id = store.next_entity_id();
            store
                .insert(
                    "links",
                    UnifiedEntity::graph_node(
                        id,
                        "neighbor",
                        "Node",
                        HashMap::from([("body".into(), Value::text("x".repeat(payload_bytes)))]),
                    ),
                )
                .expect("node");
            store
                .insert(
                    "links",
                    UnifiedEntity::graph_edge(
                        store.next_entity_id(),
                        "step",
                        seed.id.raw().to_string(),
                        id.raw().to_string(),
                        1.0,
                        HashMap::new(),
                    ),
                )
                .expect("edge");
        }
        if sealed {
            store
                .get_collection("links")
                .expect("collection")
                .force_seal()
                .expect("seal");
        }
        (runtime, seed)
    }

    #[test]
    fn graph_memory_denies_high_degree_and_large_payload_then_releases_credits() {
        use crate::storage::memory_pools::MemoryPool;
        for sealed in [false, true] {
            for (degree, payload, allowance) in [(2048, 0, 16 * 1024), (1, 256 * 1024, 64 * 1024)] {
                let (runtime, seed) = memory_fixture(degree, payload, sealed);
                runtime.refresh_memory_accounting();
                let headroom = runtime.memory_budget().resolved_bytes
                    - runtime.memory_accounting().total_used_bytes();
                let held = runtime
                    .admit_non_evictable_growth(
                        MemoryPool::IndexMemory,
                        "competing writer",
                        headroom - allowance,
                    )
                    .expect("writer reservation");
                let make_scored = || {
                    HashMap::from([(
                        seed.id.raw(),
                        (
                            seed.clone(),
                            1.0,
                            DiscoveryMethod::GlobalScan,
                            "links".into(),
                        ),
                    )])
                };
                let mut scored = make_scored();
                let error = runtime
                    .search_context_expand_graph(
                        &mut scored,
                        None,
                        1,
                        1,
                        0.0,
                        &mut GraphMemory::new(&runtime),
                        &mut HashMap::new(),
                    )
                    .expect_err("graph must fit");
                assert!(error.to_string().contains("over budget"), "{error}");
                assert_eq!(
                    scored.len(),
                    1,
                    "preparation fails before publishing a neighbor"
                );
                let reclaimed = runtime
                    .admit_non_evictable_growth(
                        MemoryPool::IndexMemory,
                        "failed query released all credits",
                        allowance,
                    )
                    .expect("no leaked query credits");
                drop((reclaimed, held));
                let mut memory = GraphMemory::new(&runtime);
                let mut scored = make_scored();
                assert_eq!(
                    runtime
                        .search_context_expand_graph(
                            &mut scored,
                            None,
                            1,
                            1,
                            0.0,
                            &mut memory,
                            &mut HashMap::new()
                        )
                        .expect("retry"),
                    1
                );
                assert_eq!(scored.len(), 2, "edge allowance is unchanged");
                assert!(
                    runtime
                        .admit_non_evictable_growth(
                            MemoryPool::IndexMemory,
                            "results still owned",
                            headroom
                        )
                        .is_err(),
                    "query retains its reservation"
                );
                drop((scored, memory));
                let _returned = runtime
                    .admit_non_evictable_growth(MemoryPool::IndexMemory, "finished query", headroom)
                    .expect("query completion returns credits");
            }
        }
    }

    #[test]
    fn graph_batches_reuse_payload_headroom_across_high_degree() {
        use crate::storage::memory_pools::MemoryPool;
        for sealed in [false, true] {
            let (runtime, seed) = memory_fixture(0, 0, false);
            let store = runtime.db().store();
            let neighbor_id = store.next_entity_id();
            store
                .insert(
                    "links",
                    UnifiedEntity::graph_node(neighbor_id, "neighbor", "Node", HashMap::new()),
                )
                .expect("neighbor");
            let payload = Value::text("x".repeat(4096));
            let edges = (0..2048)
                .map(|_| {
                    UnifiedEntity::graph_edge(
                        store.next_entity_id(),
                        "step",
                        seed.id.raw().to_string(),
                        neighbor_id.raw().to_string(),
                        1.0,
                        HashMap::from([("body".into(), payload.clone())]),
                    )
                })
                .collect();
            store.bulk_insert("links", edges).expect("parallel edges");
            if sealed {
                store
                    .get_collection("links")
                    .expect("collection")
                    .force_seal()
                    .expect("seal");
            }
            runtime.refresh_memory_accounting();
            let headroom = runtime.memory_budget().resolved_bytes
                - runtime.memory_accounting().total_used_bytes();
            let held = runtime
                .admit_non_evictable_growth(
                    MemoryPool::IndexMemory,
                    "competing query",
                    headroom - 4 * 1024 * 1024,
                )
                .expect("leave bounded scratch");
            let mut scored = HashMap::from([(
                seed.id.raw(),
                (
                    seed.clone(),
                    1.0,
                    DiscoveryMethod::GlobalScan,
                    "links".into(),
                ),
            )]);
            let mut memory = GraphMemory::new(&runtime);
            assert_eq!(
                runtime
                    .search_context_expand_graph(
                        &mut scored,
                        None,
                        1,
                        1,
                        0.0,
                        &mut memory,
                        &mut HashMap::new()
                    )
                    .expect("batch payloads must reuse headroom"),
                1
            );
            assert_eq!(scored.len(), 2);
            assert!(scored.contains_key(&neighbor_id.raw()));
            drop((scored, memory, held));
            let _returned = runtime
                .admit_non_evictable_growth(
                    MemoryPool::IndexMemory,
                    "all query credits returned",
                    headroom,
                )
                .expect("no leaked batch credits");
        }
    }

    #[test]
    fn graph_ordered_dedup_preserves_visible_collection_precedence_across_batches() {
        for mode in ["hidden", "denied", "visible"] {
            let (runtime, _) = memory_fixture(0, 0, false);
            let store = runtime.db().store();
            for collection in ["earlier_edges", "later_edges", "nodes"] {
                store.get_or_create_collection(collection);
            }
            for id in [100, 200, 300] {
                store
                    .insert(
                        "nodes",
                        UnifiedEntity::graph_node(
                            EntityId::new(id),
                            "node",
                            "Node",
                            HashMap::new(),
                        ),
                    )
                    .expect("node");
            }
            for id in 1..=255 {
                let mut edge = UnifiedEntity::graph_edge(
                    EntityId::new(id),
                    "hidden",
                    "100",
                    "200",
                    1.0,
                    HashMap::new(),
                );
                edge.xmax = 1;
                store.insert("earlier_edges", edge).expect("hidden prefix");
            }
            let mut first = UnifiedEntity::graph_edge(
                EntityId::new(1000),
                "earlier_edges",
                "100",
                "200",
                1.0,
                HashMap::new(),
            );
            if mode == "hidden" {
                first.xmax = 1;
            }
            store
                .insert("earlier_edges", first)
                .expect("first copy at batch boundary");
            store
                .insert(
                    "later_edges",
                    UnifiedEntity::graph_edge(
                        EntityId::new(1000),
                        "later_edges",
                        "100",
                        "300",
                        1.0,
                        HashMap::new(),
                    ),
                )
                .expect("later copy");
            if mode == "denied" {
                for query in [
                    "CREATE POLICY edges ON EDGES OF earlier_edges USING (false)",
                    "ALTER TABLE earlier_edges ENABLE ROW LEVEL SECURITY",
                ] {
                    runtime
                        .execute_query(query)
                        .expect("deny first visible copy");
                }
            }
            let mut memory = GraphMemory::new(&runtime);
            let mut hydrated = HashMap::new();
            let mut policies = HashMap::new();
            let mut graph = SearchGraphRead {
                runtime: &runtime,
                store: store.as_ref(),
                snapshot: None,
                collections: vec!["earlier_edges".into(), "later_edges".into(), "nodes".into()],
                nodes: HashMap::new(),
                endpoints: HashMap::new(),
                adjacency: HashMap::new(),
            };
            let neighbors = graph
                .neighbors(
                    "100",
                    1,
                    &mut None,
                    &mut hydrated,
                    &mut memory,
                    &mut policies,
                )
                .expect("ordered read");
            let actual: Vec<_> = neighbors
                .iter()
                .map(|neighbor| neighbor.logical_id.as_str())
                .collect();
            let expected = match mode {
                "hidden" => vec!["300"],
                "denied" => vec![],
                _ => vec!["200"],
            };
            assert_eq!(actual, expected, "first copy is {mode}");
        }
    }

    #[test]
    fn graph_ordered_dedup_counts_alias_edges_once_and_parallel_edges_separately() {
        for sealed in [false, true] {
            let (runtime, _) = memory_fixture(0, 0, false);
            let store = runtime.db().store();
            let seed =
                UnifiedEntity::graph_node(EntityId::new(100), "source", "Node", HashMap::new());
            store.insert("links", seed.clone()).expect("source");
            let mut alias =
                UnifiedEntity::graph_node(EntityId::new(101), "old source", "Node", HashMap::new());
            alias.set_logical_id(EntityId::new(100));
            alias.xmax = 1;
            store.insert("links", alias).expect("retained alias");
            for id in [200, 300] {
                store
                    .insert(
                        "links",
                        UnifiedEntity::graph_node(
                            EntityId::new(id),
                            "neighbor",
                            "Node",
                            HashMap::new(),
                        ),
                    )
                    .expect("destination");
            }
            for (id, to) in [(2000, "101"), (2001, "200"), (2002, "200"), (2003, "300")] {
                store
                    .insert(
                        "links",
                        UnifiedEntity::graph_edge(
                            EntityId::new(id),
                            "step",
                            "100",
                            to,
                            1.0,
                            HashMap::new(),
                        ),
                    )
                    .expect("edge");
            }
            if sealed {
                store
                    .get_collection("links")
                    .expect("collection")
                    .force_seal()
                    .expect("seal");
            }
            for (max_edges, expected) in [
                (2, vec![100, 200]),
                (3, vec![100, 200]),
                (4, vec![100, 200, 300]),
            ] {
                let mut scored = HashMap::from([(
                    100,
                    (
                        seed.clone(),
                        1.0,
                        DiscoveryMethod::GlobalScan,
                        "links".into(),
                    ),
                )]);
                runtime
                    .search_context_expand_graph(
                        &mut scored,
                        None,
                        1,
                        max_edges,
                        0.0,
                        &mut GraphMemory::new(&runtime),
                        &mut HashMap::new(),
                    )
                    .expect("alias-aware expansion");
                let mut actual: Vec<_> = scored.keys().copied().collect();
                actual.sort_unstable();
                assert_eq!(actual, expected, "allowance {max_edges}, sealed {sealed}");
            }
        }
    }

    #[test]
    fn graph_ordered_dedup_fits_high_degree_without_an_id_set() {
        use crate::storage::memory_pools::MemoryPool;
        for sealed in [false, true] {
            let (runtime, _) = memory_fixture(0, 0, false);
            let store = runtime.db().store();
            let seed =
                UnifiedEntity::graph_node(EntityId::new(100), "source", "Node", HashMap::new());
            store
                .insert("links", seed.clone())
                .expect("explicit source");
            store
                .insert(
                    "links",
                    UnifiedEntity::graph_node(
                        EntityId::new(200),
                        "destination",
                        "Node",
                        HashMap::new(),
                    ),
                )
                .expect("destination");
            let edges = (1000..33768)
                .map(|id| {
                    UnifiedEntity::graph_edge(
                        EntityId::new(id),
                        "step",
                        "100",
                        "200",
                        1.0,
                        HashMap::new(),
                    )
                })
                .collect();
            store
                .bulk_insert("links", edges)
                .expect("32768 parallel edges");
            if sealed {
                store
                    .get_collection("links")
                    .expect("collection")
                    .force_seal()
                    .expect("seal");
            }
            runtime.refresh_memory_accounting();
            let headroom = runtime.memory_budget().resolved_bytes
                - runtime.memory_accounting().total_used_bytes();
            let held = runtime
                .admit_non_evictable_growth(
                    MemoryPool::IndexMemory,
                    "competing query",
                    headroom - 512 * 1024,
                )
                .expect("leave merge scratch");
            let mut scored = HashMap::from([(
                100,
                (seed, 1.0, DiscoveryMethod::GlobalScan, "links".into()),
            )]);
            let mut memory = GraphMemory::new(&runtime);
            assert_eq!(
                runtime
                    .search_context_expand_graph(
                        &mut scored,
                        None,
                        1,
                        1,
                        0.0,
                        &mut memory,
                        &mut HashMap::new(),
                    )
                    .expect("deduplication must not retain every incident ID"),
                1
            );
            assert_eq!(scored.len(), 2);
            assert!(scored.contains_key(&200));
            drop((scored, memory, held));
            let _returned = runtime
                .admit_non_evictable_growth(
                    MemoryPool::IndexMemory,
                    "all query credits returned",
                    headroom,
                )
                .expect("no leaked merge credits");
        }
    }

    #[test]
    fn graph_candidate_selection_fits_high_degree_and_skips_unselected_payloads() {
        use crate::storage::memory_pools::MemoryPool;
        for sealed in [false, true] {
            let (runtime, _) = memory_fixture(0, 0, false);
            let store = runtime.db().store();
            let seed =
                UnifiedEntity::graph_node(EntityId::new(100), "seed", "Node", HashMap::new());
            store
                .insert("links", seed.clone())
                .expect("explicit source identity");
            for (id, payload) in [(9, 2 * 1024 * 1024), (10, 0)] {
                store
                    .insert(
                        "links",
                        UnifiedEntity::graph_node(
                            EntityId::new(id),
                            "neighbor",
                            "Node",
                            HashMap::from([("body".into(), Value::text("x".repeat(payload)))]),
                        ),
                    )
                    .expect("node");
            }
            let edges = (0..8192)
                .map(|index| {
                    UnifiedEntity::graph_edge(
                        EntityId::new(1000 + index),
                        "step",
                        seed.id.raw().to_string(),
                        if index == 8191 { "10" } else { "9" },
                        1.0,
                        HashMap::new(),
                    )
                })
                .collect();
            store
                .bulk_insert("links", edges)
                .expect("parallel edges with late lexical winner");
            if sealed {
                store
                    .get_collection("links")
                    .expect("collection")
                    .force_seal()
                    .expect("seal");
            }
            runtime.refresh_memory_accounting();
            let headroom = runtime.memory_budget().resolved_bytes
                - runtime.memory_accounting().total_used_bytes();
            let held = runtime
                .admit_non_evictable_growth(
                    MemoryPool::IndexMemory,
                    "competing query",
                    headroom - 1024 * 1024,
                )
                .expect("leave candidate scratch");
            let mut scored = HashMap::from([(
                seed.id.raw(),
                (seed, 1.0, DiscoveryMethod::GlobalScan, "links".into()),
            )]);
            let mut memory = GraphMemory::new(&runtime);
            assert_eq!(
                runtime
                    .search_context_expand_graph(
                        &mut scored,
                        None,
                        1,
                        1,
                        0.0,
                        &mut memory,
                        &mut HashMap::new(),
                    )
                    .expect("bounded selection must fit without cloning the unselected payload"),
                1
            );
            assert_eq!(scored.len(), 2);
            assert!(scored.contains_key(&10));
            assert!(!scored.contains_key(&9));
            drop((scored, memory, held));
            let _returned = runtime
                .admit_non_evictable_growth(
                    MemoryPool::IndexMemory,
                    "all query credits returned",
                    headroom,
                )
                .expect("no leaked candidate credits");
        }
    }

    #[test]
    fn graph_candidate_eviction_reuses_authorized_payload_credits() {
        use crate::storage::memory_pools::MemoryPool;
        for sealed in [false, true] {
            for (degree, payload) in [(64, 32 * 1024), (1, 200 * 1024)] {
                let (runtime, _) = memory_fixture(0, 0, false);
                let store = runtime.db().store();
                let seed =
                    UnifiedEntity::graph_node(EntityId::new(100), "seed", "Node", HashMap::new());
                store
                    .insert("links", seed.clone())
                    .expect("explicit source identity");
                for index in 0..degree {
                    let id = 10000 + degree - 1 - index;
                    store
                        .insert(
                            "links",
                            UnifiedEntity::graph_node(
                                EntityId::new(id),
                                "neighbor",
                                "Node",
                                HashMap::from([
                                    ("body".into(), Value::text("x".repeat(payload))),
                                    ("allowed".into(), Value::Boolean(id % 3 != 0)),
                                ]),
                            ),
                        )
                        .expect("node");
                    store
                        .insert(
                            "links",
                            UnifiedEntity::graph_edge(
                                EntityId::new(20000 + index),
                                "step",
                                seed.id.raw().to_string(),
                                id.to_string(),
                                1.0,
                                HashMap::new(),
                            ),
                        )
                        .expect("edge with increasingly competitive destination");
                }
                for query in [
                "CREATE POLICY nodes ON NODES OF links USING (label = 'seed' OR properties.allowed = true)",
                "CREATE POLICY edges ON EDGES OF links USING (true)",
                "ALTER TABLE links ENABLE ROW LEVEL SECURITY",
            ] {
                runtime.execute_query(query).expect("policy");
            }
                if sealed {
                    store
                        .get_collection("links")
                        .expect("collection")
                        .force_seal()
                        .expect("seal");
                }
                runtime.refresh_memory_accounting();
                let headroom = runtime.memory_budget().resolved_bytes
                    - runtime.memory_accounting().total_used_bytes();
                let held = runtime
                    .admit_non_evictable_growth(
                        MemoryPool::IndexMemory,
                        "competing query",
                        headroom - 512 * 1024,
                    )
                    .expect("leave replacement scratch");
                let mut scored = HashMap::from([(
                    seed.id.raw(),
                    (seed, 1.0, DiscoveryMethod::GlobalScan, "links".into()),
                )]);
                let mut memory = GraphMemory::new(&runtime);
                assert_eq!(
                    runtime
                        .search_context_expand_graph(
                            &mut scored,
                            None,
                            1,
                            1,
                            0.0,
                            &mut memory,
                            &mut HashMap::new(),
                        )
                        .expect("displaced policy payloads must release credits"),
                    1
                );
                assert_eq!(scored.len(), 2);
                assert!(scored.contains_key(&10000));
                drop((scored, memory, held));
                let _returned = runtime
                    .admit_non_evictable_growth(
                        MemoryPool::IndexMemory,
                        "all query credits returned",
                        headroom,
                    )
                    .expect("no leaked policy payload credits");
            }
        }
    }

    #[test]
    fn graph_candidate_policy_change_cannot_return_a_truncated_success() {
        let (runtime, _) = memory_fixture(0, 0, false);
        let store = runtime.db().store();
        store
            .insert(
                "links",
                UnifiedEntity::graph_node(EntityId::new(11), "destination", "Node", HashMap::new()),
            )
            .expect("destination");
        let graph = SearchGraphRead {
            runtime: &runtime,
            store: store.as_ref(),
            snapshot: None,
            collections: vec!["links".into()],
            nodes: HashMap::new(),
            endpoints: HashMap::new(),
            adjacency: HashMap::new(),
        };
        let mut memory = GraphMemory::new(&runtime);
        let mut selection = SearchGraphSelection::new(1, &memory);
        selection.admit_slot().expect("candidate slot");
        let mut candidate_memory = memory.scratch();
        candidate_memory.entry::<()>(45).expect("candidate strings");
        let mut hydrated = HashMap::new();
        let mut policies = HashMap::new();
        selection
            .consider(
                &graph,
                SearchGraphCandidate {
                    neighbor: SearchGraphNeighbor {
                        logical_id: "11".into(),
                        edge_id: 1000,
                        collection: "links".into(),
                        physical_id: EntityId::new(11),
                    },
                    _memory: candidate_memory,
                },
                EntityId::new(1000),
                &mut hydrated,
                &mut memory,
                &mut policies,
            )
            .expect("unrestricted candidate");
        for query in [
            "CREATE POLICY nodes ON NODES OF links USING (false)",
            "ALTER TABLE links ENABLE ROW LEVEL SECURITY",
        ] {
            runtime
                .execute_query(query)
                .expect("concurrent policy change");
        }
        let error = selection
            .finish(&graph, &mut hydrated, &mut memory, &mut policies)
            .err()
            .expect("invalidated prefix must fail");
        assert!(error.to_string().contains("graph candidate changed"));
        assert!(hydrated.is_empty());
    }

    #[test]
    fn graph_cached_adjacency_preserves_authorized_edge_allowance() {
        for sealed in [false, true] {
            let (runtime, _) = memory_fixture(0, 0, false);
            let store = runtime.db().store();
            let mut seeds = HashMap::new();
            for (id, allowed) in [(2, true), (10, false), (11, true), (100, true), (200, true)] {
                let entity = UnifiedEntity::graph_node(
                    EntityId::new(id),
                    "node",
                    "Node",
                    HashMap::from([("allowed".into(), Value::Boolean(allowed))]),
                );
                store.insert("links", entity.clone()).expect("node");
                if id >= 100 {
                    seeds.insert(
                        id,
                        (entity, 1.0, DiscoveryMethod::GlobalScan, "links".into()),
                    );
                }
            }
            // Physical order differs from lexical logical order. The denied
            // endpoint sorts first, then the self-loop, two parallel edges,
            // and node 2 (which sorts after node 11).
            for (index, (from, to)) in [
                (100, 2),
                (100, 11),
                (100, 10),
                (100, 11),
                (100, 100),
                (200, 100),
            ]
            .into_iter()
            .enumerate()
            {
                store
                    .insert(
                        "links",
                        UnifiedEntity::graph_edge(
                            EntityId::new(1000 + u64::try_from(index).expect("small edge index")),
                            "step",
                            from.to_string(),
                            to.to_string(),
                            1.0,
                            HashMap::new(),
                        ),
                    )
                    .expect("edge");
            }
            for query in [
                "CREATE POLICY nodes ON NODES OF links USING (properties.allowed = true)",
                "CREATE POLICY edges ON EDGES OF links USING (true)",
                "ALTER TABLE links ENABLE ROW LEVEL SECURITY",
            ] {
                runtime.execute_query(query).expect("policy");
            }
            if sealed {
                store
                    .get_collection("links")
                    .expect("collection")
                    .force_seal()
                    .expect("seal");
            }
            for (max_edges, expected) in [
                (1, vec![100, 200]),
                (2, vec![11, 100, 200]),
                (3, vec![11, 100, 200]),
                (4, vec![2, 11, 100, 200]),
            ] {
                let mut scored = seeds.clone();
                runtime
                    .search_context_expand_graph(
                        &mut scored,
                        None,
                        2,
                        max_edges,
                        0.0,
                        &mut GraphMemory::new(&runtime),
                        &mut HashMap::new(),
                    )
                    .expect("ordered expansion with cached source revisits");
                let mut actual: Vec<_> = scored.keys().copied().collect();
                actual.sort_unstable();
                assert_eq!(
                    actual, expected,
                    "edge allowance {max_edges}, sealed {sealed}"
                );
                for id in [100, 200] {
                    assert!(matches!(scored[&id].2, DiscoveryMethod::GlobalScan));
                }
                if max_edges >= 2 {
                    assert_eq!(scored[&11].1, 0.7);
                }
            }
        }
    }

    #[test]
    fn graph_adjacency_reuses_headroom_across_high_degree_seeds() {
        use crate::storage::memory_pools::MemoryPool;
        for sealed in [false, true] {
            let (runtime, _) = memory_fixture(0, 0, false);
            let store = runtime.db().store();
            let mut scored = HashMap::new();
            let mut expected = Vec::new();
            for _ in 0..8 {
                let seed = UnifiedEntity::graph_node(
                    store.next_entity_id(),
                    "source",
                    "Node",
                    HashMap::new(),
                );
                let neighbor = UnifiedEntity::graph_node(
                    store.next_entity_id(),
                    "destination",
                    "Node",
                    HashMap::new(),
                );
                store.insert("links", seed.clone()).expect("source");
                store
                    .insert("links", neighbor.clone())
                    .expect("destination");
                let edges = (0..2048)
                    .map(|_| {
                        UnifiedEntity::graph_edge(
                            store.next_entity_id(),
                            "step",
                            seed.id.raw().to_string(),
                            neighbor.id.raw().to_string(),
                            1.0,
                            HashMap::new(),
                        )
                    })
                    .collect();
                store.bulk_insert("links", edges).expect("parallel edges");
                expected.push(neighbor.id.raw());
                scored.insert(
                    seed.id.raw(),
                    (seed, 1.0, DiscoveryMethod::GlobalScan, "links".into()),
                );
            }
            if sealed {
                store
                    .get_collection("links")
                    .expect("collection")
                    .force_seal()
                    .expect("seal");
            }
            runtime.refresh_memory_accounting();
            let headroom = runtime.memory_budget().resolved_bytes
                - runtime.memory_accounting().total_used_bytes();
            let held = runtime
                .admit_non_evictable_growth(
                    MemoryPool::IndexMemory,
                    "competing query",
                    headroom - 2 * 1024 * 1024,
                )
                .expect("leave adjacency scratch");
            let mut memory = GraphMemory::new(&runtime);
            assert_eq!(
                runtime
                    .search_context_expand_graph(
                        &mut scored,
                        None,
                        1,
                        1,
                        0.0,
                        &mut memory,
                        &mut HashMap::new(),
                    )
                    .expect("discarded adjacency must release query credits"),
                8
            );
            assert_eq!(scored.len(), 16);
            assert!(expected.iter().all(|id| scored.contains_key(id)));
            drop((scored, memory, held));
            let _returned = runtime
                .admit_non_evictable_growth(
                    MemoryPool::IndexMemory,
                    "all query credits returned",
                    headroom,
                )
                .expect("no leaked adjacency credits");
        }
    }

    #[test]
    fn graph_batch_scopes_share_small_query_headroom() {
        use crate::storage::memory_pools::MemoryPool;
        for allowance in [64 * 1024, 130 * 1024] {
            let (runtime, seed) = memory_fixture(1, 0, false);
            runtime.refresh_memory_accounting();
            let headroom = runtime.memory_budget().resolved_bytes
                - runtime.memory_accounting().total_used_bytes();
            let held = runtime
                .admit_non_evictable_growth(
                    MemoryPool::IndexMemory,
                    "other query",
                    headroom - allowance,
                )
                .expect("small query allowance");
            let mut scored = HashMap::from([(
                seed.id.raw(),
                (seed, 1.0, DiscoveryMethod::GlobalScan, "links".into()),
            )]);
            assert_eq!(
                runtime
                    .search_context_expand_graph(
                        &mut scored,
                        None,
                        1,
                        1,
                        0.0,
                        &mut GraphMemory::new(&runtime),
                        &mut HashMap::new()
                    )
                    .expect("nested scopes share credits"),
                1
            );
            drop((scored, held));
        }
    }

    #[test]
    fn graph_scratch_unwind_refunds_query_credits_without_releasing_active_scopes() {
        use crate::storage::memory_pools::MemoryPool;
        let (runtime, _) = memory_fixture(0, 0, false);
        runtime.refresh_memory_accounting();
        let headroom =
            runtime.memory_budget().resolved_bytes - runtime.memory_accounting().total_used_bytes();
        let held = runtime
            .admit_non_evictable_growth(
                MemoryPool::IndexMemory,
                "other operation",
                headroom - 64 * 1024,
            )
            .expect("query allowance");
        let mut memory = GraphMemory::new(&runtime);
        memory.admit(16 * 1024).expect("retained results");
        let mut active = memory.scratch();
        active.admit(16 * 1024).expect("live temporary buffer");
        let failed = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let mut temporary = memory.scratch();
            temporary.admit(32 * 1024).expect("remaining credits");
            assert!(
                memory.admit(1).is_err(),
                "active temporary credits cannot be reused"
            );
            panic!("cancel temporary work");
        }));
        assert!(failed.is_err());
        memory
            .admit(32 * 1024)
            .expect("only unwound scope credits return");
        assert!(memory.admit(1).is_err(), "active scope remains charged");
        drop(active);
        memory
            .admit(16 * 1024)
            .expect("last scope returns its credits");
        drop((memory, held));
        let _returned = runtime
            .admit_non_evictable_growth(MemoryPool::IndexMemory, "finished query", headroom)
            .expect("runtime guard finally released");
    }

    #[test]
    fn graph_memory_error_reaches_public_context_search() {
        use crate::storage::memory_pools::MemoryPool;
        let (runtime, _) = memory_fixture(128, 0, false);
        let request = SearchContextInput {
            query: "seed".into(),
            field: None,
            vector: None,
            collections: Some(vec!["links".into()]),
            limit: Some(2),
            graph_depth: Some(1),
            graph_max_edges: Some(1),
            max_cross_refs: None,
            follow_cross_refs: Some(false),
            expand_graph: Some(true),
            global_scan: Some(true),
            reindex: Some(false),
            min_score: None,
        };
        runtime.refresh_memory_accounting();
        let headroom =
            runtime.memory_budget().resolved_bytes - runtime.memory_accounting().total_used_bytes();
        let held = runtime
            .admit_non_evictable_growth(
                MemoryPool::IndexMemory,
                "competing operation",
                headroom - 4096,
            )
            .expect("reserve");
        let error = runtime
            .search_context(request.clone())
            .expect_err("no partial public result");
        assert!(error.to_string().contains("over budget"), "{error}");
        drop(held);
        let result = runtime
            .search_context(request)
            .expect("retry public search");
        assert_eq!(result.graph.nodes.len(), 2);
        assert_eq!(result.summary.expanded_via_graph, 1);
    }

    #[test]
    fn graph_memory_admits_variable_identity_and_reference_payloads_before_clone() {
        use crate::storage::memory_pools::MemoryPool;
        use crate::storage::unified::entity::{CrossRef, RefType};
        for reference in [false, true] {
            let (runtime, _) = memory_fixture(0, 0, false);
            let store = runtime.db().store();
            let id = store.next_entity_id();
            let mut node = UnifiedEntity::graph_node(
                id,
                if reference {
                    "neighbor".into()
                } else {
                    "n".repeat(256 * 1024)
                },
                "Node",
                HashMap::new(),
            );
            if reference {
                node.add_cross_ref(CrossRef::new(
                    id,
                    id,
                    "c".repeat(256 * 1024),
                    RefType::RelatedTo,
                ));
            }
            store.insert("links", node).expect("payload");
            runtime.refresh_memory_accounting();
            let headroom = runtime.memory_budget().resolved_bytes
                - runtime.memory_accounting().total_used_bytes();
            let held = runtime
                .admit_non_evictable_growth(
                    MemoryPool::IndexMemory,
                    "other query",
                    headroom - 64 * 1024,
                )
                .expect("reserve");
            assert!(GraphMemory::new(&runtime)
                .entity(store.as_ref(), "links", id)
                .is_err());
            drop(held);
            assert!(GraphMemory::new(&runtime)
                .entity(store.as_ref(), "links", id)
                .expect("payload now fits")
                .is_some());
        }
    }

    #[test]
    fn concurrent_graph_queries_share_headroom_and_unwind_returns_it() {
        let (runtime, _) = memory_fixture(0, 0, false);
        runtime.refresh_memory_accounting();
        let headroom =
            runtime.memory_budget().resolved_bytes - runtime.memory_accounting().total_used_bytes();
        let barrier = std::sync::Barrier::new(2);
        let admitted = std::sync::atomic::AtomicUsize::new(0);
        std::thread::scope(|scope| {
            for _ in 0..2 {
                let runtime = runtime.clone();
                let barrier = &barrier;
                let admitted = &admitted;
                scope.spawn(move || {
                    let mut memory = GraphMemory::new(&runtime);
                    barrier.wait();
                    if memory
                        .admit(usize::try_from(headroom).expect("headroom fits usize"))
                        .is_ok()
                    {
                        admitted.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    }
                    barrier.wait();
                });
            }
        });
        assert_eq!(admitted.load(std::sync::atomic::Ordering::Relaxed), 1);
        let unwound = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let mut memory = GraphMemory::new(&runtime);
            memory
                .admit(usize::try_from(headroom).expect("headroom"))
                .expect("all credits reusable");
            panic!("query unwind");
        }));
        assert!(unwound.is_err());
        GraphMemory::new(&runtime)
            .admit(usize::try_from(headroom).expect("headroom"))
            .expect("unwind releases all credits");
    }

    #[test]
    fn expansion_propagates_budget_failure_and_scope_recovers() {
        let runtime = RedDBRuntime::in_memory().expect("runtime");
        let store = runtime.db().store();
        store.get_or_create_collection("links");
        let id = store.next_entity_id();
        let node = UnifiedEntity::graph_node(id, "seed", "Node", HashMap::new());
        store.insert("links", node.clone()).expect("seed");
        let mut scored = HashMap::from([(
            id.raw(),
            (node, 1.0, DiscoveryMethod::GlobalScan, "links".into()),
        )]);
        let mut policies = HashMap::new();
        {
            let _budget = function_budget::Scope::enter(1, 10_000).expect("budget");
            let error = runtime
                .search_context_expand_graph(
                    &mut scored,
                    None,
                    3,
                    20,
                    0.0,
                    &mut GraphMemory::new(&runtime),
                    &mut policies,
                )
                .expect_err("indexed expansion exceeds budget");
            assert!(
                error.to_string().contains("execution work_max exceeded"),
                "{error}"
            );
        }
        assert_eq!(
            runtime
                .search_context_expand_graph(
                    &mut scored,
                    None,
                    3,
                    20,
                    0.0,
                    &mut GraphMemory::new(&runtime),
                    &mut policies
                )
                .expect("scope restored"),
            0
        );
    }

    #[test]
    fn indexed_expansion_budget_ignores_unreachable_graph() {
        for sealed in [false, true] {
            let runtime = RedDBRuntime::in_memory().expect("runtime");
            let store = runtime.db().store();
            store.get_or_create_collection("links");
            let seed_id = store.next_entity_id();
            let seed = UnifiedEntity::graph_node(seed_id, "seed", "Node", HashMap::new());
            store.insert("links", seed.clone()).expect("seed");
            let neighbor_id = store.next_entity_id();
            store
                .insert(
                    "links",
                    UnifiedEntity::graph_node(neighbor_id, "neighbor", "Node", HashMap::new()),
                )
                .expect("neighbor");
            store
                .insert(
                    "links",
                    UnifiedEntity::graph_edge(
                        store.next_entity_id(),
                        "step",
                        seed_id.raw().to_string(),
                        neighbor_id.raw().to_string(),
                        1.0,
                        HashMap::new(),
                    ),
                )
                .expect("edge");
            let mut unrelated = Vec::new();
            for _ in 0..4096 {
                let id = store.next_entity_id();
                unrelated.push(UnifiedEntity::graph_node(
                    id,
                    "orphan",
                    "Node",
                    HashMap::new(),
                ));
                unrelated.push(UnifiedEntity::graph_edge(
                    store.next_entity_id(),
                    "isolated",
                    id.raw().to_string(),
                    id.raw().to_string(),
                    1.0,
                    HashMap::new(),
                ));
            }
            store
                .bulk_insert("links", unrelated)
                .expect("unreachable graph");
            if sealed {
                store
                    .get_collection("links")
                    .expect("collection")
                    .force_seal()
                    .expect("seal");
            }
            let mut scored = HashMap::from([(
                seed_id.raw(),
                (seed, 1.0, DiscoveryMethod::GlobalScan, "links".into()),
            )]);
            let scope = BTreeSet::from(["links".into()]);
            let _budget = function_budget::Scope::enter(128, 10_000).expect("budget");
            assert_eq!(
                runtime
                    .search_context_expand_graph(
                        &mut scored,
                        Some(&scope),
                        1,
                        2,
                        0.0,
                        &mut GraphMemory::new(&runtime),
                        &mut HashMap::new(),
                    )
                    .expect("unrelated entities do not consume candidate budget"),
                1
            );
            assert!(scored.contains_key(&neighbor_id.raw()));
        }
    }

    thread_local! {
        static BEFORE_INDEX_READ: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
            const { std::cell::RefCell::new(None) };
    }

    /// Lets a test change storage right before a node's edges are read from
    /// memory.
    pub(super) fn run_before_index_read() {
        if let Some(action) = BEFORE_INDEX_READ.take() {
            action();
        }
    }

    fn open_paged(path: &std::path::Path) -> RedDBRuntime {
        RedDBRuntime::with_options(
            RedDBOptions::persistent(path)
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

    fn node_id(runtime: &RedDBRuntime, label: &str) -> u64 {
        crate::runtime::graph_dsl::resolve_graph_node_properties(runtime, label)
            .expect(label)
            .logical_id()
            .raw()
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

    /// Labels of the nodes that a search for `seed` reached over edges.
    fn reached(
        runtime: &RedDBRuntime,
        collections: Option<&[&str]>,
        max_edges: usize,
    ) -> Vec<String> {
        let names = |names: &[&str]| names.iter().map(|name| (*name).into()).collect();
        let result = runtime
            .search_context(SearchContextInput {
                query: "seed".into(),
                field: None,
                vector: None,
                collections: collections.map(names),
                graph_depth: Some(3),
                graph_max_edges: Some(max_edges),
                max_cross_refs: None,
                follow_cross_refs: Some(false),
                expand_graph: Some(true),
                global_scan: Some(true),
                reindex: Some(false),
                limit: Some(25),
                min_score: Some(0.0),
            })
            .expect("context search");
        let (reached, direct): (Vec<_>, Vec<_>) = result
            .graph
            .nodes
            .iter()
            .partition(|node| matches!(node.discovery, DiscoveryMethod::GraphTraversal { .. }));
        assert_eq!(direct.len(), 1, "the search found the seed itself");
        labels(reached.into_iter().map(|node| &node.entity))
    }

    fn labels<'a>(nodes: impl Iterator<Item = &'a UnifiedEntity>) -> Vec<String> {
        let mut labels: Vec<_> = nodes
            .map(|node| match &node.kind {
                EntityKind::GraphNode(kind) => kind.label.clone(),
                other => panic!("{other:?} is not a node"),
            })
            .collect();
        labels.sort();
        labels
    }

    /// As `reached`, from a seed that the caller already found.
    fn expanded(runtime: &RedDBRuntime, max_edges: usize) -> Vec<String> {
        let seed = crate::runtime::graph_dsl::resolve_graph_node_properties(runtime, "seed")
            .expect("seed");
        let id = seed.id.raw();
        let mut scored = HashMap::from([(
            id,
            (seed, 1.0, DiscoveryMethod::GlobalScan, "disk".to_string()),
        )]);
        runtime
            .search_context_expand_graph(
                &mut scored,
                None,
                3,
                max_edges,
                0.0,
                &mut GraphMemory::new(runtime),
                &mut HashMap::new(),
            )
            .expect("expansion");
        scored.remove(&id);
        labels(scored.values().map(|(entity, ..)| entity))
    }

    fn is_on_disk(runtime: &RedDBRuntime, collection: &str) -> bool {
        runtime
            .db()
            .store()
            .get_collection(collection)
            .expect(collection)
            .try_with_pinned_backing(|base| Ok(base.total_entities() > 0))
            .expect("read base")
            .unwrap_or(false)
    }

    /// `seed -> near -> far` on disk, then `far -> fresh` in memory.
    fn paged_fixture(path: &std::path::Path, memory_collection: &str) -> RedDBRuntime {
        let runtime = open_paged(path);
        execute(&runtime, "CREATE GRAPH disk");
        // The text index finds the seed after its row moved to disk.
        let store = runtime.db().store();
        store.context_index().set_collection_enabled("disk", true);
        insert_nodes(&runtime, "disk", &["seed", "near", "far"]);
        insert_edges(&runtime, "disk", &[("seed", "near"), ("near", "far")]);
        runtime.checkpoint().expect("move the graph to disk");
        assert!(is_on_disk(&runtime, "disk"));
        if memory_collection != "disk" {
            execute(&runtime, &format!("CREATE GRAPH {memory_collection}"));
        }
        insert_nodes(&runtime, memory_collection, &["fresh"]);
        insert_edges(&runtime, memory_collection, &[("far", "fresh")]);
        runtime
    }

    const EVERYTHING: [&str; 3] = ["far", "fresh", "near"];

    #[test]
    fn b182_context_search_expands_over_edges_on_disk() {
        for memory_collection in ["disk", "memory"] {
            let directory = tempfile::tempdir().expect("temporary database");
            let path = directory.path().join("graph.rdb");
            let runtime = paged_fixture(&path, memory_collection);
            assert_eq!(reached(&runtime, None, 20), EVERYTHING, "partly on disk");
            runtime.checkpoint().expect("move everything to disk");
            assert_eq!(reached(&runtime, None, 20), EVERYTHING, "all on disk");
            drop(runtime);
            let runtime = open_paged(&path);
            assert_eq!(expanded(&runtime, 20), EVERYTHING, "reopened");
        }
    }

    #[test]
    fn b182_edge_limit_picks_the_same_nodes_on_disk_and_in_memory() {
        let directory = tempfile::tempdir().expect("temporary database");
        let runtime = open_paged(&directory.path().join("graph.rdb"));
        execute(&runtime, "CREATE GRAPH disk");
        let others: Vec<String> = (0..300).map(|index| format!("n{index}")).collect();
        let others: Vec<&str> = others.iter().map(String::as_str).collect();
        insert_nodes(&runtime, "disk", &["seed"]);
        insert_nodes(&runtime, "disk", &others);
        // Parallel edges, a loop, incoming edges, and more than one batch.
        let mut edges = vec![("seed", "n7"), ("seed", "n7"), ("seed", "seed")];
        edges.extend(others[..200].iter().map(|other| ("seed", *other)));
        edges.extend(others[200..].iter().map(|other| (*other, "seed")));
        insert_edges(&runtime, "disk", &edges);
        let limits = [1, 2, 3, 40, 1000];
        let in_memory = limits.map(|limit| expanded(&runtime, limit));
        assert_eq!(in_memory[4].len(), 300);
        assert!(!is_on_disk(&runtime, "disk"));
        runtime.checkpoint().expect("move the graph to disk");
        assert!(is_on_disk(&runtime, "disk"));
        assert_eq!(limits.map(|limit| expanded(&runtime, limit)), in_memory);
    }

    #[test]
    fn b182_edges_to_old_node_versions_on_disk_still_lead_to_the_node() {
        let directory = tempfile::tempdir().expect("temporary database");
        let path = directory.path().join("graph.rdb");
        let runtime = open_paged(&path);
        execute(&runtime, "CREATE GRAPH disk");
        insert_nodes(&runtime, "disk", &["seed", "near"]);
        runtime
            .vcs_set_versioned("disk", true)
            .expect("keep versions");
        let physical = |runtime: &RedDBRuntime| {
            crate::runtime::graph_dsl::resolve_graph_node_properties(runtime, "near")
                .expect("near")
                .id
        };
        let update = "UPDATE disk NODES SET score = 1 WHERE label = 'near'";
        execute(&runtime, update);
        let old = physical(&runtime);
        assert_ne!(old.raw(), node_id(&runtime, "near"), "a second version");
        let seed = node_id(&runtime, "seed");
        let store = runtime.db().store();
        store
            .insert(
                "disk",
                UnifiedEntity::graph_edge(
                    store.next_entity_id(),
                    "step",
                    seed.to_string(),
                    old.raw().to_string(),
                    1.0,
                    HashMap::new(),
                ),
            )
            .expect("edge to the physical ID");
        execute(&runtime, update);
        assert_ne!(physical(&runtime), old, "a third version");
        assert_eq!(expanded(&runtime, 20), ["near"], "in memory");
        runtime.checkpoint().expect("move the graph to disk");
        assert!(is_on_disk(&runtime, "disk"));
        assert_eq!(expanded(&runtime, 20), ["near"], "on disk");
        execute(&runtime, "DELETE FROM disk WHERE label = 'near'");
        assert!(expanded(&runtime, 20).is_empty(), "deleted");
    }

    /// Runs the cleanup of the background over every collection, twice.
    fn remove_old_versions(runtime: &RedDBRuntime) {
        let collections = runtime.db().store().list_collections().len();
        for _ in 0..4 * collections {
            assert!(runtime.try_reclaim_history_tick(), "the cleanup runs");
        }
    }

    #[test]
    fn the_cleanup_keeps_the_node_versions_that_edges_name() {
        let directory = tempfile::tempdir().expect("temporary database");
        let mut runtime = open_paged(&directory.path().join("graph.rdb"));
        // The test runs the cleanup itself.
        runtime.stop_background_tasks_for_test();
        execute(&runtime, "CREATE GRAPH disk");
        insert_nodes(&runtime, "disk", &["seed", "near"]);
        runtime
            .vcs_set_versioned("disk", true)
            .expect("keep versions");
        let update = "UPDATE disk NODES SET score = 1 WHERE label = 'near'";
        execute(&runtime, update);
        let old = crate::runtime::graph_dsl::resolve_graph_node_properties(&runtime, "near")
            .expect("near")
            .id;
        assert_ne!(old.raw(), node_id(&runtime, "near"), "a second version");
        let seed = node_id(&runtime, "seed");
        execute(
            &runtime,
            &format!(
                "INSERT INTO disk EDGE (label, from, to, weight) VALUES ('step', {seed}, {}, 1.0)",
                old.raw()
            ),
        );
        execute(&runtime, update);
        remove_old_versions(&runtime);
        assert_eq!(expanded(&runtime, 20), ["near"], "in memory");
        runtime.checkpoint().expect("move the graph to disk");
        assert!(is_on_disk(&runtime, "disk"));
        remove_old_versions(&runtime);
        assert_eq!(expanded(&runtime, 20), ["near"], "on disk");
    }

    #[test]
    fn the_cleanup_keeps_the_node_versions_that_labels_name() {
        let directory = tempfile::tempdir().expect("temporary database");
        let mut runtime = open_paged(&directory.path().join("graph.rdb"));
        runtime.stop_background_tasks_for_test();
        execute(&runtime, "CREATE GRAPH disk");
        insert_nodes(&runtime, "disk", &["seed", "near"]);
        runtime
            .vcs_set_versioned("disk", true)
            .expect("keep versions");
        execute(
            &runtime,
            "UPDATE disk NODES SET score = 1 WHERE label = 'near'",
        );
        remove_old_versions(&runtime);
        execute(
            &runtime,
            "INSERT INTO disk EDGE (label, from, to, weight) VALUES ('step', 'seed', 'near', 1.0)",
        );
        assert_eq!(expanded(&runtime, 20), ["near"]);
    }

    /// The rows stay in the graph. No read and no label may lead to them.
    #[test]
    fn what_a_transaction_deleted_or_undid_in_a_graph_is_never_seen() {
        use crate::runtime::mvcc::{clear_current_connection_id, set_current_connection_id};
        use crate::runtime::statement_frame::{StatementExecutionFrame, StatementIdentity};

        let directory = tempfile::tempdir().expect("temporary database");
        let path = directory.path().join("graph.rdb");
        let mut runtime = open_paged(&path);
        execute(&runtime, "CREATE GRAPH g");
        insert_nodes(&runtime, "g", &["seed", "near", "gone", "again"]);
        insert_edges(&runtime, "g", &[("seed", "near"), ("seed", "gone")]);
        let edge = |label: &str, to: &str| {
            format!("INSERT INTO g EDGE (label, from, to, weight) VALUES ('{label}', 'seed', '{to}', 1.0)")
        };
        execute(&runtime, &edge("cut", "again"));
        let shown = |runtime: &RedDBRuntime, sql: &str, column: &str| -> Vec<String> {
            runtime
                .execute_query(sql)
                .unwrap_or_else(|error| panic!("{sql}: {error}"))
                .result
                .records
                .iter()
                .map(|row| match row.get(column).expect(column) {
                    Value::Text(text) => text.to_string(),
                    other => other.display_string(),
                })
                .collect()
        };
        let rows_with = |runtime: &RedDBRuntime, label: &str| {
            let rows = shown(runtime, "SELECT label FROM g", "label");
            rows.iter().filter(|row| *row == label).count()
        };
        for label in ["seed", "near", "gone", "again", "cut"] {
            assert_eq!(rows_with(&runtime, label), 1, "{label} at the start");
        }
        for (changes, end) in [
            (
                [
                    "DELETE FROM g WHERE label = 'gone'".to_string(),
                    "DELETE FROM g WHERE label = 'again'".to_string(),
                    "DELETE FROM g WHERE label = 'cut'".to_string(),
                ],
                "COMMIT",
            ),
            (
                [
                    "INSERT INTO g NODE (label, node_type) VALUES ('undone', 'n')".to_string(),
                    edge("open", "undone"),
                    "DELETE FROM g WHERE label = 'near'".to_string(),
                ],
                "ROLLBACK",
            ),
        ] {
            set_current_connection_id(7);
            execute(&runtime, "BEGIN");
            for change in &changes {
                execute(&runtime, change);
            }
            execute(&runtime, end);
            clear_current_connection_id();
        }
        let check_hidden = |runtime: &RedDBRuntime, labels: &[&str], when: &str| {
            for &hidden in labels {
                assert_eq!(rows_with(runtime, hidden), 0, "{hidden} {when}");
                let error = match runtime.execute_query(&edge("never", hidden)) {
                    Ok(_) => panic!("an edge leads to {hidden} {when}"),
                    Err(error) => error.to_string(),
                };
                assert!(
                    error.contains("no graph node with label"),
                    "{hidden} {when}: {error}"
                );
            }
        };
        let ended = ["gone", "undone", "cut", "open"];
        check_hidden(&runtime, &ended, "after the transactions");
        check_hidden(&runtime, &["again"], "after the transactions");
        // The label is free again, and leads to the new node only.
        insert_nodes(&runtime, "g", &["again"]);
        execute(&runtime, &edge("step", "again"));

        let check = |runtime: &RedDBRuntime, when: &str| {
            check_hidden(runtime, &ended, when);
            for seen in ["seed", "near", "again"] {
                assert_eq!(rows_with(runtime, seen), 1, "{seen} {when}");
            }
            let rows = shown(runtime, "SELECT label FROM g", "label").len();
            let count = shown(runtime, "SELECT COUNT(*) AS n FROM g", "n");
            assert_eq!(count, [rows.to_string()], "{when}");
            let found = {
                // A search always reads under a snapshot, see `search_context`.
                let _view = StatementExecutionFrame::build(
                    runtime,
                    StatementIdentity::UncachedText("SEARCH CONTEXT"),
                )
                .expect("snapshot")
                .install(runtime);
                expanded(runtime, 20)
            };
            assert_eq!(found, ["again", "near"], "{when}");
            execute(runtime, &edge("step", "again"));
            execute(runtime, &edge("step", "near"));
        };
        check(&runtime, "in memory");
        drop(runtime);
        runtime = open_paged(&path);
        check(&runtime, "after a restart");
        runtime.checkpoint().expect("move the graph to disk");
        assert!(is_on_disk(&runtime, "g"));
        check(&runtime, "on disk");
        drop(runtime);
        check(&open_paged(&path), "after a checkpoint and a restart");
    }

    #[test]
    fn b182_checkpoint_during_the_search_does_not_lose_edges() {
        let directory = tempfile::tempdir().expect("temporary database");
        let runtime = open_paged(&directory.path().join("graph.rdb"));
        execute(&runtime, "CREATE GRAPH disk");
        insert_nodes(&runtime, "disk", &["seed", "near", "far"]);
        insert_edges(&runtime, "disk", &[("seed", "near"), ("near", "far")]);
        // A new database already has a system row on disk. Only the graph is
        // in scope, so the search starts in memory.
        assert!(!is_on_disk(&runtime, "disk"));
        let checkpointing = runtime.clone();
        BEFORE_INDEX_READ.set(Some(Box::new(move || {
            checkpointing
                .checkpoint()
                .expect("checkpoint during search");
        })));
        assert_eq!(reached(&runtime, Some(&["disk"]), 20), ["far", "near"]);
        assert!(
            BEFORE_INDEX_READ.take().is_none(),
            "the search used the indexes"
        );
        assert!(
            is_on_disk(&runtime, "disk"),
            "the checkpoint moved the graph"
        );
    }

    #[test]
    fn b182_disk_expansion_keeps_scope_and_policies() {
        use crate::auth::policies::Policy;
        use crate::auth::store::PrincipalRef;
        use crate::auth::{AuthConfig, AuthStore, Role, UserId};
        use crate::runtime::execution_context::{with_snapshot_bundle, SnapshotBundle};

        let directory = tempfile::tempdir().expect("temporary database");
        let runtime = paged_fixture(&directory.path().join("graph.rdb"), "memory");
        runtime.checkpoint().expect("move everything to disk");
        assert!(is_on_disk(&runtime, "memory"));
        assert_eq!(reached(&runtime, Some(&["disk"]), 20), ["far", "near"]);

        let auth = std::sync::Arc::new(AuthStore::new(AuthConfig {
            enabled: true,
            require_auth: true,
            ..AuthConfig::default()
        }));
        const ALLOW: &str = r#"{"effect":"allow","actions":["*"],"resources":["*"]}"#;
        const DENY: &str =
            r#",{"effect":"deny","actions":["select"],"resources":["collection:memory"]}"#;
        for (user, deny) in [("full", ""), ("limited", DENY)] {
            auth.create_user(user, "password", Role::Write)
                .expect("user");
            let policy = format!(r#"{{"id":"p_{user}","version":1,"statements":[{ALLOW}{deny}]}}"#);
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
        let as_user = |user: &str| {
            let bundle = SnapshotBundle {
                anonymous: false,
                snapshot: None,
                auth: Some((user.to_string(), Role::Write)),
                auth_principal: Some(UserId::from_parts(None, user)),
                tenant: None,
                peer: Default::default(),
            };
            with_snapshot_bundle(&bundle, || reached(&runtime, None, 20))
        };
        assert_eq!(as_user("full"), EVERYTHING);
        assert_eq!(as_user("limited"), ["far", "near"]);

        for query in [
            "CREATE POLICY nodes ON NODES OF disk USING (label != 'far')",
            "CREATE POLICY edges ON EDGES OF disk USING (true)",
            "ALTER TABLE disk ENABLE ROW LEVEL SECURITY",
        ] {
            execute(&runtime, query);
        }
        assert_eq!(as_user("full"), ["near"], "hidden node");
        execute(&runtime, "DROP POLICY edges ON disk");
        execute(
            &runtime,
            "CREATE POLICY edges ON EDGES OF disk USING (false)",
        );
        assert!(as_user("full").is_empty(), "hidden edges");
    }
}
