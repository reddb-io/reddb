use super::*;
use crate::runtime::graph_dsl::{
    edge_allowed, graph_edge_label, graph_node_label, matches_graph_edge_projection,
    matches_graph_node_projection, normalize_edge_filters, normalize_token_filter_list,
};
use crate::runtime::rls_injection::{edge_passes_rls, node_passes_rls};

/// Rows read from disk, over all collections, to prove that they are not graph
/// rows. Enough for the system collections; more is left to the full search.
const COVERAGE_ROWS_MAX: u64 = 1024;
const COVERAGE_ROW_BYTES_MAX: usize = 64 * 1024;

/// One collection whose graph rows were all in the in-memory indexes.
pub(super) struct IndexedSource {
    manager: std::sync::Arc<SegmentManager>,
    backing_revision: Option<u64>,
}

impl IndexedSource {
    /// Whether no rows moved to disk since. A checkpoint changes the revision
    /// before it drops rows from memory.
    pub(super) fn is_current(&self, store: &UnifiedStore, collection: &str) -> bool {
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
pub(super) fn indexed_coverage(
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

/// The rows that the caller may see, reduced to a projection. Policies test the
/// stored values; a caller with a mask reads the materialized graph instead.
#[derive(Default)]
pub(super) struct PathAccess {
    role: Option<crate::auth::Role>,
    node_labels: Option<BTreeSet<String>>,
    node_types: Option<BTreeSet<String>>,
    edge_labels: Option<BTreeSet<String>>,
    nodes: HashMap<EntityId, Option<RuntimeGraphNode>>,
    node_policies: HashMap<String, Option<reddb_rql::ast::Filter>>,
    edge_policies: HashMap<String, Option<reddb_rql::ast::Filter>>,
}

impl PathAccess {
    pub(super) fn new(
        role: Option<crate::auth::Role>,
        projection: Option<&RuntimeGraphProjection>,
    ) -> Self {
        Self {
            role,
            node_labels: projection
                .and_then(|filters| normalize_token_filter_list(filters.node_labels.clone())),
            node_types: projection
                .and_then(|filters| normalize_token_filter_list(filters.node_types.clone())),
            edge_labels: projection
                .and_then(|filters| normalize_edge_filters(filters.edge_labels.clone())),
            ..Self::default()
        }
    }

    /// A node that [`Self::node_allowed`] accepted.
    pub(super) fn node(&self, id: EntityId) -> Option<&RuntimeGraphNode> {
        self.nodes.get(&id).and_then(Option::as_ref)
    }

    pub(super) fn node_allowed(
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
                    if matches_graph_node_projection(
                        &data.label,
                        &data.node_type,
                        self.node_labels.as_ref(),
                        self.node_types.as_ref(),
                    ) && node_passes_rls(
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

    pub(super) fn visit_adjacent(
        &mut self,
        graph: &mut SearchGraphRead<'_>,
        current: EntityId,
        direction: RuntimeGraphDirection,
        filters: Option<&BTreeSet<String>>,
        memory: &mut GraphMemory<'_>,
        mut consume: impl FnMut(EntityId, NumericPathEdge) -> RedDBResult<()>,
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
                    || !matches_graph_edge_projection(&edge.label, self.edge_labels.as_ref())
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
                consume(neighbor, edge)?;
            }
            Ok(true)
        })
    }
}

/// An edge while a search runs: numbers instead of text for its two nodes, so
/// only the edges in the answer pay for text.
#[derive(Debug)]
pub(super) struct NumericPathEdge {
    pub(super) source: EntityId,
    pub(super) target: EntityId,
    pub(super) edge_type: String,
    pub(super) weight: f32,
}

#[cfg(test)]
pub(super) mod tests {
    use super::*;

    thread_local! {
        static DURING_INDEXED_SEARCH: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
            const { std::cell::RefCell::new(None) };
    }

    /// Lets a test change storage after the endpoints resolved in memory.
    pub(in crate::runtime::search_graph) fn run_during_indexed_search() {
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

    #[test]
    fn indexed_paths_match_materialized_ones_with_policies_and_budgets() {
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
