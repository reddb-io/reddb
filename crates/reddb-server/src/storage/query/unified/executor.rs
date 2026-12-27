use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Arc;

use super::{
    ExecutionError, GraphPath, MatchedEdge, MatchedNode, QueryStats, UnifiedRecord, UnifiedResult,
};
use crate::storage::engine::graph_store::{GraphStore, Namespace, StoredNode};
use crate::storage::engine::graph_table_index::GraphTableIndex;
use crate::storage::query::evaluator;
use reddb_engine::query::runtime::filter::{evaluate_filter_truth, like_matches};
use reddb_rql::ast::{
    CompareOp, EdgeDirection, EdgePattern, Expr, FieldRef, Filter, GraphPattern, GraphQuery,
    JoinQuery, JoinType, NodePattern, NodeSelector, PathQuery, Projection, QueryExpr, TableQuery,
};
use reddb_rql::sql_lowering::{
    effective_graph_filter, effective_graph_projections, effective_path_filter, expr_to_filter,
    filter_to_expr,
};
use reddb_types::Value;

pub type EdgeProperties = HashMap<(String, String, String), HashMap<String, Value>>;

pub struct UnifiedExecutor {
    /// Graph storage
    graph: Arc<GraphStore>,
    /// Graph-table index for joins
    index: Arc<GraphTableIndex>,
    /// Optional node properties loaded from the unified entity store
    node_properties: Arc<HashMap<String, HashMap<String, Value>>>,
    /// Optional edge properties loaded from the unified entity store, keyed by
    /// `(from, canonical_label, to)` because GraphStore adjacency omits edge ids.
    edge_properties: Arc<EdgeProperties>,
    work_check: Option<fn(u64) -> Result<(), ExecutionError>>,
}

impl UnifiedExecutor {
    /// Create a new executor
    pub fn new(graph: Arc<GraphStore>, index: Arc<GraphTableIndex>) -> Self {
        Self::new_with_node_properties(graph, index, HashMap::new())
    }

    /// Create a new executor with node properties
    pub fn new_with_node_properties(
        graph: Arc<GraphStore>,
        index: Arc<GraphTableIndex>,
        node_properties: HashMap<String, HashMap<String, Value>>,
    ) -> Self {
        Self::new_with_graph_properties(graph, index, node_properties, HashMap::new())
    }

    pub fn new_with_graph_properties(
        graph: Arc<GraphStore>,
        index: Arc<GraphTableIndex>,
        node_properties: HashMap<String, HashMap<String, Value>>,
        edge_properties: EdgeProperties,
    ) -> Self {
        Self {
            graph,
            index,
            node_properties: Arc::new(node_properties),
            edge_properties: Arc::new(edge_properties),
            work_check: None,
        }
    }

    fn check_work(&self, work: u64) -> Result<(), ExecutionError> {
        match self.work_check {
            Some(check) => check(work),
            None => Ok(()),
        }
    }

    fn matched_node(&self, node: &StoredNode) -> MatchedNode {
        let mut node = MatchedNode::from_stored(node);
        if let Some(properties) = self.node_properties.get(&node.id) {
            node.properties = properties.clone();
        }
        node
    }

    fn matched_edge(
        &self,
        source: &str,
        edge_label: &str,
        target: &str,
        weight: f32,
    ) -> MatchedEdge {
        let mut edge = MatchedEdge::from_tuple(source, edge_label, target, weight);
        if let Some(properties) = self.edge_properties.get(&(
            source.to_string(),
            edge_label.to_string(),
            target.to_string(),
        )) {
            edge.properties = properties.clone();
        }
        edge
    }

    fn node_stored_property_value(node: &StoredNode, property: &str) -> Option<Value> {
        if let Some(properties) = match property {
            "id" => Some(Value::text(node.id.clone())),
            "label" => Some(Value::text(node.label.clone())),
            "type" | "node_type" => Some(Value::text(node.node_type.as_str().to_string())),
            _ => None,
        } {
            return Some(properties);
        }

        None
    }

    fn node_property_value(&self, node: &StoredNode, property: &str) -> Option<Value> {
        self.node_properties
            .get(&node.id)
            .and_then(|properties| properties.get(property).cloned())
            .or_else(|| Self::node_stored_property_value(node, property))
    }

    fn node_property_value_by_id(&self, node_id: &str, property: &str) -> Option<Value> {
        if property == "id" {
            return Some(Value::text(node_id.to_string()));
        }
        if property == "label" {
            if let Some(node) = self.graph.get_node(node_id).as_ref() {
                return Some(Value::text(node.label.clone()));
            }
            return None;
        }
        if property == "type" || property == "node_type" {
            return self
                .graph
                .get_node(node_id)
                .map(|node| Value::text(node.node_type.as_str().to_string()));
        }
        self.node_properties
            .get(node_id)
            .and_then(|properties| properties.get(property).cloned())
    }

    /// Execute a query directly against a graph reference
    ///
    /// This is a convenience method for simple graph-only queries.
    /// For table joins, use `new()` with proper Arc ownership.
    pub fn execute_on(
        graph: &GraphStore,
        query: &QueryExpr,
    ) -> Result<UnifiedResult, ExecutionError> {
        Self::execute_on_with_node_properties(graph, query, HashMap::new())
    }

    /// Execute a query directly against a graph reference with custom node properties
    pub fn execute_on_with_node_properties(
        graph: &GraphStore,
        query: &QueryExpr,
        node_properties: HashMap<String, HashMap<String, Value>>,
    ) -> Result<UnifiedResult, ExecutionError> {
        Self::execute_on_with_graph_properties(graph, query, node_properties, HashMap::new())
    }

    pub fn execute_on_with_graph_properties(
        graph: &GraphStore,
        query: &QueryExpr,
        node_properties: HashMap<String, HashMap<String, Value>>,
        edge_properties: EdgeProperties,
    ) -> Result<UnifiedResult, ExecutionError> {
        Self::execute_on_with_graph_properties_checked(
            graph,
            query,
            node_properties,
            edge_properties,
            None,
        )
    }

    pub(crate) fn execute_on_with_graph_properties_checked(
        graph: &GraphStore,
        query: &QueryExpr,
        node_properties: HashMap<String, HashMap<String, Value>>,
        edge_properties: EdgeProperties,
        work_check: Option<fn(u64) -> Result<(), ExecutionError>>,
    ) -> Result<UnifiedResult, ExecutionError> {
        let mut temp = Self::new_with_graph_properties(
            Arc::new(GraphStore::new()),
            Arc::new(GraphTableIndex::new()),
            node_properties,
            edge_properties,
        );

        temp.work_check = work_check;
        temp.check_work(0)?;

        match query {
            QueryExpr::Graph(q) => temp.exec_graph_on(graph, q),
            QueryExpr::Path(q) => temp.exec_path_on(graph, q),
            QueryExpr::Table(_) => Err(ExecutionError::new(
                "Table queries require proper executor initialization",
            )),
            QueryExpr::Join(_) => Err(ExecutionError::new(
                "Join queries require proper executor initialization",
            )),
            QueryExpr::Vector(_) => Err(ExecutionError::new(
                "Vector queries require VectorStore integration",
            )),
            QueryExpr::Hybrid(_) => Err(ExecutionError::new(
                "Hybrid queries require VectorStore integration",
            )),
            QueryExpr::Insert(_)
            | QueryExpr::Update(_)
            | QueryExpr::Delete(_)
            | QueryExpr::Function(_)
            | QueryExpr::CreateTable(_)
            | QueryExpr::CreateCollection(_)
            | QueryExpr::CreateVector(_)
            | QueryExpr::DropTable(_)
            | QueryExpr::DropGraph(_)
            | QueryExpr::DropVector(_)
            | QueryExpr::DropDocument(_)
            | QueryExpr::DropKv(_)
            | QueryExpr::DropCollection(_)
            | QueryExpr::Truncate(_)
            | QueryExpr::AlterTable(_)
            | QueryExpr::CreateVcsRef(_)
            | QueryExpr::DropVcsRef(_)
            | QueryExpr::ForkStore(_)
            | QueryExpr::PromoteFork(_)
            | QueryExpr::DropFork(_)
            | QueryExpr::VcsCommand(_)
            | QueryExpr::GraphCommand(_)
            | QueryExpr::SearchCommand(_)
            | QueryExpr::CreateIndex(_)
            | QueryExpr::DropIndex(_)
            | QueryExpr::ProbabilisticCommand(_)
            | QueryExpr::Ask(_)
            | QueryExpr::SetConfig { .. }
            | QueryExpr::ShowConfig { .. }
            | QueryExpr::Scrub { .. }
            | QueryExpr::SetSecret { .. }
            | QueryExpr::DeleteSecret { .. }
            | QueryExpr::SetKv { .. }
            | QueryExpr::DeleteKv { .. }
            | QueryExpr::ShowSecrets { .. }
            | QueryExpr::SetTenant(_)
            | QueryExpr::ShowTenant
            | QueryExpr::CreateTimeSeries(_)
            | QueryExpr::CreateMetric(_)
            | QueryExpr::AlterMetric(_)
            | QueryExpr::CreateSlo(_)
            | QueryExpr::DropTimeSeries(_)
            | QueryExpr::CreateQueue(_)
            | QueryExpr::AlterQueue(_)
            | QueryExpr::DropQueue(_)
            | QueryExpr::QueueSelect(_)
            | QueryExpr::QueueCommand(_)
            | QueryExpr::KvCommand(_)
            | QueryExpr::ConfigCommand(_)
            | QueryExpr::CreateTree(_)
            | QueryExpr::DropTree(_)
            | QueryExpr::TreeCommand(_)
            | QueryExpr::ExplainAlter(_)
            | QueryExpr::TransactionControl(_)
            | QueryExpr::MaintenanceCommand(_)
            | QueryExpr::CreateSchema(_)
            | QueryExpr::DropSchema(_)
            | QueryExpr::CreateSequence(_)
            | QueryExpr::DropSequence(_)
            | QueryExpr::CopyFrom(_)
            | QueryExpr::CreateView(_)
            | QueryExpr::DropView(_)
            | QueryExpr::RefreshMaterializedView(_)
            | QueryExpr::CreatePolicy(_)
            | QueryExpr::DropPolicy(_)
            | QueryExpr::CreateServer(_)
            | QueryExpr::DropServer(_)
            | QueryExpr::CreateForeignTable(_)
            | QueryExpr::DropForeignTable(_)
            | QueryExpr::Grant(_)
            | QueryExpr::Revoke(_)
            | QueryExpr::AlterUser(_)
            | QueryExpr::CreateUser(_)
            | QueryExpr::CreateIamPolicy { .. }
            | QueryExpr::DropIamPolicy { .. }
            | QueryExpr::AttachPolicy { .. }
            | QueryExpr::DetachPolicy { .. }
            | QueryExpr::ShowPolicies { .. }
            | QueryExpr::ShowEffectivePermissions { .. }
            | QueryExpr::RankOf(_)
            | QueryExpr::ApproxRankOf(_)
            | QueryExpr::RankRange(_)
            | QueryExpr::SimulatePolicy { .. }
            | QueryExpr::LintPolicy { .. }
            | QueryExpr::MigratePolicyMode { .. }
            | QueryExpr::CreateMigration(_)
            | QueryExpr::ApplyMigration(_)
            | QueryExpr::RollbackMigration(_)
            | QueryExpr::ExplainMigration(_)
            | QueryExpr::Explain(_)
            | QueryExpr::EventsBackfill(_)
            | QueryExpr::EventsBackfillStatus { .. } => Err(ExecutionError::new(
                "DML/DDL/Command statements are not supported in UnifiedExecutor",
            )),
        }
    }

    /// Execute a graph query on a specific graph reference
    ///
    /// Runtime `MATCH` execution uses the passed `graph` because the
    /// runtime materialises a fresh `GraphStore` per query, so
    /// `self.graph` is empty here.
    fn exec_graph_on(
        &self,
        graph: &GraphStore,
        query: &GraphQuery,
    ) -> Result<UnifiedResult, ExecutionError> {
        let mut result = UnifiedResult::empty();
        let mut stats = QueryStats::default();
        let effective_filter = effective_graph_filter(query);
        let effective_projections = effective_graph_projections(query);

        // Prune only starts that cannot pass the full filter below.
        let matches = self.match_pattern_on(graph, query, effective_filter.as_ref(), &mut stats)?;

        for matched in matches {
            self.check_work(1)?;
            if Self::graph_limit_reached(result.records.len(), query.limit) {
                break;
            }
            if !self.eval_filter_on_match(&effective_filter, &matched)? {
                continue;
            }
            let record = self.project_match(matched, &effective_projections);
            result.records.push(record);
        }

        result.stats = stats;
        Ok(result)
    }

    /// Execute a path query on a specific graph reference
    fn exec_path_on(
        &self,
        graph: &GraphStore,
        query: &PathQuery,
    ) -> Result<UnifiedResult, ExecutionError> {
        let mut result = UnifiedResult::empty();

        // BFS to find paths
        let mut queue: VecDeque<(String, GraphPath)> = VecDeque::new();
        let mut visited: HashSet<String> = HashSet::new();

        // Get start node IDs from selector
        let start_ids = self.resolve_selector_on(graph, &query.from);

        for start in start_ids {
            queue.push_back((start.clone(), GraphPath::start(&start)));
            visited.insert(start);
        }

        let target_ids: HashSet<_> = self
            .resolve_selector_on(graph, &query.to)
            .into_iter()
            .collect();
        let max_len = query.max_length as usize;

        while let Some((current, path)) = queue.pop_front() {
            if path.len() > max_len {
                continue;
            }

            if target_ids.contains(&current) && !path.is_empty() {
                let mut record = UnifiedRecord::new();
                record.paths.push(path.clone());
                result.records.push(record);
                continue;
            }

            // Expand to neighbors
            for (edge_type, neighbor, weight) in graph.outgoing_edges(&current) {
                // Check via filter — strings, compared against the legacy
                // edge enum's canonical name.
                if !query.via.is_empty() && !query.via.iter().any(|via| via == edge_type.as_str()) {
                    continue;
                }

                if !visited.contains(&neighbor) {
                    visited.insert(neighbor.clone());
                    let edge = MatchedEdge::from_tuple(&current, edge_type, &neighbor, weight);
                    let new_path = path.extend(edge, &neighbor);
                    queue.push_back((neighbor, new_path));
                }
            }
        }

        result.stats.edges_scanned = visited.len() as u64;
        Ok(result)
    }

    /// Resolve a node selector to IDs on a specific graph
    fn resolve_selector_on(&self, graph: &GraphStore, selector: &NodeSelector) -> Vec<String> {
        match selector {
            NodeSelector::ById(id) => vec![id.clone()],
            NodeSelector::ByType {
                node_label,
                filter: _,
            } => graph
                .nodes_with_category(node_label)
                .into_iter()
                .map(|n| n.id)
                .collect(),
            NodeSelector::ByRow { table, row_id } => {
                if let Some((table_id, row_id)) = match (table.as_str().parse::<u16>(), *row_id) {
                    (Ok(table_id), row_id) => Some((table_id, row_id)),
                    _ => None,
                } {
                    let mut ids = Vec::new();

                    // Fast path: query the bidirectional graph-table index first
                    if let Some(node_id) = self.index.get_node_for_row(table_id, row_id) {
                        ids.push(node_id);
                    }

                    // Fallback path: for callers that don't register index mappings yet,
                    // scan graph nodes directly by table_ref row linkage.
                    if ids.is_empty() {
                        ids.extend(graph.iter_nodes().filter_map(|node| {
                            let table_ref = node.table_ref?;
                            if table_ref.table_id == table_id && table_ref.row_id == row_id {
                                Some(node.id)
                            } else {
                                None
                            }
                        }));
                    }

                    ids
                } else {
                    Vec::new()
                }
            }
        }
    }

    /// Execute a query
    pub fn execute(&self, query: &QueryExpr) -> Result<UnifiedResult, ExecutionError> {
        match query {
            QueryExpr::Table(q) => self.exec_table(q),
            QueryExpr::Graph(q) => self.exec_graph_on(&self.graph, q),
            QueryExpr::Join(q) => self.exec_join(q),
            QueryExpr::Path(q) => self.exec_path(q),
            QueryExpr::Vector(_) => {
                // Vector execution requires VectorStore integration
                // This will be implemented in the VectorExecutor
                Err(ExecutionError::new(
                    "Vector queries not yet implemented in UnifiedExecutor",
                ))
            }
            QueryExpr::Hybrid(_) => {
                // Hybrid execution requires both structured and vector execution
                // This will be implemented in the HybridExecutor
                Err(ExecutionError::new(
                    "Hybrid queries not yet implemented in UnifiedExecutor",
                ))
            }
            QueryExpr::Insert(_)
            | QueryExpr::Update(_)
            | QueryExpr::Delete(_)
            | QueryExpr::Function(_)
            | QueryExpr::CreateTable(_)
            | QueryExpr::CreateCollection(_)
            | QueryExpr::CreateVector(_)
            | QueryExpr::DropTable(_)
            | QueryExpr::DropGraph(_)
            | QueryExpr::DropVector(_)
            | QueryExpr::DropDocument(_)
            | QueryExpr::DropKv(_)
            | QueryExpr::DropCollection(_)
            | QueryExpr::Truncate(_)
            | QueryExpr::AlterTable(_)
            | QueryExpr::CreateVcsRef(_)
            | QueryExpr::DropVcsRef(_)
            | QueryExpr::ForkStore(_)
            | QueryExpr::PromoteFork(_)
            | QueryExpr::DropFork(_)
            | QueryExpr::VcsCommand(_)
            | QueryExpr::GraphCommand(_)
            | QueryExpr::SearchCommand(_)
            | QueryExpr::CreateIndex(_)
            | QueryExpr::DropIndex(_)
            | QueryExpr::ProbabilisticCommand(_)
            | QueryExpr::Ask(_)
            | QueryExpr::SetConfig { .. }
            | QueryExpr::ShowConfig { .. }
            | QueryExpr::Scrub { .. }
            | QueryExpr::SetSecret { .. }
            | QueryExpr::DeleteSecret { .. }
            | QueryExpr::SetKv { .. }
            | QueryExpr::DeleteKv { .. }
            | QueryExpr::ShowSecrets { .. }
            | QueryExpr::SetTenant(_)
            | QueryExpr::ShowTenant
            | QueryExpr::CreateTimeSeries(_)
            | QueryExpr::CreateMetric(_)
            | QueryExpr::AlterMetric(_)
            | QueryExpr::CreateSlo(_)
            | QueryExpr::DropTimeSeries(_)
            | QueryExpr::CreateQueue(_)
            | QueryExpr::AlterQueue(_)
            | QueryExpr::DropQueue(_)
            | QueryExpr::QueueSelect(_)
            | QueryExpr::QueueCommand(_)
            | QueryExpr::KvCommand(_)
            | QueryExpr::ConfigCommand(_)
            | QueryExpr::CreateTree(_)
            | QueryExpr::DropTree(_)
            | QueryExpr::TreeCommand(_)
            | QueryExpr::ExplainAlter(_)
            | QueryExpr::TransactionControl(_)
            | QueryExpr::MaintenanceCommand(_)
            | QueryExpr::CreateSchema(_)
            | QueryExpr::DropSchema(_)
            | QueryExpr::CreateSequence(_)
            | QueryExpr::DropSequence(_)
            | QueryExpr::CopyFrom(_)
            | QueryExpr::CreateView(_)
            | QueryExpr::DropView(_)
            | QueryExpr::RefreshMaterializedView(_)
            | QueryExpr::CreatePolicy(_)
            | QueryExpr::DropPolicy(_)
            | QueryExpr::CreateServer(_)
            | QueryExpr::DropServer(_)
            | QueryExpr::CreateForeignTable(_)
            | QueryExpr::DropForeignTable(_)
            | QueryExpr::Grant(_)
            | QueryExpr::Revoke(_)
            | QueryExpr::AlterUser(_)
            | QueryExpr::CreateUser(_)
            | QueryExpr::CreateIamPolicy { .. }
            | QueryExpr::DropIamPolicy { .. }
            | QueryExpr::AttachPolicy { .. }
            | QueryExpr::DetachPolicy { .. }
            | QueryExpr::ShowPolicies { .. }
            | QueryExpr::ShowEffectivePermissions { .. }
            | QueryExpr::RankOf(_)
            | QueryExpr::ApproxRankOf(_)
            | QueryExpr::RankRange(_)
            | QueryExpr::SimulatePolicy { .. }
            | QueryExpr::LintPolicy { .. }
            | QueryExpr::MigratePolicyMode { .. }
            | QueryExpr::CreateMigration(_)
            | QueryExpr::ApplyMigration(_)
            | QueryExpr::RollbackMigration(_)
            | QueryExpr::ExplainMigration(_)
            | QueryExpr::Explain(_)
            | QueryExpr::EventsBackfill(_)
            | QueryExpr::EventsBackfillStatus { .. } => Err(ExecutionError::new(
                "DML/DDL/Command statements are not supported in UnifiedExecutor",
            )),
        }
    }

    /// Execute a table query
    /// Note: Without actual table storage access, this returns empty result.
    /// In production, this would integrate with the table storage engine.
    fn exec_table(&self, _query: &TableQuery) -> Result<UnifiedResult, ExecutionError> {
        // Table execution requires table storage integration
        // For now, return empty result
        Ok(UnifiedResult::empty())
    }

    fn graph_limit_reached(row_count: usize, limit: Option<u64>) -> bool {
        limit.is_some_and(|limit| row_count as u64 >= limit)
    }

    /// Only a comparison against a literal can be decided from one node.
    /// Require a fixed chain so a later hop cannot replace the binding or
    /// report a missing source that pruning would otherwise hide.
    fn first_node_comparison<'a>(
        &self,
        pattern: &GraphPattern,
        filter: Option<&'a Filter>,
    ) -> Option<(&'a str, &'a CompareOp, &'a Value)> {
        let Filter::Compare { field, op, value } = filter? else {
            return None;
        };
        let (alias, property) = match field {
            FieldRef::TableColumn { table, column } => (table, column.as_str()),
            FieldRef::NodeProperty { alias, property } => (alias, property.as_str()),
            FieldRef::NodeId { alias } => (alias, "id"),
            FieldRef::EdgeProperty { .. } => return None,
        };
        // Checked calls must retain their original work charges and errors.
        if self.work_check.is_some()
            || crate::runtime::masking::any_active_masking()
            || pattern.edges.is_empty()
            || pattern.nodes.len() != pattern.edges.len() + 1
            || alias.is_empty()
            || alias != &pattern.nodes[0].alias
        {
            return None;
        }
        for (edge, pair) in pattern.edges.iter().zip(pattern.nodes.windows(2)) {
            if edge.from != pair[0].alias
                || edge.to != pair[1].alias
                || &edge.to == alias
                || edge.alias.as_ref() == Some(alias)
                || (edge.min_hops, edge.max_hops) != (1, 1)
            {
                return None;
            }
        }
        Some((property, op, value))
    }

    fn match_pattern_on(
        &self,
        graph: &GraphStore,
        query: &GraphQuery,
        filter: Option<&Filter>,
        stats: &mut QueryStats,
    ) -> Result<Vec<PatternMatch>, ExecutionError> {
        let pattern = &query.pattern;
        if pattern.nodes.is_empty() {
            return Ok(Vec::new());
        }

        // Start with first node pattern
        let first = &pattern.nodes[0];
        let comparison = self.first_node_comparison(pattern, filter);
        let mut matches = self.find_matching_nodes_on(graph, first, comparison, stats)?;

        let Some((last, prefix)) = pattern.edges.split_last() else {
            return Ok(matches);
        };
        for edge in prefix {
            matches =
                self.extend_matches_on(graph, matches, edge, &pattern.nodes, stats, |_, _| true)?;
        }

        // Retain the extra probe charged before the LIMIT check. Still scan
        // every edge so late errors and the expansion work budget are unchanged.
        let cap = match filter {
            None => query.limit.map(|n| n.saturating_add(1)),
            Some(_) => None,
        };
        let target_comparison = match (filter, query.limit) {
            (
                Some(Filter::Compare {
                    field: FieldRef::TableColumn { table, column },
                    op,
                    value,
                }),
                None,
            ) if !table.is_empty()
                && table == &last.to
                && !crate::runtime::masking::any_active_masking() =>
            {
                Some((column.as_str(), op, value))
            }
            _ => None,
        };
        let mut rejected = 0usize;
        matches = self.extend_matches_on(
            graph,
            matches,
            last,
            &pattern.nodes,
            stats,
            |count, target| {
                if Self::graph_limit_reached(count, cap) {
                    return false;
                }
                if let Some((property, op, expected)) = target_comparison {
                    if !self.node_matches_comparison(target, property, op, expected) {
                        rejected += 1;
                        return false;
                    }
                }
                true
            },
        )?;
        // A simple comparison cannot raise an evaluation error. Preserve its
        // per-candidate work charges after expansion even when a row was pruned.
        if let Some(check) = self.work_check {
            for _ in 0..rejected {
                check(1)?;
            }
        }

        Ok(matches)
    }

    fn node_matches_comparison(
        &self,
        node: &StoredNode,
        property: &str,
        op: &CompareOp,
        expected: &Value,
    ) -> bool {
        // WHERE resolves built-ins before stored properties.
        let builtin = Self::node_stored_property_value(node, property);
        let actual = builtin
            .as_ref()
            .or_else(|| self.node_properties.get(&node.id)?.get(property));
        actual.is_some_and(|v| self.compare_values(v, op, expected))
    }

    /// Find nodes matching a pattern
    fn find_matching_nodes_on(
        &self,
        graph: &GraphStore,
        pattern: &NodePattern,
        comparison: Option<(&str, &CompareOp, &Value)>,
        stats: &mut QueryStats,
    ) -> Result<Vec<PatternMatch>, ExecutionError> {
        let mut matches = Vec::new();

        // Iterate through all nodes
        for node in graph.iter_nodes() {
            self.check_work(1)?;
            stats.nodes_scanned += 1;

            // Check label filter (resolved against the graph's registry).
            if let Some(ref expected) = pattern.node_label {
                let expected_id = graph.registry.lookup(Namespace::Node, expected);
                match expected_id {
                    Some(id) if id == node.label_id => {}
                    _ => continue,
                }
            }

            // Check property filters
            let mut match_props = true;
            for prop_filter in &pattern.properties {
                if !self.eval_node_property_filter(&node, prop_filter) {
                    match_props = false;
                    break;
                }
            }

            if !match_props {
                continue;
            }

            if let Some((property, op, expected)) = comparison {
                if !self.node_matches_comparison(&node, property, op, expected) {
                    continue;
                }
            }
            let mut pm = PatternMatch::new();
            pm.nodes
                .insert(pattern.alias.clone(), self.matched_node(&node));
            matches.push(pm);
        }

        Ok(matches)
    }

    /// Extend matches by following an edge pattern
    fn extend_matches_on(
        &self,
        graph: &GraphStore,
        matches: Vec<PatternMatch>,
        edge_pattern: &EdgePattern,
        node_patterns: &[NodePattern],
        stats: &mut QueryStats,
        mut retain: impl FnMut(usize, &StoredNode) -> bool,
    ) -> Result<Vec<PatternMatch>, ExecutionError> {
        let mut extended = Vec::new();

        // Find the target node pattern
        let target_pattern = node_patterns
            .iter()
            .find(|n| n.alias == edge_pattern.to)
            .ok_or_else(|| {
                ExecutionError::new(format!(
                    "Node alias '{}' not found in pattern",
                    edge_pattern.to
                ))
            })?;

        for pm in matches {
            self.check_work(1)?;
            // Get the source node
            let source_node = pm.nodes.get(&edge_pattern.from).ok_or_else(|| {
                ExecutionError::new(format!(
                    "Source node '{}' not found in match",
                    edge_pattern.from
                ))
            })?;

            // Get adjacent edges. The tuple is (edge_label, peer_id, weight,
            // is_outgoing) — we union outgoing and incoming sets and tag
            // direction so downstream filters know which side the edge came from.
            let edges: Vec<_> = match edge_pattern.direction {
                EdgeDirection::Outgoing => {
                    graph
                        .outgoing_edges(&source_node.id)
                        .into_iter()
                        .map(|(et, target, w)| (et, target, w, true)) // is_outgoing = true
                        .collect()
                }
                EdgeDirection::Incoming => {
                    graph
                        .incoming_edges(&source_node.id)
                        .into_iter()
                        .map(|(et, source, w)| (et, source, w, false)) // is_outgoing = false
                        .collect()
                }
                EdgeDirection::Both => {
                    let mut all: Vec<_> = graph
                        .outgoing_edges(&source_node.id)
                        .into_iter()
                        .map(|(et, target, w)| (et, target, w, true))
                        .collect();
                    all.extend(
                        graph
                            .incoming_edges(&source_node.id)
                            .into_iter()
                            .map(|(et, source, w)| (et, source, w, false)),
                    );
                    all
                }
            };

            for (etype, other_id, weight, is_outgoing) in edges {
                self.check_work(1)?;
                stats.edges_scanned += 1;

                // Check edge label filter — direct string compare against the
                // canonical label that the storage layer hands back.
                if let Some(ref expected) = edge_pattern.edge_label {
                    if etype.as_str() != expected.as_str() {
                        continue;
                    }
                }

                // The target is the other node
                let target_id = &other_id;

                if let Some(target_node) = graph.get_node(target_id) {
                    // Check target node label filter (registry resolution).
                    if let Some(ref expected) = target_pattern.node_label {
                        let expected_id = graph.registry.lookup(Namespace::Node, expected);
                        match expected_id {
                            Some(id) if id == target_node.label_id => {}
                            _ => continue,
                        }
                    }

                    // Check target property filters
                    let mut match_props = true;
                    for prop_filter in &target_pattern.properties {
                        if !self.eval_node_property_filter(&target_node, prop_filter) {
                            match_props = false;
                            break;
                        }
                    }

                    if match_props && retain(extended.len(), &target_node) {
                        let mut new_pm = pm.clone();
                        new_pm.nodes.insert(
                            target_pattern.alias.clone(),
                            self.matched_node(&target_node),
                        );
                        if let Some(ref alias) = edge_pattern.alias {
                            // Create edge with proper from/to direction
                            let edge = if is_outgoing {
                                self.matched_edge(&source_node.id, &etype, target_id, weight)
                            } else {
                                self.matched_edge(target_id, &etype, &source_node.id, weight)
                            };
                            new_pm.edges.insert(alias.clone(), edge);
                        }
                        extended.push(new_pm);
                    }
                }
            }
        }

        Ok(extended)
    }

    /// Evaluate a property filter on a stored node
    fn eval_node_property_filter(
        &self,
        node: &StoredNode,
        filter: &reddb_rql::ast::PropertyFilter,
    ) -> bool {
        let Some(value) = self.node_property_value(node, filter.name.as_str()) else {
            return false;
        };

        self.compare_values(&value, &filter.op, &filter.value)
    }

    /// Compare two values with an operator
    fn compare_values(&self, left: &Value, op: &CompareOp, right: &Value) -> bool {
        match op {
            CompareOp::Eq => left == right,
            CompareOp::Ne => left != right,
            CompareOp::Lt => self.value_lt(left, right),
            CompareOp::Le => self.value_lt(left, right) || left == right,
            CompareOp::Gt => self.value_lt(right, left),
            CompareOp::Ge => self.value_lt(right, left) || left == right,
        }
    }

    /// Less-than comparison for values
    fn value_lt(&self, left: &Value, right: &Value) -> bool {
        match (left, right) {
            (Value::Integer(a), Value::Integer(b)) => a < b,
            (Value::Float(a), Value::Float(b)) => a < b,
            (Value::Integer(a), Value::Float(b)) => (*a as f64) < *b,
            (Value::Float(a), Value::Integer(b)) => *a < (*b as f64),
            (Value::Text(a), Value::Text(b)) => a < b,
            (Value::Timestamp(a), Value::Timestamp(b)) => a < b,
            _ => false,
        }
    }

    /// Evaluate a filter on a pattern match
    fn eval_filter_on_match(
        &self,
        filter: &Option<Filter>,
        matched: &PatternMatch,
    ) -> Result<bool, ExecutionError> {
        match filter {
            None => Ok(true),
            Some(f) => Ok(self.eval_filter(f, matched)? == Some(true)),
        }
    }

    /// Evaluate a filter with SQL's three-valued logic. `None` is unknown.
    fn eval_filter(
        &self,
        filter: &Filter,
        matched: &PatternMatch,
    ) -> Result<Option<bool>, ExecutionError> {
        evaluate_filter_truth(filter, &|leaf| match leaf {
            Filter::CompareExpr { lhs, op, rhs } => {
                self.eval_expression_filter(leaf, lhs, *op, rhs, matched)
            }
            _ => Ok(Some(self.eval_filter_leaf(leaf, matched))),
        })
    }

    /// Evaluate a condition that is stored as an expression, such as a
    /// function call, arithmetic, or a text condition of a reused statement.
    fn eval_expression_filter(
        &self,
        filter: &Filter,
        lhs: &Expr,
        op: CompareOp,
        rhs: &Expr,
        matched: &PatternMatch,
    ) -> Result<Option<bool>, ExecutionError> {
        // A reused statement stores `name STARTS WITH 'A'` as
        // `STARTS_WITH(name, 'A') = TRUE`. Read it as the parser does.
        let is_true = matches!(
            rhs,
            Expr::Literal {
                value: Value::Boolean(true),
                ..
            }
        );
        if op == CompareOp::Eq && is_true {
            let condition = expr_to_filter(lhs);
            if !matches!(condition, Filter::CompareExpr { .. }) {
                return self.eval_filter(&condition, matched);
            }
        }
        // A node or edge without the property reads as NULL.
        let row =
            |field: &FieldRef| Some(self.get_field_value(field, matched).unwrap_or(Value::Null));
        match evaluator::evaluate(&filter_to_expr(filter), &row) {
            Ok(Value::Boolean(truth)) => Ok(Some(truth)),
            Ok(_) => Ok(None),
            Err(error) => Err(ExecutionError::new(error.to_string())),
        }
    }

    /// Evaluate a condition on stored values
    fn eval_filter_leaf(&self, filter: &Filter, matched: &PatternMatch) -> bool {
        match filter {
            Filter::Compare { field, op, value } => {
                let actual = self.get_field_value(field, matched);
                match actual {
                    Some(v) => self.compare_values(&v, op, value),
                    None => false,
                }
            }
            Filter::CompareFields { left, op, right } => {
                let l = self.get_field_value(left, matched);
                let r = self.get_field_value(right, matched);
                match (l, r) {
                    (Some(lv), Some(rv)) => self.compare_values(&lv, op, &rv),
                    _ => false,
                }
            }
            Filter::CompareExpr { .. } | Filter::And(..) | Filter::Or(..) | Filter::Not(..) => {
                unreachable!("handled in eval_filter")
            }
            Filter::IsNull(field) => self.get_field_value(field, matched).is_none(),
            Filter::IsNotNull(field) => self.get_field_value(field, matched).is_some(),
            Filter::In { field, values } => match self.get_field_value(field, matched) {
                Some(v) => values.contains(&v),
                None => false,
            },
            Filter::Between { field, low, high } => match self.get_field_value(field, matched) {
                Some(v) => !self.value_lt(&v, low) && !self.value_lt(high, &v),
                None => false,
            },
            Filter::Like { field, pattern } => match self.get_field_value(field, matched) {
                Some(Value::Text(s)) => like_matches(&s, pattern),
                _ => false,
            },
            Filter::StartsWith { field, prefix } => match self.get_field_value(field, matched) {
                Some(Value::Text(s)) => s.starts_with(prefix),
                _ => false,
            },
            Filter::EndsWith { field, suffix } => match self.get_field_value(field, matched) {
                Some(Value::Text(s)) => s.ends_with(suffix),
                _ => false,
            },
            Filter::Contains { field, substring } => match self.get_field_value(field, matched) {
                Some(Value::Text(s)) => s.contains(substring),
                _ => false,
            },
        }
    }

    /// Get a field value from a pattern match
    fn get_field_value(&self, field: &FieldRef, matched: &PatternMatch) -> Option<Value> {
        match field {
            FieldRef::NodeId { alias } => {
                matched.nodes.get(alias).map(|n| Value::text(n.id.clone()))
            }
            FieldRef::NodeProperty { alias, property } => matched
                .nodes
                .get(alias)
                .and_then(|n| match property.as_str() {
                    "id" => Some(Value::text(n.id.clone())),
                    "label" => Some(Value::text(n.label.clone())),
                    "type" | "node_type" => Some(Value::text(n.node_label.clone())),
                    _ => n.properties.get(property).cloned(),
                })
                .or_else(|| {
                    matched
                        .edges
                        .get(alias)
                        .and_then(|e| Self::edge_property_value(e, property))
                }),
            FieldRef::EdgeProperty { alias, property } => matched
                .edges
                .get(alias)
                .and_then(|e| Self::edge_property_value(e, property)),
            FieldRef::TableColumn { table, column } => {
                // The shared SQL `WHERE` parser emits `n.foo` as
                // `TableColumn { table: "n", column: "foo" }` — for
                // graph MATCH we want to treat that as a node-property
                // lookup against the matched alias when one exists,
                // so `MATCH (n) WHERE n.label = 'x'` actually filters.
                if !table.is_empty() {
                    if let Some(n) = matched.nodes.get(table) {
                        return match column.as_str() {
                            "id" => Some(Value::text(n.id.clone())),
                            "label" => Some(Value::text(n.label.clone())),
                            "type" | "node_type" => Some(Value::text(n.node_label.clone())),
                            other => n.properties.get(other).cloned(),
                        };
                    }
                    if let Some(e) = matched.edges.get(table) {
                        return Self::edge_property_value(e, column);
                    }
                }
                None
            }
        }
    }

    fn edge_property_value(edge: &MatchedEdge, property: &str) -> Option<Value> {
        match property {
            "weight" => Some(Value::Float(edge.weight as f64)),
            "from" | "source" => Some(Value::text(edge.from.clone())),
            "to" | "target" => Some(Value::text(edge.to.clone())),
            "label" | "type" | "edge_type" => Some(Value::text(edge.edge_label.clone())),
            other => edge.properties.get(other).cloned(),
        }
    }

    /// Get a value for join condition
    fn get_join_value(&self, field: &FieldRef, record: &UnifiedRecord) -> Option<Value> {
        match field {
            FieldRef::TableColumn { column, .. } => record.get(column.as_str()).cloned(),
            FieldRef::NodeId { alias } => record
                .nodes
                .get(alias)
                .map(|node| Value::text(node.id.clone())),
            FieldRef::NodeProperty { alias, property } => {
                record
                    .nodes
                    .get(alias)
                    .and_then(|n| match property.as_str() {
                        "id" => Some(Value::text(n.id.clone())),
                        "label" => Some(Value::text(n.label.clone())),
                        "type" | "node_type" => Some(Value::text(n.node_label.clone())),
                        _ => n.properties.get(property).cloned(),
                    })
            }
            FieldRef::EdgeProperty { alias, property } => {
                record
                    .edges
                    .get(alias)
                    .and_then(|e| match property.as_str() {
                        "weight" => Some(Value::Float(e.weight as f64)),
                        "from" | "source" => Some(Value::text(e.from.clone())),
                        "to" | "target" => Some(Value::text(e.to.clone())),
                        "label" | "type" | "edge_type" => Some(Value::text(e.edge_label.clone())),
                        other => e.properties.get(other).cloned(),
                    })
            }
        }
    }

    /// Get an index-agnostic view of matched records for projections
    fn project_match(&self, matched: PatternMatch, projections: &[Projection]) -> UnifiedRecord {
        let mut record = UnifiedRecord::new();

        // Extract projected values
        for proj in projections {
            match proj {
                Projection::Field(field, alias) => {
                    // `RETURN n` (whole-entity projection) expands into
                    // every property the match holds for that alias —
                    // id, label, node_type, plus user properties — so
                    // callers don't get an empty `{}` row.
                    if let (FieldRef::NodeId { alias: node_alias }, None) = (field, alias) {
                        if let Some(node) = matched.nodes.get(node_alias) {
                            record.set(&format!("{}.id", node_alias), Value::text(node.id.clone()));
                            record.set(
                                &format!("{}.label", node_alias),
                                Value::text(node.label.clone()),
                            );
                            record.set(
                                &format!("{}.node_type", node_alias),
                                Value::text(node.node_label.clone()),
                            );
                            for (k, v) in &node.properties {
                                record.set(&format!("{}.{}", node_alias, k), v.clone());
                            }
                            continue;
                        }
                        if let Some(edge) = matched.edges.get(node_alias) {
                            record.set(
                                &format!("{}.from", node_alias),
                                Value::text(edge.from.clone()),
                            );
                            record.set(&format!("{}.to", node_alias), Value::text(edge.to.clone()));
                            record.set(
                                &format!("{}.label", node_alias),
                                Value::text(edge.edge_label.clone()),
                            );
                            record.set(
                                &format!("{}.weight", node_alias),
                                Value::Float(edge.weight as f64),
                            );
                            for (k, v) in &edge.properties {
                                record.set(&format!("{}.{}", node_alias, k), v.clone());
                            }
                            continue;
                        }
                    }
                    if let Some(value) = self.get_field_value(field, &matched) {
                        let key = alias.clone().unwrap_or_else(|| self.field_to_string(field));
                        record.set(&key, value);
                    }
                }
                Projection::All => {
                    // For All projection, include all node basic info
                    for (alias, node) in &matched.nodes {
                        record.set(&format!("{}.id", alias), Value::text(node.id.clone()));
                        record.set(&format!("{}.label", alias), Value::text(node.label.clone()));
                    }
                }
                Projection::Column(col) => {
                    // Try to find a matching column in nodes
                    for node in matched.nodes.values() {
                        match col.as_str() {
                            "id" => record.set(col, Value::text(node.id.clone())),
                            "label" => record.set(col, Value::text(node.label.clone())),
                            _ => {}
                        }
                    }
                }
                Projection::Alias(col, alias) => {
                    for node in matched.nodes.values() {
                        match col.as_str() {
                            "id" => record.set(alias, Value::text(node.id.clone())),
                            "label" => record.set(alias, Value::text(node.label.clone())),
                            _ => {}
                        }
                    }
                }
                _ => {} // Function and Expression projections not supported yet
            }
        }

        record.nodes = matched.nodes;
        record.edges = matched.edges;
        record
    }

    /// Convert a field reference to a string key
    fn field_to_string(&self, field: &FieldRef) -> String {
        match field {
            FieldRef::NodeId { alias } => format!("{}.id", alias),
            FieldRef::NodeProperty { alias, property } => format!("{}.{}", alias, property),
            FieldRef::EdgeProperty { alias, property } => format!("{}.{}", alias, property),
            FieldRef::TableColumn { table, column } => {
                if table.is_empty() {
                    column.clone()
                } else {
                    format!("{}.{}", table, column)
                }
            }
        }
    }

    /// Execute a join query
    fn exec_join(&self, query: &JoinQuery) -> Result<UnifiedResult, ExecutionError> {
        if !query.group_by.is_empty() || query.having.is_some() {
            return Err(ExecutionError::new(
                "GROUP BY on joins requires the runtime executor",
            ));
        }
        // Execute left side
        let left_result = self.execute(&query.left)?;

        // Execute right side
        let right_result = self.execute(&query.right)?;

        // Perform the join
        let mut result = UnifiedResult::empty();

        // For each left record, find matching right records
        for left in &left_result.records {
            let left_value = self.get_join_value(&query.on.left_field, left);

            for right in &right_result.records {
                let right_value = self.get_join_value(&query.on.right_field, right);

                if left_value == right_value {
                    // Merge records
                    let mut merged = left.clone();
                    merged.nodes.extend(right.nodes.clone());
                    merged.edges.extend(right.edges.clone());
                    for (k, v) in right.iter_fields() {
                        merged.set_arc(k.clone(), v.clone());
                    }
                    result.push(merged);
                }
            }

            // Handle outer joins
            if matches!(query.join_type, JoinType::LeftOuter) {
                // If no matches found for this left record, still include it
                if !right_result
                    .records
                    .iter()
                    .any(|r| self.get_join_value(&query.on.right_field, r) == left_value)
                {
                    result.push(left.clone());
                }
            }
        }

        Ok(result)
    }

    /// Execute a path query
    fn exec_path(&self, query: &PathQuery) -> Result<UnifiedResult, ExecutionError> {
        let mut result = UnifiedResult::empty();
        let mut stats = QueryStats::default();

        // Find start nodes
        let start_nodes = self.resolve_selector(&query.from, &mut stats)?;

        // Find target nodes
        let target_nodes: HashSet<String> = self
            .resolve_selector(&query.to, &mut stats)?
            .into_iter()
            .collect();

        // BFS to find paths
        for start_id in start_nodes {
            let paths = self.bfs_paths(
                &start_id,
                &target_nodes,
                &query.via,
                query.max_length,
                &mut stats,
            )?;

            for path in paths {
                // Apply filter if present
                if effective_path_filter(query).is_some() {
                    // Path filtering would require converting path to match
                    // For now, include all paths
                }

                let mut record = UnifiedRecord::new();
                record.paths.push(path);
                result.push(record);
            }
        }

        result.stats = stats;
        Ok(result)
    }

    /// Resolve a node selector to node IDs
    fn resolve_selector(
        &self,
        selector: &NodeSelector,
        stats: &mut QueryStats,
    ) -> Result<Vec<String>, ExecutionError> {
        match selector {
            NodeSelector::ById(id) => Ok(vec![id.clone()]),
            NodeSelector::ByType { node_label, filter } => {
                let expected_id = self.graph.registry.lookup(Namespace::Node, node_label);
                let mut nodes = Vec::new();
                for node in self.graph.iter_nodes() {
                    stats.nodes_scanned += 1;
                    if expected_id.map(|id| node.label_id == id).unwrap_or(false) {
                        let matches_filter = filter
                            .as_ref()
                            .map(|f| self.eval_node_property_filter(&node, f))
                            .unwrap_or(true);
                        if matches_filter {
                            nodes.push(node.id.clone());
                        }
                    }
                }
                Ok(nodes)
            }
            NodeSelector::ByRow { row_id, .. } => {
                // Use graph-table index to find linked node
                // For now, try direct lookup with table_id=0
                if let Some(node_id) = self.index.get_node_for_row(0, *row_id) {
                    Ok(vec![node_id])
                } else {
                    Ok(Vec::new())
                }
            }
        }
    }

    /// BFS to find paths between nodes
    fn bfs_paths(
        &self,
        start: &str,
        targets: &HashSet<String>,
        via: &[String],
        max_length: u32,
        stats: &mut QueryStats,
    ) -> Result<Vec<GraphPath>, ExecutionError> {
        let mut paths = Vec::new();
        let mut queue: VecDeque<GraphPath> = VecDeque::new();
        let mut visited: HashSet<String> = HashSet::new();

        queue.push_back(GraphPath::start(start));
        visited.insert(start.to_string());

        while let Some(current_path) = queue.pop_front() {
            let Some(current_node) = current_path.nodes.last() else {
                continue;
            };

            // Check if we've reached a target
            if targets.contains(current_node) && !current_path.is_empty() {
                paths.push(current_path.clone());
                continue;
            }

            // Don't extend beyond max length
            if current_path.len() >= max_length as usize {
                continue;
            }

            // Get outgoing edges (each entry: edge_label, target_id, weight)
            for (edge_type, target_id, weight) in self.graph.outgoing_edges(current_node) {
                stats.edges_scanned += 1;

                // Check edge label filter (string compare against canonical name).
                if !via.is_empty() && !via.iter().any(|v| v == edge_type.as_str()) {
                    continue;
                }

                // Skip if already visited (prevent cycles)
                if visited.contains(&target_id) {
                    continue;
                }

                let edge = MatchedEdge::from_tuple(current_node, edge_type, &target_id, weight);
                let new_path = current_path.extend(edge, &target_id);
                visited.insert(target_id.clone());
                queue.push_back(new_path);
            }
        }

        Ok(paths)
    }
}

/// Internal pattern match state
#[derive(Debug, Clone, Default)]
struct PatternMatch {
    nodes: HashMap<String, MatchedNode>,
    edges: HashMap<String, MatchedEdge>,
}

impl PatternMatch {
    fn new() -> Self {
        Self::default()
    }
}

#[cfg(test)]
mod first_node_tests {
    use super::*;
    use crate::runtime::execution_context::{with_snapshot_bundle, SnapshotBundle};
    use crate::{RedDBOptions, RedDBRuntime};

    fn ring(size: usize) -> UnifiedExecutor {
        let graph = Arc::new(GraphStore::new());
        let mut properties = HashMap::new();
        for i in 0..size {
            let id = format!("p{i}");
            graph
                .add_node_with_label(&id, &format!("name{i}"), "person")
                .unwrap();
            properties.insert(
                id,
                HashMap::from([("rank".into(), Value::Integer(i as i64))]),
            );
        }
        for i in 0..size {
            graph
                .add_edge_with_label(
                    &format!("p{i}"),
                    &format!("p{}", (i + 1) % size),
                    "calls",
                    1.0,
                )
                .unwrap();
        }
        UnifiedExecutor::new_with_node_properties(
            graph,
            Arc::new(GraphTableIndex::new()),
            properties,
        )
    }

    fn graph_query(sql: &str) -> GraphQuery {
        let QueryExpr::Graph(query) = reddb_rql::modes::parse_multi(sql).unwrap() else {
            panic!("expected MATCH");
        };
        query
    }

    const ONE: &str = "MATCH (n)-[e:calls]->(m) WHERE n.rank = 0 RETURN m.rank AS r";
    const TWO: &str =
        "MATCH (n)-[e:calls]->(m)-[:calls]->(lastnode) WHERE n.rank = 0 RETURN lastnode.rank AS r";

    #[test]
    fn final_hop_retains_only_the_requested_prefix_and_preserves_work_charges() {
        thread_local! { static CHARGES: std::cell::Cell<u64> = const { std::cell::Cell::new(0) }; }
        let mut exec = ring(8);
        exec.work_check = Some(|n| {
            CHARGES.with(|c| c.set(c.get() + n));
            Ok(())
        });
        let mut q = graph_query("MATCH (a)-[r:calls]->(b)-[s:calls]->(c) RETURN a.rank AS r");
        let all = exec.exec_graph_on(&exec.graph, &q).unwrap();
        for limit in [0, 1, 4, 8, u64::MAX] {
            q.limit = Some(limit);
            let mut stats = QueryStats::default();
            let retained = exec
                .match_pattern_on(&exec.graph, &q, None, &mut stats)
                .unwrap();
            let probes = limit.saturating_add(1).min(8);
            assert_eq!(retained.len() as u64, probes);
            assert_eq!(stats.edges_scanned, 16);
            CHARGES.with(|c| c.set(0));
            let actual = exec.exec_graph_on(&exec.graph, &q).unwrap();
            assert_eq!(CHARGES.with(|c| c.get()), 8 + 2 * 16 + probes);
            assert_eq!(actual.len() as u64, limit.min(8));
            for (a, b) in actual.records.iter().zip(&all.records) {
                assert_eq!(a.get("r"), b.get("r"));
                assert_eq!(a.nodes["c"].id, b.nodes["c"].id);
                assert_eq!(a.edges["s"].from, b.edges["s"].from);
            }
        }
    }

    #[test]
    fn final_hop_comparison_preserves_bindings_and_charges_rejected_paths() {
        let mut exec = ring(8);
        let props = Arc::make_mut(&mut exec.node_properties);
        props.get_mut("p0").unwrap().clear();
        props
            .get_mut("p1")
            .unwrap()
            .insert("rank".into(), Value::Null);
        props
            .get_mut("p2")
            .unwrap()
            .insert("label".into(), Value::text("shadow"));
        exec.graph
            .add_edge_with_label("p1", "p2", "calls", 3.0)
            .unwrap();
        let mut q = graph_query("MATCH (a)-[e:calls]->(b) WHERE b.rank = 2 RETURN b.rank AS r");
        let filtered = exec
            .match_pattern_on(
                &exec.graph,
                &q,
                q.filter.as_ref(),
                &mut QueryStats::default(),
            )
            .unwrap();
        assert_eq!(filtered.len(), 2);
        for property in ["rank", "label", "missing"] {
            let value = if property == "label" {
                Value::text("name2")
            } else {
                Value::Integer(2)
            };
            q.filter = Some(Filter::compare(
                FieldRef::column("b", property),
                CompareOp::Eq,
                value,
            ));
            for dir in [
                EdgeDirection::Outgoing,
                EdgeDirection::Incoming,
                EdgeDirection::Both,
            ] {
                q.pattern.edges[0].direction = dir;
                q.limit = None;
                let actual = exec.exec_graph_on(&exec.graph, &q).unwrap();
                q.limit = Some(u64::MAX);
                let reference = exec.exec_graph_on(&exec.graph, &q).unwrap();
                assert_eq!(actual.len(), reference.len());
                for (a, b) in actual.records.iter().zip(&reference.records) {
                    assert_eq!(a.get("r"), b.get("r"));
                    assert_eq!(a.edges["e"].from, b.edges["e"].from);
                    assert_eq!(a.edges["e"].to, b.edges["e"].to);
                    assert_eq!(a.edges["e"].weight, b.edges["e"].weight);
                }
            }
        }
        thread_local! { static CHARGES: std::cell::Cell<u64> = const { std::cell::Cell::new(0) }; }
        q.limit = None;
        exec.work_check = Some(|n| {
            CHARGES.with(|c| {
                c.set(c.get() + n);
                if c.get() > 8 + 8 + 18 + 17 {
                    return Err(ExecutionError::new("final work charge"));
                }
                Ok(())
            })
        });
        let error = exec.exec_graph_on(&exec.graph, &q).unwrap_err();
        assert!(error.to_string().contains("final work charge"));
    }

    // The checked path must retain all work charges, so it is also a reference
    // for ordering, multiplicity and values under post-expansion filtering.
    fn parity(exec: &mut UnifiedExecutor, query: GraphQuery) -> (UnifiedResult, u64) {
        let query = QueryExpr::Graph(query);
        exec.work_check = Some(|_| Ok(()));
        let reference = exec.execute(&query).unwrap();
        exec.work_check = None;
        let actual = exec.execute(&query).unwrap();
        assert_eq!(actual.stats.nodes_scanned, reference.stats.nodes_scanned);
        assert_eq!(actual.len(), reference.len());
        for (a, b) in actual.records.iter().zip(&reference.records) {
            assert_eq!(a.get("r"), b.get("r"));
            for (name, node) in &b.nodes {
                assert_eq!(a.nodes[name].id, node.id);
            }
            for (name, edge) in &b.edges {
                assert_eq!(a.edges[name].weight, edge.weight);
                assert_eq!(a.edges[name].from, edge.from);
                assert_eq!(a.edges[name].to, edge.to);
            }
        }
        (actual, reference.stats.edges_scanned)
    }

    #[test]
    fn b162b_first_alias_reduces_one_and_two_hop_work_before_limit() {
        let mut exec = ring(108);
        for (sql, hops) in [(ONE, 1), (TWO, 2)] {
            for limit in [None, Some(1), Some(0)] {
                let mut q = graph_query(sql);
                q.limit = limit;
                let (result, baseline) = parity(&mut exec, q);
                assert_eq!(baseline, 108 * hops);
                assert_eq!(result.stats.edges_scanned, hops);
                assert_eq!(result.stats.nodes_scanned, 108);
                if limit == Some(0) {
                    assert!(result.is_empty());
                } else {
                    assert_eq!(result.len(), 1);
                    assert_eq!(
                        result.records[0].get("r"),
                        Some(&Value::Integer(hops as i64))
                    );
                }
            }
        }
    }

    #[test]
    fn b162b_comparisons_preserve_null_missing_mixed_types_and_intrinsics() {
        let mut exec = ring(6);
        let props = Arc::make_mut(&mut exec.node_properties);
        props.get_mut("p1").unwrap().clear();
        for (id, value) in [
            ("p2", Value::Null),
            ("p3", Value::Float(0.0)),
            ("p4", Value::text("0")),
        ] {
            props.get_mut(id).unwrap().insert("rank".into(), value);
        }
        for key in ["id", "label", "node_type", "type"] {
            props
                .get_mut("p0")
                .unwrap()
                .insert(key.into(), Value::text("shadow"));
        }
        for sql in [ONE, TWO] {
            for op in [
                CompareOp::Eq,
                CompareOp::Ne,
                CompareOp::Lt,
                CompareOp::Le,
                CompareOp::Gt,
                CompareOp::Ge,
            ] {
                for value in [
                    Value::Null,
                    Value::Integer(0),
                    Value::Float(1.5),
                    Value::text("0"),
                ] {
                    let mut q = graph_query(sql);
                    q.filter = Some(Filter::compare(FieldRef::node_prop("n", "rank"), op, value));
                    let (result, baseline) = parity(&mut exec, q);
                    assert!(result.stats.edges_scanned < baseline); // missing p1
                }
            }
        }
        // MATCH sees the decoded node type, which can be a legacy label_N
        // for a custom category. A shadowing property must never win.
        let stored_type = exec
            .graph
            .iter_nodes()
            .find(|n| n.id == "p0")
            .unwrap()
            .node_type;
        for (field, expected) in [
            (FieldRef::node_id("n"), "p0"),
            (FieldRef::column("n", "id"), "p0"),
            (FieldRef::node_prop("n", "label"), "name0"),
            (FieldRef::node_prop("n", "node_type"), stored_type.as_str()),
            (FieldRef::column("n", "type"), stored_type.as_str()),
        ] {
            let mut q = graph_query(ONE);
            q.filter = Some(Filter::compare(field, CompareOp::Eq, Value::text(expected)));
            let (result, _) = parity(&mut exec, q);
            assert!(
                result.records.iter().any(|row| row.nodes["n"].id == "p0"),
                "{expected}"
            );
        }
    }

    #[test]
    fn b162b_parallel_edges_and_directions_keep_order_and_multiplicity() {
        let mut exec = ring(4);
        exec.graph
            .add_edge_with_label("p0", "p1", "calls", 2.0)
            .unwrap();
        exec.graph
            .add_edge_with_label("p0", "p2", "calls", 3.0)
            .unwrap();
        for (direction, count) in [
            (EdgeDirection::Outgoing, 3),
            (EdgeDirection::Incoming, 1),
            (EdgeDirection::Both, 4),
        ] {
            for limit in [None, Some(1)] {
                let mut q = graph_query(TWO);
                q.pattern.edges[0].direction = direction;
                q.limit = limit;
                let (rows, _) = parity(&mut exec, q);
                assert_eq!(rows.len(), if limit.is_some() { 1 } else { count });
            }
        }
    }

    #[test]
    fn b162b_uncertain_bindings_and_work_checks_keep_late_evaluation() {
        let mut exec = ring(4);
        let first = graph_query(ONE);
        let later = Filter::compare(
            FieldRef::column("m", "rank"),
            CompareOp::Eq,
            Value::Integer(1),
        );
        for filter in [
            later.clone(),
            first.filter.clone().unwrap().or(later),
            Filter::IsNull(FieldRef::column("n", "missing")),
            Filter::compare(
                FieldRef::column("", "rank"),
                CompareOp::Eq,
                Value::Integer(0),
            ),
            Filter::CompareFields {
                left: FieldRef::node_prop("n", "rank"),
                op: CompareOp::Lt,
                right: FieldRef::node_prop("m", "rank"),
            },
        ] {
            let mut q = first.clone();
            q.filter = Some(filter);
            let (result, baseline) = parity(&mut exec, q);
            assert_eq!(result.stats.edges_scanned, baseline);
        }
        let mut rebound = first.clone();
        rebound.pattern.nodes[1].alias = "n".into();
        rebound.pattern.edges[0].to = "n".into();
        let mut collision = first.clone();
        collision.pattern.edges[0].alias = Some("n".into());
        let mut variable = first.clone();
        variable.pattern.edges[0].max_hops = 3;
        for query in [rebound, collision, variable] {
            let (result, baseline) = parity(&mut exec, query);
            assert_eq!(result.stats.edges_scanned, baseline);
        }
        let mut broken =
            graph_query("MATCH (n)-[:calls]->(m) WHERE n.rank = 99 RETURN m.rank AS r");
        broken.pattern.edges[0].from = "unknown".into();
        let err = exec.execute(&QueryExpr::Graph(broken)).unwrap_err();
        assert!(err.to_string().contains("Source node 'unknown' not found"));
    }

    fn seed(rt: &RedDBRuntime) {
        for sql in [
            "SET CONFIG runtime.result_cache.enabled = false",
            "CREATE GRAPH links",
            "INSERT INTO links NODE (label,node_type,score) VALUES ('alice','person',0)",
            "INSERT INTO links NODE (label,node_type,score) VALUES ('bob','person',1)",
            "INSERT INTO links NODE (label,node_type,score) VALUES ('cara','person',2)",
            "INSERT INTO links EDGE (label,from,to,visible) VALUES ('calls','alice','bob',true)",
            "INSERT INTO links EDGE (label,from,to,visible) VALUES ('calls','bob','cara',true)",
        ] {
            rt.execute_query(sql)
                .unwrap_or_else(|e| panic!("{sql}: {e}"));
        }
    }

    const READ: &str = "MATCH (n)-[:calls]->(m) WHERE n.score = 0 RETURN m.score AS r";

    #[test]
    fn b162b_resident_and_paged_reopen_keep_rls_and_limit() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("graph.rdb");
        let open = || {
            RedDBRuntime::with_options(
                RedDBOptions::persistent(&path).with_bounded_disk_residency(true),
            )
            .unwrap()
        };
        let check = |rt: &RedDBRuntime| {
            let one = rt.execute_query(READ).unwrap().result;
            assert_eq!(one.stats.edges_scanned, 1);
            assert_eq!(one.len(), 1);
            assert_eq!(one.records[0].get("r"), Some(&Value::Integer(1)));
            let two = rt.execute_query("MATCH (n)-[:calls]->(m)-[:calls]->(lastnode) WHERE n.score < 1 RETURN lastnode.score AS r LIMIT 1").unwrap().result;
            assert_eq!(two.len(), 1);
            assert_eq!(two.records[0].get("r"), Some(&Value::Integer(2)));
            assert_eq!(two.stats.edges_scanned, 2);
        };
        let rt = open();
        seed(&rt);
        check(&rt);
        rt.checkpoint().unwrap();
        drop(rt);
        let rt = open();
        rt.execute_query("SET CONFIG runtime.result_cache.enabled = false")
            .unwrap();
        check(&rt);
        for sql in [
            "CREATE POLICY nodes ON NODES OF links USING (properties.score < 1)",
            "CREATE POLICY edges ON EDGES OF links USING (properties.visible = true)",
            "ALTER TABLE links ENABLE ROW LEVEL SECURITY",
        ] {
            rt.execute_query(sql).unwrap();
        }
        assert!(rt.execute_query(READ).unwrap().result.is_empty());
        rt.execute_query("DROP POLICY nodes ON links").unwrap();
        rt.execute_query("CREATE POLICY nodes ON NODES OF links USING (true)")
            .unwrap();
        check(&rt);
        rt.execute_query("DROP POLICY edges ON links").unwrap();
        rt.execute_query("CREATE POLICY edges ON EDGES OF links USING (false)")
            .unwrap();
        assert!(rt.execute_query(READ).unwrap().result.is_empty());
    }

    #[test]
    fn b162b_collection_policy_and_active_masking_precede_expansion() {
        use crate::auth::{
            policies::Policy, store::PrincipalRef, AuthConfig, AuthStore, Role, UserId,
        };
        let rt = RedDBRuntime::in_memory().unwrap();
        seed(&rt);
        let auth = Arc::new(AuthStore::new(AuthConfig {
            enabled: true,
            require_auth: true,
            ..Default::default()
        }));
        for (user, extra) in [
            ("reader", ""),
            (
                "restricted",
                r#",{"effect":"deny","actions":["select"],"resources":["collection:links"]}"#,
            ),
        ] {
            auth.create_user(user, "password", Role::Write).unwrap();
            let policy = format!(
                r#"{{"id":"p_{user}","version":1,"statements":[{{"effect":"allow","actions":["*"],"resources":["*"]}}{extra}]}}"#
            );
            auth.put_policy(Policy::from_json_str(&policy).unwrap())
                .unwrap();
            auth.attach_policy(
                PrincipalRef::User(UserId::platform(user)),
                &format!("p_{user}"),
            )
            .unwrap();
        }
        auth.set_enforcement_mode(crate::auth::enforcement_mode::PolicyEnforcementMode::PolicyOnly);
        rt.set_auth_store(auth);
        for (user, count) in [("reader", 1), ("restricted", 0)] {
            let bundle = SnapshotBundle {
                auth: Some((user.into(), Role::Write)),
                auth_principal: Some(UserId::platform(user)),
                ..Default::default()
            };
            let result = with_snapshot_bundle(&bundle, || rt.execute_query(READ))
                .unwrap()
                .result;
            assert_eq!(result.len(), count);
            assert_eq!(result.stats.edges_scanned, count as u64);
        }

        let masked = RedDBRuntime::in_memory().unwrap();
        masked
            .execute_query("CREATE TABLE contacts (email TEXT MASKED WITH EMAIL)")
            .unwrap();
        with_snapshot_bundle(
            &SnapshotBundle {
                anonymous: true,
                ..Default::default()
            },
            || {
                let _guard = crate::runtime::masking::ActiveMaskingGuard::enter(&masked);
                assert!(crate::runtime::masking::any_active_masking());
                let (result, baseline) = parity(&mut ring(4), graph_query(ONE));
                assert_eq!(result.stats.edges_scanned, baseline);
            },
        );
    }
}
