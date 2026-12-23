//! Multi-source routing on visible rows of a single named graph.
use super::execution_context::{capture_current_snapshot, current_auth_identity, current_tenant};
use super::graph_tvf::{resolve_materialized_graph_endpoint, visit_graph_materialization_entities};
use super::rls_injection::{edge_passes_rls, node_passes_rls};
use super::{RedDBError, RedDBResult, RedDBRuntime};
use crate::storage::query::unified::{UnifiedRecord, UnifiedResult};
use crate::storage::unified::entity::{EntityData, EntityKind};
use crate::storage::unified::segment::GraphEntityKind;
use reddb_types::Value;
use std::cmp::Reverse;
use std::collections::{BinaryHeap, HashMap, HashSet};

#[derive(Clone, Copy)]
struct Leg {
    to: usize,
    rid: u64,
    weight: f32,
}

fn labels(input: &str) -> RedDBResult<HashSet<String>> {
    serde_json::from_str(input)
        .map_err(|_| RedDBError::Query("expected a JSON array of node labels".into()))
}

fn validate_path_select(table: &reddb_rql::ast::TableQuery) -> RedDBResult<()> {
    // Graph TVFs are dispatched before the relational evaluator. Reject
    // surrounding clauses that would otherwise silently return unfiltered rows.
    use reddb_rql::ast::{FieldRef, SelectItem};
    let ordered_by_step = match table.order_by.as_slice() {
        [] => true,
        [order] => {
            order.ascending
                && order.expr.is_none()
                && matches!(&order.field,
                FieldRef::TableColumn { column, .. } if column.eq_ignore_ascii_case("step"))
        }
        _ => false,
    };
    if !matches!(table.select_items.as_slice(), [SelectItem::Wildcard])
        || !ordered_by_step
        || table.where_expr.is_some()
        || table.filter.is_some()
        || !table.group_by.is_empty()
        || !table.group_by_exprs.is_empty()
        || table.having_expr.is_some()
        || table.having.is_some()
        || table.distinct
        || table.expand.is_some()
        || table.as_of.is_some()
        || table.sessionize.is_some()
    {
        return Err(RedDBError::Query(
            "directed_path_edges supports SELECT * with optional ORDER BY step, LIMIT and OFFSET"
                .into(),
        ));
    }
    Ok(())
}

impl RedDBRuntime {
    pub(super) fn directed_path_edges(
        &self,
        table: &reddb_rql::ast::TableQuery,
        args: &[String],
        named: &[(String, f64)],
    ) -> RedDBResult<UnifiedResult> {
        validate_path_select(table)?;
        if !(4..=5).contains(&args.len()) || !named.is_empty() {
            return Err(RedDBError::Query("expected directed_path_edges(graph, algorithm, sources_json, targets_json [, allowed_json])".into()));
        }
        let graph = &args[0];
        let weighted = match args[1].to_ascii_lowercase().as_str() {
            "bfs" => false,
            "dijkstra" => true,
            _ => return Err(RedDBError::Query("expected bfs or dijkstra".into())),
        };
        let sources = labels(&args[2])?;
        let targets = labels(&args[3])?;
        let allowed = args.get(4).map(|s| labels(s)).transpose()?;
        self.check_collection_privilege(reddb_rql::ast::PolicyAction::Select, graph)?;
        let identity = current_auth_identity();
        if let (Some(auth), Some((username, role))) =
            (self.inner.auth_store.read().clone(), &identity)
        {
            if auth.iam_authorization_enabled() {
                let tenant = current_tenant();
                let principal = crate::auth::UserId::from_parts(tenant.as_deref(), username);
                let columns = ["rid", "label", "from_rid", "to_rid", "weight"].map(String::from);
                self.check_table_like_column_projection_privilege(
                    &auth,
                    &principal,
                    *role,
                    tenant.as_deref(),
                    graph,
                    &columns,
                )
                .map_err(RedDBError::Query)?;
            }
        }
        let contract = self
            .db()
            .collection_contract_arc(graph)
            .ok_or_else(|| RedDBError::NotFound(graph.clone()))?;
        if contract.declared_model != crate::catalog::CollectionModel::GRAPH {
            return Err(RedDBError::Query(
                "directed_path_edges requires a graph collection".into(),
            ));
        }
        let mut result = UnifiedResult::with_columns(
            ["step", "edge_rid", "from_label", "to_label", "weight"]
                .map(String::from)
                .to_vec(),
        );
        let store = self.inner.db.snapshot().store();
        let Some(manager) = store.get_collection(graph) else {
            return Ok(result);
        };
        let snapshot = capture_current_snapshot();
        let _row_policies =
            self.prepare_row_policies(graph, &[reddb_rql::ast::PolicyAction::Select])?;
        let role = identity.map(|(_, role)| role.as_str().to_owned());
        let mut names = Vec::new();
        let mut ids = HashMap::new();
        let mut node_rls = HashMap::new();
        visit_graph_materialization_entities(
            &store,
            &manager,
            snapshot.as_ref(),
            GraphEntityKind::Node,
            |entity| {
                let EntityKind::GraphNode(node) = &entity.kind else {
                    return Ok(());
                };
                if node_passes_rls(self, graph, role.as_deref(), &mut node_rls, &entity)? {
                    ids.insert(entity.logical_id().raw().to_string(), names.len());
                    names.push(node.label.to_string());
                }
                Ok(())
            },
        )?;
        let universe = ids.keys().cloned().collect();
        let mut aliases = HashMap::new();
        let mut adjacency = vec![Vec::new(); names.len()];
        let mut edge_rls = HashMap::new();
        visit_graph_materialization_entities(
            &store,
            &manager,
            snapshot.as_ref(),
            GraphEntityKind::Edge,
            |entity| {
                let EntityKind::GraphEdge(edge) = &entity.kind else {
                    return Ok(());
                };
                if !edge_passes_rls(self, graph, role.as_deref(), &mut edge_rls, &entity)? {
                    return Ok(());
                }
                let mut endpoint = |key: &str| -> RedDBResult<Option<usize>> {
                    let node = resolve_materialized_graph_endpoint(
                        key,
                        &universe,
                        &mut aliases,
                        &store,
                        std::slice::from_ref(graph),
                    )?;
                    Ok(node
                        .map(|id| ids[id])
                        .filter(|i| allowed.as_ref().is_none_or(|set| set.contains(&names[*i]))))
                };
                if let (Some(from), Some(to)) =
                    (endpoint(&edge.from_node)?, endpoint(&edge.to_node)?)
                {
                    let weight = match &entity.data {
                        EntityData::Edge(data) => data.weight,
                        _ => edge.weight as f32 / 1000.0,
                    };
                    if !weight.is_finite() || (weighted && weight < 0.0) {
                        return Err(RedDBError::Query(
                            "invalid native edge weight for directed path".into(),
                        ));
                    }
                    adjacency[from].push(Leg {
                        to,
                        rid: entity.logical_id().raw(),
                        weight,
                    });
                }
                Ok(())
            },
        )?;
        let steps = shortest_path(
            &adjacency,
            &names,
            &sources,
            &targets,
            allowed.as_ref(),
            weighted,
        )?;
        for (i, (src, leg)) in steps.into_iter().enumerate() {
            let offset = table.offset.unwrap_or_default();
            if (i as u64) < offset {
                continue;
            }
            if (i as u64) - offset >= table.limit.unwrap_or(u64::MAX) {
                break;
            }
            let mut row = UnifiedRecord::new();
            row.set("step", Value::Integer(i as i64 + 1));
            row.set("edge_rid", Value::UnsignedInteger(leg.rid));
            row.set("from_label", Value::text(names[src].clone()));
            row.set("to_label", Value::text(names[leg.to].clone()));
            row.set("weight", Value::Float(f64::from(leg.weight)));
            result.push(row);
        }
        Ok(result)
    }
}

fn shortest_path(
    adjacency: &[Vec<Leg>],
    names: &[String],
    sources: &HashSet<String>,
    targets: &HashSet<String>,
    allowed: Option<&HashSet<String>>,
    weighted: bool,
) -> RedDBResult<Vec<(usize, Leg)>> {
    let mut distance = vec![f64::INFINITY; names.len()];
    let mut previous: Vec<Option<(usize, Leg)>> = vec![None; names.len()];
    let mut queue = BinaryHeap::new();
    for (i, label) in names.iter().enumerate() {
        if sources.contains(label) && allowed.is_none_or(|set| set.contains(label)) {
            distance[i] = 0.0;
            queue.push(Reverse((0u64, i)));
        }
    }
    // Non-negative finite f64 bit patterns have the same ordering as their costs.
    while let Some(Reverse((bits, from))) = queue.pop() {
        super::function_budget::charge(1)?;
        if bits != distance[from].to_bits() {
            continue;
        }
        if targets.contains(&names[from]) {
            let mut steps = Vec::new();
            let mut dest = from;
            while let Some((src, leg)) = previous[dest] {
                steps.push((src, leg));
                dest = src;
            }
            steps.reverse();
            return Ok(steps);
        }
        for leg in &adjacency[from] {
            super::function_budget::charge(1)?;
            let next = distance[from] + if weighted { f64::from(leg.weight) } else { 1.0 };
            if next < distance[leg.to] {
                previous[leg.to] = Some((from, *leg));
                distance[leg.to] = next;
                queue.push(Reverse((next.to_bits(), leg.to)));
            }
        }
    }
    Ok(Vec::new())
}
