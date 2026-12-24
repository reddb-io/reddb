//! Execution of GRAPH and SEARCH SQL-like commands.
//!
//! Maps parsed `GraphCommand` and `SearchCommand` AST nodes to the existing
//! runtime graph analytics and search methods, returning results wrapped in
//! `RuntimeQueryResult`.

use super::*;
use reddb_rql::ast::GraphCommandOrderBy;
use std::cmp::Ordering;

impl RedDBRuntime {
    /// Execute a GRAPH analytics command.
    pub fn execute_graph_command(
        &self,
        raw_query: &str,
        cmd: &GraphCommand,
    ) -> RedDBResult<RuntimeQueryResult> {
        match cmd {
            GraphCommand::Neighborhood {
                source,
                depth,
                direction,
                edge_labels,
            } => {
                let dir = parse_direction(direction)?;
                let res = self.graph_neighborhood(
                    source,
                    dir,
                    *depth as usize,
                    edge_labels.clone(),
                    None,
                )?;
                let mut result = UnifiedResult::with_columns(vec![
                    "node_id".into(),
                    "label".into(),
                    "node_type".into(),
                    "depth".into(),
                ]);
                for visit in &res.nodes {
                    let mut record = UnifiedRecord::new();
                    record.set("node_id", Value::text(visit.node.id.clone()));
                    record.set("label", Value::text(visit.node.label.clone()));
                    record.set("node_type", Value::text(visit.node.node_type.clone()));
                    record.set("depth", Value::Integer(visit.depth as i64));
                    result.push(record);
                }
                Ok(RuntimeQueryResult {
                    query: raw_query.to_string(),
                    mode: QueryMode::Sql,
                    statement: "graph_neighborhood",
                    engine: "runtime-graph",
                    result,
                    affected_rows: 0,
                    statement_type: "select",
                    bookmark: None,
                    notice: None,
                })
            }
            GraphCommand::ShortestPath {
                source,
                target,
                algorithm,
                direction,
                limit,
                order_by,
            } => {
                let dir = parse_direction(direction)?;
                let res = if algorithm.eq_ignore_ascii_case("bidirectional_bfs") {
                    self.graph_bidirectional_shortest_path(source, target, dir, None, None)?
                } else {
                    let algorithm = parse_path_algorithm(algorithm)?;
                    self.graph_shortest_path(source, target, dir, algorithm, None, None)?
                };
                let mut result = UnifiedResult::with_columns(vec![
                    "source".into(),
                    "target".into(),
                    "nodes_visited".into(),
                    "negative_cycle_detected".into(),
                    "path_found".into(),
                    "hop_count".into(),
                    "total_weight".into(),
                ]);
                let mut record = UnifiedRecord::new();
                record.set("source", Value::text(res.source));
                record.set("target", Value::text(res.target));
                record.set("nodes_visited", Value::Integer(res.nodes_visited as i64));
                record.set(
                    "negative_cycle_detected",
                    match res.negative_cycle_detected {
                        Some(value) => Value::Boolean(value),
                        None => Value::Null,
                    },
                );
                if let Some(ref path) = res.path {
                    record.set("path_found", Value::Boolean(true));
                    record.set("hop_count", Value::Integer(path.hop_count as i64));
                    record.set("total_weight", Value::Float(path.total_weight));
                } else {
                    record.set("path_found", Value::Boolean(false));
                    record.set("hop_count", Value::Null);
                    record.set("total_weight", Value::Null);
                }
                result.push(record);
                apply_graph_order_and_limit(
                    &mut result,
                    "graph_shortest_path",
                    order_by.as_ref(),
                    limit.map(|n| n as usize),
                )?;
                Ok(RuntimeQueryResult {
                    query: raw_query.to_string(),
                    mode: QueryMode::Sql,
                    statement: "graph_shortest_path",
                    engine: "runtime-graph",
                    result,
                    affected_rows: 0,
                    statement_type: "select",
                    bookmark: None,
                    notice: None,
                })
            }
            GraphCommand::Properties { source } => {
                if let Some(node_ref) = source {
                    // Per-node property lookup (#423). Uses the same label
                    // resolution as NEIGHBORHOOD/TRAVERSE so '<label>' and
                    // '<numeric id>' both work.
                    let entity = resolve_graph_node_properties(self, node_ref)?;
                    let node_id = entity.logical_id().raw().to_string();
                    let EntityKind::GraphNode(node) = entity.kind else {
                        unreachable!("property resolver returns only graph nodes");
                    };
                    let props = match entity.data {
                        EntityData::Node(data) => data.properties,
                        _ => HashMap::new(),
                    };

                    // Fixed columns first, then property keys in sorted order so
                    // the schema is stable across snapshots / wire renders.
                    let mut prop_keys: Vec<&String> = props.keys().collect();
                    prop_keys.sort();
                    let mut columns: Vec<String> = Vec::with_capacity(3 + prop_keys.len());
                    columns.push("node_id".into());
                    columns.push("label".into());
                    columns.push("node_type".into());
                    for k in &prop_keys {
                        columns.push((*k).clone());
                    }
                    let mut result = UnifiedResult::with_columns(columns);
                    let mut record = UnifiedRecord::new();
                    record.set("node_id", Value::text(node_id));
                    record.set("label", Value::text(node.label));
                    record.set("node_type", Value::text(node.node_type));
                    for k in &prop_keys {
                        if let Some(v) = props.get(*k) {
                            record.set(k.as_str(), v.clone());
                        }
                    }
                    result.push(record);
                    return Ok(RuntimeQueryResult {
                        query: raw_query.to_string(),
                        mode: QueryMode::Sql,
                        statement: "graph_properties",
                        engine: "runtime-graph",
                        result,
                        affected_rows: 0,
                        statement_type: "select",
                        bookmark: None,
                        notice: None,
                    });
                }
                let res = self.graph_properties(None)?;
                let mut result = UnifiedResult::with_columns(vec![
                    "node_count".into(),
                    "edge_count".into(),
                    "is_connected".into(),
                    "is_complete".into(),
                    "is_cyclic".into(),
                    "density".into(),
                ]);
                let mut record = UnifiedRecord::new();
                record.set("node_count", Value::Integer(res.node_count as i64));
                record.set("edge_count", Value::Integer(res.edge_count as i64));
                record.set("is_connected", Value::Boolean(res.is_connected));
                record.set("is_complete", Value::Boolean(res.is_complete));
                record.set("is_cyclic", Value::Boolean(res.is_cyclic));
                record.set("density", Value::Float(res.density));
                result.push(record);
                Ok(RuntimeQueryResult {
                    query: raw_query.to_string(),
                    mode: QueryMode::Sql,
                    statement: "graph_properties",
                    engine: "runtime-graph",
                    result,
                    affected_rows: 0,
                    statement_type: "select",
                    bookmark: None,
                    notice: None,
                })
            }
            GraphCommand::Traverse {
                source,
                strategy,
                depth,
                direction,
                edge_labels,
            } => {
                let dir = parse_direction(direction)?;
                let strat = parse_traversal_strategy(strategy)?;
                let res = self.graph_traverse(
                    source,
                    dir,
                    *depth as usize,
                    strat,
                    edge_labels.clone(),
                    None,
                )?;
                let mut result = UnifiedResult::with_columns(vec![
                    "node_id".into(),
                    "label".into(),
                    "node_type".into(),
                    "depth".into(),
                ]);
                for visit in &res.visits {
                    let mut record = UnifiedRecord::new();
                    record.set("node_id", Value::text(visit.node.id.clone()));
                    record.set("label", Value::text(visit.node.label.clone()));
                    record.set("node_type", Value::text(visit.node.node_type.clone()));
                    record.set("depth", Value::Integer(visit.depth as i64));
                    result.push(record);
                }
                Ok(RuntimeQueryResult {
                    query: raw_query.to_string(),
                    mode: QueryMode::Sql,
                    statement: "graph_traverse",
                    engine: "runtime-graph",
                    result,
                    affected_rows: 0,
                    statement_type: "select",
                    bookmark: None,
                    notice: None,
                })
            }
            GraphCommand::Centrality {
                algorithm,
                limit,
                order_by,
            } => {
                let alg = parse_centrality_algorithm(algorithm)?;
                // `limit = None` keeps historical implicit top-100 cap.
                // `Some(0)` returns zero rows (standard SQL LIMIT 0 semantics).
                let limit_usize = limit.map(|n| n as usize);
                let order_needs_full_set = order_by
                    .as_ref()
                    .map(|order| order.ascending)
                    .unwrap_or(false);
                let top_k = if order_needs_full_set {
                    usize::MAX
                } else {
                    limit_usize.unwrap_or(100).max(1)
                };
                let res = self.graph_centrality(alg, top_k, false, None, None, None, None)?;
                let mut result = UnifiedResult::with_columns(vec![
                    "node_id".into(),
                    "label".into(),
                    "score".into(),
                ]);
                for score in &res.scores {
                    let mut record = UnifiedRecord::new();
                    record.set("node_id", Value::text(score.node.id.clone()));
                    record.set("label", Value::text(score.node.label.clone()));
                    record.set("score", Value::Float(score.score));
                    result.push(record);
                }
                for ds in &res.degree_scores {
                    let mut record = UnifiedRecord::new();
                    record.set("node_id", Value::text(ds.node.id.clone()));
                    record.set("label", Value::text(ds.node.label.clone()));
                    record.set("score", Value::Float(ds.total_degree as f64));
                    result.push(record);
                }
                apply_graph_order_and_limit(
                    &mut result,
                    "graph_centrality",
                    order_by.as_ref(),
                    Some(limit_usize.unwrap_or(100)),
                )?;
                Ok(RuntimeQueryResult {
                    query: raw_query.to_string(),
                    mode: QueryMode::Sql,
                    statement: "graph_centrality",
                    engine: "runtime-graph",
                    result,
                    affected_rows: 0,
                    statement_type: "select",
                    bookmark: None,
                    notice: None,
                })
            }
            GraphCommand::Community {
                algorithm,
                max_iterations,
                limit,
                order_by,
                return_assignments,
            } => {
                let alg = parse_community_algorithm(algorithm)?;
                let res =
                    self.graph_communities(alg, 1, Some(*max_iterations as usize), None, None)?;
                let result = if *return_assignments {
                    // Per-node node→community map (#660). Communities arrive
                    // sorted (size desc, id asc); within each, sort nodes for a
                    // deterministic row order. ORDER BY metrics target the
                    // aggregate shape, so they don't apply here — only LIMIT
                    // (row cap) is honoured.
                    let mut result =
                        UnifiedResult::with_columns(vec!["node_id".into(), "community_id".into()]);
                    let row_cap = limit.map(|n| n as usize);
                    'outer: for community in &res.communities {
                        let mut nodes = community.nodes.clone();
                        nodes.sort();
                        for node_id in nodes {
                            if row_cap.is_some_and(|cap| result.records.len() >= cap) {
                                break 'outer;
                            }
                            let mut record = UnifiedRecord::new();
                            record.set("node_id", Value::text(node_id));
                            record.set("community_id", Value::text(community.id.clone()));
                            result.push(record);
                        }
                    }
                    result
                } else {
                    let mut result =
                        UnifiedResult::with_columns(vec!["community_id".into(), "size".into()]);
                    for community in &res.communities {
                        let mut record = UnifiedRecord::new();
                        record.set("community_id", Value::text(community.id.clone()));
                        record.set("size", Value::Integer(community.size as i64));
                        result.push(record);
                    }
                    apply_graph_order_and_limit(
                        &mut result,
                        "graph_community",
                        order_by.as_ref(),
                        limit.map(|n| n as usize),
                    )?;
                    result
                };
                Ok(RuntimeQueryResult {
                    query: raw_query.to_string(),
                    mode: QueryMode::Sql,
                    statement: "graph_community",
                    engine: "runtime-graph",
                    result,
                    affected_rows: 0,
                    statement_type: "select",
                    bookmark: None,
                    notice: None,
                })
            }
            GraphCommand::Components {
                mode,
                limit,
                order_by,
            } => {
                let m = parse_components_mode(mode)?;
                let res = self.graph_components(m, 1, None)?;
                let mut result =
                    UnifiedResult::with_columns(vec!["component_id".into(), "size".into()]);
                for component in &res.components {
                    let mut record = UnifiedRecord::new();
                    record.set("component_id", Value::text(component.id.clone()));
                    record.set("size", Value::Integer(component.size as i64));
                    result.push(record);
                }
                apply_graph_order_and_limit(
                    &mut result,
                    "graph_components",
                    order_by.as_ref(),
                    limit.map(|n| n as usize),
                )?;
                Ok(RuntimeQueryResult {
                    query: raw_query.to_string(),
                    mode: QueryMode::Sql,
                    statement: "graph_components",
                    engine: "runtime-graph",
                    result,
                    affected_rows: 0,
                    statement_type: "select",
                    bookmark: None,
                    notice: None,
                })
            }
            GraphCommand::Cycles { max_length } => {
                let res = self.graph_cycles(*max_length as usize, 100, None)?;
                let mut result =
                    UnifiedResult::with_columns(vec!["cycle_index".into(), "length".into()]);
                for (i, cycle) in res.cycles.iter().enumerate() {
                    let mut record = UnifiedRecord::new();
                    record.set("cycle_index", Value::Integer(i as i64));
                    record.set("length", Value::Integer(cycle.nodes.len() as i64));
                    result.push(record);
                }
                Ok(RuntimeQueryResult {
                    query: raw_query.to_string(),
                    mode: QueryMode::Sql,
                    statement: "graph_cycles",
                    engine: "runtime-graph",
                    result,
                    affected_rows: 0,
                    statement_type: "select",
                    bookmark: None,
                    notice: None,
                })
            }
            GraphCommand::Clustering => {
                let res = self.graph_clustering(100, true, None)?;
                let mut result = UnifiedResult::with_columns(vec![
                    "node_id".into(),
                    "label".into(),
                    "score".into(),
                ]);
                // First row: global coefficient
                let mut global_record = UnifiedRecord::new();
                global_record.set("node_id", Value::text("__global__"));
                global_record.set("label", Value::text("global_clustering"));
                global_record.set("score", Value::Float(res.global));
                result.push(global_record);
                for score in &res.local {
                    let mut record = UnifiedRecord::new();
                    record.set("node_id", Value::text(score.node.id.clone()));
                    record.set("label", Value::text(score.node.label.clone()));
                    record.set("score", Value::Float(score.score));
                    result.push(record);
                }
                Ok(RuntimeQueryResult {
                    query: raw_query.to_string(),
                    mode: QueryMode::Sql,
                    statement: "graph_clustering",
                    engine: "runtime-graph",
                    result,
                    affected_rows: 0,
                    statement_type: "select",
                    bookmark: None,
                    notice: None,
                })
            }
            GraphCommand::TopologicalSort => {
                let res = self.graph_topological_sort(None)?;
                let mut result = UnifiedResult::with_columns(vec![
                    "order".into(),
                    "node_id".into(),
                    "label".into(),
                ]);
                for (i, node) in res.ordered_nodes.iter().enumerate() {
                    let mut record = UnifiedRecord::new();
                    record.set("order", Value::Integer(i as i64));
                    record.set("node_id", Value::text(node.id.clone()));
                    record.set("label", Value::text(node.label.clone()));
                    result.push(record);
                }
                Ok(RuntimeQueryResult {
                    query: raw_query.to_string(),
                    mode: QueryMode::Sql,
                    statement: "graph_topological_sort",
                    engine: "runtime-graph",
                    result,
                    affected_rows: 0,
                    statement_type: "select",
                    bookmark: None,
                    notice: None,
                })
            }
        }
    }

    /// Execute a SEARCH command.
    pub fn execute_search_command(
        &self,
        raw_query: &str,
        cmd: &SearchCommand,
    ) -> RedDBResult<RuntimeQueryResult> {
        match cmd {
            SearchCommand::Similar {
                vector,
                text,
                provider,
                collection,
                limit,
                min_score,
                vector_param,
                limit_param,
                min_score_param,
                text_param,
            } => {
                if vector_param.is_some() {
                    return Err(RedDBError::Query(
                        "SEARCH SIMILAR $N vector parameter was not bound before execution"
                            .to_string(),
                    ));
                }
                if limit_param.is_some() {
                    return Err(RedDBError::Query(
                        "SEARCH SIMILAR LIMIT $N parameter was not bound before execution"
                            .to_string(),
                    ));
                }
                if min_score_param.is_some() {
                    return Err(RedDBError::Query(
                        "SEARCH SIMILAR MIN_SCORE $N parameter was not bound before execution"
                            .to_string(),
                    ));
                }
                if text_param.is_some() {
                    return Err(RedDBError::Query(
                        "SEARCH SIMILAR TEXT $N parameter was not bound before execution"
                            .to_string(),
                    ));
                }
                // If text provided, generate embedding first (semantic search)
                let search_vector = if let Some(query_text) = text {
                    // Embeddings follow the embeddings task pointer (ADR-0068
                    // §5); an explicit `USING` overrides it for this query.
                    use crate::application::ports::RuntimeEntityPort;
                    let kv_getter = |key: &str| -> RedDBResult<Option<String>> {
                        match self.red_config_entry(key)? {
                            Some((Value::Text(s), _)) => Ok(Some(s.to_string())),
                            _ => Ok(None),
                        }
                    };
                    let provider = match provider.as_deref() {
                        Some(p) => {
                            let provider = crate::ai::parse_provider(p)?;
                            crate::ai::ensure_provider_supports_embeddings(&provider)?;
                            provider
                        }
                        None => crate::ai::resolve_embeddings_provider(&kv_getter)?,
                    };
                    // S3 / #711: planner-level provider gate. Runs
                    // before the credential resolver so the resolver
                    // audit event is not emitted when policy denies.
                    crate::runtime::ai::provider_gate::enforce(self, &provider)?;
                    let crate::ai::AiConnection { api_key, api_base } =
                        crate::ai::resolve_connection_from_runtime(&provider, None, self)?;
                    let model = crate::ai::resolve_embeddings_model(&provider, &kv_getter);
                    let transport = crate::runtime::ai::transport::AiTransport::from_runtime(self);
                    let request = crate::ai::OpenAiEmbeddingRequest {
                        api_key,
                        model,
                        inputs: vec![query_text.clone()],
                        dimensions: None,
                        api_base,
                    };
                    let response = crate::runtime::ai::block_on_ai(async move {
                        crate::ai::openai_embeddings_async(&transport, request).await
                    })
                    .and_then(|result| result)?;
                    response.embeddings.into_iter().next().ok_or_else(|| {
                        RedDBError::Query("embedding API returned no vectors".to_string())
                    })?
                } else {
                    vector.clone()
                };
                // Issue #119: route through AuthorizedSearch so the
                // candidate set is gated by `EffectiveScope.visible_collections`
                // before any similarity score is computed.
                let scope = self.ai_scope();
                let results =
                    if super::statement_frame::ReadFrame::visible_collections(&scope).is_some() {
                        crate::runtime::authorized_search::AuthorizedSearch::execute_similar(
                            self,
                            &scope,
                            collection,
                            &search_vector,
                            *limit,
                            *min_score,
                        )?
                    } else {
                        // Embedded / no-auth caller: keep legacy behaviour.
                        self.search_similar(collection, &search_vector, *limit, *min_score)?
                    };
                let mut result =
                    UnifiedResult::with_columns(vec!["entity_id".into(), "score".into()]);
                for sr in &results {
                    let mut record = UnifiedRecord::new();
                    record.set("entity_id", Value::UnsignedInteger(sr.entity_id.raw()));
                    record.set("score", Value::Float(sr.score as f64));
                    result.push(record);
                }
                Ok(RuntimeQueryResult {
                    query: raw_query.to_string(),
                    mode: QueryMode::Sql,
                    statement: "search_similar",
                    engine: "runtime-search",
                    result,
                    affected_rows: 0,
                    statement_type: "select",
                    bookmark: None,
                    notice: None,
                })
            }
            SearchCommand::Text {
                query,
                collection,
                limit,
                fuzzy,
                limit_param,
            } => {
                if limit_param.is_some() {
                    return Err(RedDBError::Query(
                        "SEARCH TEXT LIMIT $N parameter was not bound before execution".to_string(),
                    ));
                }
                let collections = collection.as_ref().map(|c| vec![c.clone()]);
                // Issue #119: gate the candidate set by visible_collections.
                let scope = self.ai_scope();
                let res =
                    if super::statement_frame::ReadFrame::visible_collections(&scope).is_some() {
                        crate::runtime::authorized_search::AuthorizedSearch::execute_text(
                            self,
                            &scope,
                            query.clone(),
                            collections,
                            None,
                            None,
                            None,
                            Some(*limit),
                            *fuzzy,
                        )?
                    } else {
                        self.search_text(
                            query.clone(),
                            collections,
                            None,
                            None,
                            None,
                            Some(*limit),
                            *fuzzy,
                        )?
                    };
                let mut result =
                    UnifiedResult::with_columns(vec!["entity_id".into(), "score".into()]);
                for item in &res.matches {
                    let mut record = UnifiedRecord::new();
                    record.set("entity_id", Value::UnsignedInteger(item.entity.id.raw()));
                    record.set("score", Value::Float(item.score as f64));
                    result.push(record);
                }
                Ok(RuntimeQueryResult {
                    query: raw_query.to_string(),
                    mode: QueryMode::Sql,
                    statement: "search_text",
                    engine: "runtime-search",
                    result,
                    affected_rows: 0,
                    statement_type: "select",
                    bookmark: None,
                    notice: None,
                })
            }
            SearchCommand::Hybrid {
                vector,
                query,
                collection,
                limit,
                limit_param,
            } => {
                if limit_param.is_some() {
                    return Err(RedDBError::Query(
                        "SEARCH HYBRID LIMIT $N parameter was not bound before execution"
                            .to_string(),
                    ));
                }
                let res = self.search_hybrid(
                    vector.clone(),
                    query.clone(),
                    Some(*limit),
                    Some(vec![collection.clone()]),
                    None,
                    None,
                    None,
                    Vec::new(),
                    None,
                    None,
                    Some(*limit),
                )?;
                let mut result =
                    UnifiedResult::with_columns(vec!["entity_id".into(), "score".into()]);
                for item in &res.matches {
                    let mut record = UnifiedRecord::new();
                    record.set("entity_id", Value::UnsignedInteger(item.entity.id.raw()));
                    record.set("score", Value::Float(item.score as f64));
                    result.push(record);
                }
                Ok(RuntimeQueryResult {
                    query: raw_query.to_string(),
                    mode: QueryMode::Sql,
                    statement: "search_hybrid",
                    engine: "runtime-search",
                    result,
                    affected_rows: 0,
                    statement_type: "select",
                    bookmark: None,
                    notice: None,
                })
            }
            SearchCommand::Multimodal {
                query,
                collection,
                limit,
                limit_param,
            } => {
                if limit_param.is_some() {
                    return Err(RedDBError::Query(
                        "SEARCH MULTIMODAL LIMIT $N parameter was not bound before execution"
                            .to_string(),
                    ));
                }
                let collections = collection.as_ref().map(|c| vec![c.clone()]);
                let res =
                    self.search_multimodal(query.clone(), collections, None, None, Some(*limit))?;
                let mut result =
                    UnifiedResult::with_columns(vec!["entity_id".into(), "score".into()]);
                for item in &res.matches {
                    let mut record = UnifiedRecord::new();
                    record.set("entity_id", Value::UnsignedInteger(item.entity.id.raw()));
                    record.set("score", Value::Float(item.score as f64));
                    result.push(record);
                }
                Ok(RuntimeQueryResult {
                    query: raw_query.to_string(),
                    mode: QueryMode::Sql,
                    statement: "search_multimodal",
                    engine: "runtime-search",
                    result,
                    affected_rows: 0,
                    statement_type: "select",
                    bookmark: None,
                    notice: None,
                })
            }
            SearchCommand::Index {
                index,
                value,
                collection,
                limit,
                exact,
                limit_param,
            } => {
                if limit_param.is_some() {
                    return Err(RedDBError::Query(
                        "SEARCH INDEX LIMIT $N parameter was not bound before execution"
                            .to_string(),
                    ));
                }
                let collections = collection.as_ref().map(|c| vec![c.clone()]);
                let res = self.search_index(
                    index.clone(),
                    value.clone(),
                    *exact,
                    collections,
                    None,
                    None,
                    Some(*limit),
                )?;
                let mut result =
                    UnifiedResult::with_columns(vec!["entity_id".into(), "score".into()]);
                for item in &res.matches {
                    let mut record = UnifiedRecord::new();
                    record.set("entity_id", Value::UnsignedInteger(item.entity.id.raw()));
                    record.set("score", Value::Float(item.score as f64));
                    result.push(record);
                }
                Ok(RuntimeQueryResult {
                    query: raw_query.to_string(),
                    mode: QueryMode::Sql,
                    statement: "search_index",
                    engine: "runtime-search",
                    result,
                    affected_rows: 0,
                    statement_type: "select",
                    bookmark: None,
                    notice: None,
                })
            }
            SearchCommand::Context {
                query,
                field,
                collection,
                limit,
                depth,
                limit_param,
            } => {
                if limit_param.is_some() {
                    return Err(RedDBError::Query(
                        "SEARCH CONTEXT LIMIT $N parameter was not bound before execution"
                            .to_string(),
                    ));
                }
                use crate::application::SearchContextInput;
                // Issue #119: route through AuthorizedSearch so the
                // candidate set + every expansion bucket is bounded by
                // `EffectiveScope.visible_collections`.
                let input = SearchContextInput {
                    query: query.clone(),
                    field: field.clone(),
                    vector: None,
                    collections: collection.as_ref().map(|c| vec![c.clone()]),
                    graph_depth: Some(*depth),
                    graph_max_edges: None,
                    max_cross_refs: None,
                    follow_cross_refs: None,
                    expand_graph: None,
                    global_scan: None,
                    reindex: None,
                    limit: Some(*limit),
                    min_score: None,
                };
                let scope = self.ai_scope();
                let res =
                    if super::statement_frame::ReadFrame::visible_collections(&scope).is_some() {
                        crate::runtime::authorized_search::AuthorizedSearch::execute_context(
                            self, &scope, input,
                        )?
                    } else {
                        self.search_context(input)?
                    };
                let mut result = UnifiedResult::with_columns(vec![
                    "entity_id".into(),
                    "collection".into(),
                    "score".into(),
                    "discovery".into(),
                    "kind".into(),
                ]);
                let all_entities = res
                    .tables
                    .iter()
                    .map(|e| (e, "table"))
                    .chain(res.graph.nodes.iter().map(|e| (e, "graph_node")))
                    .chain(res.graph.edges.iter().map(|e| (e, "graph_edge")))
                    .chain(res.vectors.iter().map(|e| (e, "vector")))
                    .chain(res.documents.iter().map(|e| (e, "document")))
                    .chain(res.key_values.iter().map(|e| (e, "kv")));
                for (entity, kind) in all_entities {
                    let mut record = UnifiedRecord::new();
                    record.set("entity_id", Value::UnsignedInteger(entity.entity.id.raw()));
                    record.set("collection", Value::text(entity.collection.clone()));
                    record.set("score", Value::Float(entity.score as f64));
                    record.set("discovery", Value::text(format!("{:?}", entity.discovery)));
                    record.set("kind", Value::text(kind.to_string()));
                    result.push(record);
                }
                Ok(RuntimeQueryResult {
                    query: raw_query.to_string(),
                    mode: QueryMode::Sql,
                    statement: "search_context",
                    engine: "runtime-context",
                    result,
                    affected_rows: 0,
                    statement_type: "select",
                    bookmark: None,
                    notice: None,
                })
            }
            SearchCommand::SpatialRadius {
                center_lat,
                center_lon,
                radius_km,
                collection,
                column,
                limit,
                limit_param,
            } => {
                if limit_param.is_some() {
                    return Err(RedDBError::Query(
                        "SEARCH SPATIAL RADIUS LIMIT $N parameter was not bound before execution"
                            .to_string(),
                    ));
                }
                use crate::geo::haversine_km;
                // When the geo column carries an H3 index, gather candidates
                // from a covering kRing over the disk B-tree cell ids; the
                // ring is a provable superset of the in-radius rows, so the
                // haversine post-filter below yields byte-identical results
                // to the full scan. Without an H3 index, scan every row
                // exactly as before (PRD #1574 slice 3).
                let h3_candidates = self.h3_radius_candidate_ids(
                    collection,
                    column,
                    *center_lat,
                    *center_lon,
                    *radius_km,
                );
                let db = self.inner.db.snapshot();
                let store = db.store();
                let geo_region = h3_candidates.is_none().then(|| {
                    crate::storage::geo_envelope::GeoQueryRegion::from_radius_km(
                        *center_lat,
                        *center_lon,
                        *radius_km,
                    )
                });
                let entities = scan_collection_with_geo_fallback(
                    &db,
                    &store,
                    collection,
                    column,
                    &h3_candidates,
                    geo_region.flatten(),
                );

                let mut hits: Vec<(u64, f64)> = Vec::new();
                let mut geo_values_seen = 0usize;
                for entity in &entities {
                    if let Some((lat, lon)) =
                        self.extract_spatial_column(entity, collection, column)
                    {
                        geo_values_seen += 1;
                        let dist = haversine_km(*center_lat, *center_lon, lat, lon);
                        if dist <= *radius_km {
                            hits.push((entity.id.raw(), dist));
                        }
                    }
                }
                partial_top_k(&mut hits, *limit, compare_spatial_hits);

                let mut result =
                    UnifiedResult::with_columns(vec!["entity_id".into(), "distance_km".into()]);
                for (id, dist) in &hits {
                    let mut record = UnifiedRecord::new();
                    record.set("entity_id", Value::UnsignedInteger(*id));
                    record.set("distance_km", Value::Float(*dist));
                    result.push(record);
                }
                let notice = self.spatial_zero_geo_notice(
                    collection,
                    column,
                    &entities,
                    geo_values_seen,
                    result.records.is_empty(),
                );
                Ok(RuntimeQueryResult {
                    query: raw_query.to_string(),
                    mode: QueryMode::Sql,
                    statement: "search_spatial_radius",
                    engine: "runtime-spatial",
                    result,
                    affected_rows: 0,
                    statement_type: "select",
                    bookmark: None,
                    notice,
                })
            }
            SearchCommand::SpatialBbox {
                min_lat,
                min_lon,
                max_lat,
                max_lon,
                collection,
                column,
                limit,
                limit_param,
            } => {
                if limit_param.is_some() {
                    return Err(RedDBError::Query(
                        "SEARCH SPATIAL BBOX LIMIT $N parameter was not bound before execution"
                            .to_string(),
                    ));
                }
                // Cover the bbox with a kRing big enough to enclose its
                // farthest corner from the centre, scan those cells off the
                // H3 disk index, then apply the exact bbox filter. The ring
                // is a superset of the box, so results match the full scan.
                let h3_candidates = self.h3_bbox_candidate_ids(
                    collection, column, *min_lat, *min_lon, *max_lat, *max_lon,
                );
                let db = self.inner.db.snapshot();
                let store = db.store();
                let geo_region = h3_candidates.is_none().then(|| {
                    crate::storage::geo_envelope::GeoQueryRegion::from_bbox(
                        *min_lat, *min_lon, *max_lat, *max_lon,
                    )
                });
                let entities = scan_collection_with_geo_fallback(
                    &db,
                    &store,
                    collection,
                    column,
                    &h3_candidates,
                    geo_region.flatten(),
                );

                let mut result = UnifiedResult::with_columns(vec!["entity_id".into()]);
                let mut count = 0;
                let mut geo_values_seen = 0usize;
                for entity in entities_by_id(&entities) {
                    if count >= *limit {
                        break;
                    }
                    if let Some((lat, lon)) =
                        self.extract_spatial_column(entity, collection, column)
                    {
                        geo_values_seen += 1;
                        if lat >= *min_lat && lat <= *max_lat && lon >= *min_lon && lon <= *max_lon
                        {
                            let mut record = UnifiedRecord::new();
                            record.set("entity_id", Value::UnsignedInteger(entity.id.raw()));
                            result.push(record);
                            count += 1;
                        }
                    }
                }
                let notice = self.spatial_zero_geo_notice(
                    collection,
                    column,
                    &entities,
                    geo_values_seen,
                    result.records.is_empty(),
                );
                Ok(RuntimeQueryResult {
                    query: raw_query.to_string(),
                    mode: QueryMode::Sql,
                    statement: "search_spatial_bbox",
                    engine: "runtime-spatial",
                    result,
                    affected_rows: 0,
                    statement_type: "select",
                    bookmark: None,
                    notice,
                })
            }
            SearchCommand::SpatialWithinPolygon {
                vertices,
                collection,
                column,
                limit,
                limit_param,
            } => {
                if limit_param.is_some() {
                    return Err(RedDBError::Query(
                        "SEARCH SPATIAL WITHIN POLYGON LIMIT $N parameter was not bound before execution"
                            .to_string(),
                    ));
                }
                let h3_candidates = self.h3_polygon_candidate_ids(collection, column, vertices);
                let db = self.inner.db.snapshot();
                let store = db.store();
                let geo_region = h3_candidates
                    .is_none()
                    .then(|| crate::storage::geo_envelope::GeoQueryRegion::from_polygon(vertices));
                let entities = scan_collection_with_geo_fallback(
                    &db,
                    &store,
                    collection,
                    column,
                    &h3_candidates,
                    geo_region.flatten(),
                );

                let mut result = UnifiedResult::with_columns(vec!["entity_id".into()]);
                let mut count = 0;
                for entity in entities_by_id(&entities) {
                    if count >= *limit {
                        break;
                    }
                    if let Some((lat, lon)) =
                        self.extract_spatial_column(entity, collection, column)
                    {
                        if crate::geo::point_in_polygon_even_odd(lat, lon, vertices) {
                            let mut record = UnifiedRecord::new();
                            record.set("entity_id", Value::UnsignedInteger(entity.id.raw()));
                            result.push(record);
                            count += 1;
                        }
                    }
                }
                Ok(RuntimeQueryResult {
                    query: raw_query.to_string(),
                    mode: QueryMode::Sql,
                    statement: "search_spatial_within_polygon",
                    engine: "runtime-spatial",
                    result,
                    affected_rows: 0,
                    statement_type: "select",
                    bookmark: None,
                    notice: None,
                })
            }
            SearchCommand::SpatialNearest {
                lat,
                lon,
                k,
                collection,
                column,
                k_param,
            } => {
                if k_param.is_some() {
                    return Err(RedDBError::Query(
                        "SEARCH SPATIAL NEAREST K $N parameter was not bound before execution"
                            .to_string(),
                    ));
                }
                use crate::geo::haversine_km;
                // Expand rings outward off the H3 disk index until the K-th
                // nearest candidate is provably closer than any unscanned
                // cell, then post-filter exactly as the full scan does. When
                // no H3 index covers the column (or the cover can't be
                // proven within the ring cap), fall back to the full scan so
                // results stay byte-identical (PRD #1574 slice 3).
                let h3_candidates =
                    self.h3_nearest_candidate_ids(collection, column, *lat, *lon, *k);
                let store = self.inner.db.snapshot().store();
                let entities = scan_collection_with_candidates(&store, collection, &h3_candidates);

                let mut hits: Vec<(u64, f64)> = Vec::new();
                let mut geo_values_seen = 0usize;
                for entity in &entities {
                    if let Some((elat, elon)) =
                        self.extract_spatial_column(entity, collection, column)
                    {
                        geo_values_seen += 1;
                        let dist = haversine_km(*lat, *lon, elat, elon);
                        hits.push((entity.id.raw(), dist));
                    }
                }
                partial_top_k(&mut hits, *k, compare_spatial_hits);

                let mut result =
                    UnifiedResult::with_columns(vec!["entity_id".into(), "distance_km".into()]);
                for (id, dist) in &hits {
                    let mut record = UnifiedRecord::new();
                    record.set("entity_id", Value::UnsignedInteger(*id));
                    record.set("distance_km", Value::Float(*dist));
                    result.push(record);
                }
                let notice = self.spatial_zero_geo_notice(
                    collection,
                    column,
                    &entities,
                    geo_values_seen,
                    result.records.is_empty(),
                );
                Ok(RuntimeQueryResult {
                    query: raw_query.to_string(),
                    mode: QueryMode::Sql,
                    statement: "search_spatial_nearest",
                    engine: "runtime-spatial",
                    result,
                    affected_rows: 0,
                    statement_type: "select",
                    bookmark: None,
                    notice,
                })
            }
        }
    }
}

/// Ascending distance, with an incomputable (NaN) distance after every real one.
fn compare_distance_km(left: f64, right: f64) -> Ordering {
    left.is_nan()
        .cmp(&right.is_nan())
        .then_with(|| left.total_cmp(&right))
}

/// Order of `(entity_id, distance_km)` hits: distance, then entity id. The id
/// decides ties because the full scan and the H3 route read rows in different
/// orders, and a tie at the `K` or `LIMIT` edge decides which row is returned.
fn compare_spatial_hits(left: &(u64, f64), right: &(u64, f64)) -> Ordering {
    compare_distance_km(left.1, right.1).then_with(|| left.0.cmp(&right.0))
}

/// Entities in ascending id order, for spatial commands without a distance.
/// Scan order is not usable: a writable segment iterates a hash map, so a
/// `LIMIT` over it would keep a different set of rows on each route.
fn entities_by_id(entities: &[UnifiedEntity]) -> Vec<&UnifiedEntity> {
    let mut ordered: Vec<&UnifiedEntity> = entities.iter().collect();
    ordered.sort_by_cached_key(|entity| entity.id.raw());
    ordered
}

/// Keep the top `k` items under `cmp` without a full sort when it pays off.
/// Output is **bit-identical** to `items.sort_by(cmp); items.truncate(k)` for
/// any input: the small-`n` branch is exactly that stable sort, and the
/// quickselect branch appends the original index as the final tie-break so the
/// unstable partition/sort reproduces the stable sort's first `k` elements,
/// preserving `cmp`'s own tie-breaks and NaN/None handling. Mirrors
/// `join_filter::ordering::top_k_records_by_order_by_with_db`.
fn partial_top_k<T: Clone>(items: &mut Vec<T>, k: usize, cmp: impl Fn(&T, &T) -> Ordering) {
    let n = items.len();
    if k == 0 {
        items.clear();
        return;
    }
    if n <= k.saturating_mul(2) {
        items.sort_by(|a, b| cmp(a, b));
        items.truncate(k);
        return;
    }
    let mut idxs: Vec<usize> = (0..n).collect();
    idxs.select_nth_unstable_by(k - 1, |&a, &b| {
        cmp(&items[a], &items[b]).then_with(|| a.cmp(&b))
    });
    idxs.truncate(k);
    idxs.sort_by(|&a, &b| cmp(&items[a], &items[b]).then_with(|| a.cmp(&b)));
    let orig = std::mem::take(items);
    *items = idxs.into_iter().map(|i| orig[i].clone()).collect();
}

fn apply_graph_order_and_limit(
    result: &mut UnifiedResult,
    statement: &str,
    order_by: Option<&GraphCommandOrderBy>,
    limit: Option<usize>,
) -> RedDBResult<()> {
    if let Some(order) = order_by {
        let column = graph_order_metric_column(statement, &order.metric)?;
        let columns = result.columns.clone();
        let cmp = |left: &UnifiedRecord, right: &UnifiedRecord| {
            let cmp = compare_graph_values(left.get(column), right.get(column));
            let cmp = if order.ascending { cmp } else { cmp.reverse() };
            if cmp == Ordering::Equal {
                compare_graph_rows(left, right, &columns)
            } else {
                cmp
            }
        };
        // Top-k only when ORDER BY is paired with a LIMIT; otherwise full sort.
        match limit {
            Some(limit) => partial_top_k(&mut result.records, limit, cmp),
            None => result.records.sort_by(|left, right| cmp(left, right)),
        }
    } else if let Some(limit) = limit {
        result.records.truncate(limit);
    }
    Ok(())
}

fn graph_order_metric_column(statement: &str, metric: &str) -> RedDBResult<&'static str> {
    let metric = metric.to_ascii_lowercase();
    match (statement, metric.as_str()) {
        ("graph_centrality", "score" | "centrality_score") => Ok("score"),
        ("graph_community", "size" | "community_size") => Ok("size"),
        ("graph_components", "size" | "component_size") => Ok("size"),
        ("graph_shortest_path", "hop_count" | "total_weight" | "nodes_visited") => {
            Ok(match metric.as_str() {
                "total_weight" => "total_weight",
                "nodes_visited" => "nodes_visited",
                _ => "hop_count",
            })
        }
        _ => Err(RedDBError::Query(format!(
            "unsupported ORDER BY metric '{metric}' for GRAPH {}",
            statement.trim_start_matches("graph_")
        ))),
    }
}

fn compare_graph_rows(left: &UnifiedRecord, right: &UnifiedRecord, columns: &[String]) -> Ordering {
    for column in columns {
        let cmp = compare_graph_values(left.get(column), right.get(column));
        if cmp != Ordering::Equal {
            return cmp;
        }
    }
    Ordering::Equal
}

fn compare_graph_values(left: Option<&Value>, right: Option<&Value>) -> Ordering {
    match (left, right) {
        (None, None) => Ordering::Equal,
        (None, Some(_)) => Ordering::Less,
        (Some(_), None) => Ordering::Greater,
        (Some(Value::Null), Some(Value::Null)) => Ordering::Equal,
        (Some(Value::Null), Some(_)) => Ordering::Less,
        (Some(_), Some(Value::Null)) => Ordering::Greater,
        (Some(Value::Integer(left)), Some(Value::Integer(right))) => left.cmp(right),
        (Some(Value::UnsignedInteger(left)), Some(Value::UnsignedInteger(right))) => {
            left.cmp(right)
        }
        (Some(Value::Float(left)), Some(Value::Float(right))) => {
            left.partial_cmp(right).unwrap_or(Ordering::Equal)
        }
        (Some(Value::Integer(left)), Some(Value::Float(right))) => {
            (*left as f64).partial_cmp(right).unwrap_or(Ordering::Equal)
        }
        (Some(Value::Float(left)), Some(Value::Integer(right))) => left
            .partial_cmp(&(*right as f64))
            .unwrap_or(Ordering::Equal),
        (Some(Value::UnsignedInteger(left)), Some(Value::Float(right))) => {
            (*left as f64).partial_cmp(right).unwrap_or(Ordering::Equal)
        }
        (Some(Value::Float(left)), Some(Value::UnsignedInteger(right))) => left
            .partial_cmp(&(*right as f64))
            .unwrap_or(Ordering::Equal),
        (Some(Value::Integer(left)), Some(Value::UnsignedInteger(right))) => {
            (*left as i128).cmp(&(*right as i128))
        }
        (Some(Value::UnsignedInteger(left)), Some(Value::Integer(right))) => {
            (*left as i128).cmp(&(*right as i128))
        }
        (Some(Value::Timestamp(left)), Some(Value::Timestamp(right))) => left.cmp(right),
        (Some(Value::Text(left)), Some(Value::Text(right))) => left.cmp(right),
        (Some(Value::Boolean(left)), Some(Value::Boolean(right))) => left.cmp(right),
        (Some(left), Some(right)) => format!("{left:?}").cmp(&format!("{right:?}")),
    }
}

// =============================================================================
// Conversion helpers for string -> enum
// =============================================================================

fn parse_direction(s: &str) -> RedDBResult<RuntimeGraphDirection> {
    match s.to_lowercase().as_str() {
        "outgoing" | "out" => Ok(RuntimeGraphDirection::Outgoing),
        "incoming" | "in" => Ok(RuntimeGraphDirection::Incoming),
        "both" | "any" => Ok(RuntimeGraphDirection::Both),
        _ => Err(RedDBError::Query(format!(
            "unknown direction: '{s}', expected outgoing|incoming|both"
        ))),
    }
}

fn parse_path_algorithm(s: &str) -> RedDBResult<RuntimeGraphPathAlgorithm> {
    match s.to_lowercase().as_str() {
        "bfs" => Ok(RuntimeGraphPathAlgorithm::Bfs),
        "dijkstra" => Ok(RuntimeGraphPathAlgorithm::Dijkstra),
        "astar" | "a*" => Ok(RuntimeGraphPathAlgorithm::AStar),
        "bellman_ford" | "bellmanford" => Ok(RuntimeGraphPathAlgorithm::BellmanFord),
        _ => Err(RedDBError::Query(format!(
            "unknown path algorithm: '{s}', expected bfs|bidirectional_bfs|dijkstra|astar|bellman_ford"
        ))),
    }
}

fn parse_traversal_strategy(s: &str) -> RedDBResult<RuntimeGraphTraversalStrategy> {
    match s.to_lowercase().as_str() {
        "bfs" => Ok(RuntimeGraphTraversalStrategy::Bfs),
        "dfs" => Ok(RuntimeGraphTraversalStrategy::Dfs),
        _ => Err(RedDBError::Query(format!(
            "unknown traversal strategy: '{s}', expected bfs|dfs"
        ))),
    }
}

fn parse_centrality_algorithm(s: &str) -> RedDBResult<RuntimeGraphCentralityAlgorithm> {
    match s.to_lowercase().as_str() {
        "degree" => Ok(RuntimeGraphCentralityAlgorithm::Degree),
        "closeness" => Ok(RuntimeGraphCentralityAlgorithm::Closeness),
        "betweenness" => Ok(RuntimeGraphCentralityAlgorithm::Betweenness),
        "eigenvector" => Ok(RuntimeGraphCentralityAlgorithm::Eigenvector),
        "pagerank" | "page_rank" => Ok(RuntimeGraphCentralityAlgorithm::PageRank),
        _ => Err(RedDBError::Query(format!(
            "unknown centrality algorithm: '{s}', expected degree|closeness|betweenness|eigenvector|pagerank"
        ))),
    }
}

fn parse_community_algorithm(s: &str) -> RedDBResult<RuntimeGraphCommunityAlgorithm> {
    match s.to_lowercase().as_str() {
        "label_propagation" | "labelpropagation" => {
            Ok(RuntimeGraphCommunityAlgorithm::LabelPropagation)
        }
        "louvain" => Ok(RuntimeGraphCommunityAlgorithm::Louvain),
        _ => Err(RedDBError::Query(format!(
            "unknown community algorithm: '{s}', expected label_propagation|louvain"
        ))),
    }
}

fn parse_components_mode(s: &str) -> RedDBResult<RuntimeGraphComponentsMode> {
    match s.to_lowercase().as_str() {
        "connected" => Ok(RuntimeGraphComponentsMode::Connected),
        "weak" | "weakly_connected" => Ok(RuntimeGraphComponentsMode::Weak),
        "strong" | "strongly_connected" => Ok(RuntimeGraphComponentsMode::Strong),
        _ => Err(RedDBError::Query(format!(
            "unknown components mode: '{s}', expected connected|weak|strong"
        ))),
    }
}

/// Extract (latitude, longitude) from an entity.
///
/// Looks for GeoPoint values in the entity data (row columns or node properties)
/// or dedicated lat/lon fields. Returns degrees.
fn extract_geo_from_entity(entity: &UnifiedEntity) -> Option<(f64, f64)> {
    match &entity.data {
        EntityData::Row(row) => {
            if let Some(ref named) = row.named {
                for value in named.values() {
                    if let Some(point) = crate::geo::recognize_geo_value(value) {
                        return Some(point);
                    }
                }
                if let Some(point) = crate::geo::recognize_geo_fields(|key| named.get(key)) {
                    return Some(point);
                }
            }
            for value in &row.columns {
                if let Some(point) = crate::geo::recognize_geo_value(value) {
                    return Some(point);
                }
            }
            None
        }
        EntityData::Node(node) => {
            for value in node.properties.values() {
                if let Some(point) = crate::geo::recognize_geo_value(value) {
                    return Some(point);
                }
            }
            crate::geo::recognize_geo_fields(|key| node.properties.get(key))
        }
        _ => None,
    }
}

fn index_fields_from_entity(entity: &UnifiedEntity) -> Vec<(String, Value)> {
    match &entity.data {
        EntityData::Row(row) => row
            .iter_fields()
            .map(|(field, value)| (field.to_string(), value.clone()))
            .collect(),
        EntityData::Node(node) => node
            .properties
            .iter()
            .map(|(field, value)| (field.clone(), value.clone()))
            .collect(),
        EntityData::Edge(edge) => edge
            .properties
            .iter()
            .map(|(field, value)| (field.clone(), value.clone()))
            .collect(),
        EntityData::TimeSeries(ts) => ts
            .fields
            .iter()
            .map(|(field, value)| (field.clone(), value.clone()))
            .collect(),
        _ => Vec::new(),
    }
}

/// Collect the entities a spatial post-filter runs over. With an H3 cover
/// (`Some`), the collection scan is restricted to the candidate entity ids
/// while preserving `query_all` order, so the downstream stable sort and
/// early-LIMIT behaviour stay byte-identical to the full scan. Without a
/// cover (`None`), every visible entity across both resident segments and
/// paged B-tree backing is scanned in ascending `EntityId` order (`B-52`,
/// PRD #1574 slice 3).
fn scan_collection_with_candidates(
    store: &std::sync::Arc<crate::storage::unified::store::UnifiedStore>,
    collection: &str,
    candidates: &Option<std::collections::HashSet<u64>>,
) -> Vec<UnifiedEntity> {
    let Some(manager) = store.get_collection(collection) else {
        return Vec::new();
    };
    let snapshot = crate::runtime::impl_core::capture_current_snapshot();
    if let Some(ids) = candidates {
        if ids.is_empty() {
            return Vec::new();
        }
        // For selective H3 covers, fetch sorted candidate IDs directly across
        // both resident overlay and paged B-tree backing in ascending EntityId
        // order instead of scanning the full collection.
        if ids.len().saturating_mul(4) < manager.count() {
            let mut sorted_ids: Vec<u64> = ids.iter().copied().collect();
            sorted_ids.sort_unstable();
            let mut out = Vec::with_capacity(sorted_ids.len());
            for raw_id in sorted_ids {
                if let Ok(Some(entity)) = manager.try_get(EntityId::new(raw_id), usize::MAX) {
                    if crate::storage::unified::SegmentManager::scan_entity_visible(
                        snapshot.as_ref(),
                        &entity,
                    ) {
                        out.push(entity);
                    }
                }
            }
            return out;
        }
        if !manager.has_backing() {
            return manager.scan(snapshot.as_ref(), |e| ids.contains(&e.id.raw()));
        }
        let mut out = Vec::new();
        let _ = manager.try_for_each_entity(usize::MAX, |entity| {
            if ids.contains(&entity.id.raw())
                && crate::storage::unified::SegmentManager::scan_entity_visible(
                    snapshot.as_ref(),
                    entity,
                )
            {
                out.push(entity.clone());
            }
            true
        });
        return out;
    }

    if !manager.has_backing() {
        return manager.scan(snapshot.as_ref(), |_| true);
    }
    let mut out = Vec::new();
    let _ = manager.try_for_each_entity(usize::MAX, |entity| {
        if crate::storage::unified::SegmentManager::scan_entity_visible(snapshot.as_ref(), entity) {
            out.push(entity.clone());
        }
        true
    });
    out
}

/// Current postings and page envelopes cannot prove the absence of an
/// older visible version. Also check for writes since an autocommit frame
/// captured its snapshot, including those racing candidate collection.
pub(crate) fn spatial_snapshot_requires_scan(collection: &str) -> bool {
    super::impl_core::capture_current_snapshot().is_some_and(|ctx| {
        super::dml_target_scan::snapshot_requires_index_fallback_for(&ctx, collection)
            || ctx
                .manager
                .real_writer_of_began_after(&ctx.snapshot, collection)
    })
}

/// Like [`scan_collection_with_candidates`], falling back to the Lazy 32-Byte
/// 8-Sided Convex Geo Page-Envelope cache on paged `CollectionModel::Document`
/// collections when no H3 secondary index is registered (`candidates.is_none()`).
fn scan_collection_with_geo_fallback(
    db: &crate::storage::unified::RedDB,
    store: &std::sync::Arc<crate::storage::unified::store::UnifiedStore>,
    collection: &str,
    column: &str,
    candidates: &Option<std::collections::HashSet<u64>>,
    region: Option<crate::storage::geo_envelope::GeoQueryRegion>,
) -> Vec<UnifiedEntity> {
    if candidates.is_none() && !spatial_snapshot_requires_scan(collection) {
        if let (Some(region), Some(manager)) = (region, store.get_collection(collection)) {
            let snapshot = crate::runtime::impl_core::capture_current_snapshot();
            let mut out = Vec::new();
            if let Ok(crate::storage::doc_bitmap_cache::DocBitmapScanOutcome::Handled) =
                crate::storage::doc_bitmap_cache::try_scan_document_collection_with_geo_region(
                    db,
                    &manager,
                    collection,
                    column,
                    region,
                    snapshot.as_ref(),
                    usize::MAX,
                    true,
                    |entity| {
                        out.push(entity.clone());
                        true
                    },
                )
            {
                if !spatial_snapshot_requires_scan(collection) {
                    return out;
                }
            }
        }
    }
    scan_collection_with_candidates(store, collection, candidates)
}

/// Cells covering a disk of `radius_km` around `(lat, lon)` at `resolution`.
///
/// Sizes the kRing as `ceil(radius_km / edge_km) + 1`: one grid step spans
/// at least one edge length, so the division over-estimates the ring count,
/// and the extra ring is the boundary margin that prevents the geohash-style
/// edge miss. Returns an empty vec — signalling the caller to fall back to
/// the full scan — for an un-encodable coordinate or a cover so large it
/// would be cheaper to scan the collection than to enumerate the cells.
pub(crate) fn h3_cover_cells(lat: f64, lon: f64, radius_km: f64, resolution: u8) -> Vec<u64> {
    let cell = crate::geo::h3::lat_lng_to_cell(lat, lon, resolution);
    if cell == 0 {
        return Vec::new();
    }
    // The cover is capped so a large radius over a fine resolution cannot blow
    // up into hundreds of millions of cells; beyond it the full scan is cheaper.
    let Some(k) = crate::geo::h3::radius_cover_ring(radius_km, resolution) else {
        return Vec::new();
    };
    crate::geo::h3::grid_disk(cell, k)
}

impl RedDBRuntime {
    fn extract_spatial_column(
        &self,
        entity: &UnifiedEntity,
        collection: &str,
        column: &str,
    ) -> Option<(f64, f64)> {
        let fields = index_fields_from_entity(entity);
        if let Some(value) = self
            .inner
            .index_store
            .resolve_index_field_value(&fields, column)
        {
            return crate::geo::recognize_geo_value(&value);
        }

        let is_document_collection = self
            .inner
            .db
            .snapshot()
            .collection_contract(collection)
            .is_some_and(|contract| {
                contract.declared_model == crate::catalog::CollectionModel::Document
            });
        if is_document_collection {
            return None;
        }

        match entity.data {
            EntityData::Row(_) | EntityData::Node(_) => extract_geo_from_entity(entity),
            _ => None,
        }
    }

    fn spatial_zero_geo_notice(
        &self,
        collection: &str,
        column: &str,
        scanned_entities: &[UnifiedEntity],
        geo_values_seen: usize,
        result_is_empty: bool,
    ) -> Option<String> {
        if !result_is_empty || geo_values_seen > 0 {
            return None;
        }
        let (entity_count, geo_count) = if scanned_entities.is_empty() {
            let store = self.inner.db.snapshot().store();
            let entities = scan_collection_with_candidates(&store, collection, &None);
            let geo_count = entities
                .iter()
                .filter(|entity| {
                    self.extract_spatial_column(entity, collection, column)
                        .is_some()
                })
                .count();
            (entities.len(), geo_count)
        } else {
            (scanned_entities.len(), geo_values_seen)
        };
        if entity_count == 0 || geo_count > 0 {
            return None;
        }
        Some(format!(
            "no entity in '{}' has an indexable geo value in column '{}' (expected {}).",
            collection,
            column,
            crate::geo::RECOGNIZED_GEO_SHAPES
        ))
    }

    /// Resolution of the H3 index registered on `(collection, column)`, if
    /// the column is covered by one. `None` for any other (or no) index.
    fn h3_index_resolution(&self, collection: &str, column: &str) -> Option<u8> {
        if spatial_snapshot_requires_scan(collection)
            || !self
                .inner
                .index_store
                .collection_indexes_queryable(collection)
        {
            return None;
        }
        match self
            .inner
            .index_store
            .find_index_for_column(collection, column)?
            .method
        {
            super::index_store::IndexMethodKind::H3 { resolution } => Some(resolution),
            _ => None,
        }
    }

    /// Reuse an already-maintained `IndexMethodKind::H3` secondary index for
    /// positive spatial `Filter` predicates (`GEO_WITHIN` / `GEO_DISTANCE` /
    /// `HAVERSINE`, including `AND` and `OR`) without re-encoding coordinates.
    /// Returns sorted, deduplicated candidate `EntityId`s when an existing H3
    /// index covers the predicate.
    pub(crate) fn existing_h3_filter_candidate_ids(
        &self,
        table_name: &str,
        table_alias: &str,
        filter: &reddb_rql::ast::Filter,
    ) -> Option<Vec<EntityId>> {
        use reddb_rql::ast::{CompareOp, Expr, FieldRef, Filter};

        fn literal_f64(expr: &Expr) -> Option<f64> {
            match expr {
                Expr::Literal {
                    value: Value::Float(v),
                    ..
                } => Some(*v),
                Expr::Literal {
                    value: Value::Integer(v),
                    ..
                } => Some(*v as f64),
                Expr::Literal {
                    value: Value::UnsignedInteger(v),
                    ..
                } => Some(*v as f64),
                Expr::UnaryOp {
                    op: reddb_rql::ast::UnaryOp::Neg,
                    operand,
                    ..
                } => literal_f64(operand).map(|v| -v),
                _ => None,
            }
        }

        fn flip_op(op: CompareOp) -> CompareOp {
            match op {
                CompareOp::Eq => CompareOp::Eq,
                CompareOp::Ne => CompareOp::Ne,
                CompareOp::Lt => CompareOp::Gt,
                CompareOp::Le => CompareOp::Ge,
                CompareOp::Gt => CompareOp::Lt,
                CompareOp::Ge => CompareOp::Le,
            }
        }

        fn compare_candidates(
            rt: &RedDBRuntime,
            lhs: &Expr,
            op: CompareOp,
            rhs: &Expr,
            table_name: &str,
            table_alias: &str,
        ) -> Option<Vec<EntityId>> {
            let (column, cells): (&str, Vec<u64>) = if let Some(pred) =
                reddb_rql::ast::geo_predicate::geo_within_truth_test(lhs, op, rhs)
            {
                let col_table = match lhs {
                    Expr::FunctionCall { args, .. } => match args.first() {
                        Some(Expr::Column {
                            field: FieldRef::TableColumn { table, .. },
                            ..
                        }) => table.as_str(),
                        _ => return None,
                    },
                    _ => return None,
                };
                if !col_table.is_empty() && col_table != table_name && col_table != table_alias {
                    return None;
                }
                let resolution = rt.h3_index_resolution(table_name, pred.column)?;
                let cells = crate::geo::h3::polygon_to_cover_cells(
                    &pred.vertices,
                    resolution,
                    crate::geo::h3::MAX_POLYGON_COVER_CELLS,
                )?;
                (pred.column, cells)
            } else {
                if !matches!(op, CompareOp::Lt | CompareOp::Le) {
                    return None;
                }
                let radius_km = literal_f64(rhs)?;
                if radius_km.partial_cmp(&0.0) != Some(std::cmp::Ordering::Greater) {
                    return None;
                }
                let Expr::FunctionCall { name, args, .. } = lhs else {
                    return None;
                };
                if !(name.eq_ignore_ascii_case("GEO_DISTANCE")
                    || name.eq_ignore_ascii_case("HAVERSINE"))
                {
                    return None;
                }
                let [Expr::Column { field, .. }, lat_expr, lon_expr] = args.as_slice() else {
                    return None;
                };
                let FieldRef::TableColumn { table, column } = field else {
                    return None;
                };
                if !table.is_empty() && table != table_name && table != table_alias {
                    return None;
                }
                let resolution = rt.h3_index_resolution(table_name, column)?;
                let cells = h3_cover_cells(
                    literal_f64(lat_expr)?,
                    literal_f64(lon_expr)?,
                    radius_km,
                    resolution,
                );
                (column.as_str(), cells)
            };
            let mut ids = rt.h3_postings(table_name, column, &cells)?;
            ids.sort_unstable();
            ids.dedup();
            Some(ids)
        }

        match filter {
            Filter::CompareExpr { lhs, op, rhs } => {
                compare_candidates(self, lhs, *op, rhs, table_name, table_alias).or_else(|| {
                    compare_candidates(self, rhs, flip_op(*op), lhs, table_name, table_alias)
                })
            }
            Filter::And(left, right) => {
                let l = self.existing_h3_filter_candidate_ids(table_name, table_alias, left);
                let r = self.existing_h3_filter_candidate_ids(table_name, table_alias, right);
                match (l, r) {
                    (Some(mut a), Some(b)) => {
                        let set: std::collections::HashSet<EntityId> = b.into_iter().collect();
                        a.retain(|id| set.contains(id));
                        Some(a)
                    }
                    (Some(ids), None) | (None, Some(ids)) => Some(ids),
                    (None, None) => None,
                }
            }
            Filter::Or(left, right) => {
                let mut ids =
                    self.existing_h3_filter_candidate_ids(table_name, table_alias, left)?;
                ids.extend(self.existing_h3_filter_candidate_ids(
                    table_name,
                    table_alias,
                    right,
                )?);
                ids.sort_unstable();
                ids.dedup();
                Some(ids)
            }
            _ => None,
        }
    }

    /// Map a set of H3 cell ids to the entity ids stored under them in the
    /// disk B-tree (sorted) index via per-cell point lookups. `None` when no
    /// cells were supplied or the column has no sorted index entry.
    fn h3_postings(&self, collection: &str, column: &str, cells: &[u64]) -> Option<Vec<EntityId>> {
        let indexes = &self.inner.index_store;
        let generation = indexes.indexed_mutation_generation_for(collection);
        if cells.is_empty()
            || indexes.indexed_mutation_active_for(collection)
            || indexes.has_pending_insert_publications(collection)
        {
            return None;
        }
        let keys: Vec<_> = cells
            .iter()
            .filter_map(|c| reddb_types::value_to_canonical_key(&Value::UnsignedInteger(*c)))
            .collect();
        if keys.is_empty() {
            return None;
        }
        let ids = indexes
            .sorted
            .in_lookup_limited(collection, column, &keys, usize::MAX)?;
        if indexes.indexed_mutation_active_for(collection)
            || generation != indexes.indexed_mutation_generation_for(collection)
            || spatial_snapshot_requires_scan(collection)
        {
            return None;
        }
        Some(ids)
    }

    fn h3_cell_candidate_ids(
        &self,
        collection: &str,
        column: &str,
        cells: &[u64],
    ) -> Option<std::collections::HashSet<u64>> {
        let ids = self.h3_postings(collection, column, cells)?;
        Some(ids.into_iter().map(|id| id.raw()).collect())
    }

    /// Covering-kRing candidate ids for a RADIUS query, or `None` to fall
    /// back to the full scan (no H3 index, un-encodable centre, or a cover
    /// too large to enumerate).
    fn h3_radius_candidate_ids(
        &self,
        collection: &str,
        column: &str,
        center_lat: f64,
        center_lon: f64,
        radius_km: f64,
    ) -> Option<std::collections::HashSet<u64>> {
        let resolution = self.h3_index_resolution(collection, column)?;
        let cells = h3_cover_cells(center_lat, center_lon, radius_km, resolution);
        self.h3_cell_candidate_ids(collection, column, &cells)
    }

    /// Covering-kRing candidate ids for a BBOX query: cover a disk centred on
    /// the box whose radius reaches its farthest corner, then let the exact
    /// bbox filter trim it. `None` falls back to the full scan.
    fn h3_bbox_candidate_ids(
        &self,
        collection: &str,
        column: &str,
        min_lat: f64,
        min_lon: f64,
        max_lat: f64,
        max_lon: f64,
    ) -> Option<std::collections::HashSet<u64>> {
        let resolution = self.h3_index_resolution(collection, column)?;
        let center_lat = (min_lat + max_lat) / 2.0;
        let center_lon = (min_lon + max_lon) / 2.0;
        let radius_km = [
            (min_lat, min_lon),
            (min_lat, max_lon),
            (max_lat, min_lon),
            (max_lat, max_lon),
        ]
        .into_iter()
        .map(|(la, lo)| crate::geo::haversine_km(center_lat, center_lon, la, lo))
        .fold(0.0_f64, f64::max);
        let cells = h3_cover_cells(center_lat, center_lon, radius_km, resolution);
        self.h3_cell_candidate_ids(collection, column, &cells)
    }

    /// Native H3 polygon-to-cells candidate ids for a WITHIN POLYGON query.
    /// The H3 cover is only a pruning superset; exact even-odd
    /// point-in-polygon filtering decides correctness. `None` falls back to
    /// the full scan when there is no H3 index or the cover is too large.
    fn h3_polygon_candidate_ids(
        &self,
        collection: &str,
        column: &str,
        vertices: &[(f64, f64)],
    ) -> Option<std::collections::HashSet<u64>> {
        let resolution = self.h3_index_resolution(collection, column)?;
        let cells = crate::geo::h3::polygon_to_cover_cells(
            vertices,
            resolution,
            crate::geo::h3::MAX_POLYGON_COVER_CELLS,
        )?;
        self.h3_cell_candidate_ids(collection, column, &cells)
    }

    /// Candidate ids for a NEAREST-K query: a superset of every row at most as
    /// far as the K-th nearest one, ties at that distance included. Expands
    /// rings until K rows are found, then covers their K-th distance exactly as
    /// a RADIUS query would. `None` (→ full scan) when the column has no H3
    /// index, the centre is un-encodable, or the cover exceeds the ring cap
    /// (e.g. fewer than K rows).
    fn h3_nearest_candidate_ids(
        &self,
        collection: &str,
        column: &str,
        lat: f64,
        lon: f64,
        k: usize,
    ) -> Option<std::collections::HashSet<u64>> {
        let resolution = self.h3_index_resolution(collection, column)?;
        if k == 0 {
            return None;
        }
        let center = crate::geo::h3::lat_lng_to_cell(lat, lon, resolution);
        if center == 0 {
            return None;
        }
        // Bound the expansion so an index holding fewer than K points cannot
        // loop forever; past the cap the exact full scan takes over.
        const MAX_RING: u32 = 64;
        let store = self.inner.db.snapshot().store();
        let mut ring = 0;
        while ring <= MAX_RING {
            let cells = crate::geo::h3::grid_disk(center, ring);
            let ids = self.h3_cell_candidate_ids(collection, column, &cells)?;
            if ids.len() < k {
                ring += 1;
                continue;
            }
            let candidates = Some(ids);
            let mut dists: Vec<f64> =
                scan_collection_with_candidates(&store, collection, &candidates)
                    .iter()
                    .filter_map(|e| {
                        self.extract_spatial_column(e, collection, column)
                            .map(|(elat, elon)| crate::geo::haversine_km(lat, lon, elat, elon))
                    })
                    .collect();
            if dists.len() < k {
                ring += 1;
                continue;
            }
            let (_, d_k, _) =
                dists.select_nth_unstable_by(k - 1, |a, b| compare_distance_km(*a, *b));
            // The K-th distance can only shrink as the ring grows, so the ring
            // that covers it now also covers the final answer.
            let cover = crate::geo::h3::radius_cover_ring(*d_k, resolution)?;
            if ring >= cover {
                return candidates;
            }
            ring = cover;
        }
        None
    }
}

#[cfg(test)]
mod spatial_cold_reopen_tests {
    use super::*;

    const BBOX: &str =
        "SEARCH SPATIAL BBOX -23.44 -46.49 -23.40 -46.45 COLLECTION places COLUMN loc";
    const RADIUS: &str = "SEARCH SPATIAL RADIUS -23.42 -46.47 2.0 COLLECTION places COLUMN loc";
    const NEAREST: &str = "SEARCH SPATIAL NEAREST -23.42 -46.47 K 3 COLLECTION places COLUMN loc";
    const POLYGON: &str = "SEARCH SPATIAL WITHIN POLYGON ((-23.44 -46.49), (-23.40 -46.49), (-23.40 -46.45), (-23.44 -46.45)) COLLECTION places COLUMN loc";
    const SQL: &str =
        "SELECT doc_id FROM places WHERE GEO_DISTANCE(loc, -23.42, -46.47) < 2.0 ORDER BY doc_id";

    fn spatial_ids(rt: &RedDBRuntime, sql: &str) -> Vec<String> {
        let column = if sql == SQL { "doc_id" } else { "entity_id" };
        let mut ids = rt
            .execute_query(sql)
            .unwrap()
            .result
            .records
            .iter()
            .map(|row| row.get(column).unwrap().to_string())
            .collect::<Vec<_>>();
        if sql != NEAREST {
            ids.sort_unstable();
        }
        ids
    }

    fn seed_places(rt: &RedDBRuntime) {
        rt.execute_query("CREATE DOCUMENT places").unwrap();
        let docs = (0..14)
            .map(|i| {
                let lat = if i < 7 {
                    -23.42 + i as f64 * 0.001
                } else {
                    35.68
                };
                format!(r#"({{"doc_id":{i},"loc":{{"lat":{lat},"lon":-46.47}}}})"#)
            })
            .collect::<Vec<_>>()
            .join(", ");
        rt.execute_query(&format!("INSERT INTO places DOCUMENT VALUES {docs}"))
            .unwrap();
        rt.execute_query("CREATE INDEX places_loc ON places (loc) USING H3 (7)")
            .unwrap();
    }

    fn b168a_check_snapshot(paged: bool) {
        use crate::runtime::execution_context::{current_connection_id, set_current_connection_id};
        use crate::runtime::statement_frame::{StatementExecutionFrame, StatementIdentity};

        let dir = tempfile::tempdir().unwrap();
        let mut rt = if paged {
            let opts = RedDBOptions::persistent(dir.path().join("spatial.rdb"))
                .with_memory_budget(64 * 1024 * 1024)
                .with_bounded_disk_residency(true)
                .with_auto_checkpoint(0);
            {
                let seed = RedDBRuntime::with_options(opts.clone()).unwrap();
                seed_places(&seed);
                seed.checkpoint().unwrap();
            }
            RedDBRuntime::with_options(opts).unwrap()
        } else {
            let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
            seed_places(&rt);
            rt
        };
        rt.stop_background_tasks_for_test();
        rt.execute_query("SET CONFIG runtime.result_cache.enabled = false")
            .unwrap();
        let manager = rt.db().store().get_collection("places").unwrap();
        assert_eq!(manager.has_backing(), paged);
        if paged {
            assert!(manager.scan(None, |_| true).is_empty());
        }
        let queries = [BBOX, RADIUS, NEAREST, POLYGON, SQL];
        let read = || queries.map(|sql| spatial_ids(&rt, sql));
        let previous = current_connection_id();
        set_current_connection_id(20);
        // A normal statement can still prune all seven out-of-window points.
        let frame = StatementExecutionFrame::build(&rt, StatementIdentity::Text(BBOX)).unwrap();
        {
            let _guards = frame.install(&rt);
            assert_eq!(
                rt.h3_bbox_candidate_ids("places", "loc", -23.44, -46.49, -23.40, -46.45)
                    .unwrap()
                    .len(),
                7
            );
            assert!(rt
                .h3_radius_candidate_ids("places", "loc", -23.42, -46.47, 2.0)
                .is_some());
            assert!(rt
                .h3_nearest_candidate_ids("places", "loc", -23.42, -46.47, 3)
                .is_some());
        }
        rt.execute_query("BEGIN ISOLATION LEVEL REPEATABLE READ")
            .unwrap();
        let before = read();
        assert_eq!(before.each_ref().map(Vec::len), [7, 7, 3, 7, 7]);

        set_current_connection_id(10);
        rt.execute_query("UPDATE places SET loc = {lat: 35.68, lon: 139.69} WHERE doc_id = 0")
            .unwrap();
        rt.execute_query("DELETE FROM places WHERE doc_id = 1")
            .unwrap();
        rt.execute_query(r#"INSERT INTO places DOCUMENT VALUES ({"doc_id":-1,"loc":{"lat":-23.4202,"lon":-46.47}})"#).unwrap();
        if paged {
            assert!(
                !manager.scan(None, |_| true).is_empty(),
                "expected a resident overlay"
            );
        }
        let current = read();
        assert_eq!(current.each_ref().map(Vec::len), [6, 6, 3, 6, 6]);
        assert_ne!(current[2], before[2]);

        set_current_connection_id(20);
        assert_eq!(read(), before, "repeatable read, paged={paged}");
        rt.execute_query("COMMIT").unwrap();
        assert_eq!(read(), current, "fresh snapshot, paged={paged}");
        // An autocommit reader may also race a publication after snapshot capture.
        {
            let _guards = frame.install(&rt);
            assert!(rt
                .h3_bbox_candidate_ids("places", "loc", -23.44, -46.49, -23.40, -46.45)
                .is_none());
            let reddb_rql::ast::QueryExpr::Table(query) =
                reddb_rql::modes::parse_multi(SQL).unwrap()
            else {
                panic!("expected a table query");
            };
            assert!(rt
                .existing_h3_filter_candidate_ids(
                    "places",
                    "places",
                    query.filter.as_ref().unwrap()
                )
                .is_none());
        }
        set_current_connection_id(previous);
    }

    #[test]
    fn spatial_hits_order_by_distance_then_id_with_nan_last() {
        // An antipodal pair can round to a NaN distance, of either sign.
        let mut hits = vec![
            (1, -f64::NAN),
            (9, 2.0),
            (2, f64::NAN),
            (8, 0.5),
            (3, 2.0),
            (4, 0.0),
        ];
        partial_top_k(&mut hits, 6, compare_spatial_hits);
        let ids: Vec<u64> = hits.iter().map(|hit| hit.0).collect();
        assert_eq!(ids[..4], [4, 8, 3, 9]);
        assert!(hits[4].1.is_nan() && hits[5].1.is_nan());
    }

    #[test]
    fn b168a_h3_repeatable_read_resident() {
        b168a_check_snapshot(false);
    }

    #[test]
    fn b168a_h3_repeatable_read_paged_overlay() {
        b168a_check_snapshot(true);
    }

    #[test]
    fn spatial_bbox_nearest_and_h3_cover_all_paged_rows_after_cold_reopen() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("b52-spatial-cold-reopen.rdb");
        let opts = RedDBOptions::persistent(&path)
            .with_memory_budget(64 * 1024 * 1024)
            .with_bounded_disk_residency(true)
            .with_auto_checkpoint(0);

        // Two tight clusters far apart in São Paulo + 15 target points in NE cluster.
        let sp_nw = (-23.40_f64, -46.80_f64);
        let sp_se = (-23.70_f64, -46.45_f64);
        let pad = "x".repeat(256);

        {
            let seed = RedDBRuntime::with_options(opts.clone()).expect("seed runtime");
            seed.execute_query("CREATE DOCUMENT places_unindexed")
                .expect("create unindexed");
            seed.execute_query("CREATE DOCUMENT places_h3")
                .expect("create h3");

            for i in 0..240usize {
                let (lat, lon) = if i < 110 {
                    sp_nw
                } else if i < 225 {
                    sp_se
                } else {
                    // 15 distinct points in NE cluster around (-23.42, -46.47)
                    let step = (i - 225) as f64 * 0.0005;
                    (-23.42 + step, -46.47 + step)
                };
                let body = format!(r#"{{"loc":{{"lat":{lat},"lon":{lon}}},"pad":"{pad}_{i}"}}"#);
                seed.execute_query(&format!(
                    "INSERT INTO places_unindexed DOCUMENT VALUES ({body})"
                ))
                .expect("insert unindexed");
                seed.execute_query(&format!("INSERT INTO places_h3 DOCUMENT VALUES ({body})"))
                    .expect("insert h3");
            }
            seed.execute_query("CREATE INDEX idx_places_h3_loc ON places_h3 (loc) USING H3 (7)")
                .expect("create h3 index");
            seed.checkpoint().expect("checkpoint");
        }

        // Cold reopen: all persisted rows reside solely on paged B-tree leaves (0 resident).
        let mut rt = RedDBRuntime::with_options(opts).expect("cold reopen");
        rt.stop_background_tasks_for_test();
        rt.execute_query("SET CONFIG runtime.result_cache.enabled = false")
            .expect("disable result cache");

        for col in ["places_unindexed", "places_h3"] {
            let mgr = rt.db().store().get_collection(col).expect("collection");
            assert!(
                mgr.has_backing(),
                "{col} must be backed by paged B-tree after cold reopen"
            );
            assert!(
                mgr.scan(None, |_| true).is_empty(),
                "{col} must have zero in-memory resident rows before queries"
            );
        }

        let bbox_unindexed =
            "SEARCH SPATIAL BBOX -23.44 -46.49 -23.40 -46.45 COLLECTION places_unindexed COLUMN loc LIMIT 50";
        let bbox_h3 =
            "SEARCH SPATIAL BBOX -23.44 -46.49 -23.40 -46.45 COLLECTION places_h3 COLUMN loc LIMIT 50";
        let nearest_unindexed =
            "SEARCH SPATIAL NEAREST -23.42 -46.47 K 5 COLLECTION places_unindexed COLUMN loc";
        let nearest_h3 = "SEARCH SPATIAL NEAREST -23.42 -46.47 K 5 COLLECTION places_h3 COLUMN loc";
        let radius_h3 =
            "SEARCH SPATIAL RADIUS -23.42 -46.47 2.0 COLLECTION places_h3 COLUMN loc LIMIT 50";

        // 1. First-query unindexed SEARCH SPATIAL BBOX (before lazy geo envelope repeat gate).
        let q1 = rt.execute_query(bbox_unindexed).expect("unindexed bbox q1");
        assert_eq!(
            q1.result.records.len(),
            15,
            "first unindexed SEARCH SPATIAL BBOX after cold reopen must return all 15 paged rows"
        );
        // Repeat query (with lazy geo envelope active) matches identically.
        let q2 = rt.execute_query(bbox_unindexed).expect("unindexed bbox q2");
        assert_eq!(q2.result.records.len(), 15);

        // 2. H3-indexed SEARCH SPATIAL BBOX & RADIUS after cold reopen.
        let h3_bbox_cands =
            rt.h3_bbox_candidate_ids("places_h3", "loc", -23.44, -46.49, -23.40, -46.45);
        assert!(
            h3_bbox_cands.as_ref().is_some_and(|s| s.len() >= 15),
            "H3 bbox index must yield candidates after cold reopen: {h3_bbox_cands:?}"
        );
        let h3_bbox_res = rt.execute_query(bbox_h3).expect("h3 bbox");
        assert_eq!(
            h3_bbox_res.result.records.len(),
            15,
            "H3 SEARCH SPATIAL BBOX after cold reopen must return all 15 paged rows"
        );
        let h3_rad_res = rt.execute_query(radius_h3).expect("h3 radius");
        assert_eq!(h3_rad_res.result.records.len(), 15);

        // 3. SEARCH SPATIAL NEAREST K 5 on BOTH unindexed and H3-indexed collections after cold reopen.
        let nearest_u = rt
            .execute_query(nearest_unindexed)
            .expect("nearest unindexed");
        assert_eq!(
            nearest_u.result.records.len(),
            5,
            "unindexed SEARCH SPATIAL NEAREST after cold reopen must return 5 nearest rows"
        );
        let h3_near_cands = rt.h3_nearest_candidate_ids("places_h3", "loc", -23.42, -46.47, 5);
        assert!(
            h3_near_cands.as_ref().is_some_and(|s| s.len() >= 5),
            "H3 NEAREST ring expansion must resolve Document geo column after cold reopen"
        );
        let nearest_i = rt.execute_query(nearest_h3).expect("nearest h3");
        assert_eq!(
            nearest_i.result.records.len(),
            5,
            "H3 SEARCH SPATIAL NEAREST after cold reopen must return 5 nearest rows"
        );
        // Distances between unindexed and H3-indexed NEAREST must match identically.
        let dists_u: Vec<f64> = nearest_u
            .result
            .records
            .iter()
            .map(|r| match r.get("distance_km") {
                Some(Value::Float(d)) => *d,
                other => panic!("expected distance float, got {other:?}"),
            })
            .collect();
        let dists_i: Vec<f64> = nearest_i
            .result
            .records
            .iter()
            .map(|r| match r.get("distance_km") {
                Some(Value::Float(d)) => *d,
                other => panic!("expected distance float, got {other:?}"),
            })
            .collect();
        assert_eq!(dists_u, dists_i);

        // 4. Live overlay insert after cold reopen is visible alongside paged rows.
        rt.execute_query(
            r#"INSERT INTO places_h3 DOCUMENT VALUES ({"loc":{"lat":-23.4201,"lon":-46.4701},"pad":"live_overlay"})"#,
        )
        .expect("insert live overlay");
        let h3_bbox_after_live = rt.execute_query(bbox_h3).expect("h3 bbox with live");
        assert_eq!(h3_bbox_after_live.result.records.len(), 16);
    }
}
