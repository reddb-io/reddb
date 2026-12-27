//! Hybrid ranking and one-hop expansion share one authorized snapshot.
use super::*;
use crate::storage::unified::dsl::{
    calculate_entity_similarity, extract_searchable_text, match_filter,
};

struct Candidate {
    collection: String,
    entity: UnifiedEntity,
    text: f32,
    vector: f32,
}

struct RankedHit<'a> {
    entity: &'a UnifiedEntity,
    score: f32,
    components: MatchComponents,
    path: Option<Vec<EntityId>>,
}

fn matches_node(entity: &UnifiedEntity, pattern: &RuntimeGraphPattern) -> bool {
    matches!(&entity.kind, EntityKind::GraphNode(node)
        if pattern.node_label.as_ref().is_none_or(|label| *label == node.label)
            && pattern.node_type.as_ref().is_none_or(|kind| *kind == node.node_type))
}

/// The value of a column, a property or a field of a document, as in `WHERE`.
/// `columns` names the values of a row that is stored without names.
pub(crate) fn search_field_value(
    entity: &UnifiedEntity,
    columns: Option<&[String]>,
    name: &str,
) -> Option<Value> {
    if let EntityData::Row(row) = &entity.data {
        let index = columns.and_then(|columns| columns.iter().position(|column| column == name));
        if let Some(value) = row.get_field_at(index, name) {
            return Some(value.clone());
        }
    }
    let field = FieldRef::TableColumn {
        table: String::new(),
        column: name.to_string(),
    };
    super::query_exec::resolve_entity_document_path(entity, name).or_else(|| {
        super::query_exec::resolve_entity_field(entity, &field, "", "")
            .map(std::borrow::Cow::into_owned)
    })
}

impl RedDBRuntime {
    pub fn search_hybrid(
        &self,
        vector: Option<Vec<f32>>,
        query: Option<String>,
        k: Option<usize>,
        collections: Option<Vec<String>>,
        entity_types: Option<Vec<String>>,
        capabilities: Option<Vec<String>>,
        graph_pattern: Option<RuntimeGraphPattern>,
        filters: Vec<RuntimeFilter>,
        weights: Option<RuntimeQueryWeights>,
        min_score: Option<f32>,
        limit: Option<usize>,
    ) -> RedDBResult<DslQueryResult> {
        let started = std::time::Instant::now();
        let query = query
            .map(|text| text.trim().to_lowercase())
            .filter(|text| !text.is_empty());
        if vector.is_none() && query.is_none() {
            return Err(RedDBError::Query(
                "field 'query' or 'vector' is required for hybrid search".into(),
            ));
        }
        if vector.as_ref().is_some_and(|values| {
            values.is_empty() || values.iter().any(|value| !value.is_finite())
        }) {
            return Err(RedDBError::Query(
                "hybrid search vector must contain finite values".into(),
            ));
        }
        let weights = weights.unwrap_or(RuntimeQueryWeights {
            vector: 0.5,
            graph: 0.3,
            filter: 0.2,
        });
        if [weights.vector, weights.graph, weights.filter]
            .iter()
            .any(|weight| !weight.is_finite() || *weight < 0.0)
        {
            return Err(RedDBError::Query(
                "hybrid search weights must be finite and nonnegative".into(),
            ));
        }
        let filters = filters
            .into_iter()
            .map(runtime_filter_to_dsl)
            .collect::<RedDBResult<Vec<_>>>()?;
        let limit = limit.or(k).unwrap_or(10).max(1);
        let min_score = min_score
            .filter(|score| score.is_finite())
            .unwrap_or(0.0)
            .max(0.0);
        let relation_labels = graph_pattern
            .as_ref()
            .map(|pattern| pattern.edge_labels.as_slice())
            .unwrap_or_default();
        let relations = !relation_labels.is_empty();
        let explicit_scope = collections.as_ref().is_some_and(|names| !names.is_empty());
        let _row_policies = self.prepare_read_policies(collections.as_deref())?;
        let collections = self.search_scope(collections).unwrap_or_default();
        let (snapshot, _retention) = self.native_read_snapshot()?;
        let _snapshot = super::execution_context::CurrentSnapshotGuard::install(snapshot.clone());
        self.refresh_memory_accounting();
        let store = self.db().store();
        let mut candidates = Vec::new();
        let mut filtered_out = HashSet::new();
        let mut reservations = Vec::new();
        let mut policies = HashMap::new();
        let terms: Vec<_> = query
            .as_deref()
            .unwrap_or_default()
            .split_whitespace()
            .collect();
        for collection in collections {
            if super::impl_ddl::is_system_schema_name(&collection) || collection.starts_with("red_")
            {
                continue;
            }
            if let Err(error) =
                self.check_collection_privilege(reddb_rql::ast::PolicyAction::Select, &collection)
            {
                if explicit_scope {
                    return Err(error);
                }
                continue;
            }
            let Some(manager) = store.get_collection(&collection) else {
                continue;
            };
            let (_scan_memory, read_bytes_max) = self.reserve_index_scan(&manager)?;
            let mut rows = Vec::new();
            super::function_budget::try_scan_result(
                |visit| manager.try_for_each_entity(read_bytes_max, visit),
                |entity| {
                    if super::execution_context::entity_visible_with_context(
                        Some(&snapshot),
                        entity,
                    ) {
                        // Own candidate payloads, result copies and adjacency keys. Reserve
                        // from the sampled ledger here; never evict under a storage lock.
                        let bytes = crate::storage::unified::memory_size::entity_bytes(entity)
                            .saturating_mul(3)
                            .saturating_add(collection.len().saturating_mul(4))
                            .saturating_add(1024);
                        let reservation = self
                            .try_reserve_query_buffer_from_sample(bytes)
                            .ok_or_else(|| {
                                RedDBError::Query(
                                    "hybrid search exceeds the query memory budget".into(),
                                )
                            })?;
                        reservations.push(reservation);
                        rows.push(entity.clone());
                    }
                    Ok(true)
                },
            )?;
            let columns = manager.column_schema();
            let columns = columns.as_deref().map(Vec::as_slice);
            let stored = super::record_search::StoredRows::of(&self.db(), &collection);
            // RLS may read metadata or query storage; evaluate outside segment locks.
            for entity in rows {
                super::function_budget::charge(1)?;
                if !self.search_entity_allowed(&collection, &entity, &snapshot, &mut policies) {
                    continue;
                }
                let accepted = filters.is_empty() || {
                    let row = stored.read(&entity);
                    filters.iter().all(|filter| {
                        let value = search_field_value(&row, columns, &filter.field);
                        match_filter(&value, &filter.op, &filter.value)
                    })
                };
                if !accepted {
                    filtered_out.insert(entity.id);
                }
                let text = if terms.is_empty() {
                    0.0
                } else {
                    let body = extract_searchable_text(&entity).to_lowercase();
                    terms.iter().filter(|term| body.contains(**term)).count() as f32
                        / terms.len() as f32
                };
                let similarity = vector.as_ref().map_or(0.0, |vector| {
                    calculate_entity_similarity(&entity, vector, &None)
                });
                candidates.push(Candidate {
                    collection: collection.clone(),
                    entity,
                    text,
                    vector: similarity,
                });
            }
        }
        let mut matches = HashMap::new();
        for candidate in &candidates {
            let graph = if !relations
                && vector.is_some()
                && graph_pattern
                    .as_ref()
                    .is_some_and(|pattern| matches_node(&candidate.entity, pattern))
            {
                1.0
            } else {
                0.0
            };
            let score = if vector.is_none() && !relations {
                candidate.text
            } else {
                candidate.vector * weights.vector
                    + candidate.text * weights.filter
                    + graph * weights.graph
            };
            if score > 0.0 {
                matches.insert(
                    candidate.entity.id,
                    RankedHit {
                        entity: &candidate.entity,
                        score,
                        path: None,
                        components: MatchComponents {
                            vector_similarity: (candidate.vector > 0.0).then_some(candidate.vector),
                            text_relevance: (candidate.text > 0.0).then_some(candidate.text),
                            graph_match: (graph > 0.0).then_some(graph),
                            ..Default::default()
                        },
                    },
                );
            }
        }
        if relations {
            expand_relations(
                &candidates,
                relation_labels,
                k.unwrap_or(limit).max(1),
                weights.graph,
                &mut matches,
            )?;
        }
        let mut hits: Vec<_> = matches
            .into_values()
            .filter(|item| {
                item.score >= min_score
                    && !filtered_out.contains(&item.entity.id)
                    && graph_pattern.as_ref().is_none_or(|pattern| {
                        // Legacy vector patterns boost nodes; relation patterns and
                        // text-only patterns constrain the returned node types.
                        (!relations && vector.is_some()) || matches_node(item.entity, pattern)
                    })
            })
            .collect();
        // Match the final score and ID order. Later type or capability filters
        // must still see lower-scored hits when they exclude a winner.
        if entity_types.is_none() && capabilities.is_none() && hits.len() > limit {
            hits.select_nth_unstable_by(limit, |left, right| {
                right
                    .score
                    .partial_cmp(&left.score)
                    .unwrap_or(std::cmp::Ordering::Equal)
                    .then_with(|| left.entity.id.raw().cmp(&right.entity.id.raw()))
            });
            hits.truncate(limit);
        }
        let mut result = DslQueryResult {
            matches: hits
                .into_iter()
                .map(|hit| ScoredMatch {
                    entity: hit.entity.clone(),
                    score: hit.score,
                    components: hit.components,
                    path: hit.path,
                })
                .collect(),
            scanned: candidates.len(),
            execution_time_us: started.elapsed().as_micros() as u64,
            explanation: if relations {
                "Hybrid search with authorized one-hop relations"
            } else {
                "Hybrid multi-modal query"
            }
            .into(),
        };
        for item in &mut result.matches {
            item.components.filter_match = true;
            item.components.structured_match = Some(1.0);
            item.components.final_score = Some(item.score);
        }
        normalize_runtime_dsl_result_scores(&mut result);
        runtime_filter_dsl_result(&mut result, entity_types, capabilities);
        result.matches.truncate(limit);
        Ok(result)
    }
}

fn expand_relations<'a>(
    candidates: &'a [Candidate],
    labels: &[String],
    seed_limit: usize,
    weight: f32,
    matches: &mut HashMap<EntityId, RankedHit<'a>>,
) -> RedDBResult<()> {
    let mut seeds: Vec<_> = candidates
        .iter()
        .filter(|candidate| matches!(candidate.entity.kind, EntityKind::GraphNode(_)))
        .map(|candidate| (candidate.entity.id, candidate.text.max(candidate.vector)))
        .filter(|(_, score)| *score > 0.0)
        .collect();
    seeds.sort_by(|left, right| {
        right
            .1
            .total_cmp(&left.1)
            .then_with(|| left.0.cmp(&right.0))
    });
    seeds.truncate(seed_limit);
    let seeds: HashMap<_, _> = seeds.into_iter().collect();
    if seeds.is_empty() || weight == 0.0 {
        return Ok(());
    }
    let mut nodes: HashMap<(String, String), Vec<usize>> = HashMap::new();
    for (index, candidate) in candidates.iter().enumerate() {
        if let EntityKind::GraphNode(node) = &candidate.entity.kind {
            for alias in [
                node.label.clone(),
                candidate.entity.id.raw().to_string(),
                candidate.entity.logical_id().raw().to_string(),
            ] {
                let entries = nodes
                    .entry((candidate.collection.clone(), alias))
                    .or_default();
                if entries.last() != Some(&index) {
                    entries.push(index);
                }
            }
        }
    }
    for candidate in candidates {
        let EntityKind::GraphEdge(edge) = &candidate.entity.kind else {
            continue;
        };
        if !labels.contains(&edge.label) {
            continue;
        }
        let Some(from) = nodes.get(&(candidate.collection.clone(), edge.from_node.clone())) else {
            continue;
        };
        let Some(to) = nodes.get(&(candidate.collection.clone(), edge.to_node.clone())) else {
            continue;
        };
        for &source in from {
            for &target in to {
                super::function_budget::charge(1)?;
                for (source, target) in [(source, target), (target, source)] {
                    let source = &candidates[source].entity;
                    let target = &candidates[target].entity;
                    if source.id == target.id {
                        continue;
                    }
                    let Some(&strength) = seeds.get(&source.id) else {
                        continue;
                    };
                    let path = vec![source.id, candidate.entity.id, target.id];
                    let item = matches.entry(target.id).or_insert_with(|| RankedHit {
                        entity: target,
                        score: 0.0,
                        components: MatchComponents::default(),
                        path: None,
                    });
                    let previous = item.components.graph_match.unwrap_or(0.0);
                    if strength > previous
                        || (strength == previous
                            && item.path.as_ref().is_none_or(|old| path < *old))
                    {
                        item.score += (strength - previous) * weight;
                        item.components.graph_match = Some(strength);
                        item.components.hop_distance = Some(1);
                        item.path = Some(path);
                    }
                }
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hybrid_top_k_keeps_the_full_ranking_prefix_and_applies_filters_first() {
        let directory = tempfile::tempdir().expect("temporary database");
        let runtime = RedDBRuntime::with_options(RedDBOptions::persistent(
            directory.path().join("top-k.rdb"),
        ))
        .expect("runtime");
        for sql in [
            "CREATE TABLE notes (id INTEGER, value TEXT)",
            "INSERT INTO notes (id, value) VALUES (1, 'needle thread')",
            "CREATE VECTOR articles DIM 2 METRIC cosine",
            "INSERT INTO articles VECTOR (dense, content) VALUES ([1,0], 'needle'), ([0,1], 'needle'), ([1,0], 'needle'), ([1,0], 'needle'), ([1,0], 'needle')",
        ] {
            runtime.execute_query(sql).expect(sql);
        }
        let search = |vector, limit, types, capabilities| {
            runtime
                .search_hybrid(
                    vector,
                    Some("needle thread".into()),
                    None,
                    Some(vec!["notes".into(), "articles".into()]),
                    types,
                    capabilities,
                    None,
                    vec![],
                    None,
                    None,
                    Some(limit),
                )
                .expect("hybrid search")
        };
        for _ in 0..2 {
            let all = search(Some(vec![1.0, 0.0]), 100, None, None);
            assert_eq!(all.matches.len(), 6);
            assert!(all.matches[..4].windows(2).all(|pair| {
                pair[0].score == pair[1].score && pair[0].entity.id.raw() < pair[1].entity.id.raw()
            }));
            for limit in 1..=all.matches.len() {
                let best = search(Some(vec![1.0, 0.0]), limit, None, None);
                assert_eq!(best.scanned, all.scanned);
                assert_eq!(best.matches.len(), limit);
                for (actual, expected) in best.matches.iter().zip(&all.matches) {
                    assert_eq!(actual.entity, expected.entity);
                    assert_eq!(actual.score, expected.score);
                    assert_eq!(actual.components.final_score, Some(expected.score));
                }
            }
            // With only text, the row outranks all the vectors.
            let first = search(None, 1, None, None);
            assert_eq!(first.matches[0].score, 1.0);
            for (types, capabilities) in [
                (Some(vec!["vector".into()]), None),
                (None, Some(vec!["similarity".into()])),
            ] {
                let filtered = search(None, 1, types, capabilities);
                assert_eq!(filtered.matches.len(), 1);
                assert_eq!(filtered.matches[0].score, 0.5);
                assert!(matches!(
                    filtered.matches[0].entity.kind,
                    EntityKind::Vector { .. }
                ));
            }
            runtime.checkpoint().expect("checkpoint");
        }
    }

    fn found(
        runtime: &RedDBRuntime,
        collection: &str,
        filters: &[(&str, &str, RuntimeFilterValue)],
    ) -> usize {
        let filters = filters
            .iter()
            .map(|(field, op, value)| RuntimeFilter {
                field: field.to_string(),
                op: op.to_string(),
                value: Some(value.clone()),
            })
            .collect();
        runtime
            .search_hybrid(
                None,
                Some("zebra".into()),
                Some(10),
                Some(vec![collection.into()]),
                None,
                None,
                None,
                filters,
                None,
                None,
                None,
            )
            .expect("hybrid search")
            .matches
            .len()
    }

    /// B-626: a filter found nothing, whatever it said, and documents were not
    /// found even without one.
    #[test]
    fn hybrid_search_filters_rows_and_documents() {
        use RuntimeFilterValue::{Bool, Float, Int, List, Range, String as Text};
        let directory = tempfile::tempdir().expect("temporary database");
        let runtime = RedDBRuntime::with_options(RedDBOptions::persistent(
            directory.path().join("hybrid.rdb"),
        ))
        .expect("runtime");
        for query in [
            "CREATE TABLE cells (id INTEGER, team TEXT, note TEXT, score FLOAT, open BOOLEAN)",
            "INSERT INTO cells (id, team, note, score, open) VALUES (1, 'red', 'zebra', 1.5, true), (2, 'blue', 'zebra', 2.5, false), (3, 'red', 'horse', 3.5, true)",
            "CREATE DOCUMENT papers",
            "INSERT INTO papers DOCUMENT VALUES ({\"id\":1,\"team\":\"red\",\"note\":\"zebra\",\"score\":1.5,\"open\":true,\"at\":{\"city\":\"Rio\"}})",
            "INSERT INTO papers DOCUMENT VALUES ({\"id\":2,\"team\":\"blue\",\"note\":\"zebra\",\"score\":2.5,\"open\":false})",
            "INSERT INTO papers DOCUMENT VALUES ({\"id\":3,\"team\":\"red\",\"note\":\"horse\",\"score\":3.5,\"open\":true})",
            "SET CONFIG storage.binary_document_body = false",
            "CREATE DOCUMENT texts",
            "INSERT INTO texts DOCUMENT VALUES ({\"id\":1,\"team\":\"red\",\"note\":\"zebra\",\"score\":1.5,\"open\":true,\"at\":{\"city\":\"Rio\"}})",
            "INSERT INTO texts DOCUMENT VALUES ({\"id\":2,\"team\":\"blue\",\"note\":\"zebra\",\"score\":2.5,\"open\":false})",
            "INSERT INTO texts DOCUMENT VALUES ({\"id\":3,\"team\":\"red\",\"note\":\"horse\",\"score\":3.5,\"open\":true})",
        ] {
            runtime.execute_query(query).expect(query);
        }
        let text = |value: &str| Text(value.to_string());
        for stage in ["in memory", "after a checkpoint"] {
            for collection in ["cells", "papers", "texts"] {
                let count = |field, op, value| found(&runtime, collection, &[(field, op, value)]);
                let place = format!("{collection} {stage}");
                assert_eq!(found(&runtime, collection, &[]), 2, "{place}");
                assert_eq!(count("team", "eq", text("red")), 1, "{place}");
                assert_eq!(count("team", "eq", text("green")), 0, "{place}");
                assert_eq!(count("team", "ne", text("red")), 1, "{place}");
                assert_eq!(count("team", "starts_with", text("bl")), 1, "{place}");
                assert_eq!(count("id", "eq", Int(1)), 1, "{place}");
                assert_eq!(count("id", "gte", Int(1)), 2, "{place}");
                assert_eq!(count("id", "lt", Float(1.5)), 1, "{place}");
                assert_eq!(count("score", "gt", Int(2)), 1, "{place}");
                assert_eq!(count("open", "eq", Bool(true)), 1, "{place}");
                assert_eq!(count("missing", "ne", Int(1)), 0, "{place}");
                let both = List(vec![text("red"), text("blue")]);
                assert_eq!(count("team", "in", both), 2, "{place}");
                let range = Range(Box::new(Int(2)), Box::new(Int(9)));
                assert_eq!(count("id", "between", range), 1, "{place}");
            }
            for collection in ["papers", "texts"] {
                let city = [("at.city", "eq", text("Rio"))];
                assert_eq!(
                    found(&runtime, collection, &city),
                    1,
                    "{collection} {stage}"
                );
            }
            runtime.checkpoint().expect("checkpoint");
        }
    }
}
