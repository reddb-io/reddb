//! Text search execution over the unified store.

use std::sync::Arc;
use std::time::Instant;

use crate::storage::query::unified::ExecutionError;

use super::super::entity::UnifiedEntity;
use super::super::store::UnifiedStore;
use super::builders::TextSearchBuilder;
use super::helpers::extract_searchable_text;
use super::types::{MatchComponents, QueryResult, ScoredMatch};

fn normalize_query_matches(matches: &mut Vec<ScoredMatch>, limit: Option<usize>) {
    for item in matches.iter_mut() {
        if let Some(final_score) = item
            .components
            .final_score
            .filter(|score| score.is_finite())
        {
            item.score = final_score;
        } else {
            item.components.final_score = Some(item.score);
        }
    }

    matches.sort_by(|left, right| {
        right
            .score
            .partial_cmp(&left.score)
            .unwrap_or(std::cmp::Ordering::Equal)
            .then_with(|| left.entity.id.raw().cmp(&right.entity.id.raw()))
    });

    if let Some(limit) = limit {
        matches.truncate(limit);
    }
}

/// Execute a text search query.
pub fn execute_text_query(
    query: TextSearchBuilder,
    store: &Arc<UnifiedStore>,
) -> Result<QueryResult, ExecutionError> {
    execute_text_query_filtered(query, store, None, |_| true)
}

pub(crate) fn execute_text_query_filtered(
    query: TextSearchBuilder,
    store: &Arc<UnifiedStore>,
    snapshot: Option<&crate::runtime::execution_context::SnapshotContext>,
    mut allowed: impl FnMut(&UnifiedEntity) -> bool,
) -> Result<QueryResult, ExecutionError> {
    let start = Instant::now();
    let mut matches = Vec::new();
    let mut scanned = 0;

    let query_lower = query.query.to_lowercase();
    let query_terms: Vec<&str> = query_lower.split_whitespace().collect();

    let collections = query
        .collections
        .unwrap_or_else(|| store.list_collections());

    for col_name in &collections {
        if let Some(manager) = store.get_collection(col_name) {
            let entities = manager.scan(snapshot, |_| true);
            for entity in entities {
                scanned += 1;

                // Evaluate policy outside segment locks and before scoring/limiting.
                if !allowed(&entity) {
                    continue;
                }

                // Extract searchable text from entity
                let text = extract_searchable_text(&entity);
                let text_lower = text.to_lowercase();

                // Calculate match score
                let match_count = query_terms
                    .iter()
                    .filter(|term| text_lower.contains(*term))
                    .count();

                if match_count > 0 {
                    let score = match_count as f32 / query_terms.len() as f32;
                    matches.push(ScoredMatch {
                        entity,
                        score,
                        components: MatchComponents {
                            text_relevance: Some(score),
                            final_score: Some(score),
                            ..Default::default()
                        },
                        path: None,
                    });
                }
            }
        }
    }

    normalize_query_matches(&mut matches, query.limit);

    Ok(QueryResult {
        matches,
        scanned,
        execution_time_us: start.elapsed().as_micros() as u64,
        explanation: format!("Text search for '{}'", query.query),
    })
}
