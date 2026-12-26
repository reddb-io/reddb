//! Vector similarity search executor.
//!
//! Handles `Vector` query expressions — exact or explicitly approximate search over a collection's
//! registered vector index with optional metadata pre/post-filters.
//! Split out of `query_exec.rs` to keep the main executor focused on
//! table-scan paths.
//!
//! Uses `use super::*;` to inherit the parent executor's imports.

use super::*;
use crate::runtime::vector_index::VectorTopK;
use crate::storage::engine::distance::DistanceMetric;
use crate::storage::query::unified::{QueryStats, VectorQueryStats};
use reddb_rql::ast::VectorSearchMode;
use reddb_rql::sql_lowering::effective_vector_filter;
use reddb_types::vector_metadata::{all_true, any_true, MetadataValueRef};

pub(crate) fn execute_runtime_vector_query(
    runtime: &RedDBRuntime,
    query: &VectorQuery,
) -> RedDBResult<UnifiedResult> {
    let db_guard = runtime.inner.db.snapshot();
    let db = db_guard.as_ref();
    let started = std::time::Instant::now();
    let mut vector_stats = VectorQueryStats::default();
    let plan = CanonicalPlanner::new(db).build(&QueryExpr::Vector(query.clone()));
    let records =
        execute_runtime_canonical_vector_node(runtime, &plan.root, query, &mut vector_stats)?;

    vector_stats.rows_returned = records.len() as u64;
    if crate::runtime::rls_injection::caller_reads_a_part(runtime, &query.collection) {
        // These numbers also count the vectors that the policy refused.
        vector_stats = VectorQueryStats {
            operators: Vec::new(),
            approximate_distance_evaluations: 0,
            peak_topk_entries: 0,
            candidates_examined: vector_stats.rows_returned,
            metadata_rejected: 0,
            rls_rejected: 0,
            visibility_rejected: 0,
            exact_distance_evaluations: 0,
            ..vector_stats
        };
    }
    Ok(UnifiedResult {
        columns: collect_visible_columns(&records),
        records,
        stats: QueryStats {
            rows_scanned: vector_stats.candidates_examined,
            exec_time_us: u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX),
            vector: Some(vector_stats),
            ..Default::default()
        },
        pre_serialized_json: None,
    })
}

pub(crate) fn execute_runtime_canonical_vector_node(
    runtime: &RedDBRuntime,
    node: &crate::storage::query::planner::CanonicalLogicalNode,
    query: &VectorQuery,
    stats: &mut VectorQueryStats,
) -> RedDBResult<Vec<UnifiedRecord>> {
    let db_guard = runtime.inner.db.snapshot();
    let db = db_guard.as_ref();
    let started = std::time::Instant::now();
    let input_rows;
    let records: RedDBResult<Vec<UnifiedRecord>> = match node.operator.as_str() {
        "vector_turbo_search" | "vector_exact_scan" => {
            let vector = resolve_runtime_vector_source(runtime, &query.query_vector)?;
            let before = stats.candidates_examined;
            let matches = runtime_vector_matches(runtime, query, &vector, stats)?;
            input_rows = stats.candidates_examined - before;
            Ok(matches
                .into_iter()
                .map(|found| {
                    let mut record = runtime_vector_record_from_match(found);
                    crate::runtime::masking::mask_record_in_place(&query.collection, &mut record);
                    record
                })
                .collect())
        }
        "metadata_filter" => {
            let mut records = execute_runtime_canonical_vector_child(runtime, node, query, stats)?;
            input_rows = records.len() as u64;
            if let Some(filter) = effective_vector_filter(query).as_ref() {
                let mut filtered = Vec::with_capacity(records.len());
                for record in records {
                    if runtime_vector_record_matches_filter(db, &query.collection, &record, filter)?
                    {
                        filtered.push(record);
                    }
                }
                records = filtered;
            }
            Ok(records)
        }
        "similarity_threshold" => {
            let mut records = execute_runtime_canonical_vector_child(runtime, node, query, stats)?;
            input_rows = records.len() as u64;
            if let Some(threshold) = query.threshold {
                let metric = runtime_vector_metric(db, query);
                records.retain(|record| {
                    runtime_vector_record_within_threshold(record, metric, threshold)
                });
            }
            Ok(records)
        }
        "topk" => {
            let mut records = execute_runtime_canonical_vector_child(runtime, node, query, stats)?;
            input_rows = records.len() as u64;
            records.sort_by(compare_runtime_ranked_records);
            Ok(records.into_iter().take(query.k.max(1)).collect())
        }
        "projection" => {
            let records = execute_runtime_canonical_vector_child(runtime, node, query, stats)?;
            input_rows = records.len() as u64;
            Ok(records)
        }
        other => {
            return Err(RedDBError::Query(format!(
                "unsupported canonical vector operator {other}"
            )))
        }
    };
    let records = records?;
    stats
        .operators
        .push(crate::storage::query::unified::VectorOperatorStats {
            operator: node.operator.clone(),
            input_rows,
            output_rows: records.len() as u64,
            inclusive_time_us: u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX),
        });
    Ok(records)
}

pub(crate) fn execute_runtime_canonical_vector_child(
    runtime: &RedDBRuntime,
    node: &crate::storage::query::planner::CanonicalLogicalNode,
    query: &VectorQuery,
    stats: &mut VectorQueryStats,
) -> RedDBResult<Vec<UnifiedRecord>> {
    let child = node.children.first().ok_or_else(|| {
        RedDBError::Query(format!(
            "canonical vector operator {} is missing its child plan",
            node.operator
        ))
    })?;
    execute_runtime_canonical_vector_node(runtime, child, query, stats)
}

pub(crate) fn runtime_vector_matches(
    runtime: &RedDBRuntime,
    query: &VectorQuery,
    vector: &[f32],
    stats: &mut VectorQueryStats,
) -> RedDBResult<Vec<SimilarResult>> {
    let db_guard = runtime.inner.db.snapshot();
    let db = db_guard.as_ref();
    validate_vector_query_shape(db, query, vector)?;
    let metric = runtime_vector_metric(db, query);
    let rls_enabled = runtime.is_rls_enabled(&query.collection);
    let _row_policies =
        runtime.prepare_row_policies(&query.collection, &[reddb_rql::ast::PolicyAction::Select])?;
    let mut rls_cache = HashMap::new();
    let manager = db
        .store()
        .get_collection(&query.collection)
        .ok_or_else(|| RedDBError::NotFound(query.collection.clone()))?;

    // Issue #693 — `vector.turbo` SEARCH goes through the
    // TurboQuantIndex, which dispatches scoring through
    // `select_scorer()` (scalar / AVX2 / AVX-512BW / NEON, runtime
    // selected). Legacy `vector` collections continue on the
    // brute-force path below.
    stats.mode_requested = match query.mode {
        VectorSearchMode::Exact => "exact",
        VectorSearchMode::Approximate => "approximate",
    }
    .to_string();
    let branch_view = crate::runtime::impl_core::capture_current_snapshot()
        .is_some_and(|context| context.branch.is_some());
    let turbo = (query.mode == VectorSearchMode::Approximate && !branch_view)
        .then(|| db.turbo_state(&query.collection))
        .flatten();
    if let Some(state) = turbo {
        stats.mode_executed = "approximate".to_string();
        stats.access_path = "vector_turbo_search".to_string();
        stats.index_used = true;
        // Issue #673 — wait briefly for the background rebuild to
        // finish. If the timeout fires, return a structured NOT_READY
        // signal instead of silently blocking or returning empty.
        // The bounded wait lets fast rebuilds satisfy the caller
        // transparently while slow ones surface as actionable errors.
        let wait_ms = {
            #[cfg(not(test))]
            {
                static CACHED_WAIT_MS: std::sync::OnceLock<u64> = std::sync::OnceLock::new();
                *CACHED_WAIT_MS.get_or_init(|| {
                    std::env::var("REDDB_TURBO_SEARCH_READY_TIMEOUT_MS")
                        .ok()
                        .and_then(|s| s.parse::<u64>().ok())
                        .unwrap_or(500)
                })
            }
            #[cfg(test)]
            {
                std::env::var("REDDB_TURBO_SEARCH_READY_TIMEOUT_MS")
                    .ok()
                    .and_then(|s| s.parse::<u64>().ok())
                    .unwrap_or(500)
            }
        };
        if !state.wait_until_ready(std::time::Duration::from_millis(wait_ms)) {
            // Fall back to a synchronous populate from the calling
            // thread. The rebuild may have raced with the wait
            // (cheap collections finish before the worker is even
            // scheduled); the explicit populate doubles as a
            // last-chance unblock so a SEARCH after restart on a
            // single-vector collection never spuriously 503s.
            state.ensure_populated(&db.store(), &query.collection)?;
            if !state.is_ready() {
                return Err(RedDBError::InvalidOperation(format!(
                    "NOT_READY: vector.turbo collection '{}' is rebuilding (turbo index recovery); retry shortly",
                    query.collection
                )));
            }
        }
        // TurboQuant returns *approximate* (quantised) scores; on small or
        // low-dimensional collections the quantisation collapses the scores
        // and the approximate order is wrong (#1372). Over-fetch a generous
        // candidate set from the index, then re-rank with full-precision
        // exact distances. Packed scoring still visits the entire collection;
        // only the full-precision reranking candidate set is reduced.
        const RERANK_OVERFETCH: usize = 32;
        let k = query.k.max(1);
        let collection_count = manager.count().max(1);
        // An RLS predicate can reject every normally overfetched candidate.
        // Consider the whole index before authorizing and exact ranking;
        // limiting first would lose lower-scoring records the caller may read.
        let mut candidates_left = if rls_enabled || effective_vector_filter(query).is_some() {
            usize::MAX
        } else {
            k.saturating_mul(RERANK_OVERFETCH)
        };
        // Deleted and replaced vectors stay in the index. They must not take the
        // places of vectors that can be found.
        let indexed = state.index.read().len();
        let mut search_k = candidates_left.saturating_add(indexed.saturating_sub(collection_count));
        let nearest = |count: usize| -> RedDBResult<Vec<_>> {
            let index = state.index.read();
            if crate::runtime::function_budget::active() {
                index.search_checked(
                    vector,
                    count,
                    metric,
                    crate::runtime::function_budget::charge,
                )
            } else {
                Ok(index.search(vector, count, metric))
            }
        };
        stats.approximate_distance_evaluations = indexed as u64;
        let mut raw = nearest(search_k)?;
        let mut visited = std::collections::HashSet::new();
        let mut top = VectorTopK::new(k);
        let filter = effective_vector_filter(query);
        let prepared_query =
            crate::storage::engine::simd_distance::PreparedQuery::new(vector, metric);
        let needs_metadata = rls_enabled || filter.is_some();
        loop {
            for hit in &raw {
                if candidates_left == 0 {
                    break;
                }
                if visited.contains(&hit.entity_id) {
                    continue;
                }
                crate::runtime::function_budget::charge(1)?;
                stats.candidates_examined += 1;
                let (entity, metadata) = if needs_metadata {
                    let Some((entity, metadata)) = db.store().try_get_with_metadata(
                        &query.collection,
                        hit.entity_id,
                        usize::MAX,
                    )?
                    else {
                        stats.visibility_rejected += 1;
                        continue;
                    };
                    (entity, metadata)
                } else {
                    let Some(entity) =
                        db.store()
                            .try_get(&query.collection, hit.entity_id, usize::MAX)?
                    else {
                        stats.visibility_rejected += 1;
                        continue;
                    };
                    (entity, None)
                };
                // The TurboQuant index is append-only and never prunes
                // deleted/superseded vectors (#673/#688 own removal). Post-
                // filter every candidate through the current-snapshot
                // visibility gate — which hides any tombstoned/superseded
                // physical version (`xmax != 0`) even in autocommit (where
                // there is no captured snapshot context) — so a deleted or
                // version-superseded vector never reaches the results.
                if !crate::runtime::impl_core::entity_visible_under_current_snapshot(&entity) {
                    stats.visibility_rejected += 1;
                    continue;
                }
                candidates_left -= 1;
                if rls_enabled
                    && !runtime.search_entity_rls_allowed_with_metadata(
                        &query.collection,
                        &entity,
                        Some(metadata.as_ref()),
                        &mut rls_cache,
                    )
                {
                    stats.rls_rejected += 1;
                    continue;
                }
                if let Some(filter) = filter.as_ref() {
                    if !runtime_vector_metadata_matches_filter(metadata.as_ref(), filter) {
                        stats.metadata_rejected += 1;
                        continue;
                    }
                }
                // Exact re-rank against the stored full-precision vector using
                // PreparedQuery SIMD (AVX/FMA or NEON, reusing query norm).
                let (score, distance) = match &entity.data {
                    EntityData::Vector(data) => {
                        stats.exact_distance_evaluations += 1;
                        let raw_distance = prepared_query.distance(&data.dense);
                        let score = match metric {
                            DistanceMetric::Cosine => 1.0 - raw_distance,
                            DistanceMetric::InnerProduct | DistanceMetric::L2 => -raw_distance,
                        };
                        (score, raw_distance)
                    }
                    _ => {
                        let distance = match metric {
                            DistanceMetric::Cosine => 1.0 - hit.score,
                            DistanceMetric::InnerProduct | DistanceMetric::L2 => -hit.score,
                        };
                        (hit.score, distance)
                    }
                };
                if let Some(threshold) = query.threshold {
                    let pass = match metric {
                        DistanceMetric::L2 => distance <= threshold,
                        DistanceMetric::Cosine | DistanceMetric::InnerProduct => score >= threshold,
                    };
                    if !pass {
                        continue;
                    }
                }
                top.consider(&entity, score, distance);
            }
            if candidates_left == 0 || raw.len() < search_k {
                break;
            }
            // Vectors of open and undone transactions took these places. Look
            // further away for the ones that this statement can see.
            visited.extend(raw.iter().map(|hit| hit.entity_id));
            search_k = search_k.saturating_mul(4);
            stats.approximate_distance_evaluations += state.index.read().len() as u64;
            raw = nearest(search_k)?;
        }
        stats.peak_topk_entries = top.len() as u64;
        return Ok(top.finish());
    }

    let snapshot = crate::runtime::impl_core::capture_current_snapshot();
    let filter = effective_vector_filter(query);
    let prepared_query = crate::storage::engine::simd_distance::PreparedQuery::new(vector, metric);
    let k = query.k.max(1);
    let mut top = VectorTopK::new(k);

    // Exact-reranked SQ8 quantized vector cache (`M-05` / `M-19`):
    // - 4× smaller RAM & scan bandwidth via 4-way cache-tiled `f32 × u8` SIMD
    // - EXACT mode: mathematically provable Cauchy-Schwarz lower-bound pruning
    //   (strict `lower_bound > worst_distance` so recall & tie-breaking stay
    //   100% identical to full FP32 exact scan)
    // - APPROXIMATE mode: exact FP32 rerank of the `k * overfetch` nearest
    //   visible rows (the full collection when RLS or metadata filter is active)
    let snapshot_blocks_sq8 = snapshot.as_ref().is_some_and(|ctx| {
        ctx.branch.is_some()
            || ctx.requires_index_fallback
            || ctx.serializable_reader.is_some()
            || !ctx.own_xids.is_empty()
    });
    let sq8_eligible = crate::storage::engine::vector_sq8::vector_sq8_enabled()
        && !snapshot_blocks_sq8
        && !branch_view
        && crate::runtime::impl_core::current_tenant().is_none()
        && manager.count() >= crate::storage::engine::vector_sq8::MIN_SQ8_VECTORS;
    let backing_state = || {
        if !manager.has_backing() {
            return None;
        }
        manager
            .try_with_pinned_backing(|v| Ok((v.backing_revision(), v.total_entities())))
            .ok()
            .flatten()
    };
    let sq8_generation = sq8_eligible.then(|| {
        let backing = backing_state();
        crate::storage::engine::vector_sq8::VectorCollectionGeneration {
            source: std::sync::Arc::downgrade(&manager),
            dim: vector.len(),
            count: manager.count(),
            backing,
            segment_revisions: manager.checkpoint_revisions(),
        }
    });

    if let Some(ref generation) = sq8_generation {
        if let Some((sq8_index, changed)) =
            db.vector_sq8_cache()
                .get_usable(&query.collection, generation, &manager, backing_state)
        {
            if let Some(sq8_query) = sq8_index.prepare(vector, metric) {
                let score_of = |distance: f32| match metric {
                    DistanceMetric::Cosine => 1.0 - distance,
                    DistanceMetric::InnerProduct | DistanceMetric::L2 => -distance,
                };
                let threshold_max_dist = query.threshold.map(|t| match metric {
                    DistanceMetric::L2 => t,
                    DistanceMetric::Cosine => (1.0 - t) + 1e-6,
                    DistanceMetric::InnerProduct => (-t) + 1e-6,
                });

                let rows = sq8_index.len();
                let mut examined = 0u64;
                let mut reranked = 0u64;
                let is_approx = query.mode == VectorSearchMode::Approximate;
                // An approximate search compares only this many of the nearest
                // rows at full precision. Rows hidden from this statement do not
                // count: they must not take the place of rows it can return.
                let mut rerank_left = (is_approx && !rls_enabled && filter.is_none()).then(|| {
                    k.saturating_mul(crate::storage::engine::vector_sq8::SQ8_APPROX_OVERFETCH)
                });
                if is_approx {
                    stats.access_path = "vector_sq8_approx_rerank".to_string();
                    stats.mode_executed = "approximate".to_string();
                    stats.index_used = true;
                    stats.fallback_reason = None;
                    stats.approximate_distance_evaluations = rows as u64;
                } else {
                    stats.access_path = "vector_exact_scan".to_string();
                    stats.mode_executed = "exact".to_string();
                }

                // Compare one row at full precision. The copy only finds
                // candidates: visibility, policies and filters are checked here.
                let mut compare = |id: EntityId,
                                   top: &mut VectorTopK,
                                   stats: &mut VectorQueryStats|
                 -> RedDBResult<VectorCandidate> {
                    stats.candidates_examined += 1;
                    let visible = |entity: &UnifiedEntity| {
                        (snapshot.is_some() || entity.xmax == 0)
                            && crate::runtime::impl_core::entity_visible_with_context(
                                snapshot.as_ref(),
                                entity,
                            )
                    };
                    let mut rank = |entity: &UnifiedEntity| {
                        let EntityData::Vector(data) = &entity.data else {
                            return;
                        };
                        if data.dense.len() != vector.len() {
                            return;
                        }
                        stats.exact_distance_evaluations += 1;
                        reranked += 1;
                        let distance = prepared_query.distance(&data.dense);
                        let score = score_of(distance);
                        if query.threshold.is_some_and(|threshold| match metric {
                            DistanceMetric::L2 => distance > threshold,
                            DistanceMetric::Cosine | DistanceMetric::InnerProduct => {
                                score < threshold
                            }
                        }) {
                            return;
                        }
                        top.consider(entity, score, distance);
                    };
                    if !rls_enabled {
                        let outcome = visit_vector_candidate(
                            &manager,
                            id,
                            filter.as_ref(),
                            visible,
                            &mut rank,
                        )?;
                        match outcome {
                            VectorCandidate::Visited => {}
                            VectorCandidate::NotVisible => stats.visibility_rejected += 1,
                            VectorCandidate::Filtered => stats.metadata_rejected += 1,
                        }
                        return Ok(outcome);
                    }
                    // Row policies can run arbitrary reads, so evaluate them on
                    // an owned copy outside the segment lock.
                    let row =
                        db.store()
                            .try_get_with_metadata(&query.collection, id, usize::MAX)?;
                    let Some((entity, metadata)) = row.filter(|(entity, _)| visible(entity)) else {
                        stats.visibility_rejected += 1;
                        return Ok(VectorCandidate::NotVisible);
                    };
                    if !runtime.search_entity_rls_allowed_with_metadata(
                        &query.collection,
                        &entity,
                        Some(metadata.as_ref()),
                        &mut rls_cache,
                    ) {
                        stats.rls_rejected += 1;
                        return Ok(VectorCandidate::Filtered);
                    }
                    if filter.as_ref().is_some_and(|filter| {
                        !runtime_vector_metadata_matches_filter(metadata.as_ref(), filter)
                    }) {
                        stats.metadata_rejected += 1;
                        return Ok(VectorCandidate::Filtered);
                    }
                    rank(&entity);
                    Ok(VectorCandidate::Visited)
                };

                // The copy is out of date for these rows, so read them first.
                for &id in &changed {
                    crate::runtime::function_budget::charge(1)?;
                    compare(id, &mut top, stats)?;
                }

                // Visit the nearest candidates first, in batches, instead of
                // sorting all of them. Results do not depend on the visit order:
                // `VectorTopK` ranks by exact score, then entity ID.
                let first_batch = rerank_left.unwrap_or(k.saturating_mul(4).max(64));
                let mut batch_len = first_batch;
                let mut sort_batch = true;
                // Hold one block of candidates, or one batch of the nearest ones,
                // at a time: a full list would grow with the collection.
                let mut candidates = Vec::new();
                let mut next_row = 0usize;
                let mut last_visited = None;
                loop {
                    if candidates.is_empty() {
                        if rerank_left.is_some() {
                            candidates = sq8_index.nearest_after(
                                &sq8_query,
                                last_visited.as_ref(),
                                batch_len,
                            );
                            last_visited = candidates
                                .iter()
                                .copied()
                                .max_by(crate::storage::engine::vector_sq8::cmp_sq8_candidate);
                        } else {
                            let end = next_row
                                .saturating_add(crate::storage::engine::vector_sq8::SQ8_SCORE_BLOCK)
                                .min(rows);
                            sq8_index.score_rows(&sq8_query, next_row..end, &mut candidates);
                            next_row = end;
                            batch_len = first_batch;
                            sort_batch = true;
                        }
                        if candidates.is_empty() {
                            break;
                        }
                    }
                    if !is_approx {
                        if let Some(worst) = top.worst_distance() {
                            // The worst retained score never drops, so candidates
                            // that cannot reach it now can never enter. Compare
                            // scores: a rounded tie is still decided by entity ID.
                            let worst_score = score_of(worst);
                            let before = candidates.len();
                            candidates.retain(|cand| {
                                score_of(cand.lower_bound).partial_cmp(&worst_score)
                                    != Some(std::cmp::Ordering::Less)
                            });
                            let dropped = (before - candidates.len()) as u64;
                            crate::runtime::function_budget::charge(dropped)?;
                        }
                    }
                    let batch = batch_len.min(candidates.len());
                    if batch < candidates.len() {
                        candidates.select_nth_unstable_by(
                            batch - 1,
                            crate::storage::engine::vector_sq8::cmp_sq8_candidate,
                        );
                    }
                    if sort_batch {
                        candidates[..batch].sort_unstable_by(
                            crate::storage::engine::vector_sq8::cmp_sq8_candidate,
                        );
                    }
                    if is_approx && rerank_left.is_none() {
                        // Every remaining candidate is visited, so ordering the
                        // rest would not save any work.
                        batch_len = usize::MAX;
                        sort_batch = false;
                    } else {
                        batch_len = batch_len.saturating_mul(2);
                    }
                    for cand in candidates.drain(..batch) {
                        if rerank_left == Some(0) {
                            break;
                        }
                        crate::runtime::function_budget::charge(1)?;
                        if !changed.is_empty() && changed.binary_search(&cand.entity_id).is_ok() {
                            continue;
                        }
                        if threshold_max_dist.is_some_and(|max_d| cand.lower_bound > max_d)
                            || (!is_approx
                                && top
                                    .worst_distance()
                                    .is_some_and(|worst_d| cand.lower_bound > worst_d))
                        {
                            rerank_left = rerank_left.map(|left| left - 1);
                            continue;
                        }
                        examined += 1;
                        if let VectorCandidate::Visited = compare(cand.entity_id, &mut top, stats)?
                        {
                            rerank_left = rerank_left.map(|left| left - 1);
                        }
                    }
                    if rerank_left == Some(0) {
                        break;
                    }
                }
                crate::storage::engine::vector_sq8::record_sq8_search_stats(
                    rows as u64 - examined,
                    reranked,
                );
                stats.peak_topk_entries = top.len() as u64;
                return Ok(top.finish());
            }
        }
    }

    stats.access_path = "vector_exact_scan".to_string();
    stats.mode_executed = "exact".to_string();
    if query.mode == VectorSearchMode::Approximate {
        stats.fallback_reason = Some(
            if branch_view {
                "branch snapshot requires versioned candidates"
            } else {
                "no operational approximate index"
            }
            .to_string(),
        );
    }

    let sq8_global_budget = if sq8_generation.is_some() {
        crate::storage::engine::vector_sq8::default_vector_sq8_budget_bytes(
            runtime
                .memory_accounting()
                .share_bytes(crate::storage::memory_pools::MemoryPool::IndexMemory),
        )
    } else {
        0
    };
    let mut sq8_builder = sq8_generation.as_ref().and_then(|generation| {
        let build_budget = db
            .vector_sq8_cache()
            .allowed_build_budget(&query.collection, sq8_global_budget);
        (build_budget > 0).then(|| {
            crate::storage::engine::vector_sq8::Sq8Builder::new(
                generation.dim,
                generation.count,
                build_budget,
            )
        })
    });

    // Read hidden versions only when they have a cache to go to.
    let physical = sq8_builder.is_some();
    let mut consider = |entity: &UnifiedEntity,
                        preloaded_metadata: Option<Option<&Metadata>>|
     -> RedDBResult<()> {
        stats.candidates_examined += 1;
        let visible = (snapshot.is_some() || entity.xmax == 0)
            && crate::runtime::impl_core::entity_visible_with_context(snapshot.as_ref(), entity);
        // Piggyback SQ8 quantization on every stored matching-dim vector before
        // visibility and query-specific RLS/metadata filtering. The cache key
        // counts stored rows and does not change on commit, so a row left out
        // because only this snapshot cannot see it would stay lost to later
        // searches. They check visibility again when they rerank.
        if let EntityData::Vector(data) = &entity.data {
            if data.dense.len() == vector.len() {
                if let Some(builder) = sq8_builder.as_mut() {
                    builder.push(entity.id, &data.dense);
                }
            }
        }
        if !visible {
            stats.visibility_rejected += 1;
            return Ok(());
        }
        if rls_enabled
            && !runtime.search_entity_rls_allowed_with_metadata(
                &query.collection,
                entity,
                preloaded_metadata,
                &mut rls_cache,
            )
        {
            stats.rls_rejected += 1;
            return Ok(());
        }
        if let Some(filter) = filter.as_ref() {
            let matched = match preloaded_metadata {
                Some(metadata) => runtime_vector_metadata_matches_filter(metadata, filter),
                None => {
                    runtime_vector_entity_matches_filter(db, &query.collection, entity.id, filter)?
                }
            };
            if !matched {
                stats.metadata_rejected += 1;
                return Ok(());
            }
        }
        let EntityData::Vector(data) = &entity.data else {
            return Ok(());
        };
        if data.dense.len() != vector.len() {
            return Ok(());
        }
        stats.exact_distance_evaluations += 1;
        let distance = prepared_query.distance(&data.dense);
        let score = match metric {
            DistanceMetric::Cosine => 1.0 - distance,
            DistanceMetric::InnerProduct | DistanceMetric::L2 => -distance,
        };
        if query.threshold.is_some_and(|threshold| match metric {
            DistanceMetric::L2 => distance > threshold,
            DistanceMetric::Cosine | DistanceMetric::InnerProduct => score < threshold,
        }) {
            return Ok(());
        }
        top.consider(entity, score, distance);
        Ok(())
    };
    // The segment cursor fixes membership and append boundaries without an
    // O(N) ID list. Scoring, top-k copies and reentrant policies stay outside
    // segment locks; only one bounded payload batch is resident here.
    let cold_cursor = {
        let store = db.store();
        let _publication = store.vault_publication_lock.lock();
        if physical {
            manager.try_paged_physical_cursor()?
        } else {
            manager.try_paged_entity_cursor(snapshot.clone())?
        }
    };
    if let Some(cursor) = cold_cursor {
        for record in cursor {
            crate::runtime::function_budget::charge(1)?;
            let (entity, metadata) = record?;
            consider(&entity, Some(metadata.as_ref()))?;
        }
    } else {
        let mut scan_error: Option<RedDBError> = None;
        let before_work = || crate::runtime::function_budget::charge(1).is_ok();
        let consume = |batch: &[UnifiedEntity]| {
            if crate::runtime::function_budget::charge(0).is_err() {
                return false;
            }
            for entity in batch {
                if crate::runtime::function_budget::charge(1).is_err() {
                    return false;
                }
                if let Err(err) = consider(entity, None) {
                    scan_error = Some(err);
                    return false;
                }
            }
            true
        };
        if physical {
            manager.scan_physical_batches(before_work, consume);
        } else {
            manager.scan_batches(snapshot.as_ref(), before_work, consume);
        }
        if let Some(err) = scan_error {
            return Err(err);
        }
    }
    crate::runtime::function_budget::charge(0)?;
    if let (Some(generation), Some(builder)) = (sq8_generation, sq8_builder) {
        if let Some(index) = builder.finish(generation) {
            db.vector_sq8_cache()
                .publish(&query.collection, index, sq8_global_budget);
        }
    }
    stats.peak_topk_entries = top.len() as u64;
    Ok(top.finish())
}

enum VectorCandidate {
    Visited,
    NotVisible,
    Filtered,
}

/// Run `visit` on a candidate that is visible and matches `filter`.
///
/// Resident entities are borrowed under the segment lock rather than cloned, so
/// a rejected candidate never copies its vector. `visible` and `visit` must not
/// read the store.
fn visit_vector_candidate(
    manager: &crate::storage::unified::SegmentManager,
    id: EntityId,
    filter: Option<&VectorMetadataFilter>,
    visible: impl Fn(&UnifiedEntity) -> bool,
    mut visit: impl FnMut(&UnifiedEntity),
) -> RedDBResult<VectorCandidate> {
    let resident = manager.get_with_metadata(id, |entity, fields| {
        if !visible(entity) {
            return VectorCandidate::NotVisible;
        }
        if let Some(filter) = filter {
            let fields = fields();
            if !runtime_metadata_matches_vector_filter(&|key| fields?.get(key), filter) {
                return VectorCandidate::Filtered;
            }
        }
        visit(entity);
        VectorCandidate::Visited
    });
    if let Some(candidate) = resident {
        return Ok(candidate);
    }
    // Cold records decode the entity and its metadata together.
    let Some((entity, metadata, _)) = manager.try_get_cold_with_metadata(id, usize::MAX)? else {
        return Ok(VectorCandidate::NotVisible);
    };
    if !visible(&entity) {
        return Ok(VectorCandidate::NotVisible);
    }
    if filter
        .is_some_and(|filter| !runtime_vector_metadata_matches_filter(metadata.as_ref(), filter))
    {
        return Ok(VectorCandidate::Filtered);
    }
    visit(&entity);
    Ok(VectorCandidate::Visited)
}

pub(crate) fn runtime_vector_record_matches_filter(
    db: &RedDB,
    collection: &str,
    record: &UnifiedRecord,
    filter: &VectorMetadataFilter,
) -> RedDBResult<bool> {
    let entity_id = record
        .get("entity_id")
        .or_else(|| record.get("rid"))
        .and_then(|value| match value {
            Value::UnsignedInteger(value) => Some(EntityId::new(*value)),
            Value::Integer(value) if *value >= 0 => Some(EntityId::new(*value as u64)),
            _ => None,
        });

    let Some(entity_id) = entity_id else {
        return Ok(false);
    };

    let metadata = db
        .store()
        .try_get_metadata(collection, entity_id, usize::MAX)?;
    Ok(runtime_vector_metadata_matches_filter(
        metadata.as_ref(),
        filter,
    ))
}

fn runtime_vector_entity_matches_filter(
    db: &RedDB,
    collection: &str,
    entity_id: EntityId,
    filter: &VectorMetadataFilter,
) -> RedDBResult<bool> {
    let metadata = db
        .store()
        .try_get_metadata(collection, entity_id, usize::MAX)?;
    Ok(runtime_vector_metadata_matches_filter(
        metadata.as_ref(),
        filter,
    ))
}

fn runtime_vector_metadata_matches_filter(
    metadata: Option<&Metadata>,
    filter: &VectorMetadataFilter,
) -> bool {
    runtime_metadata_matches_vector_filter(&|key| metadata?.get(key), filter)
}

/// `field` returns the stored value of a metadata field.
fn runtime_metadata_matches_vector_filter<'m>(
    field: &impl Fn(&str) -> Option<&'m UnifiedMetadataValue>,
    filter: &VectorMetadataFilter,
) -> bool {
    evaluate_vector_metadata_filter(field, filter) == Some(true)
}

/// `None` is unknown, because the entry has no value to compare.
fn evaluate_vector_metadata_filter<'m>(
    field: &impl Fn(&str) -> Option<&'m UnifiedMetadataValue>,
    filter: &VectorMetadataFilter,
) -> Option<bool> {
    match filter {
        VectorMetadataFilter::GeoRadius {
            key,
            center_lat,
            center_lon,
            radius_km,
        } => match field(key) {
            None | Some(UnifiedMetadataValue::Null) => None,
            Some(value) => Some(runtime_metadata_geo_point(value).is_some_and(|(lat, lon)| {
                crate::geo::haversine_km(*center_lat, *center_lon, lat, lon) <= *radius_km
            })),
        },
        VectorMetadataFilter::And(filters) => all_true(
            filters
                .iter()
                .map(|filter| evaluate_vector_metadata_filter(field, filter)),
        ),
        VectorMetadataFilter::Or(filters) => any_true(
            filters
                .iter()
                .map(|filter| evaluate_vector_metadata_filter(field, filter)),
        ),
        VectorMetadataFilter::Not(inner) => {
            evaluate_vector_metadata_filter(field, inner).map(|matched| !matched)
        }
        VectorMetadataFilter::Eq(key, _)
        | VectorMetadataFilter::Ne(key, _)
        | VectorMetadataFilter::Gt(key, _)
        | VectorMetadataFilter::Gte(key, _)
        | VectorMetadataFilter::Lt(key, _)
        | VectorMetadataFilter::Lte(key, _)
        | VectorMetadataFilter::In(key, _)
        | VectorMetadataFilter::NotIn(key, _)
        | VectorMetadataFilter::Contains(key, _)
        | VectorMetadataFilter::StartsWith(key, _)
        | VectorMetadataFilter::EndsWith(key, _)
        | VectorMetadataFilter::Exists(key)
        | VectorMetadataFilter::NotExists(key) => {
            // Each of these reads one key. Lists and references are compared
            // as text, so only they need a converted copy.
            let converted;
            let value = match field(key) {
                None | Some(UnifiedMetadataValue::Null) => None,
                Some(UnifiedMetadataValue::Bool(value)) => Some(MetadataValueRef::Bool(*value)),
                Some(UnifiedMetadataValue::Int(value)) => Some(MetadataValueRef::Integer(*value)),
                Some(UnifiedMetadataValue::Float(value)) => Some(MetadataValueRef::Float(*value)),
                Some(UnifiedMetadataValue::String(value)) => Some(MetadataValueRef::String(value)),
                Some(value) => {
                    converted = runtime_vector_metadata_value(value);
                    converted.as_ref().and_then(VectorMetadataValue::borrowed)
                }
            };
            filter.evaluate_with(&|_| value)
        }
    }
}

fn runtime_metadata_geo_point(value: &UnifiedMetadataValue) -> Option<(f64, f64)> {
    let fields = match value {
        UnifiedMetadataValue::Geo { lat, lon } => vec![
            ("lat".to_string(), Value::Float(*lat)),
            ("lon".to_string(), Value::Float(*lon)),
        ],
        UnifiedMetadataValue::Object(object) => object
            .iter()
            .filter_map(|(key, value)| {
                runtime_metadata_geo_field_value(value).map(|value| (key.clone(), value))
            })
            .collect(),
        _ => return None,
    };
    crate::geo::recognize_geo_fields(|key| {
        fields
            .iter()
            .find_map(|(field, value)| (field == key).then_some(value))
    })
}

fn runtime_metadata_geo_field_value(value: &UnifiedMetadataValue) -> Option<Value> {
    match value {
        UnifiedMetadataValue::Int(value) => Some(Value::Integer(*value)),
        UnifiedMetadataValue::Float(value) => Some(Value::Float(*value)),
        _ => None,
    }
}

pub(crate) fn runtime_vector_metric(db: &RedDB, query: &VectorQuery) -> DistanceMetric {
    query
        .metric
        .or_else(|| {
            db.collection_contract(&query.collection)
                .and_then(|contract| contract.vector_metric)
        })
        .unwrap_or(DistanceMetric::Cosine)
}

fn validate_vector_query_shape(db: &RedDB, query: &VectorQuery, vector: &[f32]) -> RedDBResult<()> {
    if let Some(expected) = db
        .collection_contract(&query.collection)
        .and_then(|contract| contract.vector_dimension)
    {
        if expected != vector.len() {
            return Err(RedDBError::Query(format!(
                "vector dimension mismatch for collection '{}': expected {}, got {}",
                query.collection,
                expected,
                vector.len()
            )));
        }
    }
    Ok(())
}

fn runtime_vector_record_within_threshold(
    record: &UnifiedRecord,
    metric: DistanceMetric,
    threshold: f32,
) -> bool {
    match metric {
        DistanceMetric::L2 => record
            .get("distance")
            .and_then(runtime_value_number)
            .is_some_and(|distance| distance <= threshold as f64),
        DistanceMetric::Cosine | DistanceMetric::InnerProduct => {
            runtime_record_rank_score(record) >= threshold as f64
        }
    }
}

#[cfg(test)]
mod b50_cold_vector_metadata_tests {
    use crate::api::RedDBOptions;
    use crate::runtime::RedDBRuntime;
    use crate::storage::unified::{EntityId, MetadataValue};
    use reddb_types::Value;

    fn extract_contents(result: &crate::runtime::RuntimeQueryResult) -> Vec<String> {
        result
            .result
            .records
            .iter()
            .filter_map(|rec| match rec.get("content") {
                Some(Value::Text(s)) => Some(s.to_string()),
                _ => None,
            })
            .collect()
    }

    #[test]
    fn b50_filtered_vector_search_preserves_metadata_across_checkpoint_and_cold_reopen() {
        for (label, paged, explicit_checkpoint) in [
            ("bounded_paged_ckpt", true, true),
            ("bounded_paged_wal_replay", true, false),
            ("embedded_ckpt", false, true),
        ] {
            let dir = tempfile::tempdir().expect("tempdir");
            let path = dir.path().join(format!("b50_{label}.rdb"));
            let open_opts = || -> RedDBOptions {
                if paged {
                    let mut opts =
                        RedDBOptions::persistent(&path).with_memory_budget(64 * 1024 * 1024);
                    opts.bounded_disk_residency = true;
                    opts
                } else {
                    RedDBOptions::embedded_single_file(&path).expect("embedded options")
                }
            };

            let mut tech_ids = Vec::new();
            {
                let rt = RedDBRuntime::with_options(open_opts()).expect("open initial");
                rt.execute_query("CREATE VECTOR emb DIM 4 METRIC cosine")
                    .expect("create vector collection");

                // Insert 72 vectors (> MIN_SQ8_VECTORS=64) so cold reopen exercises
                // cold_cursor exact scan, warm SQ8 cache, AND TurboQuant approximate search:
                // - 6 matching via `VECTOR (embedding, content, metadata)` JSON column
                // - 6 matching via `WITH METADATA (...)`
                // - 60 non-matching (`category='art'` / `category='news'`)
                for i in 0..6usize {
                    let y = 0.01 * (i as f32 + 1.0);
                    let res = rt
                        .execute_query(&format!(
                            "INSERT INTO emb VECTOR (embedding, content, metadata) \
                             VALUES ([1.0, {y:.4}, 0.0, 0.0], 'json-tech-{i}', \
                             '{{\"category\":\"tech\",\"tier\":1}}')"
                        ))
                        .expect("insert json metadata vector");
                    if let Some(id) = res
                        .result
                        .records
                        .first()
                        .and_then(|r| r.get("entity_id").or_else(|| r.get("id")))
                        .and_then(|v| match v {
                            Value::UnsignedInteger(u) => Some(EntityId::new(*u)),
                            Value::Integer(n) if *n >= 0 => Some(EntityId::new(*n as u64)),
                            _ => None,
                        })
                    {
                        tech_ids.push(id);
                    }
                }
                for i in 0..6usize {
                    let y = 0.02 * (i as f32 + 1.0);
                    rt.execute_query(&format!(
                        "INSERT INTO emb VECTOR (dense, content) \
                         VALUES ([1.0, {y:.4}, 0.05, 0.0], 'with-tech-{i}') \
                         WITH METADATA (category='tech', tier=2)"
                    ))
                    .expect("insert WITH METADATA vector");
                }
                for i in 0..60usize {
                    let cat = if i % 2 == 0 { "art" } else { "news" };
                    let y = 0.001 * (i as f32 + 1.0);
                    // Make non-matching vectors even closer to [1,0,0,0] so unfiltered
                    // top-k would be 100% art/news unless metadata filtering works.
                    rt.execute_query(&format!(
                        "INSERT INTO emb VECTOR (embedding, content, metadata) \
                         VALUES ([1.0, {y:.5}, 0.0, 0.0], '{cat}-{i}', \
                         '{{\"category\":\"{cat}\",\"tier\":9}}')"
                    ))
                    .expect("insert non-matching vector");
                }

                // Live verification before checkpoint/reopen.
                let live_exact = rt
                    .execute_query(
                        "VECTOR SEARCH emb SIMILAR TO [1.0, 0.0, 0.0, 0.0] \
                         WHERE category = 'tech' MODE EXACT LIMIT 12",
                    )
                    .expect("live exact filtered search");
                assert_eq!(
                    live_exact.result.records.len(),
                    12,
                    "{label}: live exact filtered search should return all 12 tech vectors"
                );
                assert_eq!(
                    live_exact
                        .result
                        .stats
                        .vector
                        .as_ref()
                        .expect("vector stats")
                        .metadata_rejected,
                    60,
                    "{label}: live exact should reject only the 60 non-tech vectors"
                );

                if explicit_checkpoint {
                    rt.checkpoint().expect("checkpoint");
                }
            }

            // Reopen from disk (cold backing active for bounded_paged_ckpt).
            let rt = RedDBRuntime::with_options(open_opts()).expect("cold reopen");
            if paged && explicit_checkpoint {
                let mgr = rt
                    .db()
                    .store()
                    .get_collection("emb")
                    .expect("reopened collection");
                assert!(
                    mgr.has_backing(),
                    "{label}: reopened bounded collection must be cold-backed on disk"
                );
            }

            // 1) First exact filtered search (cold_cursor path; populates SQ8 cache).
            let cold_exact_1 = rt
                .execute_query(
                    "VECTOR SEARCH emb SIMILAR TO [1.0, 0.0, 0.0, 0.0] \
                     WHERE category = 'tech' MODE EXACT LIMIT 12",
                )
                .expect("cold exact filtered search #1");
            let contents_1 = extract_contents(&cold_exact_1);
            assert_eq!(
                contents_1.len(),
                12,
                "{label}: cold exact #1 lost vector metadata after reopen: got {contents_1:?}"
            );
            assert_eq!(
                contents_1
                    .iter()
                    .filter(|c| c.starts_with("json-tech-"))
                    .count(),
                6,
                "{label}: all 6 JSON-column metadata vectors must survive cold reopen"
            );
            assert_eq!(
                contents_1
                    .iter()
                    .filter(|c| c.starts_with("with-tech-"))
                    .count(),
                6,
                "{label}: all 6 WITH METADATA vectors must survive cold reopen"
            );
            let stats_1 = cold_exact_1
                .result
                .stats
                .vector
                .as_ref()
                .expect("vector stats");
            assert_eq!(
                stats_1.metadata_rejected, 60,
                "{label}: cold exact #1 metadata_rejected should be 60, not 72"
            );

            // 2) Second exact filtered search (warm SQ8 cache path over cold backing).
            let cold_exact_2 = rt
                .execute_query(
                    "VECTOR SEARCH emb SIMILAR TO [1.0, 0.0, 0.0, 0.0] \
                     WHERE category = 'tech' AND tier = 2 MODE EXACT LIMIT 10",
                )
                .expect("cold exact filtered search #2 (SQ8 path)");
            let contents_2 = extract_contents(&cold_exact_2);
            assert_eq!(
                contents_2.len(),
                6,
                "{label}: SQ8 cold exact search should return all 6 tier=2 tech vectors"
            );
            assert!(
                contents_2.iter().all(|c| c.starts_with("with-tech-")),
                "{label}: unexpected SQ8 cold results: {contents_2:?}"
            );

            // 3) Approximate filtered search (TurboQuant index path over cold backing).
            let cold_approx = rt
                .execute_query(
                    "VECTOR SEARCH emb SIMILAR TO [1.0, 0.0, 0.0, 0.0] \
                     WHERE category = 'tech' MODE APPROXIMATE LIMIT 12",
                )
                .expect("cold approximate filtered search (turbo path)");
            let contents_approx = extract_contents(&cold_approx);
            assert_eq!(
                contents_approx.len(),
                12,
                "{label}: TurboQuant approximate cold search lost vector metadata: got {contents_approx:?}"
            );
            assert_eq!(
                cold_approx
                    .result
                    .stats
                    .vector
                    .as_ref()
                    .expect("vector stats")
                    .metadata_rejected,
                60,
                "{label}: TurboQuant approximate metadata_rejected should be 60"
            );

            // 4) Direct store metadata accessors & search_ivf on cold backing.
            for id in &tech_ids {
                let md = rt
                    .db()
                    .store()
                    .get_metadata("emb", *id)
                    .expect("store.get_metadata must read cold backing");
                assert_eq!(
                    md.get("category"),
                    Some(&MetadataValue::String("tech".to_string()))
                );
                let (entity, md2) = rt
                    .db()
                    .store()
                    .try_get_with_metadata("emb", *id, usize::MAX)
                    .expect("try_get_with_metadata")
                    .expect("entity exists");
                assert_eq!(entity.id, *id);
                assert_eq!(
                    md2.as_ref().and_then(|m| m.get("category")),
                    Some(&MetadataValue::String("tech".to_string()))
                );
            }
            let ivf = rt
                .search_ivf("emb", &[1.0, 0.0, 0.0, 0.0], 5, 4, Some(2))
                .expect("search_ivf must scan cold-backed vectors");
            assert_eq!(
                ivf.matches.len(),
                5,
                "{label}: search_ivf should return top 5"
            );
        }
    }

    #[test]
    fn b50_vector_rls_preserves_metadata_after_cold_reopen() {
        use crate::auth::Role;
        use crate::runtime::authorized_search::AuthorizedSearch;
        use crate::runtime::execution_context::{with_snapshot_bundle, SnapshotBundle};
        use crate::runtime::statement_frame::test_support::FakeReadFrame;

        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("b50_rls.rdb");
        let open_opts = || {
            let mut opts = RedDBOptions::persistent(&path).with_memory_budget(64 * 1024 * 1024);
            opts.bounded_disk_residency = true;
            opts
        };

        {
            let rt = RedDBRuntime::with_options(open_opts()).expect("open");
            for sql in [
                "CREATE VECTOR rls_vecs DIM 2 METRIC cosine",
                "INSERT INTO rls_vecs VECTOR (dense, content) VALUES ([1.0, 0.0], 'bob-secret') \
                 WITH METADATA (owner='bob')",
                "INSERT INTO rls_vecs VECTOR (dense, content) VALUES ([0.8, 0.6], 'alice-visible') \
                 WITH METADATA (owner='alice')",
                "CREATE POLICY own ON VECTORS OF rls_vecs FOR SELECT TO read \
                 USING (metadata.owner=CURRENT_USER())",
                "ALTER TABLE rls_vecs ENABLE ROW LEVEL SECURITY",
            ] {
                rt.execute_query(sql).expect(sql);
            }
            rt.checkpoint().expect("checkpoint");
        }

        let rt = RedDBRuntime::with_options(open_opts()).expect("reopen");
        assert!(
            rt.db()
                .store()
                .get_collection("rls_vecs")
                .expect("collection")
                .has_backing(),
            "rls_vecs must be cold-backed after reopen"
        );

        let mut frame = FakeReadFrame::with_visible(["rls_vecs".to_string()].into_iter().collect());
        frame.snapshot = rt.current_snapshot();
        with_snapshot_bundle(
            &SnapshotBundle {
                auth: Some(("bob".into(), Role::Admin)),
                ..Default::default()
            },
            || {
                let hits =
                    AuthorizedSearch::execute_similar(&rt, &frame, "rls_vecs", &[1.0, 0.0], 2, 0.0)
                        .expect("cold vector RLS search");
                assert_eq!(hits.len(), 1, "alice should see only her cold vector");
                let crate::storage::EntityData::Vector(data) = &hits[0].entity.data else {
                    panic!("expected vector entity");
                };
                assert_eq!(data.content.as_deref(), Some("alice-visible"));
            },
        );
    }
}

#[cfg(test)]
mod b144_vector_topk_tests {
    use super::*;
    use crate::storage::engine::vector_sq8::{vector_sq8_override_lock, ScopedVectorSq8Override};

    const ROWS: usize = 1500;
    const DIM: usize = 8;

    /// Every fifth vector repeats, so equal scores must fall back to entity ID.
    fn values(row: usize) -> Vec<f32> {
        let seed = if row % 5 == 0 { 0 } else { row };
        (0..DIM)
            .map(|dim| {
                let mixed = (seed * 31 + dim * 17 + 7).wrapping_mul(2_654_435_761) >> 7;
                (mixed % 2000) as f32 / 1000.0 - 1.0
            })
            .collect()
    }

    fn vector(row: usize) -> String {
        let values: Vec<String> = values(row).iter().map(|x| format!("{x:.4}")).collect();
        format!("[{}]", values.join(", "))
    }

    fn runtime(metric: &str) -> RedDBRuntime {
        let rt = RedDBRuntime::in_memory().expect("runtime");
        rt.execute_query(&format!("CREATE VECTOR v DIM {DIM} METRIC {metric}"))
            .expect("create");
        insert_rows(&rt);
        rt
    }

    fn insert_rows(rt: &RedDBRuntime) {
        for row in 0..ROWS {
            let metadata = if row % 11 == 0 {
                String::new()
            } else {
                format!(
                    " WITH METADATA (bucket={}, tag='t{}', unused='x')",
                    row % 100,
                    row % 7
                )
            };
            rt.execute_query(&format!(
                "INSERT INTO v VECTOR (dense, content) VALUES ({}, 'c{row}'){metadata}",
                vector(row)
            ))
            .expect("insert");
        }
    }

    type Hit = (u64, u64, u64, Option<Value>);

    fn search(rt: &RedDBRuntime, sql: &str) -> (Vec<Hit>, VectorQueryStats) {
        // Otherwise a repeated search only returns the stored answer.
        rt.invalidate_result_cache();
        let result = rt.execute_query(sql).expect(sql).result;
        let bits = |record: &UnifiedRecord, key: &str| match record.get(key) {
            Some(Value::Float(value)) => value.to_bits(),
            other => panic!("{key}: {other:?}"),
        };
        let hits = result
            .records
            .iter()
            .map(|record| {
                let Some(Value::UnsignedInteger(id)) = record.get("entity_id") else {
                    panic!("missing entity_id");
                };
                (
                    *id,
                    bits(record, "score"),
                    bits(record, "distance"),
                    record.get("content").cloned(),
                )
            })
            .collect();
        let stats = result.stats.vector.expect("vector stats");
        assert!(!stats.cache_hit, "the result cache answered: {sql}");
        (hits, stats)
    }

    #[test]
    fn b144_cached_search_is_bit_identical_to_the_full_scan() {
        let _lock = vector_sq8_override_lock();
        for metric in ["cosine", "l2", "inner_product"] {
            let rt = runtime(metric);
            rt.execute_query("DELETE FROM v WHERE content = 'c3'")
                .expect("delete");
            let mut cached = 0;
            for filter in [
                "",
                "WHERE bucket = 7",
                "WHERE bucket < 50 AND tag != 't3'",
                "WHERE bucket = 1 OR tag = 't2'",
                "WHERE bucket = 4242",
            ] {
                for limit in [1, 10, 64, 300, ROWS * 2] {
                    for query in [vector(0), vector(42)] {
                        let sql = format!(
                            "VECTOR SEARCH v SIMILAR TO {query} {filter} MODE EXACT LIMIT {limit}"
                        );
                        let full = {
                            let _off = ScopedVectorSq8Override::force(false);
                            search(&rt, &sql).0
                        };
                        let _on = ScopedVectorSq8Override::force(true);
                        // The first search builds the cache when it is missing.
                        search(&rt, &sql);
                        for _ in 0..5 {
                            let (hits, stats) = search(&rt, &sql);
                            assert_eq!(hits, full, "{metric}: {sql}");
                            if filter.is_empty() && limit == 10 {
                                cached += usize::from(stats.candidates_examined < ROWS as u64);
                            }
                        }
                    }
                }
            }
            assert_eq!(cached, 10, "{metric}: pruned searches must use the cache");
        }
    }

    /// The rounding error of these vectors exceeds their real differences, so
    /// pruning on the approximate distance would lose true matches.
    #[test]
    fn b144_exact_search_survives_quantization_error() {
        let _lock = vector_sq8_override_lock();
        let clustered = |row: usize| {
            let values: Vec<String> = (0..DIM)
                .map(|dim| match dim {
                    // A wide value range makes the quantization steps coarse.
                    0 => "1.0".to_string(),
                    1 => "-1.0".to_string(),
                    _ => {
                        let mixed = (row * 31 + dim * 17 + 7).wrapping_mul(2_654_435_761) >> 7;
                        format!("{:.5}", 0.3 + (mixed % 2000) as f32 / 100_000.0)
                    }
                })
                .collect();
            format!("[{}]", values.join(", "))
        };
        for metric in ["cosine", "l2", "inner_product"] {
            let rt = RedDBRuntime::in_memory().expect("runtime");
            rt.execute_query(&format!("CREATE VECTOR v DIM {DIM} METRIC {metric}"))
                .expect("create");
            for row in 0..ROWS {
                rt.execute_query(&format!(
                    "INSERT INTO v VECTOR (dense, content) VALUES ({}, 'c{row}')",
                    clustered(row)
                ))
                .expect("insert");
            }
            for limit in [1, 10, 64] {
                for row in [1, 42, 777] {
                    let sql = format!(
                        "VECTOR SEARCH v SIMILAR TO {} MODE EXACT LIMIT {limit}",
                        clustered(row)
                    );
                    let full = {
                        let _off = ScopedVectorSq8Override::force(false);
                        search(&rt, &sql).0
                    };
                    let _on = ScopedVectorSq8Override::force(true);
                    // The first search builds the cache when it is missing.
                    search(&rt, &sql);
                    assert_eq!(search(&rt, &sql).0, full, "{metric}: {sql}");
                }
            }
        }
    }

    /// B-945: vectors that nobody committed took the places of the ones that a
    /// search can return.
    #[test]
    fn b945_a_search_finds_all_it_can_behind_uncommitted_vectors() {
        use crate::runtime::mvcc::{clear_current_connection_id, set_current_connection_id};
        let rt = runtime("cosine");
        let query: Vec<f32> = values(42);
        let nearest = |mode: &str| {
            let sql = format!(
                "VECTOR SEARCH v SIMILAR TO {} MODE {mode} LIMIT 10",
                vector(42)
            );
            search(&rt, &sql).0
        };
        let direct = || {
            rt.search_similar("v", &query, 10, -1.0)
                .expect("similar vectors")
                .into_iter()
                .map(|found| found.entity_id.raw())
                .collect::<Vec<_>>()
        };
        let lists = || {
            rt.search_ivf("v", &query, 10, 1, Some(1))
                .expect("vector lists")
                .matches
                .len()
        };
        let before = (nearest("EXACT"), nearest("APPROXIMATE"), direct(), lists());
        assert_eq!(
            (before.0.len(), before.1.len(), before.2.len(), before.3),
            (10, 10, 10, 10)
        );
        // At first as many as the search wants, then more than it looks at in one go.
        for (connection, copies, end) in [
            (7, 10, Some("ROLLBACK")),
            (8, 10, None),
            (9, 400, Some("ROLLBACK")),
        ] {
            set_current_connection_id(connection);
            rt.execute_query("BEGIN").expect("begin");
            for copy in 0..copies {
                rt.execute_query(&format!(
                    "INSERT INTO v VECTOR (dense, content) VALUES ({}, 'hidden{copy}')",
                    vector(42)
                ))
                .expect("insert");
            }
            if let Some(end) = end {
                rt.execute_query(end).expect(end);
            }
            clear_current_connection_id();
            let after = (nearest("EXACT"), nearest("APPROXIMATE"), direct(), lists());
            assert_eq!(after, before, "{copies} vectors, {end:?}");
        }
    }

    /// Deleted vectors stay in the index of `CREATE VECTOR`.
    #[test]
    fn approximate_search_finds_the_rest_after_deletes() {
        let rt = runtime("cosine");
        let query = vector(42);
        let near = search(
            &rt,
            &format!("VECTOR SEARCH v SIMILAR TO {query} MODE EXACT LIMIT 200"),
        )
        .0;
        for hit in &near {
            let Some(Value::Text(content)) = &hit.3 else {
                panic!("content: {:?}", hit.3);
            };
            let delete = format!("DELETE FROM v WHERE content = '{content}'");
            let deleted = rt.execute_query(&delete).expect(&delete);
            assert_eq!(deleted.affected_rows, 1, "{delete}");
        }
        for filter in ["", "WHERE bucket = 7", "WHERE bucket < 50 AND tag != 't3'"] {
            for limit in [1, 10, ROWS - 200, ROWS, ROWS * 2] {
                let sql = |mode: &str| {
                    format!("VECTOR SEARCH v SIMILAR TO {query} {filter} MODE {mode} LIMIT {limit}")
                };
                let full = search(&rt, &sql("EXACT")).0;
                let (hits, stats) = search(&rt, &sql("APPROXIMATE"));
                assert_eq!(stats.access_path, "vector_turbo_search");
                assert_eq!(hits.len(), full.len(), "{filter} {limit}");
                if !filter.is_empty() || limit >= ROWS - 200 {
                    // Every vector is a candidate, so the answer is exact.
                    assert_eq!(hits, full, "{filter} {limit}");
                } else {
                    let most = limit * 32 + near.len();
                    assert!(stats.candidates_examined <= most as u64);
                }
            }
        }
    }

    #[test]
    fn b144_approximate_cached_search_reranks_like_the_exact_scan() {
        use crate::storage::engine::vector_sq8::SQ8_APPROX_OVERFETCH;

        let _lock = vector_sq8_override_lock();
        // Without `CREATE VECTOR` there is no turbo index, so approximate
        // searches use the SQ8 cache.
        let rt = RedDBRuntime::in_memory().expect("runtime");
        insert_rows(&rt);
        for filter in ["", "WHERE bucket = 7", "WHERE bucket < 50 AND tag != 't3'"] {
            for limit in [1, 10, 64, 300] {
                for query in [vector(0), vector(42)] {
                    let sql = |mode: &str| {
                        format!(
                            "VECTOR SEARCH v SIMILAR TO {query} {filter} MODE {mode} LIMIT {limit}"
                        )
                    };
                    let full = {
                        let _off = ScopedVectorSq8Override::force(false);
                        search(&rt, &sql("EXACT")).0
                    };
                    let _on = ScopedVectorSq8Override::force(true);
                    // The first search builds the cache when it is missing.
                    search(&rt, &sql("EXACT"));
                    for _ in 0..5 {
                        let (hits, stats) = search(&rt, &sql("APPROXIMATE"));
                        assert_eq!(stats.access_path, "vector_sq8_approx_rerank");
                        let visited = if filter.is_empty() {
                            (limit * SQ8_APPROX_OVERFETCH).min(ROWS)
                        } else {
                            ROWS
                        };
                        assert_eq!(stats.candidates_examined, visited as u64);
                        assert_eq!(hits, full, "{filter} {limit}");
                    }
                }
            }
        }
    }

    #[test]
    fn b228_search_over_several_blocks_matches_the_full_scan() {
        use crate::storage::engine::vector_sq8::{SQ8_APPROX_OVERFETCH, SQ8_SCORE_BLOCK};
        const MANY: usize = SQ8_SCORE_BLOCK * 2 + 777;

        let _lock = vector_sq8_override_lock();
        let rt = RedDBRuntime::in_memory().expect("runtime");
        // Without `CREATE VECTOR`, approximate searches use the SQ8 cache too.
        rt.execute_query(&format!(
            "INSERT INTO v VECTOR (dense, content) VALUES ({}, 'first')",
            vector(0)
        ))
        .expect("insert");
        let store = rt.db().store();
        let entities = (1..MANY)
            .map(|row| UnifiedEntity::vector(store.next_entity_id(), "v", values(row)))
            .collect();
        store.bulk_insert("v", entities).expect("bulk insert");

        // The nearest rows are in the first, the second or the last block.
        for row in [42, SQ8_SCORE_BLOCK + 1, MANY - 1] {
            // The largest limits keep more candidates than one block holds.
            for limit in [1, 10, 100, 300, SQ8_SCORE_BLOCK + 10] {
                let sql = |mode: &str| {
                    format!(
                        "VECTOR SEARCH v SIMILAR TO {} MODE {mode} LIMIT {limit}",
                        vector(row)
                    )
                };
                let full = {
                    let _off = ScopedVectorSq8Override::force(false);
                    search(&rt, &sql("EXACT")).0
                };
                let _on = ScopedVectorSq8Override::force(true);
                // The first search builds the cache when it is missing.
                search(&rt, &sql("EXACT"));
                let (hits, stats) = search(&rt, &sql("EXACT"));
                assert_eq!(hits, full, "row {row}, limit {limit}");
                if limit <= 10 {
                    assert!(
                        stats.candidates_examined < (MANY / 2) as u64,
                        "row {row}, limit {limit}: examined {}",
                        stats.candidates_examined
                    );
                }
                let (hits, stats) = search(&rt, &sql("APPROXIMATE"));
                assert_eq!(stats.access_path, "vector_sq8_approx_rerank");
                assert_eq!(hits.len(), limit, "approximate, row {row}");
                let window = (limit * SQ8_APPROX_OVERFETCH).min(MANY);
                assert_eq!(
                    stats.candidates_examined, window as u64,
                    "approximate, row {row}, limit {limit}"
                );
                if window == MANY {
                    assert_eq!(hits, full, "approximate, row {row}, limit {limit}");
                }
            }
        }
    }

    #[test]
    fn b144_filter_reads_match_the_full_metadata_entry() {
        use UnifiedMetadataValue as M;
        use VectorMetadataFilter as F;
        use VectorMetadataValue as V;

        let values = [
            None,
            Some(M::Null),
            Some(M::Bool(true)),
            Some(M::Int(5)),
            Some(M::Float(5.0)),
            Some(M::Timestamp(5)),
            Some(M::String("five".into())),
            Some(M::Array(vec![M::Int(5), M::String("x".into())])),
            Some(M::Bytes(vec![5])),
        ];
        let key = || "k".to_string();
        let operands = [
            V::Null,
            V::Integer(5),
            V::Float(6.0),
            V::String("five".into()),
        ];
        let mut filters = vec![
            F::Contains(key(), "iv".into()),
            F::StartsWith(key(), "fi".into()),
            F::EndsWith(key(), "x".into()),
            F::Exists(key()),
            F::NotExists(key()),
        ];
        for operand in operands {
            filters.extend([
                F::Eq(key(), operand.clone()),
                F::Ne(key(), operand.clone()),
                F::Gt(key(), operand.clone()),
                F::Gte(key(), operand.clone()),
                F::Lt(key(), operand.clone()),
                F::Lte(key(), operand.clone()),
                F::In(key(), vec![operand.clone(), V::Bool(true)]),
                F::NotIn(key(), vec![operand]),
            ]);
        }
        for value in values {
            let mut metadata = Metadata::default();
            metadata.set("other", M::String("five".into()));
            if let Some(value) = value.clone() {
                metadata.set("k", value);
            }
            let entry = runtime_metadata_entry(&metadata);
            for filter in &filters {
                let expected = filter.matches(&entry);
                let negated = F::Not(Box::new(filter.clone()));
                let other = negated.matches(&entry);
                for (filter, expected) in [
                    (filter.clone(), expected),
                    (negated, other),
                    (
                        F::And(vec![filter.clone(), F::Exists("other".into())]),
                        expected,
                    ),
                    (
                        F::Or(vec![filter.clone(), F::Exists("none".into())]),
                        expected,
                    ),
                ] {
                    assert_eq!(
                        runtime_metadata_matches_vector_filter(&|key| metadata.get(key), &filter),
                        expected,
                        "{filter:?} on {value:?}"
                    );
                }
            }
        }
    }
}

/// B-234: the SQ8 cache is shared by every later search, so a statement must not
/// store it without a vector that only its own snapshot cannot see. A statement
/// frame fixes the snapshot first; running the search inside it later puts the
/// write exactly between the snapshot and the cache, without any timing.
#[cfg(test)]
mod b234_vector_cache_snapshot_tests {
    use super::*;
    use crate::application::entity::{
        PatchEntityInput, PatchEntityOperation, PatchEntityOperationType,
    };
    use crate::application::ports::RuntimeEntityPort;
    use crate::runtime::execution_context::{current_connection_id, set_current_connection_id};
    use crate::runtime::statement_frame::{StatementExecutionFrame, StatementIdentity};
    use crate::storage::engine::vector_sq8::{vector_sq8_override_lock, ScopedVectorSq8Override};
    use crate::RedDBOptions;

    const ROWS: usize = 200;
    const READER: u64 = 20;
    const WRITER: u64 = 10;
    const EXACT: &str = "VECTOR SEARCH v SIMILAR TO [1.0, 0.0, 0.0, 0.0] MODE EXACT LIMIT 5";
    const APPROXIMATE: &str =
        "VECTOR SEARCH v SIMILAR TO [1.0, 0.0, 0.0, 0.0] MODE APPROXIMATE LIMIT 5";
    const INSERT_BEST: &str =
        "INSERT INTO v VECTOR (dense, content) VALUES ([1.0, 0.0, 0.0, 0.0], 'best')";

    struct Connection(u64);

    impl Connection {
        fn enter(id: u64) -> Self {
            let previous = current_connection_id();
            set_current_connection_id(id);
            Self(previous)
        }
    }

    impl Drop for Connection {
        fn drop(&mut self) {
            set_current_connection_id(self.0);
        }
    }

    /// `c0` is the closest row and each following one is a little farther.
    fn seed(rt: &RedDBRuntime) {
        // No `CREATE VECTOR`: without a turbo index, approximate searches also
        // use the SQ8 cache.
        for row in 0..ROWS {
            let angle = 0.2 + row as f32 * 0.005;
            rt.execute_query(&format!(
                "INSERT INTO v VECTOR (dense, content) VALUES ([{}, {}, 0.0, 0.0], 'c{row}')",
                angle.cos(),
                angle.sin()
            ))
            .expect("insert");
        }
    }

    fn frame(rt: &RedDBRuntime) -> StatementExecutionFrame {
        StatementExecutionFrame::build(rt, StatementIdentity::Text(EXACT)).expect("frame")
    }

    fn search(
        rt: &RedDBRuntime,
        frame: &StatementExecutionFrame,
        sql: &str,
        sq8: bool,
    ) -> (Vec<(u64, u32, String)>, VectorQueryStats) {
        let _switch = ScopedVectorSq8Override::force(sq8);
        let _guards = frame.install(rt);
        let QueryExpr::Vector(query) = reddb_rql::modes::parse_multi(sql).expect("parse") else {
            panic!("expected a vector query");
        };
        let reddb_rql::ast::VectorSource::Literal(vector) = &query.query_vector else {
            panic!("expected a literal vector");
        };
        let mut stats = VectorQueryStats::default();
        let hits = runtime_vector_matches(rt, &query, vector, &mut stats)
            .expect("search")
            .into_iter()
            .map(|hit| {
                let EntityData::Vector(data) = &hit.entity.data else {
                    panic!("expected a vector");
                };
                (
                    hit.entity_id.raw(),
                    hit.distance.to_bits(),
                    data.content.clone().unwrap_or_default(),
                )
            })
            .collect();
        (hits, stats)
    }

    fn database(paged: bool) -> (tempfile::TempDir, RedDBRuntime) {
        let dir = tempfile::tempdir().expect("tempdir");
        let mut rt = if paged {
            let options = options(&dir);
            {
                let first = RedDBRuntime::with_options(options.clone()).expect("runtime");
                seed(&first);
                first.checkpoint().expect("checkpoint");
            }
            RedDBRuntime::with_options(options).expect("reopen")
        } else {
            let rt = RedDBRuntime::in_memory().expect("runtime");
            seed(&rt);
            rt
        };
        rt.stop_background_tasks_for_test();
        let manager = rt.db().store().get_collection("v").expect("collection");
        assert_eq!(manager.has_backing(), paged);
        drop(manager);
        (dir, rt)
    }

    /// Run `write` between the snapshot of a search and the cache it stores,
    /// then `settle`. Returns what the earlier statement and a new one find.
    fn write_in_the_gap(
        paged: bool,
        write: impl Fn(&RedDBRuntime),
        settle: impl Fn(&RedDBRuntime),
    ) -> (Vec<String>, Vec<String>) {
        let (_dir, rt) = database(paged);
        let _reader = Connection::enter(READER);
        let early = frame(&rt);
        {
            let _writer = Connection::enter(WRITER);
            write(&rt);
        }
        let stored = search(&rt, &early, EXACT, true).0;
        let early_hits = search(&rt, &early, EXACT, false).0;
        assert_eq!(stored, early_hits, "the search that stores the cache");

        {
            let _writer = Connection::enter(WRITER);
            settle(&rt);
        }
        let late = frame(&rt);
        let late_hits = search(&rt, &late, EXACT, false).0;
        assert_eq!(
            search(&rt, &late, EXACT, true).0,
            late_hits,
            "first search after the write"
        );
        let (hits, stats) = search(&rt, &late, EXACT, true);
        assert_eq!(hits, late_hits, "cached search after the write");
        assert!(
            stats.candidates_examined < ROWS as u64,
            "this search must use the cache, examined {}",
            stats.candidates_examined
        );
        let (hits, stats) = search(&rt, &late, APPROXIMATE, true);
        assert_eq!(stats.access_path, "vector_sq8_approx_rerank");
        assert_eq!(hits, late_hits, "approximate search after the write");

        // The cache now comes from a later statement than this one.
        assert_eq!(
            search(&rt, &early, EXACT, true).0,
            early_hits,
            "an earlier statement on a newer cache"
        );
        let contents = |hits: Vec<(u64, u32, String)>| hits.into_iter().map(|hit| hit.2).collect();
        (contents(early_hits), contents(late_hits))
    }

    fn sql(statement: &'static str) -> impl Fn(&RedDBRuntime) {
        move |rt| {
            rt.execute_query(statement).expect(statement);
        }
    }

    fn nothing(_: &RedDBRuntime) {}

    const SEEDED: [&str; 5] = ["c0", "c1", "c2", "c3", "c4"];
    const WITH_BEST: [&str; 5] = ["best", "c0", "c1", "c2", "c3"];
    const WITHOUT_C0: [&str; 5] = ["c1", "c2", "c3", "c4", "c5"];

    /// B-306: a collection that is dropped and created again with the same name
    /// and number of rows has the same counters. A search of the new one must not
    /// use the copy of the dropped one.
    #[test]
    fn b306_recreated_collection_does_not_reuse_the_dropped_copy() {
        let _lock = vector_sq8_override_lock();
        for paged in [false, true] {
            for sql in [EXACT, APPROXIMATE] {
                let (_dir, rt) = database(paged);
                let recreate = || {
                    rt.execute_query("DROP VECTOR v").expect("drop");
                    seed(&rt);
                    if paged {
                        rt.checkpoint().expect("checkpoint");
                    }
                    let manager = rt.db().store().get_collection("v").expect("collection");
                    (
                        manager.count(),
                        manager.backing_revision(),
                        manager.checkpoint_revisions(),
                    )
                };
                let dropped = recreate();
                search(&rt, &frame(&rt), sql, true);
                assert_eq!(recreate(), dropped, "this case needs equal counters");
                let found = search(&rt, &frame(&rt), sql, true).0;
                let full_scan = search(&rt, &frame(&rt), sql, false).0;
                assert_eq!(found, full_scan, "paged {paged}: {sql}");
                let contents: Vec<&str> = found.iter().map(|hit| hit.2.as_str()).collect();
                assert_eq!(contents, SEEDED, "paged {paged}: {sql}");
            }
        }
    }

    #[test]
    fn b234_transaction_committed_in_the_gap_is_found_later() {
        let _lock = vector_sq8_override_lock();
        for paged in [false, true] {
            let commit = |rt: &RedDBRuntime| {
                for statement in ["BEGIN", INSERT_BEST, "COMMIT"] {
                    rt.execute_query(statement).expect(statement);
                }
            };
            let (early, late) = write_in_the_gap(paged, commit, nothing);
            assert_eq!(early, SEEDED, "paged={paged}");
            assert_eq!(late, WITH_BEST, "paged={paged}");
        }
    }

    // Vector writes outside a transaction are not versioned, so the earlier
    // statement can already see them. `write_in_the_gap` checks that it sees
    // the same rows with and without the cache.
    #[test]
    fn b234_autocommit_insert_in_the_gap_is_found_later() {
        let _lock = vector_sq8_override_lock();
        for paged in [false, true] {
            let (_, late) = write_in_the_gap(paged, sql(INSERT_BEST), nothing);
            assert_eq!(late, WITH_BEST, "paged={paged}");
        }
    }

    #[test]
    fn b234_transaction_open_in_the_gap_is_found_after_commit() {
        let _lock = vector_sq8_override_lock();
        for paged in [false, true] {
            let begin = |rt: &RedDBRuntime| {
                rt.execute_query("BEGIN").expect("begin");
                rt.execute_query(INSERT_BEST).expect("insert");
            };
            let (early, late) = write_in_the_gap(paged, begin, sql("COMMIT"));
            assert_eq!(early, SEEDED, "paged={paged}");
            assert_eq!(late, WITH_BEST, "paged={paged}");
        }
    }

    #[test]
    fn b234_rolled_back_insert_in_the_gap_is_never_found() {
        let _lock = vector_sq8_override_lock();
        for paged in [false, true] {
            let begin = |rt: &RedDBRuntime| {
                rt.execute_query("BEGIN").expect("begin");
                rt.execute_query(INSERT_BEST).expect("insert");
            };
            let (early, late) = write_in_the_gap(paged, begin, sql("ROLLBACK"));
            assert_eq!(early, SEEDED, "paged={paged}");
            assert_eq!(late, SEEDED, "paged={paged}");
        }
    }

    /// Rows that only newer statements see must not use up the rerank window of
    /// an approximate search, whichever statement built the cache.
    #[test]
    fn b234_newer_rows_do_not_crowd_out_an_earlier_approximate_search() {
        let _lock = vector_sq8_override_lock();
        for paged in [false, true] {
            let (_dir, rt) = database(paged);
            let _reader = Connection::enter(READER);
            let early = frame(&rt);
            {
                let _writer = Connection::enter(WRITER);
                rt.execute_query("BEGIN").expect("begin");
                // More than twice the window of 80, all nearer than `c0`.
                for _ in 0..200 {
                    rt.execute_query(INSERT_BEST).expect("insert");
                }
                rt.execute_query("COMMIT").expect("commit");
            }
            // Every row is visible to the statement that builds the cache.
            let late = frame(&rt);
            search(&rt, &late, EXACT, true);

            let (hits, stats) = search(&rt, &early, APPROXIMATE, true);
            assert_eq!(stats.access_path, "vector_sq8_approx_rerank");
            let exact = search(&rt, &early, EXACT, false).0;
            assert_eq!(hits, exact, "paged={paged}");
        }
    }

    #[test]
    fn b234_delete_in_the_gap_hides_the_row_later() {
        let _lock = vector_sq8_override_lock();
        for paged in [false, true] {
            let (_, late) =
                write_in_the_gap(paged, sql("DELETE FROM v WHERE content = 'c0'"), nothing);
            assert_eq!(late, WITHOUT_C0, "paged={paged}");
        }
    }

    fn move_row(rt: &RedDBRuntime, content: &str, vector: &str) {
        assert!(try_move_row(rt, content, vector), "move {content}");
    }

    /// Whether the row was there and could be changed.
    fn try_move_row(rt: &RedDBRuntime, content: &str, vector: &str) -> bool {
        let manager = rt.db().store().get_collection("v").expect("collection");
        let mut id = None;
        manager
            .rows(crate::storage::Versions::All)
            .each(|entity| {
                if let EntityData::Vector(data) = &entity.data {
                    if entity.xmax == 0 && data.content.as_deref() == Some(content) {
                        id = Some(entity.id);
                    }
                }
                true
            })
            .expect("find the row");
        let Some(id) = id else {
            return false;
        };
        rt.patch_entity(PatchEntityInput {
            collection: "v".to_string(),
            id,
            payload: crate::json::Value::Null,
            operations: vec![PatchEntityOperation {
                op: PatchEntityOperationType::Set,
                path: vec!["fields".to_string(), "dense".to_string()],
                value: Some(crate::json::from_str(vector).expect("vector")),
            }],
        })
        .is_ok()
    }

    #[test]
    fn b234_update_in_the_gap_is_found_later() {
        let _lock = vector_sq8_override_lock();
        for paged in [false, true] {
            // The farthest row becomes the closest one.
            let last = format!("c{}", ROWS - 1);
            let move_last = |rt: &RedDBRuntime| move_row(rt, &last, "[1.0, 0.0, 0.0, 0.0]");
            let (_, late) = write_in_the_gap(paged, move_last, nothing);
            assert_eq!(late[0], last, "paged={paged}");
            assert_eq!(late[1..], SEEDED[..4], "paged={paged}");
        }
    }

    /// Both search modes find what a full scan finds. Returns the contents and
    /// how many rows the exact search read.
    fn check(rt: &RedDBRuntime, step: &str) -> (Vec<String>, u64) {
        let _reader = Connection::enter(READER);
        let now = frame(rt);
        let expected = search(rt, &now, EXACT, false).0;
        let (hits, stats) = search(rt, &now, EXACT, true);
        assert_eq!(hits, expected, "exact search after: {step}");
        let approximate = search(rt, &now, APPROXIMATE, true).0;
        assert_eq!(approximate, expected, "approximate search after: {step}");
        (
            expected.into_iter().map(|hit| hit.2).collect(),
            stats.candidates_examined,
        )
    }

    /// B-288: a few writes must not make the next search read every row again.
    #[test]
    fn b288_searches_keep_the_copy_after_a_few_writes() {
        let _lock = vector_sq8_override_lock();
        let (_dir, rt) = database(true);
        let copied = || rt.db().vector_sq8_cache_vectors();
        assert_eq!(check(&rt, "the first search").0, SEEDED);
        assert_eq!(copied(), ROWS as u64);

        let _writer = Connection::enter(WRITER);
        let run = |statement: &str| {
            rt.execute_query(statement).expect(statement);
        };
        let steps: [(&str, &dyn Fn(), &[&str]); 9] = [
            ("insert", &|| run(INSERT_BEST), &WITH_BEST),
            (
                "the new row moves away",
                &|| move_row(&rt, "best", "[-1.0, 0.0, 0.0, 0.0]"),
                &SEEDED,
            ),
            (
                "a copied row moves away",
                &|| move_row(&rt, "c0", "[-1.0, 0.0, 0.0, 0.0]"),
                &WITHOUT_C0,
            ),
            (
                "a copied row comes near",
                &|| move_row(&rt, "c150", "[1.0, 0.0, 0.0, 0.0]"),
                &["c150", "c1", "c2", "c3", "c4"],
            ),
            (
                "delete a copied row",
                &|| run("DELETE FROM v WHERE content = 'c1'"),
                &["c150", "c2", "c3", "c4", "c5"],
            ),
            (
                "delete a changed row",
                &|| run("DELETE FROM v WHERE content = 'c150'"),
                &["c2", "c3", "c4", "c5", "c6"],
            ),
            (
                "insert in an open transaction",
                &|| {
                    run("BEGIN");
                    run(INSERT_BEST);
                },
                &["c2", "c3", "c4", "c5", "c6"],
            ),
            (
                "rollback",
                &|| run("ROLLBACK"),
                &["c2", "c3", "c4", "c5", "c6"],
            ),
            (
                "commit",
                &|| {
                    run("BEGIN");
                    run(INSERT_BEST);
                    run("COMMIT");
                },
                &["best", "c2", "c3", "c4", "c5"],
            ),
        ];
        for (step, write, expected) in steps {
            write();
            let (found, examined) = check(&rt, step);
            assert_eq!(found, expected, "{step}");
            assert_eq!(copied(), ROWS as u64, "new copy after: {step}");
            assert!(examined < ROWS as u64, "{step}: read {examined} rows");
        }

        // A checkpoint moves the changed rows, so the next search copies again.
        rt.checkpoint().expect("checkpoint");
        run("DELETE FROM v WHERE content = 'c2'");
        let (found, examined) = check(&rt, "checkpoint and delete");
        assert_eq!(found, ["best", "c3", "c4", "c5", "c6"]);
        assert!(examined >= ROWS as u64 - 3, "read only {examined} rows");
        let (found, examined) = check(&rt, "the search after it");
        assert_eq!(found, ["best", "c3", "c4", "c5", "c6"]);
        assert!(examined < ROWS as u64 - 3, "read {examined} rows");
    }

    #[test]
    fn b288_many_writes_make_one_new_copy() {
        let _lock = vector_sq8_override_lock();
        let (_dir, rt) = database(true);
        let copied = || rt.db().vector_sq8_cache_vectors();
        check(&rt, "the first search");
        let _writer = Connection::enter(WRITER);
        for row in 0..65 {
            assert_eq!(copied(), ROWS as u64, "{row} new rows");
            rt.execute_query(INSERT_BEST).expect("insert");
            check(&rt, "insert");
        }
        assert_eq!(copied(), ROWS as u64 + 65);
    }

    fn options(dir: &tempfile::TempDir) -> RedDBOptions {
        RedDBOptions::persistent(dir.path().join("vectors.rdb"))
            .with_memory_budget(64 * 1024 * 1024)
            .with_bounded_disk_residency(true)
            .with_auto_checkpoint(0)
    }

    /// Deterministic, so that a failing case fails again.
    struct Random(u64);

    impl Random {
        fn below(&mut self, limit: u64) -> u64 {
            self.0 = self
                .0
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695_040_888_963_407);
            (self.0 >> 33) % limit
        }

        /// One of 64 directions, so that many rows are equally near.
        fn vector(&mut self) -> String {
            let angle = self.below(64) as f32 * std::f32::consts::TAU / 64.0;
            format!("[{:.5}, {:.5}, 0.0, 0.0]", angle.cos(), angle.sin())
        }
    }

    /// B-288: whatever is written between two searches, both modes find what a
    /// full scan finds. So does a statement that started before the writes.
    #[test]
    fn b288_random_writes_match_a_full_scan_1() {
        random_writes_match_a_full_scan(0..2);
    }

    #[test]
    fn b288_random_writes_match_a_full_scan_2() {
        random_writes_match_a_full_scan(2..4);
    }

    #[test]
    fn b288_random_writes_match_a_full_scan_3() {
        random_writes_match_a_full_scan(4..6);
    }

    #[test]
    fn b288_random_writes_match_a_full_scan_4() {
        random_writes_match_a_full_scan(6..8);
    }

    // Two cases for each mix of saved or resident rows, with and without a row
    // policy. Four tests, so that each stays inside the time limit of one test.
    fn random_writes_match_a_full_scan(cases: std::ops::Range<u64>) {
        let _lock = vector_sq8_override_lock();
        for case in cases {
            let (paged, policy) = (case % 2 == 0, case % 4 >= 2);
            let mut random = Random(case * 7919 + 1);
            let (dir, mut rt) = database(paged);
            if policy {
                for statement in [
                    "CREATE POLICY own ON VECTORS OF v FOR SELECT USING (metadata.bucket = 1)",
                    "ALTER TABLE v ENABLE ROW LEVEL SECURITY",
                ] {
                    rt.execute_query(statement).expect(statement);
                }
            }
            let mut early: Vec<StatementExecutionFrame> = Vec::new();
            let mut open = false;
            let mut rows = ROWS as u64;
            let (mut with_copy, mut found, mut refused) = (0, 0, 0);
            let mut done: std::collections::BTreeMap<&str, usize> = Default::default();
            for step in 0..120 {
                let writer = Connection::enter(WRITER);
                let ok = |statement: String| rt.execute_query(&statement).is_ok();
                let (row, vector) = (random.below(rows), random.vector());
                let insert = |rows: &mut u64, random: &mut Random| {
                    *rows += 1;
                    let (vector, bucket) = (random.vector(), random.below(3));
                    ok(format!(
                        "INSERT INTO v VECTOR (dense, content) VALUES ({vector}, 'c{}') \
                         WITH METADATA (bucket={bucket})",
                        *rows - 1
                    ))
                };
                let delete = || ok(format!("DELETE FROM v WHERE content = 'c{row}'"));
                let action = match random.below(if open { 20 } else { 26 }) {
                    0..=5 => ("insert", insert(&mut rows, &mut random)),
                    6..=8 => ("move", try_move_row(&rt, &format!("c{row}"), &vector)),
                    9..=10 => ("delete", delete()),
                    11 => (
                        "move and delete",
                        try_move_row(&rt, &format!("c{row}"), &vector) && delete(),
                    ),
                    12 => (
                        "delete and insert",
                        delete() && insert(&mut rows, &mut random),
                    ),
                    13 => (
                        "many inserts",
                        (0..70).all(|_| insert(&mut rows, &mut random)),
                    ),
                    14..=19 if open => {
                        open = false;
                        if random.below(2) == 0 {
                            ("commit", ok("COMMIT".to_string()))
                        } else {
                            ("rollback", ok("ROLLBACK".to_string()))
                        }
                    }
                    14..=19 => {
                        open = true;
                        ("begin", ok("BEGIN".to_string()))
                    }
                    20..=22 => ("checkpoint", rt.checkpoint().is_ok()),
                    23..=24 if paged => {
                        early.clear();
                        drop(rt);
                        rt = RedDBRuntime::with_options(options(&dir)).expect("reopen");
                        rt.stop_background_tasks_for_test();
                        ("reopen", true)
                    }
                    25 if !policy => {
                        early.clear();
                        rt.execute_query("DROP VECTOR v").expect("drop");
                        seed(&rt);
                        rows = ROWS as u64;
                        ("drop and create", true)
                    }
                    _ => ("nothing", true),
                };
                *done.entry(action.0).or_default() += usize::from(action.1);
                drop(writer);

                let query = random.vector();
                let filter = ["", "", "WHERE bucket = 2"][random.below(3) as usize];
                let mut compare = |frame: &StatementExecutionFrame, who: &str| {
                    let sql = |mode: &str| {
                        format!("VECTOR SEARCH v SIMILAR TO {query} {filter} MODE {mode} LIMIT 5")
                    };
                    let (expected, full) = search(&rt, frame, &sql("EXACT"), false);
                    for mode in ["EXACT", "EXACT", "APPROXIMATE"] {
                        let (hits, stats) = search(&rt, frame, &sql(mode), true);
                        assert_eq!(
                            hits, expected,
                            "case {case}, step {step} ({action:?}), {who}, {mode} {filter}"
                        );
                        with_copy +=
                            usize::from(stats.candidates_examined < full.candidates_examined / 2);
                    }
                    found += expected.len();
                    refused += full.rls_rejected;
                };
                {
                    let _writer = Connection::enter(WRITER);
                    compare(&frame(&rt), "the writer");
                }
                let _reader = Connection::enter(READER);
                compare(&frame(&rt), "a new reader");
                for frame in &early {
                    compare(frame, "an earlier reader");
                }
                if random.below(4) == 0 {
                    early.push(frame(&rt));
                    if early.len() > 3 {
                        early.remove(0);
                    }
                }
            }
            // Otherwise this test shows nothing.
            assert!(found > 500, "case {case}: found {found}");
            assert!(with_copy > 50, "case {case}: {with_copy} used the copy");
            assert_eq!(refused > 0, policy, "case {case}: refused {refused}");
            for action in ["insert", "move", "delete", "commit", "rollback"] {
                assert!(done.get(action) > Some(&1), "case {case}: {done:?}");
            }
        }
    }
}
