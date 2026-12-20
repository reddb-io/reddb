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
                .map(runtime_vector_record_from_match)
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
        let search_k = if rls_enabled || effective_vector_filter(query).is_some() {
            collection_count
        } else {
            k.saturating_mul(RERANK_OVERFETCH).min(collection_count)
        };
        let raw = {
            let index = state.index.read();
            stats.approximate_distance_evaluations = index.len() as u64;
            if crate::runtime::function_budget::active() {
                index.search_checked(
                    vector,
                    search_k,
                    metric,
                    crate::runtime::function_budget::charge,
                )?
            } else {
                index.search(vector, search_k, metric)
            }
        };
        let mut top = VectorTopK::new(k);
        let filter = effective_vector_filter(query);
        let prepared_query =
            crate::storage::engine::simd_distance::PreparedQuery::new(vector, metric);
        let needs_metadata = rls_enabled || filter.is_some();
        for hit in raw {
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
    // - APPROXIMATE mode: top `k * overfetch` selection + exact FP32 rerank
    //   (widened to full collection when RLS or metadata filter is active)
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
    let sq8_generation = sq8_eligible.then(|| {
        let backing = if manager.has_backing() {
            manager
                .try_with_pinned_backing(|v| Ok((v.backing_revision(), v.total_entities())))
                .ok()
                .flatten()
        } else {
            None
        };
        crate::storage::engine::vector_sq8::VectorCollectionGeneration {
            dim: vector.len(),
            count: manager.count(),
            backing,
            segment_revisions: manager.checkpoint_revisions(),
        }
    });

    if let Some(ref generation) = sq8_generation {
        if let Some(sq8_index) = db
            .vector_sq8_cache()
            .get_if_fresh(&query.collection, generation)
        {
            if let Some(mut candidates) = sq8_index.score_all(vector, metric) {
                let threshold_max_dist = query.threshold.map(|t| match metric {
                    DistanceMetric::L2 => t,
                    DistanceMetric::Cosine => (1.0 - t) + 1e-6,
                    DistanceMetric::InnerProduct => (-t) + 1e-6,
                });

                let mut pruned = 0u64;
                let mut reranked = 0u64;
                let is_approx = query.mode == VectorSearchMode::Approximate;
                if is_approx {
                    stats.access_path = "vector_sq8_approx_rerank".to_string();
                    stats.mode_executed = "approximate".to_string();
                    stats.index_used = true;
                    stats.fallback_reason = None;
                    stats.approximate_distance_evaluations = sq8_index.len() as u64;
                    let fetch_k = if rls_enabled || filter.is_some() {
                        candidates.len()
                    } else {
                        k.saturating_mul(crate::storage::engine::vector_sq8::SQ8_APPROX_OVERFETCH)
                            .min(candidates.len())
                    };
                    if fetch_k > 0 && fetch_k < candidates.len() {
                        candidates.select_nth_unstable_by(
                            fetch_k - 1,
                            crate::storage::engine::vector_sq8::cmp_sq8_candidate,
                        );
                        pruned += (candidates.len() - fetch_k) as u64;
                        candidates.truncate(fetch_k);
                    }
                    candidates
                        .sort_unstable_by(crate::storage::engine::vector_sq8::cmp_sq8_candidate);
                } else {
                    stats.access_path = "vector_exact_scan".to_string();
                    stats.mode_executed = "exact".to_string();
                    candidates
                        .sort_unstable_by(crate::storage::engine::vector_sq8::cmp_sq8_candidate);
                }

                let needs_metadata = rls_enabled || filter.is_some();
                for cand in candidates {
                    crate::runtime::function_budget::charge(1)?;
                    if threshold_max_dist.is_some_and(|max_d| cand.lower_bound > max_d)
                        || (!is_approx
                            && top
                                .worst_distance()
                                .is_some_and(|worst_d| cand.lower_bound > worst_d))
                    {
                        pruned += 1;
                        continue;
                    }
                    stats.candidates_examined += 1;
                    let (entity, metadata) = if needs_metadata {
                        let Some((entity, metadata)) = db.store().try_get_with_metadata(
                            &query.collection,
                            cand.entity_id,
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
                                .try_get(&query.collection, cand.entity_id, usize::MAX)?
                        else {
                            stats.visibility_rejected += 1;
                            continue;
                        };
                        (entity, None)
                    };
                    if (snapshot.is_none() && entity.xmax != 0)
                        || !crate::runtime::impl_core::entity_visible_with_context(
                            snapshot.as_ref(),
                            &entity,
                        )
                    {
                        stats.visibility_rejected += 1;
                        continue;
                    }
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
                    if filter.as_ref().is_some_and(|filter| {
                        !runtime_vector_metadata_matches_filter(metadata.as_ref(), filter)
                    }) {
                        stats.metadata_rejected += 1;
                        continue;
                    }
                    let EntityData::Vector(data) = &entity.data else {
                        continue;
                    };
                    if data.dense.len() != vector.len() {
                        continue;
                    }
                    stats.exact_distance_evaluations += 1;
                    reranked += 1;
                    let distance = prepared_query.distance(&data.dense);
                    let score = match metric {
                        DistanceMetric::Cosine => 1.0 - distance,
                        DistanceMetric::InnerProduct | DistanceMetric::L2 => -distance,
                    };
                    if query.threshold.is_some_and(|threshold| match metric {
                        DistanceMetric::L2 => distance > threshold,
                        DistanceMetric::Cosine | DistanceMetric::InnerProduct => score < threshold,
                    }) {
                        continue;
                    }
                    top.consider(&entity, score, distance);
                }
                crate::storage::engine::vector_sq8::record_sq8_search_stats(pruned, reranked);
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

    let mut consider = |entity: &UnifiedEntity,
                        preloaded_metadata: Option<Option<&Metadata>>|
     -> RedDBResult<()> {
        stats.candidates_examined += 1;
        if (snapshot.is_none() && entity.xmax != 0)
            || !crate::runtime::impl_core::entity_visible_with_context(snapshot.as_ref(), entity)
        {
            stats.visibility_rejected += 1;
            return Ok(());
        }
        // Piggyback SQ8 quantization on all visible matching-dim vectors before
        // query-specific RLS/metadata filtering so the cached SQ8 index stays
        // collection-wide and complete for future queries.
        if let EntityData::Vector(data) = &entity.data {
            if data.dense.len() == vector.len() {
                if let Some(builder) = sq8_builder.as_mut() {
                    builder.push(entity.id, &data.dense);
                }
            }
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
        manager.try_paged_entity_cursor(snapshot.clone())?
    };
    if let Some(cursor) = cold_cursor {
        for record in cursor {
            crate::runtime::function_budget::charge(1)?;
            let (entity, metadata) = record?;
            consider(&entity, Some(metadata.as_ref()))?;
        }
    } else {
        let mut scan_error: Option<RedDBError> = None;
        manager.scan_batches(
            snapshot.as_ref(),
            || crate::runtime::function_budget::charge(1).is_ok(),
            |batch| {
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
            },
        );
        if let Some(err) = scan_error {
            return Err(err);
        }
    }
    crate::runtime::function_budget::charge(0)?;
    drop(consider);
    if let (Some(generation), Some(builder)) = (sq8_generation, sq8_builder) {
        if let Some(index) = builder.finish(generation) {
            db.vector_sq8_cache()
                .publish(&query.collection, index, sq8_global_budget);
        }
    }
    stats.peak_topk_entries = top.len() as u64;
    Ok(top.finish())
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
    match metadata {
        Some(metadata) => runtime_metadata_matches_vector_filter(metadata, filter),
        None => {
            let empty = Metadata::default();
            runtime_metadata_matches_vector_filter(&empty, filter)
        }
    }
}

fn runtime_metadata_matches_vector_filter(
    metadata: &Metadata,
    filter: &VectorMetadataFilter,
) -> bool {
    match filter {
        VectorMetadataFilter::GeoRadius {
            key,
            center_lat,
            center_lon,
            radius_km,
        } => metadata
            .get(key)
            .and_then(runtime_metadata_geo_point)
            .is_some_and(|(lat, lon)| {
                crate::geo::haversine_km(*center_lat, *center_lon, lat, lon) <= *radius_km
            }),
        VectorMetadataFilter::And(filters) => filters
            .iter()
            .all(|filter| runtime_metadata_matches_vector_filter(metadata, filter)),
        VectorMetadataFilter::Or(filters) => filters
            .iter()
            .any(|filter| runtime_metadata_matches_vector_filter(metadata, filter)),
        VectorMetadataFilter::Not(inner) => {
            !runtime_metadata_matches_vector_filter(metadata, inner)
        }
        _ => {
            let entry = runtime_metadata_entry(metadata);
            filter.matches(&entry)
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
