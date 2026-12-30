//! Canonical table query executor.
//!
//! Houses the path for plain `FROM table` queries: the
//! [`RuntimeTableExecutionContext`] struct and the dispatch
//! functions (`execute_runtime_canonical_table_query_indexed` and
//! `execute_runtime_canonical_table_node`) that walk the canonical
//! plan and produce `UnifiedRecord`s.
//!
//! Split out of `query_exec.rs` to isolate the ~400 lines of table
//! scan logic from the entry point and the expression router. Uses
//! `use super::*;` to inherit the parent executor's imports, plus
//! explicit imports from sibling helpers/indexed_scan submodules.

use super::helpers::{
    extract_all_eq_candidates, extract_select_column_names, extract_zone_predicates,
    find_equality_index,
};
use super::indexed_scan::{
    extract_cross_index_predicates, find_range_predicate_with_sorted_index,
    lookup_stopped_too_early, try_sorted_index_filtered_by_set, try_sorted_index_lookup,
};
use super::*;
use crate::runtime::record_search::StoredRows;
use crate::runtime::table_row_mvcc_resolver::{OtherRowVersions, TableRowMvccReadResolver};
use crate::storage::unified::manager::SegmentScanStats;
use reddb_rql::sql_lowering::{
    effective_table_group_by_exprs, effective_table_having_filter, effective_table_projections,
};

#[path = "rid_lookup.rs"]
mod rid_lookup;

thread_local! {
    static LAST_SEGMENT_SCAN_STATS: std::cell::Cell<SegmentScanStats> =
        const { std::cell::Cell::new(SegmentScanStats {
            segments_total: 0,
            segments_scanned: 0,
            segments_pruned: 0,
        }) };
}

pub(crate) fn take_last_segment_scan_stats() -> SegmentScanStats {
    LAST_SEGMENT_SCAN_STATS.with(|stats| stats.replace(SegmentScanStats::default()))
}

fn record_segment_scan_stats(stats: SegmentScanStats) {
    LAST_SEGMENT_SCAN_STATS.with(|slot| slot.set(stats));
}

#[cfg(not(target_family = "wasm"))]
#[inline]
pub(super) fn cluster_scatter_read_scoped(table: &str) -> bool {
    crate::cluster::live_coordinator::is_cluster_scatter_read_scoped(table)
}
#[cfg(target_family = "wasm")]
#[inline]
pub(super) fn cluster_scatter_read_scoped(_table: &str) -> bool {
    false
}

#[cfg(not(target_family = "wasm"))]
#[inline]
fn cluster_scatter_read_reset(table: &str) {
    crate::cluster::live_coordinator::reset_cluster_scatter_read_attempt(table);
}
#[cfg(target_family = "wasm")]
#[inline]
fn cluster_scatter_read_reset(_table: &str) {}

#[cfg(not(target_family = "wasm"))]
#[inline]
fn cluster_scatter_read_accepts(
    table: &str,
    entity: &UnifiedEntity,
    fallback_schema: Option<&[String]>,
) -> bool {
    crate::cluster::live_coordinator::cluster_scatter_read_accepts_entity(
        table,
        entity,
        fallback_schema,
    )
}
#[cfg(target_family = "wasm")]
#[inline]
fn cluster_scatter_read_accepts(
    _table: &str,
    _entity: &UnifiedEntity,
    _fallback_schema: Option<&[String]>,
) -> bool {
    true
}

#[cfg(not(target_family = "wasm"))]
#[inline]
fn cluster_scatter_read_mark_enforced(table: &str) {
    crate::cluster::live_coordinator::mark_cluster_scatter_read_enforced(table);
}
#[cfg(target_family = "wasm")]
#[inline]
fn cluster_scatter_read_mark_enforced(_table: &str) {}

#[cfg(not(target_family = "wasm"))]
#[inline]
fn cluster_scatter_read_record_hash_probe(table: &str) {
    crate::cluster::live_coordinator::record_cluster_scatter_read_hash_probe(table);
}
#[cfg(target_family = "wasm")]
#[inline]
fn cluster_scatter_read_record_hash_probe(_table: &str) {}

#[cfg(not(target_family = "wasm"))]
#[inline]
fn cluster_scatter_read_record_sorted_probe(table: &str) {
    crate::cluster::live_coordinator::record_cluster_scatter_read_sorted_probe(table);
}
#[cfg(target_family = "wasm")]
#[inline]
fn cluster_scatter_read_record_sorted_probe(_table: &str) {}

fn scan_cluster_scatter_owned_records(
    db: &RedDB,
    table: &str,
    offset: usize,
    limit: usize,
) -> RedDBResult<Vec<UnifiedRecord>> {
    let store = db.store();
    let manager = store
        .get_collection(table)
        .ok_or_else(|| RedDBError::NotFound(table.to_string()))?;
    let mut records =
        Vec::with_capacity(limit.min(crate::runtime::query_exec::DEFAULT_HIGH_WATER_MARK));
    if limit == 0 {
        cluster_scatter_read_mark_enforced(table);
        return Ok(records);
    }
    let snapshot = crate::runtime::impl_core::capture_current_snapshot();
    let schema = manager.column_schema();
    let mut remaining_offset = offset;
    let stored = StoredRows::of(db, table);
    crate::runtime::function_budget::try_scan_result(
        |visit| manager.try_scan_for_each(snapshot.as_ref(), usize::MAX, visit),
        |entity| {
            if !db.entity_visible_at_read(table, entity) {
                return Ok(true);
            }
            let hydrated = stored.read(entity);
            if !cluster_scatter_read_accepts(
                table,
                hydrated.as_ref(),
                schema.as_deref().map(Vec::as_slice),
            ) {
                return Ok(true);
            }
            if let Some(mut record) =
                super::super::record_search::runtime_table_record_from_entity_ref_with_schema(
                    &hydrated,
                    schema.as_ref(),
                )
            {
                crate::runtime::masking::mask_record_in_place(table, &mut record);
                super::super::record_search::set_source_collection(&mut record, table);
                if remaining_offset > 0 {
                    remaining_offset -= 1;
                    return Ok(true);
                }
                records.push(record);
                if records.len() >= limit {
                    return Ok(false);
                }
            }
            Ok(true)
        },
    )?;
    cluster_scatter_read_mark_enforced(table);
    Ok(records)
}

#[inline]
fn cmp_streaming_top_k_key(
    left_val: Option<&Value>,
    left_seq: u64,
    right_val: Option<&Value>,
    right_seq: u64,
    ascending: bool,
    nulls_first: bool,
) -> std::cmp::Ordering {
    let directed = reddb_engine::query::runtime::ordering::compare_runtime_optional_values_directed(
        &|_| None,
        left_val,
        right_val,
        ascending,
        nulls_first,
    );
    directed.then_with(|| left_seq.cmp(&right_seq))
}

struct StreamingTopKEntry {
    key: Option<Value>,
    seq: u64,
    entity: UnifiedEntity,
    ascending: bool,
    nulls_first: bool,
}

impl PartialEq for StreamingTopKEntry {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == std::cmp::Ordering::Equal
    }
}

impl Eq for StreamingTopKEntry {}

impl PartialOrd for StreamingTopKEntry {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for StreamingTopKEntry {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        cmp_streaming_top_k_key(
            self.key.as_ref(),
            self.seq,
            other.key.as_ref(),
            other.seq,
            self.ascending,
            self.nulls_first,
        )
    }
}

fn matches_tag_series(
    entity: &UnifiedEntity,
    candidates: Option<&std::collections::HashSet<u64>>,
) -> bool {
    let Some(ids) = candidates else {
        return true;
    };
    let EntityData::TimeSeries(point) = &entity.data else {
        return false;
    };
    if !point.series_id.is_some_and(|id| ids.contains(&id)) {
        return false;
    }
    crate::runtime::observe_timeseries_tag_index_point();
    true
}

fn latest_tagged_series(
    query: &TableQuery,
    projections: &[Projection],
    candidates: Option<&std::collections::HashSet<u64>>,
) -> Option<u64> {
    let candidates = candidates?;
    let [order] = query.order_by.as_slice() else {
        return None;
    };
    if candidates.len() != 1
        || query.as_of.is_some()
        || query.limit != Some(1)
        || query.offset.unwrap_or_default() != 0
        || query.distinct
        || !query.distinct_on.is_empty()
        || query.sessionize.is_some()
        || order.ascending
        || order.expr.is_some()
        || !matches!(&order.field, FieldRef::TableColumn { table, column }
            if column == "timestamp" && table.is_empty())
        || projections.iter().any(|projection| {
            matches!(projection, Projection::Alias(_, alias) | Projection::Field(_, Some(alias))
                if alias.eq_ignore_ascii_case("timestamp"))
        })
        || std::env::var_os("REDDB_DISABLE_TOPK").is_some()
    {
        return None;
    }
    candidates.iter().next().copied()
}

fn resident_series_maximum(
    manager: &std::sync::Arc<crate::storage::unified::SegmentManager>,
    snapshot: Option<&crate::runtime::impl_core::SnapshotContext>,
    series: u64,
) -> RedDBResult<Option<(UnifiedEntity, SegmentScanStats)>> {
    use crate::storage::{EntityId, SegmentManager};
    use std::collections::HashMap;
    use std::sync::{Arc, Weak};

    struct Maxima {
        owner: Weak<SegmentManager>,
        revisions: Vec<(u64, u64)>,
        points: HashMap<u64, (u64, Option<EntityId>)>,
    }
    static CACHE: parking_lot::Mutex<Option<Maxima>> = parking_lot::Mutex::new(None);
    const SERIES_LIMIT: usize = 4096;
    let revisions = manager.checkpoint_revisions();
    if revisions.len() > 1024 || manager.has_backing() {
        return Ok(None);
    }
    let cached = CACHE
        .lock()
        .as_ref()
        .filter(|index| {
            index.owner.as_ptr() == Arc::as_ptr(manager) && index.revisions == revisions
        })
        .map(|index| index.points.get(&series).copied());
    let mut stats = SegmentScanStats::default();
    let maximum = if let Some(point) = cached {
        point
    } else {
        let mut points = HashMap::new();
        let Some(scanned) = crate::runtime::function_budget::scan(
            |visit| manager.scan_resident_if_all_visible(snapshot, visit),
            |entity| {
                let EntityData::TimeSeries(point) = &entity.data else {
                    return true;
                };
                let Some(id) = point.series_id else {
                    return true;
                };
                if let Some((time, winner)) = points.get_mut(&id) {
                    if point.timestamp_ns > *time {
                        *time = point.timestamp_ns;
                        *winner = Some(entity.id);
                    } else if point.timestamp_ns == *time {
                        *winner = None;
                    }
                } else if points.len() < SERIES_LIMIT {
                    points.insert(id, (point.timestamp_ns, Some(entity.id)));
                }
                true
            },
        )?
        else {
            return Ok(None);
        };
        stats = scanned;
        if manager.has_backing() || revisions != manager.checkpoint_revisions() {
            return Ok(None);
        }
        let point = points.get(&series).copied();
        *CACHE.lock() = Some(Maxima {
            owner: Arc::downgrade(manager),
            revisions: revisions.clone(),
            points,
        });
        point
    };
    let Some((timestamp, Some(id))) = maximum else {
        return Ok(None);
    };
    let Some(entity) = manager.get(id) else {
        return Ok(None);
    };
    if !matches!(&entity.data, EntityData::TimeSeries(point)
        if point.series_id == Some(series) && point.timestamp_ns == timestamp)
        || entity.id != id
        || manager.has_backing()
        || revisions != manager.checkpoint_revisions()
    {
        return Ok(None);
    }
    Ok(Some((entity, stats)))
}

/// Lazy 256-row physical-block Top-K acceleration for filtered `ORDER BY <time_column> DESC LIMIT K`
/// queries on backed Hypertables (`B-79b`).
///
/// - Inspects all dirty overlay rows first so recent/uncheckpointed writes are never missed.
/// - Walks physical 256-row blocks newest-to-oldest, skipping blocks only on strict `max_ts < kth_ts`
///   and stopping early only on strict `prefix_max_ts < kth_ts` (ties `==` are always examined).
/// - Retains every matching candidate with `ts >= kth_ts` in ascending physical `EntityId` order
///   so the caller's canonical `ORDER BY` + `OFFSET` + `LIMIT` delivers bit-exact SQL tie-breaking.
#[allow(clippy::too_many_arguments)]
fn try_scan_hypertable_filtered_top_k_records(
    db: &RedDB,
    manager: &std::sync::Arc<crate::storage::unified::SegmentManager>,
    spec: &crate::storage::timeseries::HypertableSpec,
    query: &TableQuery,
    table_name: &str,
    table_alias: &str,
    effective_projections: &[Projection],
    select_cols: &[String],
    schema_col_indices: Option<&[(usize, usize)]>,
    lean_select_star: bool,
    compiled: Option<&super::filter_compiled::CompiledEntityFilter>,
    residual_filter: Option<&Filter>,
    snapshot: Option<&crate::runtime::impl_core::SnapshotContext>,
    explicit_limit: Option<u64>,
    scatter_scoped: bool,
    filter_touches_masked: bool,
    tag_series_candidates: Option<&std::collections::HashSet<u64>>,
    entity_count: usize,
) -> RedDBResult<Option<Vec<UnifiedRecord>>> {
    use super::super::impl_timeseries::hypertable_block_cache as ht_cache;
    use std::cmp::Reverse;
    use std::collections::{BinaryHeap, HashSet};

    if query.order_by.is_empty()
        || query.distinct
        || !query.distinct_on.is_empty()
        || query.sessionize.is_some()
        || scatter_scoped
        || filter_touches_masked
        || crate::runtime::function_budget::stored_function_active()
        || crate::runtime::masking::active_table_has_masking(table_name)
        || std::env::var_os("REDDB_DISABLE_TOPK").is_some()
    {
        return Ok(None);
    }
    let Some(limit) = explicit_limit else {
        return Ok(None);
    };
    let offset = query.offset.unwrap_or(0);
    let Some(top_k) = offset
        .checked_add(limit)
        .and_then(|v| usize::try_from(v).ok())
    else {
        return Ok(None);
    };
    if top_k == 0 || top_k > 4096 || entity_count <= top_k.saturating_mul(4) {
        return Ok(None);
    }
    if snapshot.is_some_and(|ctx| ctx.branch.is_some() || ctx.serializable_reader.is_some()) {
        return Ok(None);
    }
    if let Some(contract) = db.collection_contract(table_name) {
        if contract.retention_duration_ms.is_some()
            || contract.declared_model == crate::catalog::CollectionModel::Document
        {
            return Ok(None);
        }
    }

    let first_clause = &query.order_by[0];
    if first_clause.expr.is_some() || first_clause.ascending {
        return Ok(None);
    }
    let order_col = match &first_clause.field {
        FieldRef::TableColumn { table, column }
            if (table.is_empty() || table == table_name || table == table_alias)
                && column == &spec.time_column =>
        {
            column.as_str()
        }
        _ => return Ok(None),
    };
    let aliases_order_col = effective_projections.iter().any(|proj| match proj {
        Projection::Alias(_, alias) => alias == order_col,
        Projection::Field(_, Some(alias)) => alias == order_col,
        _ => false,
    });
    if aliases_order_col {
        return Ok(None);
    }

    crate::runtime::materialization_limit::guard(db, "sort", top_k)?;
    let window_opt = residual_filter
        .and_then(|f| ht_cache::necessary_i64_time_window(f, &spec.time_column, table_alias));
    let stored = StoredRows::of(db, table_name);

    let materialize = |hydrated: std::borrow::Cow<'_, UnifiedEntity>| -> Option<UnifiedRecord> {
        if !select_cols.is_empty() {
            if let Some(idx_map) = schema_col_indices {
                super::super::record_search::runtime_table_record_with_col_indices(
                    &hydrated,
                    select_cols,
                    idx_map,
                )
                .or_else(|| {
                    super::super::record_search::runtime_table_record_from_entity_ref_projected(
                        &hydrated,
                        select_cols,
                    )
                })
                .or_else(|| {
                    runtime_table_record_from_entity_projected(hydrated.into_owned(), select_cols)
                })
            } else {
                super::super::record_search::runtime_table_record_from_entity_ref_projected(
                    &hydrated,
                    select_cols,
                )
                .or_else(|| {
                    runtime_table_record_from_entity_projected(hydrated.into_owned(), select_cols)
                })
            }
        } else if lean_select_star {
            super::super::record_search::runtime_table_record_lean_in_collection(
                hydrated.into_owned(),
                &query.table,
            )
        } else {
            runtime_table_record_from_entity(hydrated.into_owned())
        }
    };

    let mut cb_err: Option<RedDBError> = None;
    let cancel = crate::runtime::query_budget::QueryCancellationHandle::capture();
    let outcome = manager.try_with_pinned_backing(|view| {
        let Some(fence) =
            ht_cache::get_or_build_fence_for_topk(table_name, &spec.time_column, view, || {
                cb_err = cancel.check().err();
                cb_err.is_some()
            })?
        else {
            return Ok(None);
        };
        // Fence learning accepts only exact i64 timestamps. An aggregate can
        // publish a partial fence, leaving an unseen NULL that would sort first.
        if first_clause.nulls_first && fence.total_rows != view.total_entities() {
            return Ok(None);
        }
        if fence.is_top_k_auto_disabled() || fence.blocks.len() < 4 {
            return Ok(None);
        }

        let mut top_ts: BinaryHeap<Reverse<i64>> = BinaryHeap::with_capacity(top_k + 1);
        let mut candidates: Vec<(i64, crate::storage::EntityId, UnifiedRecord)> =
            Vec::with_capacity(top_k.saturating_mul(2));
        fn push_match(
            top_ts: &mut BinaryHeap<Reverse<i64>>,
            candidates: &mut Vec<(i64, crate::storage::EntityId, UnifiedRecord)>,
            top_k: usize,
            ts: i64,
            id: crate::storage::EntityId,
            rec: UnifiedRecord,
        ) {
            if top_ts.len() < top_k {
                top_ts.push(Reverse(ts));
                candidates.push((ts, id, rec));
            } else if let Some(&Reverse(kth)) = top_ts.peek() {
                if ts > kth {
                    top_ts.pop();
                    top_ts.push(Reverse(ts));
                    candidates.push((ts, id, rec));
                    if candidates.len() > top_k.saturating_mul(8) {
                        if let Some(&Reverse(new_kth)) = top_ts.peek() {
                            candidates.retain(|(c_ts, _, _)| *c_ts >= new_kth);
                        }
                    }
                } else if ts == kth {
                    // Retain every tie at the k-th timestamp for exact canonical tie-breaking.
                    candidates.push((ts, id, rec));
                }
            }
        }

        let mut seen = 0u32;

        // 1. Always inspect dirty resident overlay rows FIRST so uncheckpointed writes
        //    and shadowed rows are 100% reflected before any base-block occlusion.
        let resident_ids = view.resident_identities();
        let mut resident_set: HashSet<crate::storage::EntityId> =
            HashSet::with_capacity(resident_ids.len());
        let mut aborted_to_canonical = false;
        for &rid in &resident_ids {
            resident_set.insert(rid);
            let mut resident_ok = true;
            view.visit_resident(rid, usize::MAX, |entity| {
                seen = seen.wrapping_add(1);
                if cancel.is_active() && (seen & 255) == 0 {
                    if let Err(err) = cancel.check() {
                        cb_err = Some(err);
                        resident_ok = false;
                        return false;
                    }
                }
                if let Err(err) = crate::runtime::query_budget::charge(1) {
                    cb_err = Some(err);
                    resident_ok = false;
                    return false;
                }
                if !crate::storage::unified::SegmentManager::scan_entity_visible(snapshot, entity)
                    || !db.entity_visible_at_read(&query.table, entity)
                    || !matches_tag_series(entity, tag_series_candidates)
                {
                    return true;
                }
                let hydrated = stored.read(entity);
                let matched = match optional_compiled_entity_filter_matches(
                    db,
                    compiled,
                    &hydrated,
                    residual_filter,
                    table_name,
                    table_alias,
                ) {
                    Ok(m) => m,
                    Err(err) => {
                        cb_err = Some(err);
                        resident_ok = false;
                        return false;
                    }
                };
                if !matched {
                    return true;
                }
                let Some(ts) = ht_cache::extract_exact_i64_timestamp(&hydrated, &spec.time_column)
                else {
                    aborted_to_canonical = true;
                    resident_ok = false;
                    return false;
                };
                if let Some(rec) = materialize(hydrated) {
                    push_match(&mut top_ts, &mut candidates, top_k, ts, entity.id, rec);
                }
                true
            })?;
            if !resident_ok {
                return Ok(None);
            }
        }

        // 2. Walk physical blocks newest-to-oldest with strict `<` occlusion & prefix early-stop.
        let total_blocks = fence.blocks.len();
        let mut blocks_skipped = 0usize;
        let mut early_stopped = false;
        if window_opt == Some(None) {
            blocks_skipped = total_blocks;
            early_stopped = true;
        } else {
            for (idx, block) in fence.blocks.iter().enumerate().rev() {
                if let Some(Some((wlo, whi))) = window_opt {
                    if block.max_ts < wlo || block.min_ts > whi {
                        blocks_skipped += 1;
                        continue;
                    }
                }
                if top_ts.len() == top_k {
                    if let Some(&Reverse(kth)) = top_ts.peek() {
                        if block.max_ts < kth && block.prefix_max_ts < kth {
                            blocks_skipped += idx + 1;
                            early_stopped = true;
                            break;
                        }
                        if block.max_ts < kth {
                            blocks_skipped += 1;
                            continue;
                        }
                    }
                }
                let span = if fence.total_rows == view.total_entities() {
                    fence.recent_span(block, window_opt.flatten(), tag_series_candidates, top_k)
                } else {
                    None
                };
                let (first, last) =
                    span.map_or((block.first_id, block.last_id), |(lo, hi, _)| (lo, hi));
                let Some(mut cursor) = view.source().cursor_from_id(first.raw()) else {
                    return Ok(None);
                };
                let mut prefix = false;
                loop {
                    let Some(id) =
                        cursor
                            .peek_id()?
                            .filter(|id| if prefix { *id < first } else { *id <= last })
                    else {
                        if !prefix
                            && first > block.first_id
                            && span.is_some_and(|(_, _, cutoff)| {
                                top_ts.len() < top_k || top_ts.peek().is_none_or(|v| v.0 < cutoff)
                            })
                        {
                            let Some(older) = view.source().cursor_from_id(block.first_id.raw())
                            else {
                                return Ok(None);
                            };
                            cursor = older;
                            prefix = true;
                            continue;
                        }
                        break;
                    };
                    if view.is_removed(id) || resident_set.contains(&id) {
                        cursor.skip_record()?;
                        continue;
                    }
                    let Some(record) = cursor.next_record(usize::MAX)? else {
                        break;
                    };
                    seen = seen.wrapping_add(1);
                    if cancel.is_active() && (seen & 255) == 0 {
                        if let Err(err) = cancel.check() {
                            cb_err = Some(err);
                            return Ok(None);
                        }
                    }
                    if let Err(err) = crate::runtime::query_budget::charge(1) {
                        cb_err = Some(err);
                        return Ok(None);
                    }
                    let entity = view.decode_base_record(&record, usize::MAX)?;
                    if !crate::storage::unified::SegmentManager::scan_entity_visible(
                        snapshot, &entity,
                    ) || !db.entity_visible_at_read(&query.table, &entity)
                        || !matches_tag_series(&entity, tag_series_candidates)
                    {
                        continue;
                    }
                    let Some(ts) =
                        ht_cache::extract_exact_i64_timestamp(&entity, &spec.time_column)
                    else {
                        aborted_to_canonical = true;
                        break;
                    };
                    if top_ts.len() == top_k {
                        if let Some(&Reverse(kth)) = top_ts.peek() {
                            if ts < kth {
                                continue;
                            }
                        }
                    }
                    let hydrated = stored.read(&entity);
                    let matched = match optional_compiled_entity_filter_matches(
                        db,
                        compiled,
                        &hydrated,
                        residual_filter,
                        table_name,
                        table_alias,
                    ) {
                        Ok(m) => m,
                        Err(err) => {
                            cb_err = Some(err);
                            return Ok(None);
                        }
                    };
                    if !matched {
                        continue;
                    }
                    if let Some(rec) = materialize(hydrated) {
                        push_match(&mut top_ts, &mut candidates, top_k, ts, entity.id, rec);
                    }
                }
                if aborted_to_canonical {
                    return Ok(None);
                }
            }
        }

        if tag_series_candidates.is_none() && top_ts.len() == top_k {
            fence.record_top_k_selectivity(blocks_skipped);
        }
        ht_cache::note_topk_run(total_blocks, blocks_skipped, early_stopped);

        if top_ts.len() == top_k {
            if let Some(&Reverse(kth)) = top_ts.peek() {
                candidates.retain(|(c_ts, _, _)| *c_ts >= kth);
            }
        }
        // Sort surviving candidates by physical EntityId ascending so ties without a
        // secondary ORDER BY key match the canonical forward scan order identically.
        candidates.sort_by_key(|(_, id, _)| *id);
        let result: Vec<UnifiedRecord> = candidates.into_iter().map(|(_, _, rec)| rec).collect();
        Ok(Some(result))
    });

    if let Some(err) = cb_err {
        return Err(err);
    }
    Ok(outcome?.flatten())
}

/// Streaming bounded-heap Top-K for unfiltered single-column `ORDER BY col ASC|DESC LIMIT k`
/// queries (`B-51`), avoiding materializing the entire collection into `Vec<UnifiedRecord>`.
///
/// For paged hypertables ordered by their declared `time_column`, uses chunk metadata to
/// narrow the initial pass via `SealedTimeFilter` (skipping LZ4 decompression of older/newer
/// sealed blocks outside the tail/head chunks), falling back transparently to an unbounded
/// streaming Top-K scan if visibility or cutoff verification requires more rows.
fn try_scan_unfiltered_top_k_records(
    db: &RedDB,
    manager: &std::sync::Arc<crate::storage::unified::SegmentManager>,
    query: &TableQuery,
    table_name: &str,
    table_alias: &str,
    effective_projections: &[Projection],
) -> RedDBResult<Option<Vec<UnifiedRecord>>> {
    if query.order_by.len() != 1
        || query.distinct
        || !query.distinct_on.is_empty()
        || query.sessionize.is_some()
        || crate::runtime::function_budget::stored_function_active()
        || crate::runtime::masking::active_table_has_masking(table_name)
        || std::env::var_os("REDDB_DISABLE_TOPK").is_some()
    {
        return Ok(None);
    }
    let clause = &query.order_by[0];
    if clause.expr.is_some() {
        return Ok(None);
    }
    let Some(limit) = query.limit else {
        return Ok(None);
    };
    let offset = query.offset.unwrap_or(0);
    let Some(top_k) = offset
        .checked_add(limit)
        .and_then(|v| usize::try_from(v).ok())
    else {
        return Ok(None);
    };
    if top_k == 0 || top_k > 4096 || manager.count() <= top_k.saturating_mul(4) {
        return Ok(None);
    }
    crate::runtime::materialization_limit::guard(db, "sort", top_k)?;
    if let Some(contract) = db.collection_contract(table_name) {
        if contract.retention_duration_ms.is_some()
            || contract.declared_model == crate::catalog::CollectionModel::Document
        {
            return Ok(None);
        }
    }

    // Do not bypass computed-alias ORDER BY resolution (`SELECT a + b AS x ... ORDER BY x`).
    let order_col = match &clause.field {
        FieldRef::TableColumn { table, column }
            if table.is_empty() || table == table_name || table == table_alias =>
        {
            Some(column.as_str())
        }
        _ => None,
    };
    if let Some(col) = order_col {
        let aliases_order_col = effective_projections.iter().any(|proj| match proj {
            Projection::Alias(_, alias) => alias == col,
            Projection::Field(_, Some(alias)) => alias == col,
            _ => false,
        });
        if aliases_order_col {
            return Ok(None);
        }
    }

    let schema_arc = manager.column_schema();
    let sort_kind = match schema_arc.as_deref() {
        Some(schema) => super::filter_compiled::classify_field_with_schema(
            &clause.field,
            table_name,
            table_alias,
            schema,
        ),
        None => super::filter_compiled::classify_field(&clause.field, table_name, table_alias),
    };
    if matches!(
        sort_kind,
        super::filter_compiled::EntityFieldKind::DocumentPath(_)
            | super::filter_compiled::EntityFieldKind::Unknown
    ) {
        return Ok(None);
    }

    let stored = StoredRows::of(db, table_name);
    let snapshot = crate::runtime::impl_core::capture_current_snapshot();
    let ascending = clause.ascending;
    let nulls_first = clause.nulls_first;
    let effective_nulls_first = nulls_first;

    let run_streaming_pass = |time_filter: Option<
        reddb_engine::storage::metadata_codec::SealedTimeFilter<'_>,
    >|
     -> RedDBResult<Option<Vec<StreamingTopKEntry>>> {
        let mut heap: std::collections::BinaryHeap<StreamingTopKEntry> =
            std::collections::BinaryHeap::with_capacity(top_k.saturating_add(1));
        let mut seq = 0u64;
        let mut saw_secret = false;
        crate::runtime::function_budget::try_scan_result(
            |visit| {
                manager.try_scan_for_each_in_time_range(
                    snapshot.as_ref(),
                    usize::MAX,
                    time_filter,
                    visit,
                )
            },
            |entity| {
                if !db.entity_visible_at_read(table_name, entity) {
                    return Ok(true);
                }
                let hydrated = stored.read(entity);
                if !cluster_scatter_read_accepts(
                    table_name,
                    hydrated.as_ref(),
                    schema_arc.as_deref().map(Vec::as_slice),
                ) {
                    return Ok(true);
                }
                let val_cow = super::filter_compiled::resolve_kind(&sort_kind, hydrated.as_ref());
                if matches!(val_cow.as_deref(), Some(Value::Secret(_))) {
                    saw_secret = true;
                    return Ok(false);
                }
                let row_seq = seq;
                seq = seq.saturating_add(1);
                let val_ref = val_cow.as_deref();
                if heap.len() < top_k {
                    heap.push(StreamingTopKEntry {
                        key: val_cow.map(std::borrow::Cow::into_owned),
                        seq: row_seq,
                        entity: hydrated.into_owned(),
                        ascending,
                        nulls_first,
                    });
                } else if let Some(worst) = heap.peek() {
                    if cmp_streaming_top_k_key(
                        val_ref,
                        row_seq,
                        worst.key.as_ref(),
                        worst.seq,
                        ascending,
                        nulls_first,
                    ) == std::cmp::Ordering::Less
                    {
                        heap.pop();
                        heap.push(StreamingTopKEntry {
                            key: val_cow.map(std::borrow::Cow::into_owned),
                            seq: row_seq,
                            entity: hydrated.into_owned(),
                            ascending,
                            nulls_first,
                        });
                    }
                }
                Ok(true)
            },
        )?;
        if saw_secret {
            return Ok(None);
        }
        Ok(Some(heap.into_sorted_vec()))
    };

    // Hypertable chunk-cutoff optimization: when ordering a paged hypertable by
    // its time column with NULLs last, probe the newest (DESC) or oldest (ASC)
    // chunk suffix/prefix covering at least `top_k` rows via `SealedTimeFilter`
    // so blocks outside that window skip LZ4 decompression completely.
    let mut ordered_entries: Option<Vec<StreamingTopKEntry>> = None;
    if manager.has_backing() && !effective_nulls_first {
        if let (Some(col), Some(spec)) = (order_col, db.hypertables().get(table_name)) {
            if col == spec.time_column {
                let chunks = db.hypertables().show_chunks(table_name);
                if chunks.len() >= 2 {
                    if !ascending {
                        let mut acc = 0u64;
                        let mut cutoff: Option<u64> = None;
                        for chunk in chunks.iter().rev() {
                            acc = acc.saturating_add(chunk.row_count);
                            cutoff = Some(chunk.id.start_ns);
                            if acc >= top_k as u64 {
                                break;
                            }
                        }
                        if let Some(start_ns) = cutoff.filter(|&c| c > chunks[0].id.start_ns) {
                            let filter = reddb_engine::storage::metadata_codec::SealedTimeFilter {
                                column: Some(spec.time_column.as_str()),
                                start_ns,
                                end_ns: u64::MAX,
                            };
                            if let Some(entries) = run_streaming_pass(Some(filter))? {
                                let certified = entries.len() == top_k
                                    && entries.iter().all(|e| match &e.key {
                                        Some(Value::Integer(n) | Value::BigInt(n)) => {
                                            *n >= 0 && (*n as u64) >= start_ns
                                        }
                                        Some(Value::UnsignedInteger(u)) => *u >= start_ns,
                                        _ => false,
                                    });
                                if certified {
                                    ordered_entries = Some(entries);
                                }
                            } else {
                                return Ok(None);
                            }
                        }
                    } else {
                        let mut acc = 0u64;
                        let mut cutoff_end: Option<u64> = None;
                        for chunk in &chunks {
                            acc = acc.saturating_add(chunk.row_count);
                            cutoff_end = Some(chunk.end_ns_exclusive.saturating_sub(1));
                            if acc >= top_k as u64 {
                                break;
                            }
                        }
                        if let Some(end_ns) = cutoff_end
                            .filter(|&c| chunks.last().is_some_and(|last| c < last.id.start_ns))
                        {
                            let filter = reddb_engine::storage::metadata_codec::SealedTimeFilter {
                                column: Some(spec.time_column.as_str()),
                                start_ns: 0,
                                end_ns,
                            };
                            if let Some(entries) = run_streaming_pass(Some(filter))? {
                                let certified = entries.len() == top_k
                                    && entries.iter().all(|e| match &e.key {
                                        Some(Value::Integer(n) | Value::BigInt(n)) => {
                                            *n < 0 || (*n as u64) <= end_ns
                                        }
                                        Some(Value::UnsignedInteger(u)) => *u <= end_ns,
                                        _ => false,
                                    });
                                if certified {
                                    ordered_entries = Some(entries);
                                }
                            } else {
                                return Ok(None);
                            }
                        }
                    }
                }
            }
        }
    }

    let entries = match ordered_entries {
        Some(entries) => entries,
        None => match run_streaming_pass(None)? {
            Some(entries) => entries,
            None => return Ok(None),
        },
    };

    let mut records = Vec::with_capacity(entries.len());
    for entry in entries {
        if let Some(mut record) = runtime_table_record_from_entity(entry.entity) {
            super::super::record_search::set_source_collection(&mut record, table_name);
            records.push(record);
        }
    }
    Ok(Some(records))
}

fn filter_records_result(
    records: Vec<UnifiedRecord>,
    mut matches: impl FnMut(&UnifiedRecord) -> RedDBResult<bool>,
) -> RedDBResult<Vec<UnifiedRecord>> {
    let mut filtered = Vec::with_capacity(records.len());
    for record in records {
        if matches(&record)? {
            filtered.push(record);
        }
    }
    Ok(filtered)
}

pub(super) fn runtime_filter_contains_compare_expr(filter: &Filter) -> bool {
    match filter {
        Filter::CompareExpr { .. } => true,
        Filter::And(left, right) | Filter::Or(left, right) => {
            runtime_filter_contains_compare_expr(left)
                || runtime_filter_contains_compare_expr(right)
        }
        Filter::Not(inner) => runtime_filter_contains_compare_expr(inner),
        _ => false,
    }
}

fn compiled_entity_filter_matches(
    db: &RedDB,
    compiled: &super::filter_compiled::CompiledEntityFilter,
    entity: &UnifiedEntity,
    filter: &Filter,
    table_name: &str,
    table_alias: &str,
) -> RedDBResult<bool> {
    let evaluate =
        || evaluate_entity_filter_result_with_db(Some(db), entity, filter, table_name, table_alias);
    if super::helpers::needs_vector_metadata(entity, filter, table_name) {
        return evaluate();
    }
    compiled
        .try_evaluate(entity)?
        .try_resolve_with_fallback(evaluate)
}

fn optional_compiled_entity_filter_matches(
    db: &RedDB,
    compiled: Option<&super::filter_compiled::CompiledEntityFilter>,
    entity: &UnifiedEntity,
    filter: Option<&Filter>,
    table_name: &str,
    table_alias: &str,
) -> RedDBResult<bool> {
    match (compiled, filter) {
        (None, _) => Ok(true),
        (Some(compiled), Some(filter)) => {
            compiled_entity_filter_matches(db, compiled, entity, filter, table_name, table_alias)
        }
        (Some(_), None) => Ok(false),
    }
}

/// Filter borrowed index candidates before copying their projected fields.
/// Batch visitors may visit growing rows before sealed rows, so restore the
/// index's order explicitly. A finite window uses ordered single-ID visits to
/// avoid copying or evaluating candidates beyond the accepted prefix.
pub(super) fn indexed_table_records(
    db: &RedDB,
    table: &str,
    entity_ids: &[EntityId],
    columns: &[String],
    limit: usize,
    matches: impl FnMut(&UnifiedEntity) -> RedDBResult<bool>,
) -> RedDBResult<Option<Vec<UnifiedRecord>>> {
    indexed_table_records_from_rows(db, table, entity_ids, None, columns, limit, matches, None)
}

/// False when a walk of the table can stop early, at the `LIMIT`.
fn needs_every_row(query: &TableQuery) -> bool {
    query.limit.is_none() || !query.order_by.is_empty()
}

#[path = "projected_decode.rs"]
mod projected_decode;
pub(crate) use projected_decode::active_columns_for_collection as active_projected_columns_for_collection;

// Feed either source through the same MVCC resolution, masking, residual
// filter and projection. A finite window must stop at the same accepted row.
fn visit_index_candidates(
    manager: &crate::storage::unified::SegmentManager,
    ids: &[EntityId],
    rows: Option<&[UnifiedEntity]>,
    mut visit: impl FnMut(usize, &UnifiedEntity) -> bool,
) -> RedDBResult<()> {
    if let Some(rows) = rows {
        let cancel = crate::runtime::query_budget::QueryCancellationHandle::capture();
        for (position, row) in rows.iter().enumerate() {
            if position % 1024 == 0 && cancel.is_active() {
                cancel.check()?;
            }
            debug_assert_eq!(ids[position], row.id);
            if !visit(position, row) {
                break;
            }
        }
    } else {
        projected_decode::visit_index_candidates(manager, ids, visit)?;
    }
    Ok(())
}

/// The rows that these index entries belong to. An entry whose version is gone
/// stands for the row with its own id.
fn rows_of_entries(
    manager: &crate::storage::unified::SegmentManager,
    ids: &[EntityId],
    rows: Option<&[UnifiedEntity]>,
) -> RedDBResult<roaring::RoaringTreemap> {
    let mut wanted: roaring::RoaringTreemap = ids.iter().map(|id| id.raw()).collect();
    visit_index_candidates(manager, ids, rows, |_, entity| {
        wanted.insert(entity.logical_id().raw());
        true
    })?;
    Ok(wanted)
}

#[allow(clippy::too_many_arguments)]
fn indexed_table_records_from_rows(
    db: &RedDB,
    table: &str,
    entity_ids: &[EntityId],
    rows: Option<&[UnifiedEntity]>,
    columns: &[String],
    limit: usize,
    mut matches: impl FnMut(&UnifiedEntity) -> RedDBResult<bool>,
    ordered: Option<&mut std::collections::HashSet<EntityId>>,
) -> RedDBResult<Option<Vec<UnifiedRecord>>> {
    if limit == 0 {
        cluster_scatter_read_mark_enforced(table);
        return Ok(Some(Vec::new()));
    }
    let store = db.store();
    let Some(manager) = store.get_collection(table) else {
        if ordered.is_some() {
            return Ok(None);
        }
        cluster_scatter_read_mark_enforced(table);
        return Ok(Some(Vec::new()));
    };
    let schema = manager.column_schema();
    let stored = StoredRows::of(db, table);
    let sorted_doc_cols: Option<Vec<String>> = if !columns.is_empty()
        && !columns
            .iter()
            .any(|col| col.eq_ignore_ascii_case("body") || col.contains('.'))
    {
        let mut sorted = columns.to_vec();
        sorted.sort();
        sorted.dedup();
        Some(sorted)
    } else {
        None
    };
    let resolver = TableRowMvccReadResolver::current_statement();
    let mut other_versions = OtherRowVersions::new(&resolver, &store, table);
    let mut records = Vec::with_capacity(entity_ids.len().min(limit));
    let strict = ordered.is_some();
    let mut local = std::collections::HashSet::new();
    let seen_logical_ids = ordered.unwrap_or(&mut local);
    let before = seen_logical_ids.len();
    let mut failure = None;
    let accepted_count = std::cell::Cell::new(0usize);
    let mut consume_visible = |position, entity: &UnifiedEntity| -> RedDBResult<bool> {
        crate::runtime::function_budget::charge(1)?;
        if !db.entity_visible_at_read(table, entity) {
            return Ok(true);
        }
        let hydrated = stored.read(entity);
        if !cluster_scatter_read_accepts(
            table,
            hydrated.as_ref(),
            schema.as_deref().map(Vec::as_slice),
        ) {
            return Ok(true);
        }
        let masked_entity = crate::runtime::masking::mask_entity_cow(
            table,
            hydrated,
            schema.as_deref().map(Vec::as_slice),
        );
        let entity = masked_entity.as_ref();
        if !matches(entity)? {
            return Ok(true);
        }
        let record = match (&entity.data, columns.is_empty()) {
            (EntityData::Row(row), true) if row.named.is_none() && row.schema.is_none() => {
                let mut owned = entity.clone();
                if let EntityData::Row(row) = &mut owned.data {
                    row.schema = schema.clone();
                }
                super::super::record_search::runtime_table_record_lean_in_collection(owned, table)
            }
            (_, true) => super::super::record_search::runtime_table_record_lean_ref(entity),
            (EntityData::Row(row), false) if row.named.is_some() || row.schema.is_some() => {
                sorted_doc_cols
                    .as_deref()
                    .and_then(|cols| {
                        reddb_engine::query::records::runtime_document_record_from_entity_ref_projected(
                            entity, cols,
                        )
                    })
                    .or_else(|| {
                        super::super::record_search::runtime_table_record_from_entity_ref_projected(
                            entity, columns,
                        )
                    })
            }
            (_, false) => {
                // Keep the owned materializer's model-specific behavior.
                // Compact recovered rows also need their collection schema.
                // At most one accepted entity is copied at a time.
                let mut owned = entity.clone();
                if let EntityData::Row(row) = &mut owned.data {
                    if row.schema.is_none() {
                        row.schema = schema.clone();
                    }
                }
                runtime_table_record_from_entity_projected(owned, columns)
            }
        };
        if let Some(record) = record {
            records.push((position, record));
            accepted_count.set(accepted_count.get().saturating_add(1));
        }
        Ok(accepted_count.get() < limit)
    };
    if limit < entity_ids.len() {
        for (position, id) in entity_ids.iter().enumerate() {
            let mut found = false;
            let mut unresolved = None;
            visit_index_candidates(
                &manager,
                std::slice::from_ref(id),
                rows.map(|rows| &rows[position..=position]),
                |_, entity| {
                    found = true;
                    if resolver.resolve_read_candidate(entity).is_some() {
                        if matches!(entity.kind, EntityKind::TableRow { .. }) {
                            let logical_id = entity.logical_id();
                            if !seen_logical_ids.insert(logical_id) {
                                return true;
                            }
                        }
                        match consume_visible(position, entity) {
                            Ok(keep_scanning) => keep_scanning,
                            Err(error) => {
                                failure = Some(error);
                                false
                            }
                        }
                    } else if matches!(entity.kind, EntityKind::TableRow { .. }) {
                        unresolved = Some(entity.logical_id());
                        true
                    } else {
                        true
                    }
                },
            )?;
            if let Some(error) = failure.take() {
                return Err(error);
            }
            let logical_id = unresolved.or_else(|| (!found).then_some(*id));
            if let Some(logical_id) = logical_id {
                let entity = other_versions.resolve(logical_id, |walks| {
                    // The limit may need only a few entries: look a little
                    // ahead, and further with each walk.
                    let ahead = 1024usize.saturating_mul(8usize.saturating_pow(walks));
                    let end = position.saturating_add(ahead).min(entity_ids.len());
                    rows_of_entries(
                        &manager,
                        &entity_ids[position..end],
                        rows.map(|rows| &rows[position..end]),
                    )
                })?;
                if entity.is_none() && !found {
                    return Ok(None);
                }
                if let Some(entity) = entity {
                    let logical_id = entity.logical_id();
                    if seen_logical_ids.insert(logical_id) && !consume_visible(position, &entity)? {
                        break;
                    }
                }
            }
            if accepted_count.get() >= limit {
                break;
            }
        }
    } else {
        let mut found = vec![false; entity_ids.len()];
        let mut unresolved = Vec::<(usize, EntityId, bool)>::new();
        visit_index_candidates(&manager, entity_ids, rows, |position, entity| {
            found[position] = true;
            if resolver.resolve_read_candidate(entity).is_some() {
                if matches!(entity.kind, EntityKind::TableRow { .. }) {
                    let logical_id = entity.logical_id();
                    if !seen_logical_ids.insert(logical_id) {
                        return true;
                    }
                }
                match consume_visible(position, entity) {
                    Ok(keep_scanning) => keep_scanning,
                    Err(error) => {
                        failure = Some(error);
                        false
                    }
                }
            } else if matches!(entity.kind, EntityKind::TableRow { .. }) {
                unresolved.push((position, entity.logical_id(), false));
                true
            } else {
                true
            }
        })?;
        if let Some(error) = failure.take() {
            return Err(error);
        }
        // A missing, invisible or already consumed version cannot establish
        // ordering. Resolving another version could cross the interval boundary.
        if strict && seen_logical_ids.len() - before != entity_ids.len() {
            return Ok(None);
        }
        unresolved.extend(
            found
                .into_iter()
                .enumerate()
                .filter(|(_, found)| !found)
                .map(|(position, _)| (position, entity_ids[position], true)),
        );
        unresolved.sort_unstable_by_key(|(position, _, _)| *position);
        for &(position, logical_id, missing_posting) in &unresolved {
            if seen_logical_ids.contains(&logical_id) {
                continue;
            }
            let entity = other_versions.resolve(logical_id, |_| {
                Ok(unresolved
                    .iter()
                    .filter(|(_, row, _)| !seen_logical_ids.contains(row))
                    .map(|(_, row, _)| row.raw())
                    .collect())
            })?;
            if entity.is_none() && missing_posting {
                return Ok(None);
            }
            let Some(entity) = entity else {
                continue;
            };
            let logical_id = entity.logical_id();
            seen_logical_ids.insert(logical_id);
            if !consume_visible(position, &entity)? {
                break;
            }
        }
    }
    records.sort_unstable_by_key(|(position, _)| *position);
    records.truncate(limit);
    cluster_scatter_read_mark_enforced(table);
    Ok(Some(
        records.into_iter().map(|(_, record)| record).collect(),
    ))
}

/// Build the JSON result from a set of entity IDs (from index lookup).
/// Scan entities sequentially but only process those in the candidate set (from hash index).
/// Faster than individual store.get() because HashMap iteration is sequential/cache-friendly.
pub(crate) struct RuntimeTableExecutionContext<'a> {
    pub(crate) query: &'a TableQuery,
    pub(crate) table_name: &'a str,
    pub(crate) table_alias: &'a str,
    pub(crate) candidate_ids: Option<&'a [EntityId]>,
}

pub(super) fn resolve_order_by_projection_aliases<'a>(
    order_by: &'a [OrderByClause],
    projections: &[Projection],
    table_name: &str,
    table_alias: &str,
) -> std::borrow::Cow<'a, [OrderByClause]> {
    if order_by.is_empty()
        || !projections
            .iter()
            .any(|p| matches!(p, Projection::Alias(_, _) | Projection::Field(_, Some(_))))
    {
        return std::borrow::Cow::Borrowed(order_by);
    }
    let mut rewritten: Option<Vec<OrderByClause>> = None;
    for (idx, clause) in order_by.iter().enumerate() {
        if clause.expr.is_some() {
            continue;
        }
        let FieldRef::TableColumn { table, column } = &clause.field else {
            continue;
        };
        if !table.is_empty() {
            continue;
        }
        let replacement = projections.iter().find_map(|proj| match proj {
            Projection::Alias(src, alias) if alias == column && !src.starts_with("LIT:") => {
                let field = match src.split_once('.') {
                    Some((head, tail))
                        if !tail.contains('.') && (head == table_name || head == table_alias) =>
                    {
                        FieldRef::TableColumn {
                            table: head.to_string(),
                            column: tail.to_string(),
                        }
                    }
                    _ => FieldRef::TableColumn {
                        table: String::new(),
                        column: src.clone(),
                    },
                };
                Some(field)
            }
            Projection::Field(src_field, Some(alias)) if alias == column => Some(src_field.clone()),
            _ => None,
        });
        if let Some(field) = replacement {
            let clauses = rewritten.get_or_insert_with(|| order_by.to_vec());
            clauses[idx].field = field;
        }
    }
    match rewritten {
        Some(clauses) => std::borrow::Cow::Owned(clauses),
        None => std::borrow::Cow::Borrowed(order_by),
    }
}

fn append_order_by_columns(cols: &mut Vec<String>, query: &TableQuery) -> bool {
    if cols.is_empty() {
        return false;
    }
    let original_len = cols.len();
    let mut add = |column: String| {
        // `info.n` is a field inside the column `info`.
        let object = column.split_once('.').map(|(object, _)| object.to_string());
        for name in object.into_iter().chain([column]) {
            if !cols.contains(&name) {
                cols.push(name);
            }
        }
    };
    let effective_projections = effective_table_projections(query);
    let table_alias = query.alias.as_deref().unwrap_or(query.table.as_str());
    let resolved_order_by = resolve_order_by_projection_aliases(
        &query.order_by,
        &effective_projections,
        query.table.as_str(),
        table_alias,
    );
    for clause in resolved_order_by.iter() {
        if let Some(expr) = &clause.expr {
            let mut referenced = std::collections::BTreeSet::new();
            crate::runtime::authz::policy_columns::collect_expr_columns(
                expr,
                &query.table,
                query.alias.as_deref(),
                &mut referenced,
            );
            referenced.into_iter().for_each(&mut add);
        } else if let FieldRef::TableColumn { column, .. } = &clause.field {
            add(column.clone());
        }
    }
    cols.len() > original_len
}

// A literal "*" or dotted name can be mistaken for a projection operator.
// Legacy fields can read a different column on rows predating ADD COLUMN
// (e.g. red_kind falls back to kind), and vector metadata lives off-row.
fn filtered_projection_needs_full_row(
    contract: &crate::physical::CollectionContract,
    filter: &Filter,
    table: &str,
) -> bool {
    super::helpers::filters_metadata(filter, table)
        || contract.declared_columns.iter().any(|column| {
            column.name == "*"
                || column.name.contains('.')
                || reddb_engine::query::runtime::field_resolution::legacy_runtime_system_alias(
                    &column.name,
                )
                .is_some()
        })
}

fn filtered_source_columns(
    db: &RedDB,
    query: &TableQuery,
    projections: &[Projection],
    filter: &Filter,
) -> Vec<String> {
    let table = query.table.as_str();
    let alias = query.alias.as_deref().unwrap_or(table);
    if query.sessionize.is_some()
        || query.expand.is_some()
        || query.distinct
        || !query.distinct_on.is_empty()
        || !effective_table_group_by_exprs(query).is_empty()
        || effective_table_having_filter(query).is_some()
        || projections.iter().any(|p| match p {
            Projection::Column(name) | Projection::Alias(name, _) => name.contains('.'),
            Projection::Field(
                FieldRef::TableColumn {
                    table: owner,
                    column,
                },
                _,
            ) => column.contains('.') || !(owner.is_empty() || owner == table || owner == alias),
            _ => true,
        })
        || query.order_by.iter().any(|clause| {
            clause.expr.is_some()
                || !matches!(&clause.field, FieldRef::TableColumn { table: owner, column }
                if (owner.is_empty() || owner == table || owner == alias) && !column.contains('.'))
        })
    {
        return Vec::new();
    }
    let Some(contract) = db.collection_contract_arc(table) else {
        return Vec::new();
    };
    if contract.declared_model != crate::catalog::CollectionModel::TABLE
        || filtered_projection_needs_full_row(&contract, filter, table)
    {
        return Vec::new();
    }
    let mut columns = extract_select_column_names(projections);
    if columns.is_empty() {
        return columns;
    }
    append_order_by_columns(&mut columns, query);
    let mut fields = std::collections::BTreeSet::from_iter(columns);
    crate::runtime::authz::policy_columns::collect_filter_columns(
        filter,
        table,
        Some(alias),
        &mut fields,
    );
    let has_declared_rid = contract
        .declared_columns
        .iter()
        .any(|column| column.name == "rid");
    if fields.iter().any(|name| {
        !(name == "rid"
            || contract
                .declared_columns
                .iter()
                .any(|column| column.name == *name))
    }) {
        return Vec::new();
    }
    // Every projected row already carries `rid` in the public row envelope.
    // Dropping non-declared `rid` when other columns are present keeps
    // `schema_col_indices` / `shared_layout` on the columnar fast path.
    if !has_declared_rid && fields.len() > 1 {
        fields.remove("rid");
    }
    fields.into_iter().collect()
}

fn project_added_order_by_columns(
    db: &RedDB,
    mut records: Vec<UnifiedRecord>,
    effective_projections: &[Projection],
    table_name: &str,
    table_alias: &str,
    has_added_order_by_columns: bool,
) -> RedDBResult<Vec<UnifiedRecord>> {
    let has_aliases = effective_projections.iter().any(projection_has_alias);
    if !has_added_order_by_columns && !has_aliases {
        return Ok(records);
    }
    if !records.is_empty() {
        let contract = db.collection_contract(table_name);
        crate::runtime::retention_filter::apply(&mut records, contract.as_ref());
    }
    records
        .iter()
        .map(|record| {
            project_runtime_record_with_db(
                Some(db),
                record,
                effective_projections,
                Some(table_name),
                Some(table_alias),
                false,
                false,
            )
        })
        .collect()
}

/// Column names referenced unqualified in `ORDER BY` that a `SELECT <src> AS <alias>`
/// projection rebinds to a different source column (`src != alias`).
fn order_by_shadowed_alias_columns<'a>(
    order_by: &'a [OrderByClause],
    resolved_order_by: &[OrderByClause],
) -> Vec<&'a str> {
    order_by
        .iter()
        .zip(resolved_order_by.iter())
        .filter_map(|(raw, resolved)| {
            if raw.expr.is_some() || resolved.expr.is_some() {
                return None;
            }
            let (
                FieldRef::TableColumn {
                    table: raw_table,
                    column: raw_column,
                },
                FieldRef::TableColumn {
                    column: resolved_column,
                    ..
                },
            ) = (&raw.field, &resolved.field)
            else {
                return None;
            };
            (raw_table.is_empty() && raw_column != resolved_column).then_some(raw_column.as_str())
        })
        .collect()
}

fn finish_ordered_index_records(
    db: &RedDB,
    query: &TableQuery,
    effective_projections: &[Projection],
    index_order_satisfied: bool,
    mut records: Vec<UnifiedRecord>,
    table_name: &str,
    table_alias: &str,
    has_added_order_by_columns: bool,
) -> RedDBResult<Vec<UnifiedRecord>> {
    if !query.order_by.is_empty() {
        let resolved_order_by = resolve_order_by_projection_aliases(
            &query.order_by,
            effective_projections,
            table_name,
            table_alias,
        );
        let order_shadowed_by_alias =
            !order_by_shadowed_alias_columns(&query.order_by, &resolved_order_by).is_empty();
        if !index_order_satisfied || order_shadowed_by_alias {
            crate::runtime::materialization_limit::guard(db, "sort", records.len())?;
            super::super::join_filter::try_sort_or_top_k_records_with_db(
                Some(db),
                &mut records,
                &resolved_order_by,
                query.offset,
                query.limit,
                Some(table_name),
                Some(table_alias),
            )?;
        }
    }

    if let Some(offset) = query.offset {
        let offset = offset as usize;
        if offset < records.len() {
            records.drain(..offset);
        } else {
            records.clear();
        }
    }
    if let Some(limit) = query.limit {
        records.truncate(limit as usize);
    }
    project_added_order_by_columns(
        db,
        records,
        effective_projections,
        table_name,
        table_alias,
        has_added_order_by_columns,
    )
}

fn projection_has_alias(projection: &Projection) -> bool {
    matches!(
        projection,
        Projection::Alias(_, _) | Projection::Field(_, Some(_))
    )
}

fn projection_has_dotted_alias_source(projection: &Projection) -> bool {
    matches!(projection, Projection::Alias(source, _) if source.contains('.'))
}

fn projection_requires_runtime_projection(projection: &Projection) -> bool {
    matches!(
        projection,
        Projection::Function(_, _) | Projection::Expression(_, _) | Projection::Window { .. }
    ) || matches!(
        projection,
        Projection::Column(column) | Projection::Alias(column, _) if column.starts_with("LIT:")
    ) || matches!(
        // Names no column of the row, and no column would mean all of them.
        projection,
        Projection::Field(field, _) if !matches!(field, FieldRef::TableColumn { .. })
    )
}

fn projections_require_runtime_projection(projections: &[Projection]) -> bool {
    projections
        .iter()
        .any(projection_requires_runtime_projection)
}

/// True when `query` cannot take direct index/filtered-scan shortcuts and must
/// execute through the canonical `RuntimeTablePlanHost` projection pipeline.
///
/// Plain column aliases (`SELECT col AS alias`, `SELECT rid AS rowid`) are
/// allowed through the index paths because `finish_ordered_index_records` and
/// the filtered scan both finalize via `project_added_order_by_columns`.
pub(crate) fn table_query_requires_runtime_projection(
    db: &RedDB,
    query: &TableQuery,
    effective_projections: &[Projection],
    effective_filter: &Option<Filter>,
    index_store: Option<&super::index_store::IndexStore>,
) -> bool {
    if projections_require_runtime_projection(effective_projections)
        || effective_projections
            .iter()
            .any(projection_has_dotted_alias_source)
    {
        return true;
    }
    let Some(filter) = effective_filter else {
        return false;
    };
    if !effective_projections.iter().any(projection_has_alias) {
        return false;
    }
    // The alias shortcuts project before sorting and cannot recover implicit
    // inputs afterwards. Keep the same guard as the canonical filtered scan.
    if db
        .collection_contract_arc(&query.table)
        .is_some_and(|contract| filtered_projection_needs_full_row(&contract, filter, &query.table))
    {
        return true;
    }
    // `SESSIONIZE` runs after table execution and reads source column names.
    if query.sessionize.is_some() {
        return true;
    }
    // Direct `WHERE rid = N` in `execute_runtime_canonical_table_query_inner`
    // returns raw records without running `project_added_order_by_columns`;
    // deferring to the canonical table plan still takes its O(1) rid lookup
    // (`RuntimeTablePlanHost::try_filter_lookup`) and then applies aliases.
    if extract_point_entity_id(effective_filter).is_some() {
        return true;
    }
    // When `LIMIT` is present and an unqualified `ORDER BY col` is shadowed by
    // `SELECT other AS col`, paged BTREE `supports_order` and hypertable top-K
    // inspect the raw `ORDER BY` before alias resolution and could cap early in
    // the wrong column's order.
    if query.limit.is_some() && !query.order_by.is_empty() {
        let table_name = query.table.as_str();
        let table_alias = query.alias.as_deref().unwrap_or(table_name);
        let resolved_order_by = resolve_order_by_projection_aliases(
            &query.order_by,
            effective_projections,
            table_name,
            table_alias,
        );
        let shadowed = order_by_shadowed_alias_columns(&query.order_by, &resolved_order_by);
        if !shadowed.is_empty() {
            let shadows_hypertable = db
                .hypertables()
                .get(table_name)
                .is_some_and(|spec| shadowed.iter().any(|col| *col == spec.time_column.as_str()));
            let shadows_indexed = index_store.is_some_and(|store| {
                store.list_indices(table_name).iter().any(|index| {
                    index
                        .columns
                        .iter()
                        .any(|col| shadowed.iter().any(|name| *name == col.as_str()))
                })
            });
            if shadows_hypertable || shadows_indexed {
                return true;
            }
        }
    }
    false
}

pub(crate) enum TableIndexExplainPolicy {
    /// Aggregates have their own indexed pushdown paths; keep planner hints.
    Aggregate,
    /// Ordinary table scan paths may use secondary indexes.
    Allowed {
        bound_filter: Option<Filter>,
        lookup_filter: Option<Filter>,
        has_expression_residual: bool,
        has_cron_window: bool,
        has_ordered_end: bool,
        has_direct_rid_lookup: bool,
    },
    /// A runtime guard forces a full table scan even if a matching index exists.
    Blocked { reason: &'static str },
}

/// Shared runtime-guard evaluation for `EXPLAIN` so `EXPLAIN` only advertises
/// `index_seek` when `execute_runtime_canonical_table_query_inner` can actually
/// enter an index lookup path.
pub(crate) fn explain_table_index_policy(
    db: &RedDB,
    query: &TableQuery,
    index_store: &super::index_store::IndexStore,
) -> TableIndexExplainPolicy {
    let effective_projections = effective_table_projections(query);
    let effective_group_by = effective_table_group_by_exprs(query);
    let effective_having = effective_table_having_filter(query);
    if reddb_engine::query::runtime::aggregation::has_aggregate_projections(&effective_projections)
        || !effective_group_by.is_empty()
        || effective_having.is_some()
    {
        return TableIndexExplainPolicy::Aggregate;
    }
    if is_universal_query_source(&query.table) {
        return TableIndexExplainPolicy::Blocked {
            reason: "universal source scans collections without a single table index",
        };
    }
    let effective_filter = super::bound_table_filter(db, query);
    let filter_touches_masked = effective_filter.as_ref().is_some_and(|filter| {
        crate::runtime::masking::filter_references_masked_column(
            &query.table,
            query.alias.as_deref(),
            filter,
        )
    });
    if filter_touches_masked {
        return TableIndexExplainPolicy::Blocked {
            reason: "predicate references a masked column and cannot use raw indexes",
        };
    }
    if !index_store.collection_indexes_queryable(&query.table) {
        return TableIndexExplainPolicy::Blocked {
            reason: "collection indexes are not currently queryable",
        };
    }
    let has_direct_rid_lookup = extract_point_entity_id(&effective_filter).is_some()
        || super::helpers::extract_entity_ids_in_from_filter(&effective_filter).is_some();
    let has_cron_window = effective_filter
        .as_ref()
        .is_some_and(|filter| cron_filter_window(filter, query).is_some())
        && indexed_query_can_retry(db, query, index_store);
    let has_expression_residual = effective_filter.as_ref().is_some_and(|filter| {
        indexed_query_can_retry(db, query, index_store)
            && super::expression_residual::lookup_filter(filter, &query.table, index_store)
                .is_some()
    });
    let has_ordered_end = super::ordered_end::plan(db, query, index_store).is_some();
    let requires_runtime_projection = table_query_requires_runtime_projection(
        db,
        query,
        &effective_projections,
        &effective_filter,
        Some(index_store),
    );
    let uses_document_projection =
        runtime_projections_use_document_path(&effective_projections, query);
    let allows_document_candidate_index = uses_document_projection
        && effective_filter.is_some()
        && document_projection_allows_candidates(query, &effective_projections);
    if (requires_runtime_projection || uses_document_projection)
        && !allows_document_candidate_index
        && !has_direct_rid_lookup
        && !has_cron_window
        && !has_expression_residual
        && !has_ordered_end
    {
        return TableIndexExplainPolicy::Blocked {
            reason: if uses_document_projection {
                "document-path projection bypasses flat table index lookup"
            } else {
                "runtime projection bypasses direct index lookup"
            },
        };
    }
    let lookup_filter = effective_filter
        .as_ref()
        .and_then(|filter| like_prefix_candidates(db, &query.table, filter))
        .or_else(|| effective_filter.clone());
    TableIndexExplainPolicy::Allowed {
        bound_filter: effective_filter,
        lookup_filter,
        has_expression_residual,
        has_cron_window,
        has_ordered_end,
        has_direct_rid_lookup,
    }
}

fn document_projection_allows_candidates(query: &TableQuery, projections: &[Projection]) -> bool {
    // IndexSelectionPass stores its hint in ExpandOptions even without WITH
    // EXPAND. Only graph and cross-reference expansion change the result.
    !projections_require_runtime_projection(projections)
        && query.sessionize.is_none()
        && query
            .expand
            .as_ref()
            .is_none_or(|expand| !expand.graph && !expand.cross_refs)
}

fn can_project_filtered_documents(projections: &[Projection], order_by: &[OrderByClause]) -> bool {
    if order_by.iter().any(|order| order.expr.is_some()) {
        return false;
    }
    projections.iter().all(|projection| match projection {
        Projection::Function(name, args) => {
            let (function, alias) = name.split_once(':').unwrap_or((name, name));
            matches!(function, "JSON_EXTRACT" | "JSON_EXTRACT_TEXT")
                && !order_by.iter().any(|order| matches!(&order.field,
                    FieldRef::TableColumn { table, column }
                    if table.is_empty() && column.eq_ignore_ascii_case(alias)))
                && matches!(args.as_slice(),
                    [Projection::Field(FieldRef::TableColumn { table, column }, _), Projection::Column(path)]
                    if table.is_empty() && column == "body" && path.starts_with("LIT:"))
        }
        _ => !projection_requires_runtime_projection(projection),
    })
}

/// Which rows the condition of a candidate scan is tested on.
#[derive(Clone, Copy)]
enum CandidateRows {
    /// Load each candidate.
    ById,
    /// Walk the table past the other rows: cheaper when there are few others.
    Candidates,
    /// The whole table.
    All,
}

/// The rows that `candidates` and the whole filter name. `candidates` are
/// sorted and hold every match, unless `can_miss_rows` says that a change since
/// the snapshot can have taken one away. Then the table is read as well.
fn execute_candidate_scan(
    db: &RedDB,
    query: &TableQuery,
    filter: &Filter,
    effective_projections: &[Projection],
    candidates: &[EntityId],
    can_miss_rows: impl FnOnce() -> bool,
) -> RedDBResult<Vec<UnifiedRecord>> {
    let manager = db
        .store()
        .get_collection(query.table.as_str())
        .ok_or_else(|| RedDBError::NotFound(query.table.clone()))?;
    let table_name = query.table.as_str();
    let table_alias = query.alias.as_deref().unwrap_or(table_name);
    let snapshot = crate::runtime::impl_core::capture_current_snapshot();
    let stored = StoredRows::of(db, table_name);
    let schema = manager.column_schema();
    let compiled =
        super::filter_compiled::CompiledEntityFilter::compile(filter, table_name, table_alias);
    // The normal plan sorts, and reads the paths inside a document. It gets the
    // ids of the rows that match. Without that each row is read once.
    let needs_plan = !query.order_by.is_empty()
        || effective_projections
            .iter()
            .any(|projection| matches!(projection, Projection::Window { .. }))
        || runtime_projections_use_document_path(effective_projections, query);
    let mut records = Vec::new();
    let mut matches = Vec::new();
    let mut scan = |rows: CandidateRows| {
        records.clear();
        matches.clear();
        crate::runtime::function_budget::try_scan_result(
            |visit| match rows {
                CandidateRows::ById => {
                    manager.try_for_each_sorted_id(candidates, usize::MAX, |_, entity| {
                        !crate::storage::unified::SegmentManager::scan_entity_visible(
                            snapshot.as_ref(),
                            entity,
                        ) || visit(entity)
                    })
                }
                CandidateRows::Candidates | CandidateRows::All => {
                    manager.try_scan_for_each(snapshot.as_ref(), usize::MAX, visit)
                }
            },
            |entity| {
                if matches!(rows, CandidateRows::Candidates)
                    && candidates.binary_search(&entity.id).is_err()
                {
                    return Ok(true);
                }
                if !db.entity_visible_at_read(&query.table, entity) {
                    return Ok(true);
                }
                let hydrated = stored.read(entity);
                if !cluster_scatter_read_accepts(
                    table_name,
                    hydrated.as_ref(),
                    schema.as_deref().map(Vec::as_slice),
                ) {
                    return Ok(true);
                }
                let hydrated = crate::runtime::masking::mask_entity_cow(
                    table_name,
                    hydrated,
                    schema.as_deref().map(Vec::as_slice),
                );
                // The same test as in a read of the whole table.
                if !compiled_entity_filter_matches(
                    db,
                    &compiled,
                    hydrated.as_ref(),
                    filter,
                    table_name,
                    table_alias,
                )? {
                    return Ok(true);
                }
                if needs_plan {
                    matches.push(entity.id);
                } else {
                    records.extend(runtime_table_record_from_entity(hydrated.into_owned()));
                }
                Ok(true)
            },
        )
    };
    if candidates.len().saturating_mul(4) < manager.count() {
        scan(CandidateRows::ById)?;
    } else {
        scan(CandidateRows::Candidates)?;
    }
    if can_miss_rows() {
        scan(CandidateRows::All)?;
    }

    if needs_plan {
        let plan = CanonicalPlanner::new(db).build_over_candidates(query, matches.len());
        let context = RuntimeTableExecutionContext {
            query,
            table_name,
            table_alias,
            candidate_ids: Some(&matches),
        };
        return execute_runtime_canonical_table_node(db, &plan.root, &context);
    }

    let mut records = records
        .iter()
        .map(|record| {
            project_runtime_record_with_db(
                Some(db),
                record,
                effective_projections,
                Some(table_name),
                Some(table_alias),
                false,
                false,
            )
        })
        .collect::<RedDBResult<Vec<_>>>()?;

    if let Some(offset) = query.offset {
        let offset = offset as usize;
        if offset < records.len() {
            records = records.into_iter().skip(offset).collect();
        } else {
            records.clear();
        }
    }
    if let Some(limit) = query.limit {
        records.truncate(limit as usize);
    }

    cluster_scatter_read_mark_enforced(table_name);
    Ok(records)
}

/// The rows of a geo predicate. `candidates` are the sorted ids that the H3
/// index names: every match and rows near it.
fn execute_geo_candidate_scan(
    db: &RedDB,
    query: &TableQuery,
    filter: &Filter,
    effective_projections: &[Projection],
    candidates: &[EntityId],
) -> RedDBResult<Vec<UnifiedRecord>> {
    // A change since the snapshot can have moved a row away from its cell.
    let moved =
        || crate::runtime::impl_graph_commands::spatial_snapshot_requires_scan(&query.table);
    execute_candidate_scan(db, query, filter, effective_projections, candidates, moved)
}

/// How long a statement keeps looking for a moment without writers of its
/// table before it scans instead.
const TABLE_WRITERS_WAIT: std::time::Duration = std::time::Duration::from_millis(150);

/// [`execute_runtime_canonical_table_query_indexed`] for a statement that
/// reads this one table and nothing else.
///
/// While an UPDATE or DELETE of the table is in flight its indexes are behind
/// the statement's snapshot, and the read would have to scan the collection.
/// Outside a transaction any committed state since the statement began is a
/// valid answer, so it waits the few milliseconds such a writer takes and
/// reads again from a snapshot taken after it, for as long as
/// [`TABLE_WRITERS_WAIT`]. The scan costs far more than the wait. A row found
/// by its unique key waits for nobody: [`try_row_by_unique_key`].
pub(crate) fn execute_runtime_canonical_table_query_current(
    db: &RedDB,
    query: &TableQuery,
    index_store: Option<&super::index_store::IndexStore>,
) -> RedDBResult<Vec<UnifiedRecord>> {
    let own = crate::runtime::single_table_fields::own_fields(db, query)?;
    let query = own.as_ref();
    let _projected_decode = projected_decode::enter_query_scope(db, query);
    let queryable = canonical_table_indexes(db, query, index_store);
    let (Some(store), Some(mut snapshot)) = (
        queryable,
        crate::runtime::impl_core::capture_current_snapshot(),
    ) else {
        return execute_runtime_canonical_table_query_indexed(db, query, queryable);
    };
    // A transaction, AS OF or a branch pins the snapshot: nothing to wait
    // for, and no newer one to read with.
    if (snapshot.requires_index_fallback && !snapshot.hidden_writers_only)
        || !indexed_query_can_retry(db, query, store)
        || crate::runtime::function_budget::stored_function_active()
    {
        return execute_runtime_canonical_table_query_indexed(db, query, index_store);
    }
    let deadline = std::time::Instant::now() + TABLE_WRITERS_WAIT;
    let mut writers_ended = true;
    loop {
        if let Some(result) = try_index(db, query, store, &snapshot) {
            return result;
        }
        if let Some(result) = try_listed_index_query(db, query, store, &snapshot) {
            return result;
        }
        let now = std::time::Instant::now();
        if now >= deadline || !writers_ended {
            break;
        }
        writers_ended = snapshot
            .manager
            .await_real_writers_of(&query.table, deadline - now);
        snapshot.snapshot = snapshot.manager.fresh_read_snapshot();
        let hides = snapshot
            .manager
            .snapshot_hides_real_writers(&snapshot.snapshot);
        snapshot.requires_index_fallback = hides;
        snapshot.hidden_writers_only = hides;
    }
    execute_runtime_canonical_table_query_indexed(db, query, index_store)
}

/// The row that has the unique key of `query`, whatever other writers do.
///
/// While they are in flight an index can miss a row of this snapshot, so it
/// never proves that there is none: then this is `None`. But no snapshot shows
/// two rows with the same unique key, so the one that is found is the answer.
fn try_row_by_unique_key(
    db: &RedDB,
    query: &TableQuery,
    index_store: &super::index_store::IndexStore,
    snapshot: &crate::runtime::impl_core::SnapshotContext,
) -> Option<Vec<UnifiedRecord>> {
    // A transaction, AS OF or a branch has rows of its own.
    if (snapshot.requires_index_fallback && !snapshot.hidden_writers_only)
        || snapshot.branch.is_some()
        || snapshot.serializable_reader.is_some()
        // A snapshot of a replica can show one half of an UPDATE.
        || snapshot.manager.replays_changes()
        || is_universal_query_source(&query.table)
        || !indexed_query_can_retry(db, query, index_store)
        || crate::runtime::function_budget::stored_function_active()
    {
        return None;
    }
    let filter = super::bound_table_filter(db, query)?;
    let (key, index) = find_equality_index(&filter, &query.table, index_store)?;
    // With a literal of another type, two different keys could equal it.
    if !index.unique || !super::helpers::hash_miss_answers_filter(db, &query.table, &filter) {
        return None;
    }
    let mut snapshot = snapshot.clone();
    snapshot.requires_index_fallback = false;
    snapshot.hidden_writers_only = false;
    let _installed = crate::runtime::impl_core::CurrentSnapshotGuard::install(snapshot);
    let ids = index_store
        .hash_lookup(&query.table, index.hash_lookup_name().as_ref(), &key)
        .ok()?;
    // The executor walks the collection for a version that it doesn't see.
    // It must see one of them, and the others must be the same row.
    if ids.is_empty() || ids.len() > 1 && query.limit.is_some() {
        return None;
    }
    let manager = db.store().get_collection(&query.table)?;
    let resolver = TableRowMvccReadResolver::current_statement();
    let (mut row, mut seen) = (None, false);
    for id in ids.iter() {
        let version = manager.try_get(*id, usize::MAX).ok()??;
        if *row.get_or_insert(version.logical_id()) != version.logical_id() {
            return None;
        }
        seen |= resolver.resolve_candidate(&version).is_some();
    }
    if !seen {
        return None;
    }
    let rows = execute_runtime_canonical_table_query_inner(db, query, Some(index_store)).ok()?;
    (!rows.is_empty()).then_some(rows)
}

/// The answer of the indexes under `snapshot`, or `None` if they have none.
fn try_index(
    db: &RedDB,
    query: &TableQuery,
    index_store: &super::index_store::IndexStore,
    snapshot: &crate::runtime::impl_core::SnapshotContext,
) -> Option<RedDBResult<Vec<UnifiedRecord>>> {
    let by_key = || try_row_by_unique_key(db, query, index_store, snapshot).map(Ok);
    // The other read waits for the rows that are just being inserted.
    if snapshot.requires_index_fallback || index_store.has_pending_insert_publications(&query.table)
    {
        if let Some(rows) = by_key() {
            return Some(rows);
        }
        return try_indexed_table_query(db, query, index_store, snapshot.clone());
    }
    try_indexed_table_query(db, query, index_store, snapshot.clone()).or_else(by_key)
}

/// One optimistic indexed read under `snapshot`. `None` when a writer raced
/// it or the indexes of the table are behind the snapshot: the caller scans
/// or tries again.
fn try_indexed_table_query(
    db: &RedDB,
    query: &TableQuery,
    index_store: &super::index_store::IndexStore,
    mut snapshot: crate::runtime::impl_core::SnapshotContext,
) -> Option<RedDBResult<Vec<UnifiedRecord>>> {
    if snapshot.index_is_behind(&query.table) {
        return None;
    }
    // Any hidden writers change other collections, and a transaction's own
    // changes are in the indexes: for this read they are current. The executor
    // consults the installed snapshot, which still tells the versions apart.
    snapshot.requires_index_fallback = false;
    snapshot.hidden_writers_only = false;
    let _installed = crate::runtime::impl_core::CurrentSnapshotGuard::install(snapshot.clone());
    // Only mutations of this collection (and those that name none) can leave
    // its indexes behind this read.
    let start = index_store.indexed_mutation_generation_for(&query.table);
    if !indexed_query_can_retry(db, query, index_store)
        || crate::runtime::function_budget::stored_function_active()
        || index_store.indexed_mutation_active_for(&query.table)
        || !index_store.await_insert_publications(&query.table, Some(&snapshot.snapshot))
        || snapshot.writer_began_after(&query.table)
    {
        return None;
    }
    #[cfg(test)]
    index_store.mutation_test_hook(
        &query.table,
        crate::runtime::MutationTestPhase::IndexedReadChecked,
    );
    let result = match super::ordered_end::try_read(db, query, index_store) {
        Ok(Some(records)) => Ok(records),
        Ok(None) => execute_runtime_canonical_table_query_inner(db, query, Some(index_store)),
        Err(error) => Err(error),
    };
    // The writers come last. An open transaction reports its first change of
    // the table before it touches an index entry (`write_xid`), so a change
    // that this read met is reported by now, whatever the generation says.
    if index_store.indexed_mutation_active_for(&query.table)
        || start != index_store.indexed_mutation_generation_for(&query.table)
        || snapshot.writer_began_after(&query.table)
    {
        return None;
    }
    Some(result)
}

pub(crate) fn execute_runtime_canonical_table_query_indexed(
    db: &RedDB,
    query: &TableQuery,
    index_store: Option<&super::index_store::IndexStore>,
) -> RedDBResult<Vec<UnifiedRecord>> {
    let own = crate::runtime::single_table_fields::own_fields(db, query)?;
    let query = own.as_ref();
    let _projected_decode = projected_decode::enter_query_scope(db, query);
    let index_store = canonical_table_indexes(db, query, index_store);
    let snapshot = crate::runtime::impl_core::capture_current_snapshot();
    let Some(mut snapshot) = snapshot else {
        return execute_runtime_canonical_table_query_inner(db, query, index_store);
    };
    let Some(index_store) = index_store else {
        return execute_runtime_canonical_table_query_inner(db, query, None);
    };
    if let Some(result) = try_index(db, query, index_store, &snapshot) {
        return result;
    }
    if let Some(result) = try_geo_index_query(db, query, index_store, &snapshot) {
        return result;
    }
    if let Some(result) = try_listed_index_query(db, query, index_store, &snapshot) {
        return result;
    }
    // The indexes cannot answer for this snapshot: read the collection.
    snapshot.requires_index_fallback = true;
    let _guard = crate::runtime::impl_core::CurrentSnapshotGuard::install(snapshot);
    execute_runtime_canonical_table_query_inner(db, query, Some(index_store))
}

/// The rows of a geo predicate, through the H3 index of its column. The read
/// above gives up on every function call, because it may have to repeat it.
/// The conditions here can be repeated, and the rest of the statement runs
/// once. `None` if the index can't answer for this snapshot.
fn try_geo_index_query(
    db: &RedDB,
    query: &TableQuery,
    index_store: &super::index_store::IndexStore,
    snapshot: &crate::runtime::impl_core::SnapshotContext,
) -> Option<RedDBResult<Vec<UnifiedRecord>>> {
    use super::index_store::IndexMethodKind;

    let table = query.table.as_str();
    let alias = query.alias.as_deref().unwrap_or(table);
    if !index_store
        .list_indices(table)
        .iter()
        .any(|index| matches!(index.method, IndexMethodKind::H3 { .. }))
        || is_universal_query_source(table)
        || !matches!(
            query.source,
            None | Some(reddb_rql::ast::TableSource::Name(_))
        )
        || query.as_of.is_some()
        || query.expand.is_some()
        || query.sessionize.is_some()
        || query.having.is_some()
        || query.having_expr.is_some()
        || !effective_table_group_by_exprs(query).is_empty()
        || crate::runtime::function_budget::stored_function_active()
        || snapshot.index_is_behind(table)
    {
        return None;
    }
    let filter = super::bound_table_filter(db, query)?;
    if !tests_only_points(&filter)
        || crate::runtime::masking::filter_references_masked_column(
            table,
            query.alias.as_deref(),
            &filter,
        )
    {
        return None;
    }
    // Any hidden writers change other collections, as in the read above.
    let mut current = snapshot.clone();
    current.requires_index_fallback = false;
    current.hidden_writers_only = false;
    let _installed = crate::runtime::impl_core::CurrentSnapshotGuard::install(current);
    if index_store.indexed_mutation_active_for(table)
        || !index_store.await_insert_publications(table, Some(&snapshot.snapshot))
        || snapshot.writer_began_after(table)
    {
        return None;
    }
    let runtime = db.runtime.get()?.upgrade()?;
    let candidates = runtime.existing_h3_filter_candidate_ids(table, alias, &filter)?;
    if cluster_scatter_read_scoped(table) {
        cluster_scatter_read_reset(table);
    }
    Some(execute_geo_candidate_scan(
        db,
        query,
        &filter,
        &effective_table_projections(query),
        &candidates,
    ))
}

/// The rows of a table that writers change at the moment, or that this
/// transaction reads as they were before later changes: through an index and
/// the list of the row versions that were closed since. `None` if only the
/// table itself can tell.
fn try_listed_index_query(
    db: &RedDB,
    query: &TableQuery,
    index_store: &super::index_store::IndexStore,
    snapshot: &crate::runtime::impl_core::SnapshotContext,
) -> Option<RedDBResult<Vec<UnifiedRecord>>> {
    let table = query.table.as_str();
    if is_universal_query_source(table)
        || !query.distinct_on.is_empty()
        || !query.grouping_sets.is_empty()
        || !indexed_query_can_retry(db, query, index_store)
        || crate::runtime::function_budget::stored_function_active()
        || !db.collection_contract_arc(table).is_some_and(|contract| {
            contract.declared_model == crate::catalog::CollectionModel::TABLE
        })
        || db.hypertables().get(table).is_some()
    {
        return None;
    }
    let filter = super::bound_table_filter(db, query)?;
    if runtime_filter_contains_compare_expr(&filter)
        || extract_point_entity_id(&Some(filter.clone())).is_some()
        || crate::runtime::masking::filter_references_masked_column(
            table,
            query.alias.as_deref(),
            &filter,
        )
    {
        return None;
    }
    let runtime = db.runtime.get()?.upgrade()?;
    let rows = db.store().get_collection(table)?.count();
    // The lookups below ask for the entries that the indexes hold now.
    let mut current = snapshot.clone();
    current.requires_index_fallback = false;
    current.hidden_writers_only = false;
    let _installed = crate::runtime::impl_core::CurrentSnapshotGuard::install(current);
    let candidates =
        crate::runtime::closed_rows::candidates(index_store, snapshot, table, rows, || {
            crate::runtime::dml_target_scan::table_index_candidates(&runtime, table, &filter)
        })?;
    if cluster_scatter_read_scoped(table) {
        cluster_scatter_read_reset(table);
    }
    Some(execute_candidate_scan(
        db,
        query,
        &filter,
        &effective_table_projections(query),
        &candidates,
        || false,
    ))
}

/// Whether the only functions in `filter` test a point against a circle or a
/// polygon. They cannot fail, and a second test of a row changes nothing.
fn tests_only_points(filter: &Filter) -> bool {
    fn plain(expr: &Expr) -> bool {
        match expr {
            Expr::Literal { .. } | Expr::Column { .. } => true,
            Expr::UnaryOp { operand, .. } => plain(operand),
            Expr::FunctionCall { name, args, .. } => {
                ["GEO_DISTANCE", "HAVERSINE", "GEO_WITHIN", "POLYGON"]
                    .iter()
                    .any(|geo| name.eq_ignore_ascii_case(geo))
                    && args.iter().all(plain)
            }
            _ => false,
        }
    }
    match filter {
        Filter::CompareExpr { lhs, rhs, .. } => plain(lhs) && plain(rhs),
        Filter::And(left, right) | Filter::Or(left, right) => {
            tests_only_points(left) && tests_only_points(right)
        }
        Filter::Not(inner) => tests_only_points(inner),
        _ => true,
    }
}

const UNIVERSAL_SCAN_ONCE_ENV: &str = "REDDB_EXPERIMENTAL_UNIVERSAL_SCAN_ONCE";

fn universal_scan_once_enabled() -> bool {
    static ENABLED: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ENABLED.get_or_init(|| std::env::var(UNIVERSAL_SCAN_ONCE_ENV).as_deref() == Ok("1"))
}

// Select the scan before the writer-wait loop. With no index handle the
// executor cannot switch to a secondary lookup, even if DDL publishes one
// during the scan. Paged providers on other tables say nothing about this plan.
fn canonical_table_indexes<'a>(
    db: &RedDB,
    query: &TableQuery,
    index_store: Option<&'a super::index_store::IndexStore>,
) -> Option<&'a super::index_store::IndexStore> {
    let store =
        index_store.filter(|store| super::runtime_indexes_queryable(&query.table, store))?;
    if universal_scan_once_enabled() && is_universal_query_source(&query.table)
        && query.source.is_none()
        && query.alias.is_none()
        && query.as_of.is_none()
        && query.sessionize.is_none()
        && query.grouping_sets.is_empty()
        && query.distinct_on.is_empty()
        // Plain named tables and the implicit ANY source share an AST shape.
        && db.store().get_collection(&query.table).is_none()
        && db.collection_contract_arc(&query.table).is_none()
        && global_attribute_scan_shape(query, &effective_table_projections(query))
    {
        let filter = super::bound_table_filter(db, query);
        if extract_point_entity_id(&filter).is_none()
            && filter.as_ref().is_some_and(|filter| {
                visit_universal_filter_field_roots(filter, query, &mut |_| {})
            })
        {
            return None;
        }
    }
    Some(store)
}

// The optimistic path may repeat a read when a writer races it. Never repeat
// arbitrary expressions, subqueries, graph expansion, or metered work.
// `try_row_by_unique_key` needs this rule to be right, not only to be fast: it
// reads the index beside open writers, and a subquery would read other tables
// in the same way.
fn indexed_query_can_retry(
    db: &RedDB,
    query: &TableQuery,
    store: &super::index_store::IndexStore,
) -> bool {
    use reddb_rql::ast::{Expr, SelectItem, TableSource};

    let plain_source = matches!(query.source, None | Some(TableSource::Name(_)));
    let plain_select = query.select_items.iter().all(|item| {
        matches!(
            item,
            SelectItem::Wildcard
                | SelectItem::Expr {
                    expr: Expr::Column { .. },
                    ..
                }
        )
    });
    let plain_columns = query.columns.iter().all(|column| {
        matches!(
            column,
            Projection::All
                | Projection::Column(_)
                | Projection::Alias(_, _)
                | Projection::Field(_, _)
        )
    });
    let filter = super::bound_table_filter(db, query);
    // Pure trailing expression conjuncts are applied to index candidates (#3074).
    let expression_residual = filter.as_ref().is_some_and(|filter| {
        runtime_filter_contains_compare_expr(filter)
            && !is_universal_query_source(&query.table)
            && super::expression_residual::lookup_filter(filter, &query.table, store).is_some()
    });
    let plain_filter = filter.as_ref().is_none_or(|filter| {
        !runtime_filter_contains_compare_expr(filter)
            || cron_filter_window(filter, query)
                .is_some_and(|(column, _, _)| store.has_cron_index(&query.table, column))
            || expression_residual
    });
    let plain_where = query.where_expr.as_ref().is_none_or(|expr| {
        indexed_where_can_retry(expr)
            || (expression_residual && super::expression_residual::pure_scalar_expr(expr))
    });
    plain_source
        && plain_select
        && plain_columns
        && plain_filter
        && plain_where
        && query.group_by_exprs.is_empty()
        && query.group_by.is_empty()
        && query.having_expr.is_none()
        && query.having.is_none()
        && query
            .order_by
            .iter()
            .all(|order| order.expr.as_ref().is_none_or(indexed_pure_expr))
        && query.expand.is_none()
        && query.sessionize.is_none()
        && query.as_of.is_none()
}

/// Only a bound timestamp or a constant timestamp cast is safe to probe.
fn cron_timestamp_literal(expr: &Expr) -> Option<i64> {
    use reddb_engine::query::runtime::value_functions::cron_timestamp_ms;
    match expr {
        Expr::Literal { value, .. } => cron_timestamp_ms(value).ok(),
        Expr::Cast {
            inner,
            target: reddb_types::DataType::Timestamp | reddb_types::DataType::TimestampMs,
            ..
        } if matches!(inner.as_ref(), Expr::Literal { .. }) => {
            let value = crate::runtime::expr_eval::evaluate_runtime_expr(
                expr,
                &UnifiedRecord::new(),
                None,
                None,
            )?;
            cron_timestamp_ms(&value).ok()
        }
        _ => None,
    }
}

fn cron_call_window(expr: &Expr) -> Option<(&str, &str, i64, i64)> {
    let Expr::FunctionCall { name, args, .. } = expr else {
        return None;
    };
    if !name.eq_ignore_ascii_case("cron_overlaps") {
        return None;
    }
    let [Expr::Column {
        field: FieldRef::TableColumn { table, column },
        ..
    }, start, end] = args.as_slice()
    else {
        return None;
    };
    Some((
        table,
        column,
        cron_timestamp_literal(start)?,
        cron_timestamp_literal(end)?,
    ))
}

fn cron_filter_window<'a>(filter: &'a Filter, query: &TableQuery) -> Option<(&'a str, i64, i64)> {
    // A leading positive test may skip the right side of AND exactly as the
    // residual would. Never push through NOT, OR, or a preceding fallible test.
    if let Filter::And(left, right) = filter {
        if runtime_filter_contains_compare_expr(right) {
            return None;
        }
        return cron_filter_window(left, query);
    }
    let Filter::CompareExpr {
        lhs,
        op: CompareOp::Eq,
        rhs,
    } = filter
    else {
        return None;
    };
    let truth = |expr: &Expr| {
        matches!(
            expr,
            Expr::Literal {
                value: Value::Boolean(true),
                ..
            }
        )
    };
    let call = if truth(rhs) {
        lhs
    } else if truth(lhs) {
        rhs
    } else {
        return None;
    };
    let (qualifier, column, start, end) = cron_call_window(call)?;
    (qualifier.is_empty() || qualifier == query.alias.as_deref().unwrap_or(&query.table))
        .then_some((column, start, end))
}

fn indexed_where_can_retry(expr: &Expr) -> bool {
    match expr {
        Expr::Cast {
            inner,
            target: reddb_types::DataType::Uuid,
            ..
        } => matches!(
            inner.as_ref(),
            Expr::Literal {
                value: Value::Text(_),
                ..
            }
        ),
        Expr::FunctionCall { name, args, .. } if name.eq_ignore_ascii_case("LIKE") => {
            matches!(
                args.as_slice(),
                [
                    Expr::Column { .. },
                    Expr::Literal {
                        value: Value::Text(_),
                        ..
                    }
                ]
            )
        }
        Expr::FunctionCall { .. } => cron_call_window(expr).is_some(),
        Expr::BinaryOp { lhs, rhs, .. } => {
            indexed_where_can_retry(lhs) && indexed_where_can_retry(rhs)
        }
        _ => indexed_pure_expr(expr),
    }
}

fn indexed_pure_expr(expr: &reddb_rql::ast::Expr) -> bool {
    use reddb_rql::ast::Expr;
    match expr {
        Expr::Literal { .. } | Expr::Column { .. } | Expr::Parameter { .. } => true,
        Expr::BinaryOp { lhs, rhs, .. } => indexed_pure_expr(lhs) && indexed_pure_expr(rhs),
        Expr::UnaryOp { operand, .. } | Expr::IsNull { operand, .. } => indexed_pure_expr(operand),
        Expr::InList { target, values, .. } => {
            indexed_pure_expr(target) && values.iter().all(indexed_pure_expr)
        }
        Expr::Between {
            target, low, high, ..
        } => indexed_pure_expr(target) && indexed_pure_expr(low) && indexed_pure_expr(high),
        _ => false,
    }
}

// A plain TEXT prefix has the same byte order in LIKE and in the index.
// BETWEEN admits the upper endpoint too. Only use it to find candidates,
// keeping the original LIKE predicate for the row check before LIMIT.
fn like_prefix_candidates(db: &RedDB, table: &str, filter: &Filter) -> Option<Filter> {
    let Filter::Like { field, pattern } = filter else {
        return None;
    };
    let FieldRef::TableColumn { column, .. } = field else {
        return None;
    };
    let prefix = pattern.strip_suffix('%')?;
    if prefix.is_empty() || prefix.contains(['%', '_', '\\']) {
        return None;
    }
    let contract = db.collection_contract_arc(table)?;
    if contract.declared_model != crate::catalog::CollectionModel::TABLE
        || !contract.declared_columns.iter().any(|declared| {
            declared.name == *column && declared.data_type.eq_ignore_ascii_case("TEXT")
        })
    {
        return None;
    }
    let mut upper = prefix.to_owned();
    let last = upper.pop()?;
    upper.push(char::from_u32(u32::from(last) + 1)?);
    Some(Filter::Between {
        field: field.clone(),
        low: Value::text(prefix),
        high: Value::text(upper),
    })
}

/// The steps after WHERE for rows that no collection holds.
fn finish_derived_rows(
    db: &RedDB,
    query: &TableQuery,
    mut records: Vec<UnifiedRecord>,
    projections: &[Projection],
) -> RedDBResult<Vec<UnifiedRecord>> {
    let alias = query.alias.as_deref();
    // A window sees every row, so it runs before OFFSET and LIMIT.
    crate::runtime::window_phase::apply(Some(db), &mut records, projections, alias, alias)?;
    if !query.order_by.is_empty() {
        // Issue #769 — the ORDER BY buffer is materialized in
        // full before sorting; cap it.
        crate::runtime::materialization_limit::guard(db, "sort", records.len())?;
        let name = alias.unwrap_or(&query.table);
        let order_by =
            resolve_order_by_projection_aliases(&query.order_by, projections, name, name);
        materialize_order_by_computed_keys(
            db,
            &mut records,
            &order_by,
            projections,
            name,
            name,
            false,
            false,
        );
        super::super::join_filter::try_sort_or_top_k_records_with_db(
            Some(db),
            &mut records,
            &order_by,
            query.offset,
            query.limit,
            alias,
            alias,
        )?;
    }
    records
        .iter()
        .skip(query.offset.unwrap_or(0) as usize)
        .take(query.limit.map_or(usize::MAX, |limit| limit as usize))
        .map(|record| {
            project_runtime_record_with_db(
                Some(db),
                record,
                projections,
                alias,
                alias,
                false,
                false,
            )
        })
        .collect()
}

fn execute_runtime_canonical_table_query_inner(
    db: &RedDB,
    query: &TableQuery,
    index_store: Option<&super::index_store::IndexStore>,
) -> RedDBResult<Vec<UnifiedRecord>> {
    let scatter_scoped = cluster_scatter_read_scoped(&query.table);
    if scatter_scoped {
        cluster_scatter_read_reset(&query.table);
    }
    let effective_projections = effective_table_projections(query);
    let effective_filter = super::bound_table_filter(db, query);
    let effective_group_by = effective_table_group_by_exprs(query);
    let effective_having = effective_table_having_filter(query);
    // Allow plain column aliases (`col AS alias`, `rid AS rowid`) to use index
    // lookups; `finish_ordered_index_records` and the filtered scan rename them
    // via `project_added_order_by_columns`.
    let requires_runtime_projection = table_query_requires_runtime_projection(
        db,
        query,
        &effective_projections,
        &effective_filter,
        index_store,
    );
    let uses_document_projection =
        runtime_projections_use_document_path(&effective_projections, query);

    if let Some(reddb_rql::ast::TableSource::Values { columns, rows }) = &query.source {
        crate::runtime::materialization_limit::guard(db, "VALUES", rows.len())?;
        let alias = query.alias.as_deref();
        let mut records = Vec::with_capacity(rows.len());
        for row in rows {
            let mut record = UnifiedRecord::new();
            for (column, expr) in columns.iter().zip(row) {
                let value = if reddb_rql::sql_lowering::is_insert_current_timestamp(expr) {
                    Value::TimestampMs(crate::runtime::sql_transaction_timestamp_ms())
                } else if let Expr::Literal { value, .. } = expr {
                    value.clone()
                } else {
                    let empty_row = |_: &FieldRef| None;
                    crate::runtime::expr_eval::evaluate_typed_expr_with_secret_literals(
                        expr, &empty_row,
                    )
                    .map_err(|error| RedDBError::Query(error.to_string()))?
                };
                record.set(column, value);
            }
            if let Some(filter) = &effective_filter {
                if !super::super::join_filter::evaluate_runtime_filter_result_with_db(
                    Some(db),
                    &record,
                    filter,
                    alias,
                    alias,
                )? {
                    continue;
                }
            }
            records.push(record);
        }
        return finish_derived_rows(db, query, records, &effective_projections);
    }

    // Hypertable chunk pruning (PRD #850, Phase 0): when this table is a
    // hypertable and the WHERE clause constrains the time column, consult
    // the per-chunk time bounds. If no chunk overlaps the predicate
    // window, the scan is skipped entirely — by the pruner's soundness
    // contract there is provably no matching row, so returning an empty
    // result is exact, not a heuristic. Non-temporal predicates and
    // non-hypertable collections fall through untouched: the pruner keeps
    // every chunk conservatively, so `kept` is non-empty and the scan
    // proceeds as before.
    let spec = db.hypertables().get(&query.table);
    if let Some(spec) = spec.filter(|spec| spec.chunks_complete) {
        let chunks = db.hypertables().show_chunks(&query.table);
        if !chunks.is_empty() {
            let kept = crate::storage::query::planner::hypertable_pruning::prune_hypertable_chunks(
                &spec,
                &chunks,
                effective_filter.as_ref(),
            );
            if kept.is_empty() {
                cluster_scatter_read_mark_enforced(&query.table);
                return Ok(Vec::new());
            }
        }
    }

    // ── FROM SUBQUERY PATH (Fase 1.7 / W4 rebind): when the query's
    // source is a `(SELECT …) AS alias`, execute the inner query
    // recursively to get its records, then apply the outer query's
    // WHERE / ORDER BY / OFFSET / LIMIT on top of those records so
    // the user sees the canonical SQL semantics.
    //
    // Column scope: the outer sees the inner's projection aliases
    // verbatim because UnifiedRecord keys are string column names.
    // If the user writes `SELECT score FROM (SELECT a + b AS score
    // FROM t) AS s WHERE score > 10 ORDER BY score DESC LIMIT 5`,
    // the inner emits records keyed by `score` and the outer's
    // filter / sort resolve against that key directly.
    //
    // Only QueryExpr::Table nested shapes are supported here —
    // joins / unions / CTEs in FROM-subquery position error loudly.
    if let Some(reddb_rql::ast::TableSource::Subquery(inner)) = &query.source {
        match inner.as_ref() {
            reddb_rql::ast::QueryExpr::Table(inner_table) => {
                // Run it like the same statement on its own: the table scan
                // alone skips GROUP BY, aggregates and DISTINCT.
                let result =
                    super::execute_runtime_table_query_materialized(db, inner_table, index_store)?;
                let mut records = result.records;
                // A group also holds its key under the name of the table's column.
                if !inner_table.group_by_exprs.is_empty() {
                    let names = result.columns.iter().map(|name| name.as_str().into());
                    let schema = std::sync::Arc::new(names.collect::<Vec<std::sync::Arc<str>>>());
                    for record in &mut records {
                        let value = |name: &String| record.get(name).cloned();
                        let values = result.columns.iter().map(value);
                        let values = values.map(|value| value.unwrap_or(Value::Null)).collect();
                        *record = UnifiedRecord::with_schema(schema.clone(), values);
                    }
                }

                // Outer WHERE: re-evaluate the legacy filter walker
                // against each materialised record. The alias is the
                // outer query's alias (or the synthetic sentinel if
                // unaliased) so qualified column references resolve
                // back onto the inner projection keys.
                let outer_alias = query.alias.as_deref();
                if let Some(ref outer_filter) = effective_filter {
                    records = filter_records_result(records, |record| {
                        super::super::join_filter::evaluate_runtime_filter_result_with_db(
                            Some(db),
                            record,
                            outer_filter,
                            outer_alias,
                            outer_alias,
                        )
                    })?;
                }

                return finish_derived_rows(db, query, records, &effective_projections);
            }
            other => {
                return Err(RedDBError::Query(format!(
                    "FROM subquery of kind {} is not yet supported — \
                     only nested SELECT lands in Fase 2 Week 4",
                    super::super::join_filter::query_expr_name(other)
                )));
            }
        }
    }

    // ── ULTRA-FAST PATH: entity_id lookup bypasses planner entirely ──
    if !requires_runtime_projection {
        if let Some(entity_id) = extract_point_entity_id(&effective_filter) {
            if query.limit == Some(0) || query.offset.unwrap_or(0) > 0 {
                cluster_scatter_read_mark_enforced(&query.table);
                return Ok(Vec::new());
            }
            let entity =
                resolve_table_row_by_logical_id(db, &query.table, EntityId::new(entity_id))?;
            if let Some(entity) = entity {
                let fallback_schema = db
                    .store()
                    .get_collection(&query.table)
                    .and_then(|m| m.column_schema());
                if !cluster_scatter_read_accepts(
                    &query.table,
                    &entity,
                    fallback_schema.as_deref().map(Vec::as_slice),
                ) {
                    cluster_scatter_read_mark_enforced(&query.table);
                    return Ok(Vec::new());
                }
                let entity = crate::runtime::masking::mask_entity_owned(
                    &query.table,
                    entity,
                    fallback_schema.as_deref().map(Vec::as_slice),
                );
                cluster_scatter_read_mark_enforced(&query.table);
                return Ok(
                    super::super::record_search::runtime_table_record_lean_in_collection(
                        entity,
                        &query.table,
                    )
                    .into_iter()
                    .collect(),
                );
            }
            cluster_scatter_read_mark_enforced(&query.table);
            return Ok(Vec::new());
        }
    }

    // ── FAST PATH: `WHERE rid IN (...)` direct primary-B-tree point lookups ──
    if let Some(records) = rid_lookup::try_execute_rid_in_lookup(
        db,
        query,
        effective_filter.as_ref(),
        &effective_projections,
        uses_document_projection,
    )? {
        return Ok(records);
    }

    let filter_touches_masked = effective_filter.as_ref().is_some_and(|filter| {
        crate::runtime::masking::filter_references_masked_column(
            &query.table,
            query.alias.as_deref(),
            filter,
        )
    });
    let index_store = if filter_touches_masked {
        None
    } else {
        index_store
    };
    let requires_mvcc_index_fallback =
        crate::runtime::impl_core::current_snapshot_requires_index_fallback();

    if let (false, Some(store), Some(filter)) = (
        requires_mvcc_index_fallback,
        index_store,
        effective_filter.as_ref(),
    ) {
        if let Some((column, start, end)) = cron_filter_window(filter, query) {
            if indexed_query_can_retry(db, query, store) && !is_universal_query_source(&query.table)
            {
                // Keep exact WHERE, projection, ordering and pagination in the normal plan.
                let ids = store.cron_candidates(&query.table, column, start, end);
                if let Some(ids) = &ids {
                    if super::expression_residual::index_trace_enabled() {
                        eprintln!(
                            "cron_index_lookup table={} column={} candidates={}",
                            query.table,
                            column,
                            ids.len()
                        );
                    }
                }
                return execute_table_plan_with_candidates(db, query, ids.as_deref());
            }
        }
    }

    // ── EXPRESSION RESIDUAL PATH (#3074) ──
    // The plain conjuncts name the candidates; the scan's plan operators
    // apply the complete WHERE, trailing expressions included, with ORDER BY
    // and the window, to them. Without candidates the plan reads the
    // collection, as it did before.
    if let (false, Some(store), Some(filter)) = (
        requires_mvcc_index_fallback,
        index_store,
        effective_filter.as_ref(),
    ) {
        if !is_universal_query_source(&query.table) && indexed_query_can_retry(db, query, store) {
            if let Some(lookup) =
                super::expression_residual::lookup_filter(filter, &query.table, store)
            {
                let Some(ids) = super::expression_residual::candidates(
                    &lookup,
                    &query.table,
                    store,
                    needs_every_row(query),
                )?
                else {
                    return execute_table_plan_with_candidates(db, query, None);
                };
                // The scan's operators, without its catalog-wide statistics.
                let plan = CanonicalPlanner::new(db).build_over_candidates(query, ids.len());
                let table_name = query.table.as_str();
                let context = RuntimeTableExecutionContext {
                    query,
                    table_name,
                    table_alias: query.alias.as_deref().unwrap_or(table_name),
                    candidate_ids: Some(&*ids),
                };
                return execute_runtime_canonical_table_node(db, &plan.root, &context);
            }
        }
    }

    // ── GEO H3 CANDIDATE PATH ─────────────────────────────────────────────────
    // `WHERE GEO_DISTANCE(col, lat, lon) < r` over an H3-indexed column can
    // use the same covering-ring candidate set as SEARCH SPATIAL RADIUS, and
    // `WHERE GEO_WITHIN(col, POLYGON(...))` the same polyfill cover as SEARCH
    // SPATIAL WITHIN POLYGON. The full WHERE expression is still evaluated
    // after candidate pruning, so the index remains a pure optimization.
    if let (false, Some(_), Some(ref filter)) =
        (requires_mvcc_index_fallback, index_store, &effective_filter)
    {
        if !is_universal_query_source(&query.table) {
            let candidates = db
                .runtime
                .get()
                .and_then(|runtime| runtime.upgrade())
                .and_then(|runtime| {
                    runtime.existing_h3_filter_candidate_ids(
                        &query.table,
                        query.alias.as_deref().unwrap_or(&query.table),
                        filter,
                    )
                });
            if let Some(candidates) = candidates {
                return execute_geo_candidate_scan(
                    db,
                    query,
                    filter,
                    &effective_projections,
                    &candidates,
                );
            }
        }
    }

    // ── DOCUMENT-PATH CANDIDATE INDEX PATH ───────────────────────────────────
    // Narrow document-path projections (e.g. `SELECT body.level AS severity
    // FROM events WHERE body.service.tier = 'edge'`) using secondary hash or
    // B-tree indexes, then execute the canonical table plan over only those
    // candidates so document projection, aliasing, residual WHERE, ORDER BY,
    // and pagination stay exact.
    if uses_document_projection
        && !requires_mvcc_index_fallback
        && document_projection_allows_candidates(query, &effective_projections)
        && effective_group_by.is_empty()
        && effective_having.is_none()
        && !is_universal_query_source(&query.table)
    {
        if let (Some(idx_store), Some(ref filter)) = (index_store, &effective_filter) {
            if let Some(records) =
                try_execute_indexed_document_projection(db, query, filter, idx_store)?
            {
                return Ok(records);
            }
        }
    }

    // Two paths below ask for it; a statement looks it up at most once.
    let equality_index = std::cell::OnceCell::new();

    // ── UNIQUE / PRIMARY-KEY HASH FAST PATH ──
    // A `PRIMARY KEY` registers a unique HASH index (`__pk_idx_*`), not a B-tree.
    // Check unique hash-only equality (or 1-element `IN`) BEFORE broad paged
    // B-tree lookups so `WHERE thread_id = $1 AND turn_item_id = $2` resolves
    // in O(1) instead of pulling thousands of rows from `thread_id`.
    if let (false, false, Some(idx_store), Some(ref filter), false) = (
        requires_mvcc_index_fallback,
        requires_runtime_projection,
        index_store,
        &effective_filter,
        uses_document_projection,
    ) {
        if idx_store.has_unique_index(&query.table) {
            if let Some((col, value_bytes, value, idx)) =
                super::helpers::find_unique_hash_only_equality_index(
                    filter,
                    &query.table,
                    idx_store,
                )
            {
                cluster_scatter_read_record_hash_probe(&query.table);
                let generation = idx_store.indexed_mutation_generation_for(&query.table);
                let entity_ids = idx_store
                    .hash_lookup(&query.table, idx.hash_lookup_name().as_ref(), &value_bytes)
                    .map_err(|err| {
                        RedDBError::Internal(format!("unique hash index lookup failed: {err}"))
                    })?;
                if entity_ids.is_empty()
                    && super::helpers::hash_column_literal_matches_declared_type(
                        db,
                        &query.table,
                        col,
                        value,
                    )
                    && !idx_store.indexed_mutation_active_for(&query.table)
                    && generation == idx_store.indexed_mutation_generation_for(&query.table)
                {
                    cluster_scatter_read_mark_enforced(&query.table);
                    return Ok(Vec::new());
                }
                if !entity_ids.is_empty() {
                    if query.limit == Some(0) {
                        cluster_scatter_read_mark_enforced(&query.table);
                        return Ok(Vec::new());
                    }
                    let limit = reddb_engine::query::runtime::table_plan::table_scan_cap(query)
                        .unwrap_or(usize::MAX);
                    let table_name = query.table.as_str();
                    let table_alias = query.alias.as_deref().unwrap_or(table_name);
                    let schema_arc = db
                        .store()
                        .get_collection(table_name)
                        .and_then(|m| m.column_schema());
                    let compiled_filter = match schema_arc.as_ref() {
                        Some(schema) => {
                            super::filter_compiled::CompiledEntityFilter::compile_with_schema(
                                filter,
                                table_name,
                                table_alias,
                                schema.as_ref(),
                            )
                        }
                        None => super::filter_compiled::CompiledEntityFilter::compile(
                            filter,
                            table_name,
                            table_alias,
                        ),
                    };
                    let mut explicit_cols = extract_select_column_names(&effective_projections);
                    let has_added_order_by_columns =
                        append_order_by_columns(&mut explicit_cols, query);
                    let Some(records) = indexed_table_records(
                        db,
                        &query.table,
                        &entity_ids,
                        &explicit_cols,
                        limit,
                        |entity| {
                            optional_compiled_entity_filter_matches(
                                db,
                                Some(&compiled_filter),
                                entity,
                                Some(filter),
                                table_name,
                                table_alias,
                            )
                        },
                    )?
                    else {
                        return execute_runtime_canonical_table_query_inner(db, query, None);
                    };
                    return finish_ordered_index_records(
                        db,
                        query,
                        &effective_projections,
                        false,
                        records,
                        table_name,
                        table_alias,
                        has_added_order_by_columns,
                    );
                }
            }
        }
    }

    // ── INDEX-ASSISTED PATH: sorted (BTREE) index for BETWEEN / >/>= ──
    //
    // Piggy-backs on `try_sorted_index_lookup`, which already knows how
    // to walk a `SortedIndexManager` for range predicates. Previously
    // the main execution path only looked at hash (equality) indices,
    // so `WHERE age BETWEEN 30 AND 40` always fell through to a full
    // scan even when a BTREE index on `age` existed.
    //
    // BUT: for `WHERE city='X' AND age > Y`, a bare sorted lookup on
    // `age` returns almost the entire table (e.g. `age > 18` = 99% of
    // rows). The real win is intersecting with the hash index on city
    // (5% of rows). Skip the sorted-only path when the filter has a
    // hash-indexed equality AND a sorted range predicate — the
    // cross-index bitmap block below does the right thing.
    let has_cross_index_candidate = index_store
        .zip(effective_filter.as_ref())
        .and_then(|(idx_store, filter)| {
            extract_cross_index_predicates(filter, &query.table, idx_store)
        })
        .is_some();
    if let (false, false, Some(idx_store), Some(ref filter), false, false) = (
        requires_mvcc_index_fallback,
        requires_runtime_projection,
        index_store,
        &effective_filter,
        has_cross_index_candidate,
        uses_document_projection,
    ) {
        static INDEX_TRACE: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
        let trace = *INDEX_TRACE
            .get_or_init(|| std::env::var("REDDB_INDEX_TRACE").ok().as_deref() == Some("1"));
        let sorted_lookup_limit =
            if query.order_by.is_empty() && query.offset.is_none() && !scatter_scoped {
                query.limit.map(|l| l as usize)
            } else {
                None
            };
        // The lookup reads each row to check its entry. A few rows stay in
        // memory for the answer, so that they are not read twice.
        let mut validated = None;
        // The keys of an index on `n` are not in the order of `deep.n`.
        let alias = query.alias.as_deref().unwrap_or(&query.table);
        let key_order = if query.order_by.iter().any(|clause| {
            super::helpers::names_nested_field(db, &query.table, alias, &clause.field)
        }) {
            &[]
        } else {
            query.order_by.as_slice()
        };
        let prefix_range = like_prefix_candidates(db, &query.table, filter);
        let lookup_filter = prefix_range.as_ref().unwrap_or(filter);
        let defer_btree_to_hash = super::helpers::hash_only_conjunct_beats_paged_btree(
            db,
            &query.table,
            idx_store,
            filter,
        );
        let (paged_result, paged_order_satisfied) = if defer_btree_to_hash {
            (None, false)
        } else {
            idx_store.paged_btree_lookup_with_rows(
                &query.table,
                lookup_filter,
                key_order,
                Some(&mut validated),
            )?
        };
        let (mut sorted_res, mut lookup_limit) = match paged_result {
            Some(ids) => (Some(ids), None),
            None => (
                try_sorted_index_lookup(
                    lookup_filter,
                    &query.table,
                    idx_store,
                    sorted_lookup_limit,
                )?,
                sorted_lookup_limit,
            ),
        };
        // An equality index, below, names fewer rows than a wide range.
        let has_equality_index = || match filter {
            Filter::In {
                field: FieldRef::TableColumn { column, .. },
                ..
            } => idx_store
                .find_hash_index_for_column(&query.table, column)
                .is_some(),
            _ => {
                equality_index
                    .get_or_init(|| find_equality_index(filter, &query.table, idx_store))
                    .is_some()
                    || super::helpers::has_hash_in_conjunct(filter, &query.table, idx_store)
            }
        };
        if !defer_btree_to_hash
            && sorted_res.is_none()
            && needs_every_row(query)
            && !has_equality_index()
        {
            sorted_res = idx_store.paged_btree_wide_lookup(&query.table, lookup_filter)?;
            lookup_limit = None;
        }
        if trace {
            eprintln!(
                "sorted_index_lookup table={} filter={:?} result={:?}",
                query.table,
                filter,
                sorted_res.as_ref().map(|v| v.len())
            );
        }
        if let Some(entity_ids) = sorted_res {
            cluster_scatter_read_record_sorted_probe(&query.table);
            // Even covered projections must fetch the candidate row so MVCC
            // can reject stale or tombstoned index IDs before materialization.
            let mut explicit_cols = extract_select_column_names(&effective_projections);
            let has_added_order_by_columns = append_order_by_columns(&mut explicit_cols, query);

            // Check the full filter again. The lookup can use only a part of
            // it, and a row can change between the lookup and the read.
            let table_name = query.table.as_str();
            let table_alias = query.alias.as_deref().unwrap_or(table_name);
            let schema_arc = db
                .store()
                .get_collection(table_name)
                .and_then(|m| m.column_schema());
            let compiled_filter = match schema_arc.as_ref() {
                Some(schema) => super::filter_compiled::CompiledEntityFilter::compile_with_schema(
                    filter,
                    table_name,
                    table_alias,
                    schema.as_ref(),
                ),
                None => super::filter_compiled::CompiledEntityFilter::compile(
                    filter,
                    table_name,
                    table_alias,
                ),
            };
            let limit =
                if (query.order_by.is_empty() && query.offset.is_none()) || paged_order_satisfied {
                    query
                        .limit
                        .map(|limit| {
                            usize::try_from(limit).unwrap_or(usize::MAX).saturating_add(
                                query
                                    .offset
                                    .and_then(|offset| usize::try_from(offset).ok())
                                    .unwrap_or(0),
                            )
                        })
                        .unwrap_or(usize::MAX)
                } else {
                    usize::MAX
                };

            let read = |ids: &[EntityId], rows: Option<&[UnifiedEntity]>| {
                indexed_table_records_from_rows(
                    db,
                    &query.table,
                    ids,
                    rows,
                    &explicit_cols,
                    limit,
                    |entity| {
                        optional_compiled_entity_filter_matches(
                            db,
                            Some(&compiled_filter),
                            entity,
                            Some(filter),
                            table_name,
                            table_alias,
                        )
                    },
                    None,
                )
            };
            let mut records = read(
                &entity_ids,
                validated.as_ref().map(|batch| batch.rows.as_slice()),
            )?;
            let too_early = lookup_limit
                .zip(records.as_ref())
                .is_some_and(|(limit, rows)| {
                    lookup_stopped_too_early(entity_ids.len(), limit, rows.len())
                });
            if too_early {
                drop(entity_ids);
                records =
                    match try_sorted_index_lookup(lookup_filter, &query.table, idx_store, None)? {
                        Some(ids) => read(&ids, None)?,
                        None => None,
                    };
            }
            let Some(records) = records else {
                return execute_runtime_canonical_table_query_inner(db, query, None);
            };
            return finish_ordered_index_records(
                db,
                query,
                &effective_projections,
                paged_order_satisfied,
                records,
                table_name,
                table_alias,
                has_added_order_by_columns,
            );
        }
    }

    // ── CROSS-INDEX BITMAP AND: hash eq ∩ sorted range ──────────────────────────
    // Handles `WHERE city = 'X' AND age > 30` when city has a hash index and
    // age has a sorted index.
    //
    // Current single-index path: fetch ALL ~50K hash candidates → filter by age.
    // This path: iterate sorted range for age, check each ID against a HashSet
    // built from the hash candidates. Only fetch the ~1K intersection.
    //
    // Equivalent to PG's bitmap heap scan where two bitmap indexes are AND-ed
    // at word level before touching heap pages. Here we use HashSet instead of
    // actual bitmaps but the reduction in entity fetches is the same.
    if let (false, false, Some(idx_store), Some(ref filter), false) = (
        requires_mvcc_index_fallback,
        requires_runtime_projection,
        index_store,
        &effective_filter,
        uses_document_projection,
    ) {
        if let Some((eq_col, eq_bytes, range_filter)) =
            extract_cross_index_predicates(filter, &query.table, idx_store)
        {
            if let Some(idx) = idx_store.find_hash_index_for_column(&query.table, &eq_col) {
                // Keep candidate ownership through the resident intersection.
                if let Some(hash_ids) = idx_store
                    .hash
                    .lookup_union_owned(
                        &query.table,
                        &idx.hash_lookup_name(),
                        std::iter::once(eq_bytes.as_slice()),
                    )
                    .map_err(|error| RedDBError::Internal(error.to_string()))?
                {
                    if !hash_ids.is_empty() {
                        // The range index orders candidates by its own key, not
                        // by ORDER BY. Keep the full set until the SQL window is
                        // applied, including when OFFSET appears without a sort.
                        let limit = if query.order_by.is_empty() && query.offset.is_none() {
                            query.limit.map(|l| l as usize).unwrap_or(usize::MAX)
                        } else {
                            usize::MAX
                        };
                        // Build HashSet from the smaller (hash) candidate set
                        let hash_set =
                            idx_store.candidate_set(hash_ids.iter().map(|id| id.raw()))?;
                        // Stream sorted range, collect only IDs in hash_set
                        let lookup = |limit| {
                            try_sorted_index_filtered_by_set(
                                range_filter,
                                &query.table,
                                idx_store,
                                &hash_set,
                                limit,
                            )
                        };
                        if let Some(intersection_ids) = lookup(limit)? {
                            cluster_scatter_read_record_hash_probe(&query.table);
                            let table_name = query.table.as_str();
                            let table_alias = query.alias.as_deref().unwrap_or(table_name);
                            let schema_arc = db
                                .store()
                                .get_collection(table_name)
                                .and_then(|m| m.column_schema());
                            let compiled_filter =
                                effective_filter.as_ref().map(|f| match schema_arc.as_ref() {
                                    Some(schema) => {
                                        super::filter_compiled::CompiledEntityFilter::compile_with_schema(
                                            f,
                                            table_name,
                                            table_alias,
                                            schema.as_ref(),
                                        )
                                    }
                                    None => super::filter_compiled::CompiledEntityFilter::compile(
                                        f,
                                        table_name,
                                        table_alias,
                                    ),
                                });
                            let mut explicit_cols =
                                extract_select_column_names(&effective_projections);
                            let has_added_order_by_columns =
                                append_order_by_columns(&mut explicit_cols, query);

                            let read = |ids: &[EntityId]| {
                                indexed_table_records(
                                    db,
                                    &query.table,
                                    ids,
                                    &explicit_cols,
                                    limit,
                                    |entity| {
                                        optional_compiled_entity_filter_matches(
                                            db,
                                            compiled_filter.as_ref(),
                                            entity,
                                            Some(filter),
                                            table_name,
                                            table_alias,
                                        )
                                    },
                                )
                            };
                            let mut records = read(&intersection_ids)?;
                            if records.as_ref().is_some_and(|rows| {
                                lookup_stopped_too_early(intersection_ids.len(), limit, rows.len())
                            }) {
                                drop(intersection_ids);
                                records = match lookup(usize::MAX)? {
                                    Some(ids) => read(&ids)?,
                                    None => None,
                                };
                            }
                            let Some(records) = records else {
                                return execute_runtime_canonical_table_query_inner(
                                    db, query, None,
                                );
                            };
                            return finish_ordered_index_records(
                                db,
                                query,
                                &effective_projections,
                                false,
                                records,
                                table_name,
                                table_alias,
                                has_added_order_by_columns,
                            );
                        }
                    }
                }
            }
        }
    }

    // ── MULTI-INDEX AND PATH: selectivity-ranked resident & paged hash AND ────
    // Handles `WHERE a = 1 AND b = 2`, `WHERE run_id IN (...) AND thread_id = $1
    // AND type = 'user_message'`, and optional sorted range narrowing on BOTH
    // resident AND disk-paged hash indexes:
    // - Extract ALL `Eq` and `In` conjuncts across the entire `AND` tree
    // - Rank by uniqueness, cheap bounded posting count, and `ANALYZE` MCV/NDV
    // - Probe tightest candidates first under shared memory budget admission;
    //   skip secondary paged probes that would read vastly more rows than the
    //   already-narrowed candidate set
    // - Intersect adaptively (`IndexStore::intersect_candidates`, `selection/README.md` §3)
    // - Fetch only surviving rows; re-apply full compiled filter for residual predicates
    if let (false, false, Some(idx_store), Some(ref filter), false) = (
        requires_mvcc_index_fallback,
        requires_runtime_projection,
        index_store,
        &effective_filter,
        uses_document_projection,
    ) {
        if matches!(filter, Filter::And(..)) {
            let mut raw_conjuncts = Vec::new();
            extract_all_eq_candidates(filter, &mut raw_conjuncts);
            let keys_max_paged = db
                .store()
                .get_collection(&query.table)
                .map_or(0, |manager| manager.count() / 32)
                .max(128);
            let keys_max_resident = keys_max_paged.max(1024);
            let ranked = super::helpers::rank_hash_conjuncts(
                db,
                &query.table,
                idx_store,
                raw_conjuncts,
                keys_max_paged,
                keys_max_resident,
            );

            if ranked.len() >= 2 {
                let metadata_bytes = ranked
                    .len()
                    .checked_mul(std::mem::size_of::<
                        crate::storage::unified::hash_index::HashCandidates,
                    >())
                    .ok_or_else(|| {
                        RedDBError::Internal("index bitmap metadata size overflow".into())
                    })?;
                let _candidate_metadata = idx_store.candidate_workspace(metadata_bytes)?;
                let mut candidate_lists = Vec::new();
                candidate_lists
                    .try_reserve_exact(ranked.len())
                    .map_err(|error| RedDBError::Internal(error.to_string()))?;

                let generation = idx_store.indexed_mutation_generation_for(&query.table);
                let mut min_len = usize::MAX;
                let mut all_miss_authoritative = true;

                for candidate in &ranked {
                    if !candidate_lists.is_empty() {
                        if candidate.is_paged {
                            // A paged hash lookup verifies postings against the primary
                            // table. Once we already hold a tight candidate set, probing
                            // a broader paged index would read more rows than filtering
                            // our existing candidates directly.
                            if min_len <= 16
                                || candidate.probe_lower_bound > min_len
                                || candidate
                                    .exact_count
                                    .is_some_and(|m| m > min_len.saturating_mul(2))
                                || candidate
                                    .estimated_rows
                                    .is_some_and(|est| est > (min_len as f64) * 4.0)
                            {
                                continue;
                            }
                        } else if min_len <= 1
                            || candidate
                                .exact_count
                                .is_some_and(|m| m > min_len.saturating_mul(64).max(4096))
                        {
                            continue;
                        }
                    }

                    let ids = super::helpers::lookup_hash_conjunct(
                        &query.table,
                        &candidate.index,
                        candidate.is_paged,
                        &candidate.conjunct,
                        idx_store,
                    )?;
                    let miss_authoritative = super::helpers::hash_conjunct_miss_answers_filter(
                        db,
                        &query.table,
                        &candidate.conjunct,
                    );
                    if ids.is_empty() {
                        if miss_authoritative
                            && !idx_store.indexed_mutation_active_for(&query.table)
                            && generation == idx_store.indexed_mutation_generation_for(&query.table)
                        {
                            cluster_scatter_read_record_hash_probe(&query.table);
                            cluster_scatter_read_mark_enforced(&query.table);
                            return Ok(Vec::new());
                        }
                        continue;
                    }
                    all_miss_authoritative &= miss_authoritative;
                    min_len = min_len.min(ids.len());
                    candidate_lists.push(ids);
                }

                if !candidate_lists.is_empty() {
                    cluster_scatter_read_record_hash_probe(&query.table);
                    let intersected = idx_store.intersect_candidates(candidate_lists)?;
                    drop(_candidate_metadata);
                    if intersected.is_empty() {
                        if all_miss_authoritative
                            && !idx_store.indexed_mutation_active_for(&query.table)
                            && generation == idx_store.indexed_mutation_generation_for(&query.table)
                        {
                            cluster_scatter_read_mark_enforced(&query.table);
                            return Ok(Vec::new());
                        }
                    } else {
                        if query.limit == Some(0) {
                            cluster_scatter_read_mark_enforced(&query.table);
                            return Ok(Vec::new());
                        }
                        let table_name = query.table.as_str();
                        let table_alias = query.alias.as_deref().unwrap_or(table_name);
                        let schema_arc = db
                            .store()
                            .get_collection(table_name)
                            .and_then(|m| m.column_schema());
                        // Always re-apply the full filter — residual predicates (range, OR, etc.)
                        // not captured by the eq-intersection path must still be checked.
                        let compiled_filter = match schema_arc.as_ref() {
                            Some(schema) => {
                                super::filter_compiled::CompiledEntityFilter::compile_with_schema(
                                    filter,
                                    table_name,
                                    table_alias,
                                    schema.as_ref(),
                                )
                            }
                            None => super::filter_compiled::CompiledEntityFilter::compile(
                                filter,
                                table_name,
                                table_alias,
                            ),
                        };

                        let limit = if query.order_by.is_empty() && query.offset.is_none() {
                            query.limit.map(|l| l as usize).unwrap_or(usize::MAX)
                        } else {
                            usize::MAX
                        };
                        let mut explicit_cols = extract_select_column_names(&effective_projections);
                        let has_added_order_by_columns =
                            append_order_by_columns(&mut explicit_cols, query);
                        // Optional: narrow via sorted range index filtered by the eq-intersection set.
                        // Handles `WHERE city='NYC' AND status='active' AND age > 30` fully in-index.
                        // Uses find_range_predicate_with_sorted_index (not extract_cross_index_predicates)
                        // because the eq predicates are already handled by the intersection above.
                        let read = |ids: &[EntityId]| {
                            indexed_table_records(
                                db,
                                &query.table,
                                ids,
                                &explicit_cols,
                                limit,
                                |entity| {
                                    compiled_entity_filter_matches(
                                        db,
                                        &compiled_filter,
                                        entity,
                                        filter,
                                        table_name,
                                        table_alias,
                                    )
                                },
                            )
                        };
                        let mut records = None;
                        let range =
                            find_range_predicate_with_sorted_index(filter, table_name, idx_store);
                        let candidates = if let Some(range_filter) = range {
                            let filter_set =
                                idx_store.candidate_set(intersected.iter().map(|id| id.raw()))?;
                            drop(intersected);
                            // Sorted-range scan filtered by the eq-intersection set
                            let mut answered = false;
                            if let Some(ids) = try_sorted_index_filtered_by_set(
                                range_filter,
                                table_name,
                                idx_store,
                                &filter_set,
                                limit,
                            )? {
                                records = read(&ids)?;
                                answered = !records.as_ref().is_some_and(|rows| {
                                    lookup_stopped_too_early(ids.len(), limit, rows.len())
                                });
                            }
                            if answered {
                                None
                            } else {
                                // Sorted range not applicable, or it stopped too early:
                                // the equality conditions name every row that can match.
                                let mut candidates = idx_store.collect_candidates(
                                    filter_set.iter().copied().map(EntityId::new),
                                )?;
                                candidates
                                    .as_mut_slice()
                                    .sort_unstable_by_key(|id| id.raw());
                                Some(candidates)
                            }
                        } else {
                            // Already deduplicated and sorted ascending by EntityId for sequential access
                            Some(intersected)
                        };
                        if let Some(ids) = candidates {
                            records = read(&ids)?;
                        }
                        let Some(records) = records else {
                            return execute_runtime_canonical_table_query_inner(db, query, None);
                        };
                        return finish_ordered_index_records(
                            db,
                            query,
                            &effective_projections,
                            false,
                            records,
                            table_name,
                            table_alias,
                            has_added_order_by_columns,
                        );
                    }
                }
            }
        }
    }

    // ── INDEX-ASSISTED PATH: use hash index for O(1) equality or IN lookups ──
    if let (false, false, Some(idx_store), Some(ref filter), false) = (
        requires_mvcc_index_fallback,
        requires_runtime_projection,
        index_store,
        &effective_filter,
        uses_document_projection,
    ) {
        if let Some((value_bytes, idx)) =
            equality_index.get_or_init(|| find_equality_index(filter, &query.table, idx_store))
        {
            cluster_scatter_read_record_hash_probe(&query.table);
            let generation = idx_store.indexed_mutation_generation_for(&query.table);
            let entity_ids = idx_store
                .hash_lookup(&query.table, idx.hash_lookup_name().as_ref(), value_bytes)
                .map_err(|err| RedDBError::Internal(format!("hash index lookup failed: {err}")))?;
            // No row has the key: answer now instead of walking the
            // collection to find nothing. UPDATE and DELETE already take
            // the index at its word, under the same mutation guard.
            if entity_ids.is_empty()
                && super::helpers::hash_miss_answers_filter(db, &query.table, filter)
                && !idx_store.indexed_mutation_active_for(&query.table)
                && generation == idx_store.indexed_mutation_generation_for(&query.table)
            {
                cluster_scatter_read_mark_enforced(&query.table);
                return Ok(Vec::new());
            }
            if !entity_ids.is_empty() {
                if query.limit == Some(0) {
                    cluster_scatter_read_mark_enforced(&query.table);
                    return Ok(Vec::new());
                }
                let limit = reddb_engine::query::runtime::table_plan::table_scan_cap(query)
                    .unwrap_or(usize::MAX);

                // A sequential scan may fill an unordered window sooner than
                // the index when many candidates also need a residual filter.
                let is_simple_eq = matches!(
                    effective_filter.as_ref(),
                    Some(Filter::Compare {
                        op: CompareOp::Eq,
                        ..
                    })
                );
                if is_simple_eq || entity_ids.len() <= limit.saturating_mul(20) {
                    // Compile and re-apply the FULL filter.
                    // The hash lookup extracted only one equality predicate from the AND tree
                    // (e.g. city = 'X'); secondary predicates (e.g. age > 30) would be silently
                    // dropped without this step, producing wrong row counts.
                    //
                    // Use compile_with_schema when the collection schema is available so that
                    // user column accesses use O(1) index lookup (RowFieldFast) instead of
                    // O(n) linear search (RowField) — matters for 50K+ candidate sets.
                    let table_name = query.table.as_str();
                    let table_alias = query.alias.as_deref().unwrap_or(table_name);
                    let schema_arc = db
                        .store()
                        .get_collection(table_name)
                        .and_then(|m| m.column_schema());
                    let compiled_filter = match schema_arc.as_ref() {
                        Some(schema) => {
                            super::filter_compiled::CompiledEntityFilter::compile_with_schema(
                                filter,
                                table_name,
                                table_alias,
                                schema.as_ref(),
                            )
                        }
                        None => super::filter_compiled::CompiledEntityFilter::compile(
                            filter,
                            table_name,
                            table_alias,
                        ),
                    };
                    let mut explicit_cols = extract_select_column_names(&effective_projections);
                    let has_added_order_by_columns =
                        append_order_by_columns(&mut explicit_cols, query);
                    let Some(records) = indexed_table_records(
                        db,
                        &query.table,
                        &entity_ids,
                        &explicit_cols,
                        limit,
                        |entity| {
                            optional_compiled_entity_filter_matches(
                                db,
                                Some(&compiled_filter),
                                entity,
                                Some(filter),
                                table_name,
                                table_alias,
                            )
                        },
                    )?
                    else {
                        return execute_runtime_canonical_table_query_inner(db, query, None);
                    };
                    return finish_ordered_index_records(
                        db,
                        query,
                        &effective_projections,
                        false,
                        records,
                        table_name,
                        table_alias,
                        has_added_order_by_columns,
                    );
                }
            }
        } else if let Some((column, values, idx)) =
            super::helpers::find_hash_in_conjunct(filter, &query.table, idx_store)
        {
            // A key costs what a walk of the table takes for about eight rows,
            // and more when its pages are cold.
            let keys_max = db
                .store()
                .get_collection(&query.table)
                .map_or(0, |manager| manager.count() / 32)
                .max(128);
            if !values.is_empty() && values.len() <= keys_max.max(1024) {
                let generation = idx_store.indexed_mutation_generation_for(&query.table);
                let lookup_name = idx.hash_lookup_name();
                let resident_ids = idx_store
                    .hash
                    .lookup_union_owned(
                        &query.table,
                        lookup_name.as_ref(),
                        values.iter().map(|value| {
                            super::helpers::hash_lookup_key(value)
                                .expect("invariant: validated IN hash keys")
                        }),
                    )
                    .map_err(|err| {
                        RedDBError::Internal(format!("hash IN index lookup failed: {err}"))
                    })?;
                let entity_ids_opt: Option<crate::storage::unified::hash_index::HashCandidates> =
                    match resident_ids {
                        Some(ids) => Some(ids),
                        None if values.len() <= keys_max => {
                            Some(super::helpers::hash_in_lookup_by_key(
                                &query.table,
                                lookup_name.as_ref(),
                                values,
                                idx_store,
                            )?)
                        }
                        None => None,
                    };
                if let Some(mut entity_ids) = entity_ids_opt {
                    if entity_ids.len() > 1 {
                        let slice = entity_ids.as_mut_slice();
                        slice.sort_unstable_by_key(|id| id.raw());
                        let mut unique = 1usize;
                        for i in 1..slice.len() {
                            if slice[i] != slice[unique - 1] {
                                slice[unique] = slice[i];
                                unique += 1;
                            }
                        }
                        entity_ids.truncate(unique);
                    }
                    if entity_ids.is_empty()
                        && super::helpers::hash_column_in_values_match_declared_type(
                            db,
                            &query.table,
                            column,
                            values,
                        )
                        && !idx_store.indexed_mutation_active_for(&query.table)
                        && generation == idx_store.indexed_mutation_generation_for(&query.table)
                    {
                        cluster_scatter_read_record_hash_probe(&query.table);
                        cluster_scatter_read_mark_enforced(&query.table);
                        return Ok(Vec::new());
                    }
                    if !entity_ids.is_empty() {
                        cluster_scatter_read_record_hash_probe(&query.table);
                        if query.limit == Some(0) {
                            cluster_scatter_read_mark_enforced(&query.table);
                            return Ok(Vec::new());
                        }
                        let limit = reddb_engine::query::runtime::table_plan::table_scan_cap(query)
                            .unwrap_or(usize::MAX);
                        let table_name = query.table.as_str();
                        let table_alias = query.alias.as_deref().unwrap_or(table_name);
                        let schema_arc = db
                            .store()
                            .get_collection(table_name)
                            .and_then(|m| m.column_schema());
                        let compiled_filter = effective_filter.as_ref().map(|f| {
                            match schema_arc.as_ref() {
                                Some(schema) => super::filter_compiled::CompiledEntityFilter::compile_with_schema(
                                    f,
                                    table_name,
                                    table_alias,
                                    schema.as_ref(),
                                ),
                                None => super::filter_compiled::CompiledEntityFilter::compile(
                                    f,
                                    table_name,
                                    table_alias,
                                ),
                            }
                        });
                        let mut explicit_cols = extract_select_column_names(&effective_projections);
                        let has_added_order_by_columns =
                            append_order_by_columns(&mut explicit_cols, query);
                        let Some(records) = indexed_table_records(
                            db,
                            &query.table,
                            &entity_ids,
                            &explicit_cols,
                            limit,
                            |entity| {
                                optional_compiled_entity_filter_matches(
                                    db,
                                    compiled_filter.as_ref(),
                                    entity,
                                    effective_filter.as_ref(),
                                    table_name,
                                    table_alias,
                                )
                            },
                        )?
                        else {
                            return execute_runtime_canonical_table_query_inner(db, query, None);
                        };
                        return finish_ordered_index_records(
                            db,
                            query,
                            &effective_projections,
                            false,
                            records,
                            table_name,
                            table_alias,
                            has_added_order_by_columns,
                        );
                    }
                }
            }
        }
    }

    // ── GLOBAL ATTRIBUTE PATH: `SELECT * WHERE passport = '...'` ──
    //
    // SELECT without FROM parses as the universal source (`table = "any"`).
    // Before falling back to the canonical universal scan, narrow the
    // collection set using declared collection contracts / column schemas when
    // the WHERE clause references plain attributes. Collections with unknown
    // shape stay in the candidate set so dynamic graph/document collections
    // can still match.
    if effective_filter.is_some() && global_attribute_scan_shape(query, &effective_projections) {
        let filter = effective_filter.as_ref().ok_or_else(|| {
            RedDBError::Internal("global attribute scan selected without a WHERE clause".into())
        })?;
        if let Some(candidate_collections) =
            universal_candidate_collections_for_filter(db, query, filter)
        {
            let table_name = query.table.as_str();
            let table_alias = query.alias.as_deref().unwrap_or(table_name);
            let mut records = scan_runtime_universal_source_records_limited(
                db,
                Some(candidate_collections.as_slice()),
                None,
            )?;
            #[cfg(test)]
            tests::after_universal_scan();
            records.retain(|record| {
                super::super::join_filter::evaluate_runtime_filter_with_db(
                    Some(db),
                    record,
                    filter,
                    Some(table_name),
                    Some(table_alias),
                )
            });

            if !query.order_by.is_empty() {
                crate::runtime::materialization_limit::guard(db, "sort", records.len())?;
                let resolved_order_by = resolve_order_by_projection_aliases(
                    &query.order_by,
                    &effective_projections,
                    table_name,
                    table_alias,
                );
                super::super::join_filter::try_sort_records_by_order_by_with_db(
                    Some(db),
                    &mut records,
                    &resolved_order_by,
                    Some(table_name),
                    Some(table_alias),
                )?;
            }

            if let Some(offset) = query.offset {
                let offset = offset as usize;
                if offset < records.len() {
                    records = records.into_iter().skip(offset).collect();
                } else {
                    records.clear();
                }
            }
            if let Some(limit) = query.limit {
                records.truncate(limit as usize);
            }

            if !matches!(effective_projections.as_slice(), [Projection::All]) {
                records = records
                    .iter()
                    .map(|record| {
                        project_runtime_record_with_db(
                            Some(db),
                            record,
                            &effective_projections,
                            Some(table_name),
                            Some(table_alias),
                            false,
                            false,
                        )
                    })
                    .collect::<crate::RedDBResult<Vec<_>>>()?;
            }

            return Ok(records);
        }
    }

    // ── B-42: Paged RDOC nested dotted-path SELECT fast path ──
    // Handles `WHERE meta.org = '...'` / `SELECT id, meta.org FROM docs ...`
    // directly over borrowed V14 leaf payloads without materializing every row.
    if effective_group_by.is_empty()
        && effective_having.is_none()
        && query.expand.is_none()
        && query.sessionize.is_none()
        && !scatter_scoped
        && !is_universal_query_source(&query.table)
        && (uses_document_projection
            || effective_filter.as_ref().is_some_and(|filter| {
                requires_runtime_projection
                    || runtime_filter_uses_document_path(filter, query)
                    || runtime_filter_contains_compare_expr(filter)
            }))
        && (!requires_runtime_projection
            || (effective_filter.is_some()
                && can_project_filtered_documents(&effective_projections, &query.order_by)))
    {
        if let Some(records) = super::document_scan::try_execute_paged_document_path_select(
            db,
            query,
            effective_filter.as_ref(),
            &effective_projections,
            uses_document_projection,
        )? {
            return Ok(records);
        }
    }

    // ── FAST PATH: Simple filtered scan — bypass planner for basic WHERE queries ──
    // Evaluates the filter directly on raw entity data to avoid materializing
    // UnifiedRecord for every entity in the collection.
    // Excludes universal entity sources (e.g. "any") which span all collections.
    // The tag index holds the stored values and replaces the condition.
    let tag_series_candidates_for_filter = db
        .collection_contract(&query.table)
        .filter(|contract| {
            !filter_touches_masked
                && contract.declared_model == crate::catalog::CollectionModel::TIME_SERIES
        })
        .and_then(|_| {
            effective_filter.as_ref().and_then(|filter| {
                let store = db.store();
                super::super::impl_timeseries::timeseries_tag_index_series_candidates(
                    store.as_ref(),
                    &query.table,
                    filter,
                )
            })
        });
    let tag_index_can_filter = tag_series_candidates_for_filter.is_some();

    if effective_filter.is_some()
        && !effective_filter
            .as_ref()
            .is_some_and(runtime_filter_contains_compare_expr)
        && (!effective_filter
            .as_ref()
            .is_some_and(|filter| runtime_filter_uses_document_path(filter, query))
            || tag_index_can_filter)
        && effective_group_by.is_empty()
        && effective_having.is_none()
        && query.expand.is_none()
        && !requires_runtime_projection
        && !uses_document_projection
        && !is_universal_query_source(&query.table)
    {
        let manager = db
            .store()
            .get_collection(query.table.as_str())
            .ok_or_else(|| RedDBError::NotFound(query.table.clone()))?;

        let filter = effective_filter.as_ref().ok_or_else(|| {
            RedDBError::Internal("filtered runtime scan selected without a WHERE clause".into())
        })?;
        let tag_series_candidates = tag_series_candidates_for_filter;
        if tag_series_candidates
            .as_ref()
            .is_some_and(std::collections::HashSet::is_empty)
        {
            cluster_scatter_read_mark_enforced(&query.table);
            return Ok(Vec::new());
        }
        let table_name = query.table.as_str();
        let table_alias = query.alias.as_deref().unwrap_or(table_name);
        let explicit_limit = query.limit;
        // Issue #550 — the sequential scan terminates once `records.len()
        // >= limit` so the cap must cover the rows OFFSET will skip later;
        // otherwise `WHERE … LIMIT N OFFSET M` returns `N - M` rows instead
        // of `N`. ORDER BY is applied after the scan, so when a sort key is
        // present the cap is invalidated (capping at `off + lim` would
        // surface whichever rows the storage layer happens to yield first,
        // not the sort-ordered slice). Matches the unfiltered fast path's
        // `scan_cap` shape further down in this file.
        let limit = match (query.offset, explicit_limit) {
            _ if !query.order_by.is_empty() => usize::MAX,
            (Some(off), Some(lim)) => (off as usize).saturating_add(lim as usize),
            (None, Some(lim)) => lim as usize,
            _ => usize::MAX,
        };

        // A logical rid can refer to a paged row or outlive its original physical
        // version after VACUUM. A miss among resident physical IDs cannot rule it out.
        let residual_filter = if tag_series_candidates.is_some() {
            super::super::impl_timeseries::strip_indexed_timeseries_tag_filter(filter)
        } else {
            Some(filter.clone())
        };

        // Zone map: extract range/equality predicates for segment-level pruning.
        // Sealed segments whose column min/max proves no row can match are skipped.
        let mut zone_raw: Vec<(
            String,
            reddb_types::Value,
            crate::storage::unified::segment::ZoneColPredKind,
        )> = Vec::new();
        if !filter_touches_masked {
            if let Some(filter) = residual_filter.as_ref() {
                extract_zone_predicates(filter, &mut zone_raw);
            }
        }
        // Reconstruct lifetime-bound ZoneColPred refs from the owned Vec.
        let zone_preds: Vec<(&str, crate::storage::unified::segment::ZoneColPred<'_>)> = zone_raw
            .iter()
            .map(|(col, val, kind)| {
                use crate::storage::unified::segment::{ZoneColPred, ZoneColPredKind};
                let pred = match kind {
                    ZoneColPredKind::Eq => ZoneColPred::Eq(val),
                    ZoneColPredKind::Gt => ZoneColPred::Gt(val),
                    ZoneColPredKind::Gte => ZoneColPred::Gte(val),
                    ZoneColPredKind::Lt => ZoneColPred::Lt(val),
                    ZoneColPredKind::Lte => ZoneColPred::Lte(val),
                };
                (col.as_str(), pred)
            })
            .collect();

        // Extract explicit column names for projection pushdown
        let mut select_cols = extract_select_column_names(&effective_projections);
        let has_added_order_by_columns = append_order_by_columns(&mut select_cols, query);

        // Compile the filter ONCE before iterating. When the collection
        // schema is available, use compile_with_schema to pre-resolve
        // user column names to positional indices — O(1) access per field
        // per row instead of O(n schema search) for bulk-inserted entities.
        let schema_arc = manager.column_schema();
        let compiled = residual_filter
            .as_ref()
            .map(|filter| match schema_arc.as_ref() {
                Some(schema) => super::filter_compiled::CompiledEntityFilter::compile_with_schema(
                    filter,
                    table_name,
                    table_alias,
                    schema.as_ref(),
                ),
                None => super::filter_compiled::CompiledEntityFilter::compile(
                    filter,
                    table_name,
                    table_alias,
                ),
            });
        // Pre-filter at entity level, only materialize records that pass.
        // Uses zone-map-aware iteration: sealed segments whose column zones
        // prove no row can match the predicate are skipped entirely.
        //
        // B3 optimisation: when select_cols is non-empty, use the ref-based
        // projected materialiser — avoids cloning the whole entity, only
        // clones the K selected field values instead of all N.
        //
        // Schema-index precomputation: for bulk-inserted (columnar) entities,
        // resolve projected column names → schema positions once before the
        // scan loop. Each row then does O(1) indexed access instead of
        // O(schema_len) linear search per (row, column) pair.
        let schema_col_indices: Option<Vec<(usize, usize)>> = if !select_cols.is_empty() {
            schema_arc.as_ref().map(|schema| {
                select_cols
                    .iter()
                    .enumerate()
                    .filter_map(|(ci, col)| schema.iter().position(|s| s == col).map(|si| (ci, si)))
                    .collect()
            })
        } else {
            None
        };

        // A5 — parallel scan: when there's no explicit LIMIT and the collection
        // is large enough, project borrowed entities while parallelising filter eval
        // across sealed segments using std::thread::scope. Sequential path kept
        // for LIMIT queries so the early-exit optimisation still works.
        let entity_count = manager.count();
        // Secret evaluation uses statement-local key and authorization context,
        // which storage scan workers do not inherit. Undeclared schemas may
        // contain SECRET values even when no column type advertises them.
        let filter_requires_statement_context = residual_filter.as_ref().is_some_and(|filter| {
            if crate::runtime::where_subquery::reads_as_caller(filter) {
                return true;
            }
            let Some(contract) = db.collection_contract(table_name) else {
                return true;
            };
            if contract.declared_columns.is_empty() {
                return true;
            }
            let mut sensitivity_source = UnifiedRecord::new();
            for column in &contract.declared_columns {
                if column.data_type.eq_ignore_ascii_case("secret") {
                    sensitivity_source.set(&column.name, Value::Secret(Vec::new()));
                }
            }
            crate::runtime::join_filter::filter_uses_secret(
                filter,
                &sensitivity_source,
                Some(table_name),
                Some(table_alias),
            )
        });
        let stored = StoredRows::of(db, table_name);
        let use_parallel = !manager.has_backing()
            && !stored.are_documents()
            && !scatter_scoped
            && !crate::runtime::function_budget::stored_function_active()
            && !crate::runtime::masking::active_table_has_masking(table_name)
            && !filter_requires_statement_context
            && explicit_limit.is_none()
            && entity_count >= crate::storage::query::executors::parallel_scan::MIN_PARALLEL_ROWS;

        // SELECT * with lean materialization: skip the 6 heavy red_* system fields
        // (collection, kind, type, capabilities, sequence_id, row_id) while keeping
        // the two timestamp fields that external adapters commonly parse.
        let lean_select_star = select_cols.is_empty();

        let mut records: Vec<UnifiedRecord> = Vec::new();
        let snapshot = crate::runtime::impl_core::capture_current_snapshot();
        let hypertable = manager
            .has_backing()
            .then(|| db.hypertables().get(table_name))
            .flatten();
        let time_filter = hypertable.as_ref().and_then(|spec| {
            super::super::impl_timeseries::hypertable_block_cache::pruning_time_filter_for_query(
                spec, query, filter,
            )
        });
        let resolved_order_by = resolve_order_by_projection_aliases(
            &query.order_by,
            &effective_projections,
            table_name,
            table_alias,
        );
        let mut ordered_during_scan = false;
        let mut hypertable_topk_handled = false;
        if let Some(spec) = hypertable.as_ref() {
            if let Some(topk_records) = try_scan_hypertable_filtered_top_k_records(
                db,
                &manager,
                spec,
                query,
                table_name,
                table_alias,
                &effective_projections,
                &select_cols,
                schema_col_indices.as_deref(),
                lean_select_star,
                compiled.as_ref(),
                residual_filter.as_ref(),
                snapshot.as_ref(),
                explicit_limit,
                scatter_scoped,
                filter_touches_masked,
                tag_series_candidates.as_ref(),
                entity_count,
            )? {
                records = topk_records;
                hypertable_topk_handled = true;
            }
        }
        if hypertable_topk_handled {
            // `records` already contains all exact Top-K candidates (including all ties
            // at the k-th timestamp) in ascending physical EntityId order; lines below
            // apply canonical ORDER BY + OFFSET + LIMIT.
        } else if use_parallel {
            let cancel = crate::runtime::query_budget::QueryCancellationHandle::capture();
            cancel.check()?;
            let cancel_counter = std::sync::atomic::AtomicU64::new(0);
            let predicate_error = parking_lot::Mutex::new(None);
            let (matching, scan_stats) =
                manager.try_scan_project_zoned_with_stats(snapshot.as_ref(), &zone_preds, time_filter, usize::MAX, |entity| {
                    (|| -> RedDBResult<Option<UnifiedRecord>> {
                    if cancel.is_active()
                        && (cancel_counter.fetch_add(1, std::sync::atomic::Ordering::Relaxed) & 255)
                            == 0
                    {
                        cancel.check()?;
                    }
                    if !matches_tag_series(entity, tag_series_candidates.as_ref()) {
                        return Ok(None);
                    }
                    if !db.entity_visible_at_read(&query.table, entity) {
                        return Ok(None);
                    }
                    let hydrated = stored.read(entity);
                    if !optional_compiled_entity_filter_matches(
                        db, compiled.as_ref(), &hydrated, residual_filter.as_ref(), table_name, table_alias,
                    )? {
                        return Ok(None);
                    }
                    let record = if !select_cols.is_empty() {
                        if let Some(ref idx_map) = schema_col_indices {
                            super::super::record_search::runtime_table_record_with_col_indices(
                                &hydrated,
                                &select_cols,
                                idx_map,
                            )
                            .or_else(|| {
                                super::super::record_search::runtime_table_record_from_entity_ref_projected(
                                    &hydrated, &select_cols,
                                )
                            })
                            .or_else(|| {
                                runtime_table_record_from_entity_projected(hydrated.as_ref().clone(), &select_cols)
                            })
                        } else {
                            super::super::record_search::runtime_table_record_from_entity_ref_projected(
                                &hydrated,
                                &select_cols,
                            )
                            .or_else(|| {
                                runtime_table_record_from_entity_projected(
                                    hydrated.as_ref().clone(),
                                    &select_cols,
                                )
                            })
                        }
                    } else if lean_select_star {
                        super::super::record_search::runtime_table_record_lean_in_collection(
                            hydrated.as_ref().clone(),
                            &query.table,
                        )
                    } else {
                        runtime_table_record_from_entity(hydrated.as_ref().clone())
                    };
                    Ok(record)
                    })().unwrap_or_else(|error| {
                        let mut failure = predicate_error.lock();
                        if failure.is_none() {
                            *failure = Some(error);
                        }
                        None
                    })
                })?;
            if let Some(error) = predicate_error.into_inner() {
                return Err(error);
            }
            record_segment_scan_stats(scan_stats);
            records = matching;
        } else {
            let mut bitmap_handled = false;
            let mut borrowed_doc_handled = false;
            if !filter_touches_masked && time_filter.is_none() && tag_series_candidates.is_none() {
                if let Some(doc_filter) = residual_filter.as_ref() {
                    crate::runtime::function_budget::try_scan_result(
                        |visit| {
                            if crate::storage::doc_bitmap_cache::try_scan_document_collection_with_bitmap(
                                db,
                                &manager,
                                table_name,
                                table_alias,
                                doc_filter,
                                snapshot.as_ref(),
                                usize::MAX,
                                explicit_limit.is_none(),
                                !scatter_scoped
                                    && super::document_scan::can_use_borrowed_document_scan(
                                        db, &manager, query, table_name,
                                    ),
                                None,
                                visit,
                            )? == crate::storage::doc_bitmap_cache::DocBitmapScanOutcome::Handled
                            {
                                bitmap_handled = true;
                            }
                            Ok(())
                        },
                        |entity| {
                            if records.len() >= limit {
                                return Ok(false);
                            }
                            if !db.entity_visible_at_read(&query.table, entity) {
                                return Ok(true);
                            }
                            let hydrated = stored.read(entity);
                            if !cluster_scatter_read_accepts(
                                table_name,
                                hydrated.as_ref(),
                                schema_arc.as_deref().map(Vec::as_slice),
                            ) {
                                return Ok(true);
                            }
                            let hydrated = crate::runtime::masking::mask_entity_cow(
                                table_name,
                                hydrated,
                                schema_arc.as_deref().map(Vec::as_slice),
                            );
                            if optional_compiled_entity_filter_matches(
                                db,
                                compiled.as_ref(),
                                &hydrated,
                                residual_filter.as_ref(),
                                table_name,
                                table_alias,
                            )? {
                                let record = if !select_cols.is_empty() {
                                    if let Some(ref idx_map) = schema_col_indices {
                                        super::super::record_search::runtime_table_record_with_col_indices(
                                            &hydrated,
                                            &select_cols,
                                            idx_map,
                                        )
                                        .or_else(|| {
                                            super::super::record_search::runtime_table_record_from_entity_ref_projected(
                                                &hydrated, &select_cols,
                                            )
                                        })
                                        .or_else(|| {
                                            runtime_table_record_from_entity_projected(hydrated.as_ref().clone(), &select_cols)
                                        })
                                    } else {
                                        super::super::record_search::runtime_table_record_from_entity_ref_projected(
                                            &hydrated,
                                            &select_cols,
                                        )
                                        .or_else(|| {
                                            runtime_table_record_from_entity_projected(hydrated.as_ref().clone(), &select_cols)
                                        })
                                    }
                                } else if lean_select_star {
                                    super::super::record_search::runtime_table_record_lean_in_collection(
                                        hydrated.as_ref().clone(),
                                        &query.table,
                                    )
                                } else {
                                    runtime_table_record_from_entity(hydrated.as_ref().clone())
                                };
                                if let Some(record) = record {
                                    records.push(record);
                                }
                            }
                            Ok(true)
                        },
                    )?;
                }
            }
            if bitmap_handled {
                record_segment_scan_stats(SegmentScanStats {
                    segments_total: 1,
                    segments_scanned: 1,
                    segments_pruned: 0,
                });
            } else if !filter_touches_masked
                && !scatter_scoped
                && time_filter.is_none()
                && tag_series_candidates.is_none()
            {
                if let Some(doc_records) = super::document_scan::try_scan_paged_document_records(
                    db,
                    &manager,
                    query,
                    table_name,
                    table_alias,
                    residual_filter.as_ref(),
                    &select_cols,
                    limit,
                    snapshot.as_ref(),
                )? {
                    records = doc_records;
                    borrowed_doc_handled = true;
                    record_segment_scan_stats(SegmentScanStats {
                        segments_total: 1,
                        segments_scanned: 1,
                        segments_pruned: 0,
                    });
                }
            }
            if !bitmap_handled && !borrowed_doc_handled {
                let mut rejected = 0;
                let mut top_k = explicit_limit
                    .and_then(|limit| limit.checked_add(query.offset.unwrap_or(0)))
                    .filter(|&window| {
                        window <= 4096
                            && !resolved_order_by.is_empty()
                            && resolved_order_by.iter().all(|clause| clause.expr.is_none())
                            && !query.distinct
                            && query.distinct_on.is_empty()
                            && query.sessionize.is_none()
                            && !stored.are_documents()
                            && !crate::runtime::function_budget::stored_function_active()
                            && !super::super::join_filter::topk_disabled()
                    })
                    .map(|window| {
                        super::super::join_filter::FilteredTopK::new(
                            db,
                            &resolved_order_by,
                            table_name,
                            table_alias,
                            window as usize,
                        )
                    })
                    .transpose()?;
                let maximum = if residual_filter.is_none()
                    && !db.collection_has_timed_visibility(table_name)
                    && !scatter_scoped
                    && !lean_select_star
                    && !manager.has_backing()
                    && !crate::runtime::function_budget::stored_function_active()
                    && !crate::runtime::masking::any_active_masking()
                    && !snapshot.as_ref().is_some_and(|ctx| {
                        ctx.branch.is_some()
                            || ctx.serializable_reader.is_some()
                            || !ctx.own_xids.is_empty()
                            || ctx.index_is_behind(table_name)
                    }) {
                    match latest_tagged_series(
                        query,
                        &effective_projections,
                        tag_series_candidates.as_ref(),
                    ) {
                        Some(id) => resident_series_maximum(&manager, snapshot.as_ref(), id)?,
                        None => None,
                    }
                } else {
                    None
                };
                let scan_stats = crate::runtime::function_budget::try_scan_result(
                    |visit| {
                        if let Some((entity, stats)) = &maximum {
                            if crate::storage::SegmentManager::scan_entity_visible(
                                snapshot.as_ref(),
                                entity,
                            ) && db
                                .store()
                                .get_collection(table_name)
                                .is_some_and(|current| std::sync::Arc::ptr_eq(&manager, &current))
                                && db.entity_visible_at_read(table_name, entity)
                            {
                                visit(entity);
                                return Ok(*stats);
                            }
                        }
                        projected_decode::try_scan_for_each_zoned_with_stats(
                            &manager,
                            snapshot.as_ref(),
                            &zone_preds,
                            time_filter,
                            usize::MAX,
                            visit,
                        )
                    },
                    |entity| {
                        if records.len() >= limit {
                            return Ok(false); // stop iteration
                        }
                        if !db.entity_visible_at_read(&query.table, entity) {
                            return Ok(true);
                        }
                        if !matches_tag_series(entity, tag_series_candidates.as_ref()) {
                            return Ok(true);
                        }
                        let hydrated = stored.read(entity);
                        if !cluster_scatter_read_accepts(
                            table_name,
                            hydrated.as_ref(),
                            schema_arc.as_deref().map(Vec::as_slice),
                        ) {
                            return Ok(true);
                        }
                        let hydrated = crate::runtime::masking::mask_entity_cow(
                            table_name,
                            hydrated,
                            schema_arc.as_deref().map(Vec::as_slice),
                        );
                        if optional_compiled_entity_filter_matches(
                            db,
                            compiled.as_ref(),
                            &hydrated,
                            residual_filter.as_ref(),
                            table_name,
                            table_alias,
                        )? {
                            let record = if !select_cols.is_empty() {
                                // Fast columnar path: use pre-computed schema indices when available.
                                if let Some(ref idx_map) = schema_col_indices {
                                    super::super::record_search::runtime_table_record_with_col_indices(
                                &hydrated,
                                &select_cols,
                                idx_map,
                            )
                            .or_else(|| {
                                super::super::record_search::runtime_table_record_from_entity_ref_projected(
                                    &hydrated, &select_cols,
                                )
                            })
                            .or_else(|| {
                                runtime_table_record_from_entity_projected(hydrated.as_ref().clone(), &select_cols)
                            })
                                } else {
                                    super::super::record_search::runtime_table_record_from_entity_ref_projected(
                                &hydrated,
                                &select_cols,
                            )
                            .or_else(|| {
                                runtime_table_record_from_entity_projected(hydrated.as_ref().clone(), &select_cols)
                            })
                                }
                            } else if lean_select_star {
                                super::super::record_search::runtime_table_record_lean_in_collection(
                                    hydrated.as_ref().clone(),
                                    &query.table,
                                )
                            } else {
                                runtime_table_record_from_entity(hydrated.as_ref().clone())
                            };
                            if let Some(record) = record {
                                if let Some(top_k) = &mut top_k {
                                    top_k.push(record)?;
                                } else {
                                    records.push(record);
                                }
                            }
                        } else {
                            rejected += 1;
                        }
                        Ok(true) // continue
                    },
                )?;
                if let Some(top_k) = top_k {
                    records = top_k.finish();
                    ordered_during_scan = true;
                }
                super::super::record_search::record_document_scan(
                    db,
                    table_name,
                    records.len(),
                    rejected,
                );
                record_segment_scan_stats(scan_stats);
            }
        }

        if !resolved_order_by.is_empty() && !ordered_during_scan {
            crate::runtime::materialization_limit::guard(db, "sort", records.len())?;
            super::super::join_filter::try_sort_or_top_k_records_with_db(
                Some(db),
                &mut records,
                &resolved_order_by,
                query.offset,
                query.limit,
                Some(table_name),
                Some(table_alias),
            )?;
        }

        if let Some(offset) = query.offset {
            let offset = offset as usize;
            if offset < records.len() {
                records = records.into_iter().skip(offset).collect();
            } else {
                records.clear();
            }
        }
        if let Some(limit) = explicit_limit {
            records.truncate(limit as usize);
        }

        cluster_scatter_read_mark_enforced(table_name);
        return project_added_order_by_columns(
            db,
            records,
            &effective_projections,
            table_name,
            table_alias,
            has_added_order_by_columns,
        );
    }

    // ── FAST PATH: Unfiltered scan — bypass planner for simple SELECT * ──
    // Skipped when the projection list contains scalar function calls
    // (e.g. VERIFY_PASSWORD(...), UPPER(...)), since the fast path
    // returns raw records without running project_runtime_record.
    if effective_filter.is_none()
        && effective_group_by.is_empty()
        && effective_having.is_none()
        && query.expand.is_none()
        && !requires_runtime_projection
        && !uses_document_projection
    {
        let table_name = query.table.as_str();
        let table_alias = query.alias.as_deref().unwrap_or(table_name);
        // An unordered finite window can discard its prefix during the scan.
        // Ordered queries retain their full input for the downstream sort.
        let pushed_window = query.limit.filter(|_| query.order_by.is_empty());
        let mut borrowed_doc_records = None;
        let mut streaming_top_k_ordered = false;
        if pushed_window.is_none() && query.sessionize.is_none() {
            if let Some(manager) = db.store().get_collection(table_name) {
                if !scatter_scoped
                    && super::document_scan::can_use_borrowed_document_scan(
                        db, &manager, query, table_name,
                    )
                {
                    let mut select_cols = extract_select_column_names(&effective_projections);
                    let _ = append_order_by_columns(&mut select_cols, query);
                    let snapshot = crate::runtime::impl_core::capture_current_snapshot();
                    borrowed_doc_records = super::document_scan::try_scan_paged_document_records(
                        db,
                        &manager,
                        query,
                        table_name,
                        table_alias,
                        None,
                        &select_cols,
                        usize::MAX,
                        snapshot.as_ref(),
                    )?;
                }
                if borrowed_doc_records.is_none() {
                    if let Some(top_k_records) = try_scan_unfiltered_top_k_records(
                        db,
                        &manager,
                        query,
                        table_name,
                        table_alias,
                        &effective_projections,
                    )? {
                        borrowed_doc_records = Some(top_k_records);
                        streaming_top_k_ordered = true;
                    }
                }
            }
        }
        let mut records = match borrowed_doc_records {
            Some(records) => {
                cluster_scatter_read_mark_enforced(table_name);
                records
            }
            None if scatter_scoped => match pushed_window {
                Some(limit) => scan_cluster_scatter_owned_records(
                    db,
                    table_name,
                    usize::try_from(query.offset.unwrap_or(0)).unwrap_or(usize::MAX),
                    usize::try_from(limit).unwrap_or(usize::MAX),
                )?,
                None => scan_cluster_scatter_owned_records(db, table_name, 0, usize::MAX)?,
            },
            None => match pushed_window {
                Some(limit) => scan_runtime_table_source_records_window(
                    db,
                    table_name,
                    usize::try_from(query.offset.unwrap_or(0)).unwrap_or(usize::MAX),
                    usize::try_from(limit).unwrap_or(usize::MAX),
                )?,
                None => scan_runtime_table_source_records_limited(db, table_name, None)?,
            },
        };

        if !query.order_by.is_empty() && !streaming_top_k_ordered {
            // Issue #769 — cap the materialized sort buffer.
            crate::runtime::materialization_limit::guard(db, "sort", records.len())?;
            let resolved_order_by = resolve_order_by_projection_aliases(
                &query.order_by,
                &effective_projections,
                table_name,
                table_alias,
            );
            super::super::join_filter::try_sort_or_top_k_records_with_db(
                Some(db),
                &mut records,
                &resolved_order_by,
                query.offset,
                query.limit,
                Some(table_name),
                Some(table_alias),
            )?;
        }

        if pushed_window.is_none() {
            if let Some(offset) = query.offset {
                let offset = offset as usize;
                if offset < records.len() {
                    records = records.into_iter().skip(offset).collect();
                } else {
                    records.clear();
                }
            }

            if let Some(limit) = query.limit {
                records.truncate(limit as usize);
            }
        }

        // Explicit column names and aliases must be projected on the fast
        // scan too. Returning raw records silently turns SELECT col AS alias
        // into SELECT *, including when the name is quoted.
        // SESSIONIZE consumes its key/time inputs in the outer executor.
        if query.sessionize.is_none()
            && !matches!(effective_projections.as_slice(), [Projection::All])
        {
            let contract = db.collection_contract(query.table.as_str());
            crate::runtime::retention_filter::apply(&mut records, contract.as_ref());
            let has_secret_col = contract.as_ref().is_some_and(|c| {
                c.declared_columns
                    .iter()
                    .any(|col| col.data_type.eq_ignore_ascii_case("secret"))
            });
            // Columnar projection fast path: when all rows share one schema
            // (no overflow map) and projections are plain column/field refs,
            // build one shared `Arc<Vec<Arc<str>>>` output schema (projected
            // columns + system envelope) and slice by O(1) index instead of
            // allocating a HashMap and 11 Arc<str> keys per row.
            if !has_secret_col && !records.is_empty() {
                let first_cols = records[0].columns();
                if !first_cols.is_empty()
                    && records[0].overflow().is_none()
                    && records.iter().all(|r| {
                        r.overflow().is_none()
                            && std::ptr::eq(r.columns().as_ptr(), first_cols.as_ptr())
                            && r.columns().len() == first_cols.len()
                            && r.nodes.is_empty()
                            && r.edges.is_empty()
                            && r.paths.is_empty()
                            && r.vector_results.is_empty()
                    })
                {
                    let mut out_names: Vec<std::sync::Arc<str>> =
                        Vec::with_capacity(effective_projections.len() + 11);
                    let mut src_slots: Vec<Option<usize>> =
                        Vec::with_capacity(effective_projections.len() + 11);
                    let mut simple_ok = true;
                    for proj in &effective_projections {
                        let (src_col, label): (&str, String) = match proj {
                            Projection::Column(col)
                                if !col.contains('.') && !col.starts_with("LIT:") =>
                            {
                                (col.as_str(), col.clone())
                            }
                            Projection::Alias(col, alias)
                                if !col.contains('.') && !col.starts_with("LIT:") =>
                            {
                                (col.as_str(), alias.clone())
                            }
                            Projection::Field(FieldRef::TableColumn { table, column }, alias)
                                if !column.contains('.')
                                    && (table.is_empty()
                                        || table == table_name
                                        || table == table_alias) =>
                            {
                                (
                                    column.as_str(),
                                    alias.clone().unwrap_or_else(|| column.clone()),
                                )
                            }
                            _ => {
                                simple_ok = false;
                                break;
                            }
                        };
                        let Some(pos) = first_cols.iter().position(|c| c.as_ref() == src_col)
                        else {
                            simple_ok = false;
                            break;
                        };
                        if let Some(existing) =
                            out_names.iter().position(|n| n.as_ref() == label.as_str())
                        {
                            src_slots[existing] = Some(pos);
                        } else {
                            out_names.push(std::sync::Arc::from(label.as_str()));
                            src_slots.push(Some(pos));
                        }
                    }
                    if simple_ok {
                        let env_keys: [std::sync::Arc<str>; 11] = [
                            crate::storage::query::unified::sys_key_rid(),
                            crate::storage::query::unified::sys_key_rcollection(),
                            crate::storage::query::unified::sys_key_rkind(),
                            crate::storage::query::unified::sys_key_rtenant(),
                            crate::storage::query::unified::sys_key_rcreated_at(),
                            crate::storage::query::unified::sys_key_rupdated_at(),
                            crate::storage::query::unified::sys_key_collection(),
                            crate::storage::query::unified::sys_key_kind(),
                            crate::storage::query::unified::sys_key_tenant(),
                            crate::storage::query::unified::sys_key_created_at(),
                            crate::storage::query::unified::sys_key_updated_at(),
                        ];
                        for key in env_keys {
                            if !out_names.iter().any(|n| n.as_ref() == key.as_ref()) {
                                if let Some(pos) =
                                    first_cols.iter().position(|c| c.as_ref() == key.as_ref())
                                {
                                    out_names.push(key);
                                    src_slots.push(Some(pos));
                                }
                            }
                        }
                        let out_schema = std::sync::Arc::new(out_names);
                        let mut projected_rows = Vec::with_capacity(records.len());
                        let mut saw_secret = false;
                        for record in &records {
                            let src_vals = record.schema_values();
                            let mut vals = Vec::with_capacity(src_slots.len());
                            for slot in &src_slots {
                                let v = slot
                                    .and_then(|idx| src_vals.get(idx))
                                    .cloned()
                                    .unwrap_or(Value::Null);
                                if matches!(v, Value::Secret(_)) {
                                    saw_secret = true;
                                    break;
                                }
                                vals.push(v);
                            }
                            if saw_secret {
                                break;
                            }
                            projected_rows.push(UnifiedRecord::with_schema(
                                std::sync::Arc::clone(&out_schema),
                                vals,
                            ));
                        }
                        if !saw_secret {
                            return Ok(projected_rows);
                        }
                    }
                }
            }
            return records
                .iter()
                .map(|record| {
                    let mut projected = project_runtime_record_with_db(
                        Some(db),
                        record,
                        &effective_projections,
                        Some(table_name),
                        Some(table_alias),
                        false,
                        false,
                    )?;
                    // Keep the system envelope for wire metadata and stream
                    // resume; result.columns still describes only the SELECT.
                    for key in [
                        crate::storage::query::unified::sys_key_rid(),
                        crate::storage::query::unified::sys_key_rcollection(),
                        crate::storage::query::unified::sys_key_rkind(),
                        crate::storage::query::unified::sys_key_rtenant(),
                        crate::storage::query::unified::sys_key_rcreated_at(),
                        crate::storage::query::unified::sys_key_rupdated_at(),
                        crate::storage::query::unified::sys_key_collection(),
                        crate::storage::query::unified::sys_key_kind(),
                        crate::storage::query::unified::sys_key_tenant(),
                        crate::storage::query::unified::sys_key_created_at(),
                        crate::storage::query::unified::sys_key_updated_at(),
                    ] {
                        if projected.get(key.as_ref()).is_none() {
                            if let Some(value) = record.get(key.as_ref()) {
                                projected.set_arc(key, value.clone());
                            }
                        }
                    }
                    Ok(projected)
                })
                .collect();
        }
        return Ok(records);
    }

    execute_table_plan_with_candidates(db, query, None)
}

fn execute_table_plan_with_candidates(
    db: &RedDB,
    query: &TableQuery,
    candidate_ids: Option<&[EntityId]>,
) -> RedDBResult<Vec<UnifiedRecord>> {
    let plan = CanonicalPlanner::new(db).build(&QueryExpr::Table(query.clone()));
    let table_name = query.table.as_str();
    let table_alias = query.alias.as_deref().unwrap_or(table_name);
    let context = RuntimeTableExecutionContext {
        query,
        table_name,
        table_alias,
        candidate_ids,
    };
    execute_runtime_canonical_table_node(db, &plan.root, &context)
}

fn normalize_document_index_field(
    field: &mut FieldRef,
    table_name: &str,
    table_alias: Option<&str>,
    indexed_dotted_columns: &std::collections::HashSet<String>,
) {
    if let FieldRef::TableColumn { table, column } = field {
        if !table.is_empty() && table != table_name && table_alias != Some(table.as_str()) {
            let qualified = format!("{table}.{column}");
            if indexed_dotted_columns.contains(&qualified) {
                table.clear();
                *column = qualified;
            }
        }
    }
}

fn normalize_document_index_filter(
    filter: &mut Filter,
    table_name: &str,
    table_alias: Option<&str>,
    indexed_dotted_columns: &std::collections::HashSet<String>,
) {
    // Only descend into top-level/AND conjuncts: `hide_nested_fields` wraps
    // non-body nested predicates in `Not(Not(...))` intentionally.
    match filter {
        Filter::Compare { field, .. }
        | Filter::In { field, .. }
        | Filter::Between { field, .. }
        | Filter::Like { field, .. }
        | Filter::StartsWith { field, .. }
        | Filter::EndsWith { field, .. }
        | Filter::Contains { field, .. }
        | Filter::IsNull(field)
        | Filter::IsNotNull(field) => {
            normalize_document_index_field(field, table_name, table_alias, indexed_dotted_columns);
        }
        Filter::And(left, right) => {
            normalize_document_index_filter(left, table_name, table_alias, indexed_dotted_columns);
            normalize_document_index_filter(right, table_name, table_alias, indexed_dotted_columns);
        }
        _ => {}
    }
}

/// True when a literal in a schemaless `DOCUMENT` hash equality / `IN` lookup
/// has a single unambiguous hash representation (cannot cross-match integers,
/// floats, or numeric strings like `10`, `10.0`, `"10"`).
pub(in crate::runtime) fn document_hash_value_is_exact(value: &Value) -> bool {
    match value {
        Value::Boolean(_) | Value::Uuid(_) => true,
        Value::Text(s) => !matches!(s.trim().parse::<f64>(), Ok(v) if v.is_finite()),
        _ => false,
    }
}

fn extract_sorted_eq_key(filter: &Filter) -> Option<(&str, reddb_types::CanonicalKey)> {
    match filter {
        Filter::Compare {
            field: FieldRef::TableColumn { column, .. },
            op: CompareOp::Eq,
            value,
        } => {
            super::super::index_store::value_to_sorted_key(value).map(|key| (column.as_str(), key))
        }
        Filter::And(left, right) => {
            extract_sorted_eq_key(left).or_else(|| extract_sorted_eq_key(right))
        }
        _ => None,
    }
}

fn document_hash_eq_is_exact_for_column(filter: &Filter, target_column: &str) -> bool {
    match filter {
        Filter::Compare {
            field: FieldRef::TableColumn { column, .. },
            op: CompareOp::Eq,
            value,
        } if column == target_column => document_hash_value_is_exact(value),
        Filter::In {
            field: FieldRef::TableColumn { column, .. },
            values,
        } if column == target_column && values.len() == 1 => {
            document_hash_value_is_exact(&values[0])
        }
        Filter::And(left, right) => {
            document_hash_eq_is_exact_for_column(left, target_column)
                || document_hash_eq_is_exact_for_column(right, target_column)
        }
        _ => false,
    }
}

fn try_execute_indexed_document_projection(
    db: &RedDB,
    query: &TableQuery,
    filter: &Filter,
    idx_store: &super::index_store::IndexStore,
) -> RedDBResult<Option<Vec<UnifiedRecord>>> {
    let is_document_collection = db
        .collection_contract_arc(&query.table)
        .is_some_and(|c| c.declared_model == crate::catalog::CollectionModel::Document);
    let indexed_dotted_columns: std::collections::HashSet<String> = idx_store
        .list_indices(&query.table)
        .into_iter()
        .flat_map(|idx| idx.columns)
        .filter(|col| col.contains('.'))
        .collect();
    let normalized_filter;
    let filter = if indexed_dotted_columns.is_empty() {
        filter
    } else {
        let mut owned = filter.clone();
        normalize_document_index_filter(
            &mut owned,
            &query.table,
            query.alias.as_deref(),
            &indexed_dotted_columns,
        );
        normalized_filter = owned;
        &normalized_filter
    };

    if idx_store.has_unique_index(&query.table) {
        if let Some((col, value_bytes, value, idx)) =
            super::helpers::find_unique_hash_only_equality_index(filter, &query.table, idx_store)
        {
            if !is_document_collection || document_hash_value_is_exact(value) {
                cluster_scatter_read_record_hash_probe(&query.table);
                let generation = idx_store.indexed_mutation_generation_for(&query.table);
                let entity_ids = idx_store
                    .hash_lookup(&query.table, idx.hash_lookup_name().as_ref(), &value_bytes)
                    .map_err(|err| {
                        RedDBError::Internal(format!("unique hash index lookup failed: {err}"))
                    })?;
                if entity_ids.is_empty()
                    && super::helpers::hash_column_literal_matches_declared_type(
                        db,
                        &query.table,
                        col,
                        value,
                    )
                    && !idx_store.indexed_mutation_active_for(&query.table)
                    && generation == idx_store.indexed_mutation_generation_for(&query.table)
                {
                    cluster_scatter_read_mark_enforced(&query.table);
                    return Ok(Some(Vec::new()));
                }
                if !entity_ids.is_empty() {
                    return execute_table_plan_with_candidates(db, query, Some(&entity_ids))
                        .map(Some);
                }
            }
        }
    }

    let prefix_range = like_prefix_candidates(db, &query.table, filter);
    let lookup_filter = prefix_range.as_ref().unwrap_or(filter);
    let defer_btree_to_hash =
        super::helpers::hash_only_conjunct_beats_paged_btree(db, &query.table, idx_store, filter);
    let paged_result = if defer_btree_to_hash {
        None
    } else {
        idx_store
            .paged_btree_lookup_with_rows(&query.table, lookup_filter, &[], None)?
            .0
    };
    let mut sorted_res = match paged_result {
        Some(ids) => Some(ids),
        None => try_sorted_index_lookup(lookup_filter, &query.table, idx_store, None)?,
    };
    if sorted_res.is_none() {
        if let Some((col, key)) = extract_sorted_eq_key(lookup_filter) {
            sorted_res =
                idx_store.sorted_in_candidates(&query.table, col, vec![key], usize::MAX, None)?;
        }
    }
    let equality_index = std::cell::OnceCell::new();
    let has_equality_index = || match filter {
        Filter::In {
            field: FieldRef::TableColumn { column, .. },
            ..
        } => idx_store
            .find_hash_index_for_column(&query.table, column)
            .is_some(),
        _ => {
            equality_index
                .get_or_init(|| find_equality_index(filter, &query.table, idx_store))
                .is_some()
                || super::helpers::has_hash_in_conjunct(filter, &query.table, idx_store)
        }
    };
    if !defer_btree_to_hash
        && sorted_res.is_none()
        && needs_every_row(query)
        && !has_equality_index()
    {
        sorted_res = idx_store.paged_btree_wide_lookup(&query.table, lookup_filter)?;
    }
    if let Some(entity_ids) = sorted_res {
        cluster_scatter_read_record_sorted_probe(&query.table);
        if entity_ids.is_empty() {
            cluster_scatter_read_mark_enforced(&query.table);
            return Ok(Some(Vec::new()));
        }
        return execute_table_plan_with_candidates(db, query, Some(&entity_ids)).map(Some);
    }

    if let Some((value_bytes, idx)) =
        equality_index.get_or_init(|| find_equality_index(filter, &query.table, idx_store))
    {
        let exact_doc_key = !is_document_collection
            || idx
                .columns
                .first()
                .is_some_and(|col| document_hash_eq_is_exact_for_column(filter, col));
        if exact_doc_key {
            cluster_scatter_read_record_hash_probe(&query.table);
            let generation = idx_store.indexed_mutation_generation_for(&query.table);
            let entity_ids = idx_store
                .hash_lookup(&query.table, idx.hash_lookup_name().as_ref(), value_bytes)
                .map_err(|err| RedDBError::Internal(format!("hash index lookup failed: {err}")))?;
            if entity_ids.is_empty()
                && super::helpers::hash_miss_answers_filter(db, &query.table, filter)
                && !idx_store.indexed_mutation_active_for(&query.table)
                && generation == idx_store.indexed_mutation_generation_for(&query.table)
            {
                cluster_scatter_read_mark_enforced(&query.table);
                return Ok(Some(Vec::new()));
            }
            if !entity_ids.is_empty() {
                return execute_table_plan_with_candidates(db, query, Some(&entity_ids)).map(Some);
            }
        }
    }

    if let Some((column, values, idx)) =
        super::helpers::find_hash_in_conjunct(filter, &query.table, idx_store)
    {
        let exact_doc_keys =
            !is_document_collection || values.iter().all(document_hash_value_is_exact);
        let keys_max = db
            .store()
            .get_collection(&query.table)
            .map_or(0, |manager| manager.count() / 32)
            .max(128);
        if exact_doc_keys && !values.is_empty() && values.len() <= keys_max.max(1024) {
            let generation = idx_store.indexed_mutation_generation_for(&query.table);
            let lookup_name = idx.hash_lookup_name();
            let resident_ids = idx_store
                .hash
                .lookup_union_owned(
                    &query.table,
                    lookup_name.as_ref(),
                    values.iter().map(|value| {
                        super::helpers::hash_lookup_key(value)
                            .expect("invariant: validated IN hash keys")
                    }),
                )
                .map_err(|err| {
                    RedDBError::Internal(format!("hash IN index lookup failed: {err}"))
                })?;
            let entity_ids_opt = match resident_ids {
                Some(ids) => Some(ids),
                None if values.len() <= keys_max => Some(super::helpers::hash_in_lookup_by_key(
                    &query.table,
                    lookup_name.as_ref(),
                    values,
                    idx_store,
                )?),
                None => None,
            };
            if let Some(mut entity_ids) = entity_ids_opt {
                if entity_ids.len() > 1 {
                    let slice = entity_ids.as_mut_slice();
                    slice.sort_unstable_by_key(|id| id.raw());
                    let mut unique = 1usize;
                    for i in 1..slice.len() {
                        if slice[i] != slice[unique - 1] {
                            slice[unique] = slice[i];
                            unique += 1;
                        }
                    }
                    entity_ids.truncate(unique);
                }
                if entity_ids.is_empty()
                    && super::helpers::hash_column_in_values_match_declared_type(
                        db,
                        &query.table,
                        column,
                        values,
                    )
                    && !idx_store.indexed_mutation_active_for(&query.table)
                    && generation == idx_store.indexed_mutation_generation_for(&query.table)
                {
                    cluster_scatter_read_record_hash_probe(&query.table);
                    cluster_scatter_read_mark_enforced(&query.table);
                    return Ok(Some(Vec::new()));
                }
                if !entity_ids.is_empty() {
                    cluster_scatter_read_record_hash_probe(&query.table);
                    return execute_table_plan_with_candidates(db, query, Some(&entity_ids))
                        .map(Some);
                }
            }
        }
    }

    Ok(None)
}

/// Materialize computed SELECT-alias values referenced by ORDER BY onto the
/// records before sorting (#1982). The planner places the sort node *below*
/// the projection node, so a computed alias such as `GEO_DISTANCE(...) AS dist`
/// is not yet a column when the sort runs — resolving the bare name yields
/// `None` for every row, the comparator treats all rows as equal, and the
/// stable sort leaves them in nondeterministic scan order (ORDER BY silently
/// no-ops). We compute the alias with the same `project_runtime_record_with_db`
/// the projection node uses — which resolves document-body fields correctly on
/// the lean records — and inject it as a virtual column; the sort then finds
/// it, and the projection node re-projects it idempotently. Re-evaluating the
/// expression directly at sort time does NOT work: the lean records do not
/// expose document-body fields to the bare expression evaluator.
fn materialize_order_by_computed_keys(
    db: &RedDB,
    records: &mut [UnifiedRecord],
    order_by: &[OrderByClause],
    projections: &[Projection],
    table_name: &str,
    table_alias: &str,
    document_projection: bool,
    entity_projection: bool,
) {
    let referenced: Vec<String> = order_by
        .iter()
        .filter(|clause| clause.expr.is_none())
        .filter_map(|clause| match &clause.field {
            FieldRef::TableColumn { table, column } if table.is_empty() => Some(column.clone()),
            _ => None,
        })
        .collect();
    if referenced.is_empty() {
        return;
    }
    let needed: Vec<&Projection> = projections
        .iter()
        .filter(|projection| {
            matches!(
                projection,
                Projection::Function(..)
                    | Projection::Expression(..)
                    | Projection::Alias(..)
                    | Projection::Field(_, Some(_))
            ) && referenced
                .iter()
                .any(|name| *name == projection_name(projection))
        })
        .collect();
    if needed.is_empty() {
        return;
    }
    for record in records.iter_mut() {
        for projection in &needed {
            let name = projection_name(projection);
            if record.get(name.as_str()).is_some() {
                continue;
            }
            if let Ok(projected) = project_runtime_record_with_db(
                Some(db),
                record,
                std::slice::from_ref(*projection),
                Some(table_name),
                Some(table_alias),
                document_projection,
                entity_projection,
            ) {
                if let Some(value) = projected.get(name.as_str()) {
                    let value = value.clone();
                    record.set(name.as_str(), value);
                }
            }
        }
    }
}

pub(crate) fn execute_runtime_canonical_table_node(
    db: &RedDB,
    node: &crate::storage::query::planner::CanonicalLogicalNode,
    context: &RuntimeTableExecutionContext<'_>,
) -> RedDBResult<Vec<UnifiedRecord>> {
    let _projected_decode = projected_decode::enter_query_scope(db, context.query);
    execute_table_node_with_input(db, node, context, None)
}

/// Each interval runs the normal scan and residual. The final pass consumes
/// their output once, preserving the original sort, window and projection.
pub(super) enum OrderedInput<'a> {
    Interval {
        seen: &'a std::cell::RefCell<std::collections::HashSet<EntityId>>,
        incomplete: &'a std::cell::Cell<bool>,
    },
    Filtered(std::cell::Cell<Vec<UnifiedRecord>>),
}

pub(super) fn execute_table_node_with_input(
    db: &RedDB,
    node: &crate::storage::query::planner::CanonicalLogicalNode,
    context: &RuntimeTableExecutionContext<'_>,
    ordered: Option<OrderedInput<'_>>,
) -> RedDBResult<Vec<UnifiedRecord>> {
    reddb_engine::query::runtime::table_plan::execute_table_plan_with_host(
        &RuntimeTablePlanHost {
            ordered,
            db,
            context,
            window_applied: std::cell::Cell::new(false),
        },
        node,
        context.query,
    )
}

struct RuntimeTablePlanHost<'a, 'b> {
    db: &'a RedDB,
    context: &'a RuntimeTableExecutionContext<'b>,
    ordered: Option<OrderedInput<'a>>,
    window_applied: std::cell::Cell<bool>,
}
impl reddb_engine::query::runtime::table_plan::TablePlanHost for RuntimeTablePlanHost<'_, '_> {
    type Error = RedDBError;
    fn scan(
        &self,
        _node: &crate::storage::query::planner::CanonicalLogicalNode,
    ) -> RedDBResult<Vec<UnifiedRecord>> {
        if let Some(OrderedInput::Filtered(records)) = &self.ordered {
            return Ok(records.take());
        }
        let db = self.db;
        let context = self.context;
        let effective_filter = super::bound_table_filter(db, context.query);
        let effective_projections = effective_table_projections(context.query);
        let uses_document_projection =
            runtime_projections_use_document_path(&effective_projections, context.query);
        if let Some(ids) = context.candidate_ids {
            let mut columns = extract_select_column_names(&effective_projections);
            if !columns.is_empty()
                && !uses_document_projection
                && !effective_filter
                    .as_ref()
                    .is_some_and(|filter| runtime_filter_uses_document_path(filter, context.query))
            {
                use crate::runtime::authz::policy_columns::{
                    collect_expr_columns, collect_field_ref_column, collect_filter_columns,
                };
                let mut fields = std::collections::BTreeSet::from_iter(columns);
                let table = context.table_name;
                let alias = Some(context.table_alias);
                if let Some(filter) = &effective_filter {
                    collect_filter_columns(filter, table, alias, &mut fields);
                }
                for order in &context.query.order_by {
                    if let Some(expr) = &order.expr {
                        collect_expr_columns(expr, table, alias, &mut fields);
                    } else {
                        collect_field_ref_column(&order.field, table, alias, &mut fields);
                    }
                }
                columns = fields.into_iter().collect();
            } else {
                columns.clear();
            }
            if let Some(OrderedInput::Interval { seen, incomplete }) = &self.ordered {
                let rows = indexed_table_records_from_rows(
                    db,
                    context.table_name,
                    ids,
                    None,
                    &columns,
                    usize::MAX,
                    |_| Ok(true),
                    Some(&mut seen.borrow_mut()),
                )?;
                // Never append a full-table fallback to earlier intervals.
                if rows.is_none() {
                    incomplete.set(true);
                }
                return Ok(rows.unwrap_or_default());
            }
            if let Some(rows) =
                indexed_table_records(db, context.table_name, ids, &columns, usize::MAX, |_| {
                    Ok(true)
                })?
            {
                return Ok(rows);
            }
            // A dangling posting cannot prove coverage. Use the authoritative snapshot.
            if cluster_scatter_read_scoped(context.table_name) {
                return scan_cluster_scatter_owned_records(db, context.table_name, 0, usize::MAX);
            }
            return scan_runtime_table_source_records_limited(db, context.table_name, None);
        }
        // ── FAST PATH 1: Direct entity_id lookup ──
        if !projections_require_runtime_projection(&effective_projections)
            && !uses_document_projection
        {
            if let Some(entity_id) = extract_point_entity_id(&effective_filter) {
                let entity = resolve_table_row_by_logical_id(
                    db,
                    &context.query.table,
                    EntityId::new(entity_id),
                )?;
                if let Some(entity) = entity {
                    let fallback_schema = db
                        .store()
                        .get_collection(&context.query.table)
                        .and_then(|m| m.column_schema());
                    if !cluster_scatter_read_accepts(
                        &context.query.table,
                        &entity,
                        fallback_schema.as_deref().map(Vec::as_slice),
                    ) {
                        cluster_scatter_read_mark_enforced(&context.query.table);
                        return Ok(Vec::new());
                    }
                    let entity = crate::runtime::masking::mask_entity_owned(
                        &context.query.table,
                        entity,
                        fallback_schema.as_deref().map(Vec::as_slice),
                    );
                    cluster_scatter_read_mark_enforced(&context.query.table);
                    return Ok(
                        super::super::record_search::runtime_table_record_lean_in_collection(
                            entity,
                            &context.query.table,
                        )
                        .into_iter()
                        .collect(),
                    );
                }
                cluster_scatter_read_mark_enforced(&context.query.table);
                return Ok(Vec::new());
            }
        }

        // ── FAST PATH 2: Filtered scan with entity-level pre-filter ──
        // Evaluates the WHERE clause directly on raw entity data, only
        // creating UnifiedRecord for entities that match the filter.
        // Skip for universal sources ("any") which need cross-collection scanning.
        if effective_filter.is_some()
                && !effective_filter
                    .as_ref()
                    .is_some_and(runtime_filter_contains_compare_expr)
                && !effective_filter.as_ref().is_some_and(|filter| {
                    runtime_filter_uses_document_path(filter, context.query)
                })
                && !effective_projections.iter().any(|p| {
                        matches!(p, Projection::Function(_, _) | Projection::Expression(_, _))
                            || matches!(p, Projection::Column(column) | Projection::Alias(column, _) if column.starts_with("LIT:"))
                    })
                && !uses_document_projection
                && !is_universal_query_source(context.query.table.as_str())
            {
                let manager = db
                    .store()
                    .get_collection(context.query.table.as_str())
                    .ok_or_else(|| RedDBError::NotFound(context.query.table.clone()))?;

                let filter = effective_filter.as_ref().ok_or_else(|| {
                    RedDBError::Internal(
                        "canonical filtered scan selected without a WHERE clause".into(),
                    )
                })?;
                let table_name = context.table_name;
                let table_alias = context.table_alias;
                let limit = reddb_engine::query::runtime::table_plan::table_scan_cap(context.query)
                    .unwrap_or(usize::MAX);

                let select_cols = if !context.query.order_by.is_empty()
                    || effective_projections.iter().any(|p| {
                        matches!(
                            p,
                            Projection::Alias(_, _)
                                | Projection::Field(_, Some(_))
                                | Projection::Window { .. }
                        )
                    })
                {
                    filtered_source_columns(db, context.query, &effective_projections, filter)
                } else {
                    extract_select_column_names(&effective_projections)
                };
                let schema_arc = manager.column_schema();
                let compiled = match schema_arc.as_ref() {
                    Some(schema) => {
                        super::filter_compiled::CompiledEntityFilter::compile_with_schema(
                            filter,
                            table_name,
                            table_alias,
                            schema.as_ref(),
                        )
                    }
                    None => super::filter_compiled::CompiledEntityFilter::compile(
                        filter,
                        table_name,
                        table_alias,
                    ),
                };
                // Schema-index precomputation: same optimisation as the indexed scan path.
                // Resolve projected column names → schema positions once before the loop.
                let schema_col_indices: Option<Vec<(usize, usize)>> = if !select_cols.is_empty() {
                    schema_arc.as_ref().map(|schema| {
                        select_cols
                            .iter()
                            .enumerate()
                            .filter_map(|(ci, col)| {
                                schema.iter().position(|s| s == col).map(|si| (ci, si))
                            })
                            .collect()
                    })
                } else {
                    None
                };

                let mut records: Vec<UnifiedRecord> = Vec::new();
                let stored = StoredRows::of(db, table_name);
                let mut rejected = 0;
                let snapshot = crate::runtime::impl_core::capture_current_snapshot();
                let hypertable = manager.has_backing()
                    .then(|| db.hypertables().get(table_name))
                    .flatten();
                let time_filter = hypertable.as_ref().and_then(|spec| {
                    super::super::impl_timeseries::hypertable_block_cache::pruning_time_filter_for_query(
                        spec,
                        context.query,
                        filter,
                    )
                });
                let filter_touches_masked =
                    crate::runtime::masking::filter_references_masked_column(
                        table_name,
                        Some(table_alias),
                        filter,
                    );
                crate::runtime::function_budget::try_scan_result(
            |mut visit| {
                if !filter_touches_masked
                    && time_filter.is_none()
                    && crate::storage::doc_bitmap_cache::try_scan_document_collection_with_bitmap(
                        db,
                        &manager,
                        table_name,
                        table_alias,
                        filter,
                        snapshot.as_ref(),
                        usize::MAX,
                        limit == usize::MAX,
                        false,
                        None,
                        &mut visit,
                    )? == crate::storage::doc_bitmap_cache::DocBitmapScanOutcome::Handled
                {
                    return Ok(());
                }
                projected_decode::try_scan_for_each_in_time_range(
                    &manager,
                    snapshot.as_ref(),
                    usize::MAX,
                    time_filter,
                    visit,
                )
            },
            |entity| {
                    if records.len() >= limit {
                        return Ok(false);
                    }
                    if !db.entity_visible_at_read(&context.query.table, entity) {
                        return Ok(true);
                    }
                    let hydrated = stored.read(entity);
                    if !cluster_scatter_read_accepts(
                        table_name,
                        hydrated.as_ref(),
                        schema_arc.as_deref().map(Vec::as_slice),
                    ) {
                        return Ok(true);
                    }
                    let masked_entity = crate::runtime::masking::mask_entity_cow(
                        table_name,
                        hydrated,
                        schema_arc.as_deref().map(Vec::as_slice),
                    );
                    let entity = masked_entity.as_ref();
                    if compiled_entity_filter_matches(
                        db,
                        &compiled,
                        entity,
                        filter,
                        table_name,
                        table_alias,
                    )? {
                        let record = if !select_cols.is_empty() {
                            if let Some(ref idx_map) = schema_col_indices {
                                super::super::record_search::runtime_table_record_with_col_indices(
                                    entity, &select_cols, idx_map,
                                )
                                .or_else(|| {
                                    super::super::record_search::runtime_table_record_from_entity_ref_projected(
                                        entity, &select_cols,
                                    )
                                })
                                .or_else(|| {
                                    runtime_table_record_from_entity_projected(
                                        entity.clone(),
                                        &select_cols,
                                    )
                                })
                            } else {
                                super::super::record_search::runtime_table_record_from_entity_ref_projected(
                                    entity,
                                    &select_cols,
                                )
                                .or_else(|| {
                                    runtime_table_record_from_entity_projected(
                                        entity.clone(),
                                        &select_cols,
                                    )
                                })
                            }
                        } else {
                            runtime_table_record_from_entity(entity.clone())
                        };
                        if let Some(record) = record {
                            records.push(record);
                        }
                    } else {
                        rejected += 1;
                    }
                    Ok(true)
                })?;
                super::super::record_search::record_document_scan(
                    db,
                    table_name,
                    records.len(),
                    rejected,
                );
                cluster_scatter_read_mark_enforced(table_name);
                return Ok(records);
            }

        // ── DEFAULT: Full scan with LIMIT pushdown ──
        // Fallback predicates run above the source, so a scan cap may
        // only count raw rows for an unfiltered query.
        let scan_cap = if effective_filter.is_none() {
            reddb_engine::query::runtime::table_plan::table_scan_cap(context.query)
        } else {
            None
        };
        if cluster_scatter_read_scoped(context.query.table.as_str()) {
            return scan_cluster_scatter_owned_records(
                db,
                context.query.table.as_str(),
                0,
                scan_cap.unwrap_or(usize::MAX),
            );
        }
        scan_runtime_table_source_records_limited(db, context.query.table.as_str(), scan_cap)
    }
    fn try_filter_lookup(&self) -> RedDBResult<Option<Vec<UnifiedRecord>>> {
        if self.ordered.is_some() || self.context.candidate_ids.is_some() {
            return Ok(None); // the filter must recheck every calendar candidate
        }
        let db = self.db;
        let context = self.context;
        let effective_filter = super::bound_table_filter(db, context.query);
        let effective_projections = effective_table_projections(context.query);
        let uses_document_projection =
            runtime_projections_use_document_path(&effective_projections, context.query);
        // ── FAST PATH: Direct entity_id lookup ──
        if !projections_require_runtime_projection(&effective_projections)
            && !uses_document_projection
        {
            if let Some(entity_id) = extract_point_entity_id(&effective_filter) {
                let entity = resolve_table_row_by_logical_id(
                    db,
                    &context.query.table,
                    EntityId::new(entity_id),
                )?;
                if let Some(entity) = entity {
                    let fallback_schema = db
                        .store()
                        .get_collection(&context.query.table)
                        .and_then(|m| m.column_schema());
                    if !cluster_scatter_read_accepts(
                        &context.query.table,
                        &entity,
                        fallback_schema.as_deref().map(Vec::as_slice),
                    ) {
                        cluster_scatter_read_mark_enforced(&context.query.table);
                        return Ok(Some(Vec::new()));
                    }
                    let entity = crate::runtime::masking::mask_entity_owned(
                        &context.query.table,
                        entity,
                        fallback_schema.as_deref().map(Vec::as_slice),
                    );
                    cluster_scatter_read_mark_enforced(&context.query.table);
                    return Ok(Some(
                        super::super::record_search::runtime_table_record_lean_in_collection(
                            entity,
                            &context.query.table,
                        )
                        .into_iter()
                        .collect(),
                    ));
                }
                cluster_scatter_read_mark_enforced(&context.query.table);
                return Ok(Some(Vec::new()));
            }
        }

        Ok(None)
    }
    fn filter_records(
        &self,
        records: Vec<UnifiedRecord>,
        document_gate: bool,
    ) -> RedDBResult<Vec<UnifiedRecord>> {
        if matches!(&self.ordered, Some(OrderedInput::Filtered(_))) {
            return Ok(records);
        }
        let db = self.db;
        let context = self.context;
        let Some(filter) = super::bound_table_filter(db, context.query) else {
            return Ok(records);
        };
        let reads_metadata = super::helpers::filters_metadata(&filter, context.table_name);
        filter_records_result(records, |record| {
            let complete = match reads_metadata {
                true => super::helpers::with_vector_metadata(db, record, context.table_name)?,
                false => Some(std::borrow::Cow::Borrowed(record)),
            };
            let Some(record) = complete.as_deref() else {
                return Ok(false);
            };
            // Preserve the document capability/root gate for JSON-column tenant paths.
            // A vector whose metadata was looked up has what the filter reads.
            let vector = matches!(complete, Some(std::borrow::Cow::Owned(_)));
            if document_gate
                && !vector
                && !(runtime_record_has_document_capability(record)
                    || runtime_record_carries_filter_document_roots(record, &filter, context.query))
            {
                return Ok(false);
            }
            evaluate_runtime_filter_result_with_db(
                Some(db),
                record,
                &filter,
                Some(context.table_name),
                Some(context.table_alias),
            )
        })
    }
    fn sort_records(
        &self,
        node: &crate::storage::query::planner::CanonicalLogicalNode,
        records: &mut Vec<UnifiedRecord>,
    ) -> RedDBResult<()> {
        let db = self.db;
        let context = self.context;
        if !context.query.order_by.is_empty() {
            // Issue #769 — cap the materialized sort buffer.
            crate::runtime::materialization_limit::guard(db, "sort", records.len())?;
            // #1982 — materialize computed SELECT aliases referenced by
            // ORDER BY before sorting, so the sort finds the column instead
            // of resolving it to None and leaving rows unordered.
            let effective_projections = effective_table_projections(context.query);
            let resolved_order_by = resolve_order_by_projection_aliases(
                &context.query.order_by,
                &effective_projections,
                context.table_name,
                context.table_alias,
            );
            let document_projection = node.operator == "document_sort"
                || runtime_projections_use_document_path(&effective_projections, context.query);
            let entity_projection = node.operator == "entity_sort";
            materialize_order_by_computed_keys(
                db,
                records,
                &resolved_order_by,
                &effective_projections,
                context.table_name,
                context.table_alias,
                document_projection,
                entity_projection,
            );
            let order_references_window = effective_projections.iter().any(|p| {
                matches!(p, Projection::Window { .. })
                    && resolved_order_by.iter().any(|c| {
                        c.expr.is_none()
                            && matches!(
                                &c.field,
                                FieldRef::TableColumn { table, column }
                                    if table.is_empty() && column == &projection_name(p)
                            )
                    })
            });
            if order_references_window {
                crate::runtime::window_phase::apply(
                    Some(db),
                    records,
                    &effective_projections,
                    Some(context.table_name),
                    Some(context.table_alias),
                )?;
                self.window_applied.set(true);
            }
            super::super::join_filter::try_sort_or_top_k_records_with_db(
                Some(db),
                records,
                &resolved_order_by,
                context.query.offset,
                context.query.limit,
                Some(context.table_name),
                Some(context.table_alias),
            )?;
        } else if node.operator == "entity_sort" {
            records.sort_by(compare_runtime_ranked_records);
        }
        Ok(())
    }
    fn rank_records(&self, records: &mut Vec<UnifiedRecord>) {
        records.sort_by(compare_runtime_ranked_records);
    }
    fn project_records(
        &self,
        node: &crate::storage::query::planner::CanonicalLogicalNode,
        mut records: Vec<UnifiedRecord>,
    ) -> RedDBResult<Vec<UnifiedRecord>> {
        let db = self.db;
        let context = self.context;
        let document_projection = node.operator == "document_projection";
        let entity_projection = node.operator == "entity_projection";
        let effective_projections = effective_table_projections(context.query);
        // Issue #590 slice 7b — apply the window phase (ROW_NUMBER,
        // RANK, DENSE_RANK, LAG, LEAD) between filter/sort and the
        // final per-row projection. The window phase materialises a
        // virtual column on each record under the projection's
        // alias; the `Projection::Window` arm in
        // `project_runtime_record_with_db` then reads that column
        // back like any other field.
        if !self.window_applied.get() {
            crate::runtime::window_phase::apply(
                Some(db),
                &mut records,
                &effective_projections,
                Some(context.table_name),
                Some(context.table_alias),
            )?;
        }
        records
            .iter()
            .map(|record| {
                project_runtime_record_with_db(
                    Some(db),
                    record,
                    &effective_projections,
                    Some(context.table_name),
                    Some(context.table_alias),
                    document_projection,
                    entity_projection,
                )
            })
            .collect()
    }
    fn query_error(&self, message: String) -> RedDBError {
        RedDBError::Query(message)
    }
}

/// Does `record` carry the root column of every document path the
/// filter traverses? Used to relax the `document_path_filter`
/// capability gate for dotted tenant/JSON-column predicates on plain
/// tables (#638): `meta.tenant` resolves against the row's real `meta`
/// column, so the row should be evaluated even without a "document"
/// capability. Returns `false` when the filter references no resolvable
/// dotted root (e.g. a foreign-table qualifier with no dotted path), so
/// genuine non-document rows in a document collection stay gated.
fn runtime_record_carries_filter_document_roots(
    record: &UnifiedRecord,
    filter: &Filter,
    query: &TableQuery,
) -> bool {
    let mut roots: Vec<Option<String>> = Vec::new();
    collect_filter_document_path_roots(filter, query, &mut roots);
    !roots.is_empty()
        && roots.iter().all(|root| {
            root.as_ref()
                .is_some_and(|root| record.get(root.as_str()).is_some())
        })
}

/// Collect, for each document-path field the filter references, the
/// root column its path traverses (`meta` for `meta.tenant`). A
/// document-path field with no dotted root (a bare foreign-table
/// qualifier) contributes `None` so the caller treats it as
/// unresolvable. Mirrors the shape of `runtime_filter_uses_document_path`.
fn collect_filter_document_path_roots(
    filter: &Filter,
    query: &TableQuery,
    out: &mut Vec<Option<String>>,
) {
    match filter {
        Filter::Compare { field, .. }
        | Filter::IsNull(field)
        | Filter::IsNotNull(field)
        | Filter::In { field, .. }
        | Filter::Between { field, .. }
        | Filter::Like { field, .. }
        | Filter::StartsWith { field, .. }
        | Filter::EndsWith { field, .. }
        | Filter::Contains { field, .. } => {
            push_field_document_path_root(field, query, out);
        }
        Filter::CompareFields { left, right, .. } => {
            push_field_document_path_root(left, query, out);
            push_field_document_path_root(right, query, out);
        }
        Filter::CompareExpr { lhs, rhs, .. } => {
            collect_expr_document_path_roots(lhs, query, out);
            collect_expr_document_path_roots(rhs, query, out);
        }
        Filter::And(left, right) | Filter::Or(left, right) => {
            collect_filter_document_path_roots(left, query, out);
            collect_filter_document_path_roots(right, query, out);
        }
        Filter::Not(inner) => collect_filter_document_path_roots(inner, query, out),
    }
}

fn collect_expr_document_path_roots(
    expr: &reddb_rql::ast::Expr,
    query: &TableQuery,
    out: &mut Vec<Option<String>>,
) {
    use reddb_rql::ast::Expr;
    match expr {
        Expr::Literal { .. } | Expr::Parameter { .. } => {}
        Expr::Column { field, .. } => push_field_document_path_root(field, query, out),
        Expr::BinaryOp { lhs, rhs, .. } => {
            collect_expr_document_path_roots(lhs, query, out);
            collect_expr_document_path_roots(rhs, query, out);
        }
        Expr::UnaryOp { operand, .. } => collect_expr_document_path_roots(operand, query, out),
        Expr::Cast { inner, .. } => collect_expr_document_path_roots(inner, query, out),
        Expr::FunctionCall { args, .. } => {
            for arg in args {
                collect_expr_document_path_roots(arg, query, out);
            }
        }
        Expr::Case {
            branches, else_, ..
        } => {
            for (cond, val) in branches {
                collect_expr_document_path_roots(cond, query, out);
                collect_expr_document_path_roots(val, query, out);
            }
            if let Some(e) = else_ {
                collect_expr_document_path_roots(e, query, out);
            }
        }
        Expr::IsNull { operand, .. } => collect_expr_document_path_roots(operand, query, out),
        Expr::InList { target, values, .. } => {
            collect_expr_document_path_roots(target, query, out);
            for v in values {
                collect_expr_document_path_roots(v, query, out);
            }
        }
        Expr::Between {
            target, low, high, ..
        } => {
            collect_expr_document_path_roots(target, query, out);
            collect_expr_document_path_roots(low, query, out);
            collect_expr_document_path_roots(high, query, out);
        }
        // Opaque shapes can't be proven to traverse a known root —
        // contribute an unresolvable marker so the gate stays strict.
        Expr::Subquery { .. } | Expr::WindowFunctionCall { .. } => out.push(None),
    }
}

pub(super) fn runtime_projections_use_document_path(
    projections: &[Projection],
    query: &TableQuery,
) -> bool {
    projections
        .iter()
        .any(|projection| runtime_projection_uses_document_path(projection, query))
}

fn runtime_projection_uses_document_path(projection: &Projection, query: &TableQuery) -> bool {
    match projection {
        Projection::Column(name) | Projection::Alias(name, _) => {
            name.split_once('.').is_some_and(|(head, tail)| {
                tail.contains('.')
                    || (head != query.table.as_str() && query.alias.as_deref() != Some(head))
            })
        }
        Projection::Field(field, _) => runtime_field_ref_uses_document_path(field, query),
        Projection::Expression(filter, _) => runtime_filter_uses_document_path(filter, query),
        Projection::Function(_, _) | Projection::All | Projection::Window { .. } => false,
    }
}

/// Push the resolvable document-path root for `field`, if it is one.
/// A dotted column (`meta.tenant`) yields `Some("meta")`. A bare
/// foreign-table qualifier (document-path by virtue of the qualifier,
/// not a dotted name) yields `None` — unresolvable for presence checks.
/// Flat same-table columns are not document paths and contribute nothing.
fn push_field_document_path_root(
    field: &FieldRef,
    query: &TableQuery,
    out: &mut Vec<Option<String>>,
) {
    if !runtime_field_ref_uses_document_path(field, query) {
        return;
    }
    match field {
        FieldRef::TableColumn { column, .. } => match column.split_once('.') {
            Some((root, _)) => out.push(Some(root.to_string())),
            None => out.push(None),
        },
        _ => out.push(None),
    }
}

fn runtime_filter_uses_document_path(filter: &Filter, query: &TableQuery) -> bool {
    match filter {
        Filter::Compare { field, .. }
        | Filter::IsNull(field)
        | Filter::IsNotNull(field)
        | Filter::In { field, .. }
        | Filter::Between { field, .. }
        | Filter::Like { field, .. }
        | Filter::StartsWith { field, .. }
        | Filter::EndsWith { field, .. }
        | Filter::Contains { field, .. } => runtime_field_ref_uses_document_path(field, query),
        Filter::CompareFields { left, right, .. } => {
            runtime_field_ref_uses_document_path(left, query)
                || runtime_field_ref_uses_document_path(right, query)
        }
        // Mirror the planner's `filter_uses_document_path`: only route
        // a CompareExpr to the document-path path when an operand
        // actually traverses a document path. Flat predicates such as
        // the tenant-iso policy `col = CURRENT_TENANT()` stay on the
        // regular filter path.
        Filter::CompareExpr { lhs, rhs, .. } => {
            runtime_expr_uses_document_path(lhs, query)
                || runtime_expr_uses_document_path(rhs, query)
        }
        Filter::And(left, right) | Filter::Or(left, right) => {
            runtime_filter_uses_document_path(left, query)
                || runtime_filter_uses_document_path(right, query)
        }
        Filter::Not(inner) => runtime_filter_uses_document_path(inner, query),
    }
}

/// Runtime twin of the planner's `expr_uses_document_path` — must stay
/// in sync so FAST PATH 2 gating agrees with the operator the planner
/// chose. See `planner::logical_helpers::expr_uses_document_path`.
fn runtime_expr_uses_document_path(expr: &reddb_rql::ast::Expr, query: &TableQuery) -> bool {
    use reddb_rql::ast::Expr;
    match expr {
        Expr::Literal { .. } | Expr::Parameter { .. } => false,
        Expr::Column { field, .. } => runtime_field_ref_uses_document_path(field, query),
        Expr::BinaryOp { lhs, rhs, .. } => {
            runtime_expr_uses_document_path(lhs, query)
                || runtime_expr_uses_document_path(rhs, query)
        }
        Expr::UnaryOp { operand, .. } => runtime_expr_uses_document_path(operand, query),
        Expr::Cast { inner, .. } => runtime_expr_uses_document_path(inner, query),
        Expr::FunctionCall { args, .. } => args
            .iter()
            .any(|a| runtime_expr_uses_document_path(a, query)),
        Expr::Case {
            branches, else_, ..
        } => {
            branches.iter().any(|(cond, val)| {
                runtime_expr_uses_document_path(cond, query)
                    || runtime_expr_uses_document_path(val, query)
            }) || else_
                .as_ref()
                .is_some_and(|e| runtime_expr_uses_document_path(e, query))
        }
        Expr::IsNull { operand, .. } => runtime_expr_uses_document_path(operand, query),
        Expr::InList { target, values, .. } => {
            runtime_expr_uses_document_path(target, query)
                || values
                    .iter()
                    .any(|v| runtime_expr_uses_document_path(v, query))
        }
        Expr::Between {
            target, low, high, ..
        } => {
            runtime_expr_uses_document_path(target, query)
                || runtime_expr_uses_document_path(low, query)
                || runtime_expr_uses_document_path(high, query)
        }
        Expr::Subquery { .. } | Expr::WindowFunctionCall { .. } => true,
    }
}

fn runtime_field_ref_uses_document_path(field: &FieldRef, query: &TableQuery) -> bool {
    match field {
        FieldRef::TableColumn { table, column } => {
            column.contains('.')
                || (!table.is_empty()
                    && table != &query.table
                    && query.alias.as_deref() != Some(table.as_str()))
        }
        _ => false,
    }
}

fn global_attribute_scan_shape(query: &TableQuery, projections: &[Projection]) -> bool {
    is_universal_query_source(&query.table)
        && query.group_by.is_empty()
        && query.group_by_exprs.is_empty()
        && query.having.is_none()
        && query.having_expr.is_none()
        && query.expand.is_none()
        && !projections.iter().any(|p| {
            matches!(
                p,
                Projection::Function(_, _) | Projection::Expression(_, _) | Projection::Window { .. }
            ) || matches!(p, Projection::Column(column) | Projection::Alias(column, _) if column.starts_with("LIT:"))
        })
}

fn universal_candidate_collections_for_filter(
    db: &RedDB,
    query: &TableQuery,
    filter: &Filter,
) -> Option<Vec<String>> {
    let mut fields = Vec::new();
    if !visit_universal_filter_field_roots(filter, query, &mut |root| fields.push(root.to_owned()))
        || fields.is_empty()
    {
        return None;
    }
    fields.sort();
    fields.dedup();

    Some(
        db.store()
            .list_collections()
            .into_iter()
            .filter(|collection| universal_collection_may_have_fields(db, collection, &fields))
            .collect(),
    )
}

fn visit_universal_filter_field_roots(
    filter: &Filter,
    query: &TableQuery,
    visit: &mut impl FnMut(&str),
) -> bool {
    match filter {
        Filter::Compare { field, .. }
        | Filter::IsNull(field)
        | Filter::IsNotNull(field)
        | Filter::In { field, .. }
        | Filter::Between { field, .. }
        | Filter::Like { field, .. }
        | Filter::StartsWith { field, .. }
        | Filter::EndsWith { field, .. }
        | Filter::Contains { field, .. } => visit_universal_filter_field_root(field, query, visit),
        Filter::CompareFields { left, right, .. } => {
            visit_universal_filter_field_root(left, query, visit)
                && visit_universal_filter_field_root(right, query, visit)
        }
        Filter::And(left, right) => {
            visit_universal_filter_field_roots(left, query, visit)
                && visit_universal_filter_field_roots(right, query, visit)
        }
        // OR/NOT and expression filters can be soundly executed by the
        // existing universal plan. Keep them there until we have a candidate
        // algebra that can prove union/complement collection sets.
        Filter::Or(_, _) | Filter::Not(_) | Filter::CompareExpr { .. } => false,
    }
}

fn visit_universal_filter_field_root(
    field: &FieldRef,
    query: &TableQuery,
    visit: &mut impl FnMut(&str),
) -> bool {
    let FieldRef::TableColumn { table, column } = field else {
        return false;
    };
    if !table.is_empty()
        && !is_universal_query_source(table)
        && query.alias.as_deref() != Some(table.as_str())
    {
        return false;
    }
    let root = column
        .split_once('.')
        .map_or(column.as_str(), |(root, _)| root);
    if is_universal_runtime_field(root) {
        return false;
    }
    visit(root);
    true
}

fn is_universal_runtime_field(field: &str) -> bool {
    matches!(
        field,
        "rid"
            | "row_id"
            | "entity_id"
            | "rcollection"
            | "collection"
            | "red_collection"
            | "rkind"
            | "kind"
            | "red_kind"
            | "rtenant"
            | "tenant"
            | "rcreated_at"
            | "created_at"
            | "rupdated_at"
            | "updated_at"
            | "red_entity_type"
            | "red_capabilities"
            | "red_sequence_id"
    )
}

fn universal_collection_may_have_fields(db: &RedDB, collection: &str, fields: &[String]) -> bool {
    use crate::catalog::{CollectionModel, SchemaMode};

    // Only a closed table schema can prove absence. Resident entities miss
    // paged rows, and their raw fields need not include every field exposed
    // by the document, graph, or time-series record conversion.
    let Some(contract) = db.collection_contract_arc(collection) else {
        return true;
    };
    // ALTER TABLE increments the contract version. Switching to STRICT
    // prevents new custom fields but preserves existing ones, so only the
    // original strict CREATE TABLE contract proves a closed schema.
    if contract.declared_model != CollectionModel::TABLE
        || contract.schema_mode != SchemaMode::Strict
        || !matches!(contract.origin, crate::physical::ContractOrigin::Explicit)
        || contract.version != 1
        || contract.declared_columns.is_empty()
    {
        return true;
    }

    fields.iter().all(|field| {
        contract
            .declared_columns
            .iter()
            .any(|column| column.name.eq_ignore_ascii_case(field))
    })
}

#[cfg(test)]
mod tests {
    use crate::runtime::mvcc::{clear_current_connection_id, set_current_connection_id};
    use crate::storage::unified::EntityId;
    use crate::{RedDBOptions, RedDBRuntime};
    use reddb_rql::ast::{CompareOp, FieldRef, Filter, QueryExpr};
    use reddb_types::Value;

    fn rt() -> RedDBRuntime {
        RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("in-memory runtime")
    }

    #[test]
    fn document_index_hint_preserves_candidates_without_expanding_rows() {
        use crate::storage::query::planner::QueryPlanner;
        let parsed =
            reddb_rql::modes::parse_multi("SELECT body.name AS name FROM docs WHERE body.n = 10")
                .expect("document query");
        let QueryExpr::Table(mut query) = QueryPlanner::new().plan(parsed).optimized else {
            panic!("expected a table query");
        };
        let projections = super::effective_table_projections(&query);
        assert!(query
            .expand
            .as_ref()
            .is_some_and(|e| e.index_hint.is_some()));
        for (graph, cross_refs) in [(false, false), (true, false), (false, true)] {
            let expand = query.expand.as_mut().expect("optimizer hint");
            expand.graph = graph;
            expand.cross_refs = cross_refs;
            assert_eq!(
                super::document_projection_allows_candidates(&query, &projections),
                !graph && !cross_refs
            );
        }
    }

    #[test]
    fn filtered_pagination_applies_the_window_after_sorting() {
        let runtime = rt();
        exec(
            &runtime,
            "CREATE TABLE page_items (item_no INTEGER, category TEXT, sort_rank INTEGER)",
        );
        exec(
            &runtime,
            "INSERT INTO page_items (item_no, category, sort_rank) VALUES
                (4, 'books', 2), (3, 'music', 9), (1, 'books', 3),
                (6, 'books', 1), (5, 'books', 2), (2, 'books', 3)",
        );
        let run = |sql: &str, params: &[Value], expected: &[i64]| {
            let result = runtime.execute_query_with_params(sql, params).unwrap();
            let actual = result
                .result
                .records
                .iter()
                .map(|row| row.get("item_no").cloned().unwrap())
                .collect::<Vec<_>>();
            assert_eq!(
                actual,
                expected
                    .iter()
                    .copied()
                    .map(Value::Integer)
                    .collect::<Vec<_>>(),
                "{sql}",
            );
        };

        let books = [Value::text("books")];
        for indexed in [false, true] {
            if indexed {
                exec(
                    &runtime,
                    "CREATE INDEX page_category ON page_items (category) USING HASH",
                );
            }
            let ordered = "SELECT item_no FROM page_items WHERE category = $1
                           ORDER BY sort_rank DESC, item_no";
            for (window, expected) in [
                ("LIMIT 2", &[1, 2][..]),
                ("LIMIT 2 OFFSET 2", &[4, 5][..]),
                ("LIMIT 2 OFFSET 4", &[6][..]),
                ("LIMIT 2 OFFSET 5", &[][..]),
                ("LIMIT 0 OFFSET 2", &[][..]),
                ("OFFSET 4", &[6][..]),
            ] {
                run(&format!("{ordered} {window}"), &books, expected);
            }
            run(
                "SELECT item_no FROM page_items WHERE category = $1
                 AND (sort_rank < $2 OR (sort_rank = $2 AND item_no > $3))
                 ORDER BY sort_rank DESC, item_no LIMIT 2",
                &[Value::text("books"), Value::Integer(3), Value::Integer(1)],
                &[2, 4],
            );
            run(
                "SELECT item_no FROM page_items WHERE category = $1
                 ORDER BY sort_rank * -1, item_no LIMIT 2 OFFSET 2",
                &books,
                &[4, 5],
            );
        }
        let bounds = [Value::Integer(2), Value::Integer(3)];
        for range in ["$1 AND $2", "? AND ?"] {
            run(
                &format!(
                    "SELECT item_no FROM page_items WHERE sort_rank BETWEEN {range}
                          ORDER BY item_no LIMIT 2 OFFSET 1"
                ),
                &bounds,
                &[2, 4],
            );
        }
        run(
            "SELECT item_no FROM page_items WHERE sort_rank BETWEEN -1 AND $1
             AND category = $2 ORDER BY item_no",
            &[Value::Integer(2), Value::text("books")],
            &[4, 5, 6],
        );
    }

    #[test]
    fn point_lookup_honors_empty_pagination_windows() {
        let runtime = rt();
        exec(&runtime, "CREATE TABLE page_point (item_no INTEGER)");
        exec(&runtime, "INSERT INTO page_point (item_no) VALUES (10)");
        let row = runtime
            .execute_query("SELECT entity_id AS eid FROM page_point")
            .unwrap();
        let eid = row.result.records[0].get("eid").unwrap();
        for (window, count) in [
            ("LIMIT 1 OFFSET 0", 1),
            ("LIMIT 1 OFFSET 1", 0),
            ("LIMIT 0", 0),
        ] {
            let result = runtime
                .execute_query_with_params(
                    &format!("SELECT * FROM page_point WHERE entity_id = $1 {window}"),
                    std::slice::from_ref(eid),
                )
                .unwrap();
            assert_eq!(result.result.records.len(), count, "{window}");
        }
    }

    #[test]
    fn filtered_top_k_materializes_only_the_requested_window() {
        let runtime = rt();
        exec(&runtime, "CREATE TABLE fares (id INT, city TEXT, fare INT)");
        let rows = (1..=128)
            .map(|id| {
                let city = if id % 2 == 0 { "Paris" } else { "Rome" };
                let fare = if id % 7 == 0 {
                    "NULL".to_string()
                } else {
                    (id % 5).to_string()
                };
                format!("({id}, '{city}', {fare})")
            })
            .collect::<Vec<_>>()
            .join(",");
        exec(
            &runtime,
            &format!("INSERT INTO fares (id, city, fare) VALUES {rows}"),
        );
        let queries = [
            "SELECT id FROM fares WHERE city = $1 ORDER BY id DESC",
            "SELECT id FROM fares WHERE city = $1 ORDER BY fare DESC NULLS LAST",
            "SELECT id FROM fares WHERE city = $1 ORDER BY fare ASC NULLS FIRST, id DESC",
            "SELECT id, fare AS cost FROM fares WHERE city = $1 ORDER BY cost DESC, id",
        ];
        let ids = |sql: &str| {
            runtime
                .execute_query_with_params(sql, &[Value::text("Paris")])
                .expect("ordered fares")
                .result
                .records
                .into_iter()
                .map(|row| row.get("id").cloned().expect("fare id"))
                .collect::<Vec<_>>()
        };
        let sorted = queries.map(ids);
        exec(
            &runtime,
            "SET CONFIG stream.executor.max_materialized_rows = 10",
        );
        for (sql, expected) in queries.iter().zip(sorted) {
            assert_eq!(expected.len(), 64);
            assert_eq!(ids(&format!("{sql} LIMIT 10")), expected[..10], "{sql}");
            assert_eq!(
                ids(&format!("{sql} LIMIT 7 OFFSET 3")),
                expected[3..10],
                "{sql}"
            );
        }
        let error = runtime
            .execute_query_with_params(
                &format!("{} LIMIT 10 OFFSET 1", queries[0]),
                &[Value::text("Paris")],
            )
            .expect_err("retaining eleven rows must exceed the ten-row guard");
        assert!(
            matches!(
                error,
                crate::RedDBError::MaterializationLimitExceeded {
                    executor: "sort",
                    limit: 10,
                    ..
                }
            ),
            "{error:?}"
        );
    }

    #[test]
    fn filtered_and_computed_top_k_match_the_full_ordered_result() {
        let runtime = rt();
        exec(
            &runtime,
            "CREATE TABLE ordered_candidates (id INTEGER, cohort INTEGER)",
        );
        for id in 0..96 {
            let cohort = if id % 7 == 0 {
                "NULL".to_string()
            } else {
                (id % 5).to_string()
            };
            exec(
                &runtime,
                &format!("INSERT INTO ordered_candidates (id, cohort) VALUES ({id}, {cohort})"),
            );
        }
        for sql in [
            "SELECT id, cohort FROM ordered_candidates WHERE cohort >= 0 ORDER BY cohort, id DESC",
            "SELECT id * 2 AS score, cohort FROM ordered_candidates WHERE id >= 0 ORDER BY score DESC, cohort",
            "SELECT id, cohort FROM ordered_candidates WHERE id >= 0 ORDER BY cohort DESC NULLS LAST, id",
        ] {
            let values = |result: crate::storage::query::unified::UnifiedResult| {
                result.records.iter().map(|row| (
                    row.get("id").cloned(), row.get("score").cloned(), row.get("cohort").cloned()
                )).collect::<Vec<_>>()
            };
            let expected = values(runtime.execute_query(sql).expect("full sort").result);
            for (limit, offset) in [(0, 0), (1, 0), (5, 3), (5, 200), (100, 3)] {
                let query = format!("{sql} LIMIT {limit} OFFSET {offset}");
                let actual = values(runtime.execute_query(&query).expect("top K").result);
                assert_eq!(actual, expected.iter().skip(offset).take(limit).cloned().collect::<Vec<_>>(), "{query}");
            }
        }
    }

    #[test]
    fn cold_published_table_reads_match_resident_sql_results() {
        use crate::storage::engine::BTree;
        use reddb_engine::storage::collection_read::PagedCollection;
        use std::collections::BTreeMap;
        use std::sync::Arc;
        let directory = tempfile::tempdir().expect("SQL fixture");
        let options = RedDBOptions::persistent(directory.path().join("cold-sql.rdb"))
            .with_memory_budget(128 * 1024 * 1024)
            .with_storage_profile(
                crate::storage::profile::StorageDeployPreset::PrimaryReplicaDev.selection(),
            )
            .expect("profile");
        let runtime = RedDBRuntime::with_options(options).expect("paged runtime");
        exec(
            &runtime,
            "CREATE TABLE cold_rows (id INTEGER, cohort INTEGER, payload TEXT)",
        );
        let fields = vec![
            "id".to_string(),
            "cohort".to_string(),
            "payload".to_string(),
        ];
        runtime
            .db()
            .store()
            .bulk_insert(
                "cold_rows",
                (1..=4096)
                    .map(|id| {
                        let values = vec![
                            Value::Integer(id),
                            Value::Integer(1),
                            Value::text(if id == 4096 {
                                "x".repeat(32 * 1024)
                            } else {
                                "preserved".to_string()
                            }),
                        ];
                        let mut entity = crate::storage::UnifiedEntity::table_row(
                            EntityId::new(0),
                            "cold_rows",
                            0,
                            vec![],
                        );
                        entity.data = crate::storage::EntityData::Row(
                            crate::storage::unified::entity::RowData::with_names(
                                values,
                                fields.clone(),
                            ),
                        );
                        entity
                    })
                    .collect(),
            )
            .expect("bulk SQL fixture");
        exec(
            &runtime,
            "CREATE INDEX cold_rows_id ON cold_rows (id) USING HASH",
        );
        let queries = [
            "SELECT id FROM cold_rows ORDER BY id",
            "SELECT id FROM cold_rows WHERE cohort >= 0 ORDER BY id",
            "SELECT id FROM cold_rows WHERE id = 5",
            "SELECT COUNT(*) AS n FROM cold_rows",
        ];
        let observe = |sql: &str| {
            runtime.invalidate_result_cache();
            runtime
                .execute_query(sql)
                .expect("SQL read")
                .result
                .records
                .iter()
                .map(|row| {
                    row.iter_fields()
                        .map(|(key, value)| (key.to_string(), value.clone()))
                        .collect::<BTreeMap<_, _>>()
                })
                .collect::<Vec<_>>()
        };
        let expected: Vec<_> = queries.iter().map(|sql| observe(sql)).collect();
        assert_eq!(
            expected.iter().map(Vec::len).collect::<Vec<_>>(),
            vec![4096, 4096, 1, 1]
        );
        let store = runtime.db().store();
        store.persist().expect("durable base");
        let manager = store.get_collection("cold_rows").expect("rows");
        let root = store
            .collection_root_page("cold_rows")
            .expect("published root");
        let tree = Arc::new(BTree::with_root(
            Arc::clone(store.pager().expect("pager")),
            root,
        ));
        // Install the real storage read seam without enabling the unfinished
        // runtime profile or changing any managed deployment configuration.
        manager.install_backing(
            Arc::new(PagedCollection::new(tree)),
            root,
            store.format_version(),
            128 * 1024,
            manager.count() as u64,
        );
        let mut mismatches = Vec::new();
        for (sql, expected) in queries.iter().zip(&expected) {
            let actual = observe(sql);
            if &actual != expected {
                mismatches.push(format!(
                    "{sql}: expected {} rows, got {}; expected prefix {:?}, actual prefix {:?}",
                    expected.len(),
                    actual.len(),
                    expected.iter().take(3).collect::<Vec<_>>(),
                    actual.iter().take(3).collect::<Vec<_>>()
                ));
            }
        }
        assert!(
            mismatches.is_empty(),
            "cold SQL paths differ: {mismatches:#?}"
        );
        let wide = "SELECT id, payload FROM cold_rows WHERE cohort >= 0 ORDER BY id";
        assert_eq!(observe(wide).len(), 4096);
        let (base, _) = manager.current_backing_overlay().expect("cold generation");
        manager.install_backing(
            base,
            root,
            store.format_version(),
            4096,
            manager.count() as u64,
        );
        // The last row's 32 KiB payload is compressed on disk. A narrow read
        // can skip it, but a query requesting it must fail without a prefix.
        assert!(observe(queries[1]) == expected[1], "narrow read lost rows");
        runtime.invalidate_result_cache();
        let error = runtime
            .execute_query(wide)
            .expect_err("a late disk decode error must not publish the successful prefix");
        assert!(error.to_string().contains("read memory limit"), "{error}");
    }

    #[test]
    fn filtered_aliases_keep_implicit_and_quoted_predicate_inputs() {
        let runtime = rt();
        for sql in [
            r#"CREATE TABLE evolving (seq INTEGER, "kind" TEXT)"#,
            "INSERT INTO evolving (seq, kind) VALUES (1, 'zeta'), (2, 'alpha')",
            "ALTER TABLE evolving ADD COLUMN red_kind TEXT",
            r#"CREATE TABLE named_star (id INTEGER, "*" INTEGER)"#,
            r#"INSERT INTO named_star (id, "*") VALUES (1, 7), (2, 8)"#,
            r#"CREATE TABLE typed_items (id INTEGER, "metadata" TEXT, red_entity_type TEXT)"#,
            "INSERT INTO typed_items (id, metadata, red_entity_type) VALUES (1, NULL, 'vector'), (2, NULL, 'table')",
            "CREATE TABLE invoices (seq INTEGER, score INTEGER, segment INTEGER, note TEXT)",
            "INSERT INTO invoices (seq, score, segment, note) VALUES (1, 9, 2, 'A'), (2, 6, 1, 'B'), (3, 5, 2, 'C'), (4, 8, 2, 'D')",
        ] {
            exec(&runtime, sql);
        }
        for (sql, expected) in [
            ("SELECT seq AS n FROM evolving WHERE seq > 0 ORDER BY red_kind LIMIT 1", 2),
            ("SELECT e.seq AS n FROM evolving AS e WHERE e.seq > 0 ORDER BY e.red_kind LIMIT 1", 2),
            (r#"SELECT id AS n FROM named_star WHERE "*" = 7"#, 1),
            ("SELECT id AS n FROM typed_items WHERE metadata IS NULL ORDER BY id", 2),
            ("SELECT seq AS n FROM invoices WHERE segment = 2 ORDER BY score DESC LIMIT 1 OFFSET 1", 4),
            ("SELECT seq AS n FROM invoices WHERE segment = 2 ORDER BY n DESC LIMIT 1", 4),
        ] {
            let result = runtime.execute_query(sql).expect(sql);
            assert_eq!(result.result.records.len(), 1, "{sql}");
            let row = &result.result.records[0];
            assert_eq!(row.get("n"), Some(&Value::Integer(expected)), "{sql}");
            for hidden in ["*", "score", "segment", "note", "metadata", "red_entity_type"] {
                assert!(row.get(hidden).is_none(), "{sql}: {hidden}");
            }
        }
    }

    #[test]
    fn projected_filtered_scans_do_not_clone_unreturned_payloads() {
        use crate::storage::no_malloc_hot_paths::measure_allocations;
        use crate::storage::unified::entity::RowData;
        use crate::storage::{EntityData, UnifiedEntity};

        let observe = |payload_bytes, columnar| {
            let runtime = rt();
            exec(
                &runtime,
                "CREATE TABLE projected_scan (id INTEGER, cohort INTEGER, payload BLOB)",
            );
            let manager = runtime
                .db()
                .store()
                .get_collection("projected_scan")
                .expect("manager");
            let schema = std::sync::Arc::new(vec!["id".into(), "cohort".into(), "payload".into()]);
            for id in 1..=4096 {
                let mut entity = UnifiedEntity::table_row(
                    EntityId::new(1_000_000 + id),
                    "projected_scan",
                    id,
                    vec![],
                );
                let values = vec![
                    Value::Integer(id as i64),
                    Value::Integer(0),
                    Value::Blob(vec![7; payload_bytes]),
                ];
                let row = if columnar {
                    RowData {
                        columns: values,
                        named: None,
                        schema: Some(schema.clone()),
                    }
                } else {
                    RowData::with_names(values, schema.as_ref().clone())
                };
                entity.data = EntityData::Row(row);
                manager.insert(entity).expect("row");
            }
            // One growing segment keeps the allocation observation on this
            // thread while exercising the parallel-eligible query branch.
            assert_eq!(manager.stats().sealed_count, 0);
            let sql = "SELECT id FROM projected_scan WHERE cohort >= 0";
            runtime.execute_query(sql).expect("warm planner");
            runtime.invalidate_result_cache();
            let (result, allocations) = measure_allocations(|| runtime.execute_query(sql));
            let result = result.expect("projected scan");
            assert_eq!(result.result.records.len(), 4096);
            let ids: std::collections::BTreeSet<_> = result
                .result
                .records
                .iter()
                .map(|row| match row.get("id") {
                    Some(Value::Integer(id)) => *id,
                    other => panic!("integer id: {other:?}"),
                })
                .collect();
            assert_eq!(ids, (1..=4096).collect());
            let ordered = runtime.execute_query(
                "SELECT id FROM projected_scan WHERE cohort >= 0 ORDER BY id DESC LIMIT 2 OFFSET 1"
            ).expect("ordered projected scan");
            assert_eq!(ordered.result.records.len(), 2);
            assert_eq!(
                ordered.result.records[0].get("id"),
                Some(&Value::Integer(4095))
            );
            assert_eq!(
                ordered.result.records[1].get("id"),
                Some(&Value::Integer(4094))
            );
            let aliased = "SELECT cohort AS bucket FROM projected_scan WHERE id > 5 ORDER BY id DESC LIMIT 2 OFFSET 1";
            runtime.execute_query(aliased).expect("warm alias");
            runtime.invalidate_result_cache();
            let (answer, alias_cost) = measure_allocations(|| runtime.execute_query(aliased));
            let rows = answer.expect("aliased projection").result.records;
            assert_eq!(rows.len(), 2);
            for row in &rows {
                assert_eq!(row.get("bucket"), Some(&Value::Integer(0)));
                assert!(row.get("id").is_none() && row.get("payload").is_none());
            }
            let selected = runtime
                .execute_query("SELECT payload FROM projected_scan WHERE id = 4096")
                .expect("selected payload");
            assert_eq!(selected.result.records.len(), 1);
            assert_eq!(
                selected.result.records[0].get("payload"),
                Some(&Value::Blob(vec![7; payload_bytes]))
            );
            (allocations, alias_cost)
        };
        for columnar in [false, true] {
            let (baseline, alias_baseline) = observe(0, columnar);
            let (measured, alias_measured) = observe(8192, columnar);
            assert!(alias_measured.allocated_bytes <= alias_baseline.allocated_bytes + 1024 * 1024,
                "alias with hidden order key copied the payload: {alias_baseline:?} -> {alias_measured:?}");
            eprintln!(
                "projected scan allocation bytes (columnar={columnar}): {} -> {}",
                baseline.allocated_bytes, measured.allocated_bytes
            );
            assert!(measured.allocated_bytes <= baseline.allocated_bytes + 1024 * 1024,
                "unreturned payloads must not be cloned before projection: {baseline:?} -> {measured:?}");
        }
    }

    #[test]
    fn indexed_projections_do_not_clone_unreturned_payloads() {
        use crate::storage::no_malloc_hot_paths::measure_allocations;
        use crate::storage::unified::entity::RowData;
        use crate::storage::{EntityData, UnifiedEntity};

        let cases = [
            (
                "sorted",
                vec!["cohort USING BTREE"],
                "WHERE cohort >= 0 ORDER BY id DESC LIMIT 2 OFFSET 1",
            ),
            ("hash", vec!["cohort USING HASH"], "WHERE cohort = 0"),
            (
                "cross",
                vec!["cohort USING HASH", "id USING BTREE"],
                "WHERE cohort = 0 AND id >= 1",
            ),
            (
                "bitmap",
                vec!["cohort USING HASH", "bucket USING HASH"],
                "WHERE cohort = 0 AND bucket = 0",
            ),
        ];
        let mut regressions = Vec::new();
        for (name, indexes, predicate) in cases {
            for columnar in [false, true] {
                let observe = |payload_bytes| {
                    let runtime = rt();
                    exec(&runtime, "CREATE TABLE indexed_projection (id INTEGER, cohort INTEGER, bucket INTEGER, payload BLOB)");
                    let manager = runtime
                        .db()
                        .store()
                        .get_collection("indexed_projection")
                        .expect("manager");
                    let schema = std::sync::Arc::new(vec![
                        "id".into(),
                        "cohort".into(),
                        "bucket".into(),
                        "payload".into(),
                    ]);
                    for id in 1..=256 {
                        let mut entity = UnifiedEntity::table_row(
                            EntityId::new(1_000_000 + id),
                            "indexed_projection",
                            id,
                            vec![],
                        );
                        let values = vec![
                            Value::Integer(id as i64),
                            Value::Integer(0),
                            Value::Integer(0),
                            Value::Blob(vec![7; payload_bytes]),
                        ];
                        entity.data = EntityData::Row(if columnar {
                            RowData {
                                columns: values,
                                named: None,
                                schema: Some(schema.clone()),
                            }
                        } else {
                            RowData::with_names(values, schema.as_ref().clone())
                        });
                        manager.insert(entity).expect("row");
                    }
                    for (number, definition) in indexes.iter().enumerate() {
                        let (column, method) =
                            definition.split_once(" USING ").expect("index definition");
                        exec(&runtime, &format!("CREATE INDEX projection_{number} ON indexed_projection ({column}) USING {method}"));
                        assert!(runtime
                            .index_store_ref()
                            .find_index_for_column("indexed_projection", column)
                            .is_some());
                    }
                    let sql = format!("SELECT id FROM indexed_projection {predicate}");
                    runtime.execute_query(&sql).expect("warm planner");
                    runtime.invalidate_result_cache();
                    let (result, allocations) = measure_allocations(|| runtime.execute_query(&sql));
                    let result = result.expect("indexed projection");
                    let actual: Vec<_> = result
                        .result
                        .records
                        .iter()
                        .map(|row| {
                            assert!(row.get("payload").is_none());
                            match row.get("id") {
                                Some(Value::Integer(id)) => *id,
                                other => panic!("integer id: {other:?}"),
                            }
                        })
                        .collect();
                    if name == "sorted" {
                        assert_eq!(actual, vec![255, 254]);
                    } else {
                        assert_eq!(
                            actual
                                .into_iter()
                                .collect::<std::collections::BTreeSet<_>>(),
                            (1..=256).collect()
                        );
                    }
                    allocations
                };
                let baseline = observe(0);
                let measured = observe(16 * 1024);
                eprintln!(
                    "indexed {name} allocation bytes (columnar={columnar}): {} -> {}",
                    baseline.allocated_bytes, measured.allocated_bytes
                );
                if measured.allocated_bytes > baseline.allocated_bytes + 1024 * 1024 {
                    regressions.push(format!(
                        "{name}, columnar={columnar}: {baseline:?} -> {measured:?}"
                    ));
                }
            }
        }
        assert!(
            regressions.is_empty(),
            "unreturned indexed payloads were cloned: {regressions:#?}"
        );
    }

    #[test]
    fn indexed_candidates_preserve_order_windows_and_errors_across_segments() {
        use crate::storage::unified::entity::RowData;
        use crate::storage::{EntityData, UnifiedEntity};
        let runtime = rt();
        exec(
            &runtime,
            "CREATE TABLE index_window (id INTEGER, payload BLOB)",
        );
        let manager = runtime
            .db()
            .store()
            .get_collection("index_window")
            .expect("manager");
        for id in 1..=4 {
            let mut entity =
                UnifiedEntity::table_row(EntityId::new(1_000_000 + id), "index_window", id, vec![]);
            entity.data = EntityData::Row(RowData::with_names(
                vec![Value::Integer(id as i64), Value::Blob(vec![7; 8192])],
                vec!["id".into(), "payload".into()],
            ));
            manager.insert(entity).expect("row");
            if id == 2 {
                manager.force_seal().expect("sealed prefix");
            }
        }
        assert_eq!(manager.stats().sealed_count, 1);
        let candidates = [2, 4, 1, 3].map(|id| EntityId::new(1_000_000 + id));
        let columns = vec!["id".to_string()];
        let ids = |records: Vec<crate::storage::query::unified::UnifiedRecord>| {
            records
                .into_iter()
                .map(|record| record.get("id").cloned().expect("id"))
                .collect::<Vec<_>>()
        };
        let records = super::indexed_table_records(
            &runtime.db(),
            "index_window",
            &candidates,
            &columns,
            usize::MAX,
            |_| Ok(true),
        )
        .expect("all candidates")
        .expect("candidate set is valid");
        assert_eq!(ids(records), [2, 4, 1, 3].map(Value::Integer));
        let dangling = [EntityId::new(1_000_099)];
        assert!(
            super::indexed_table_records(
                &runtime.db(),
                "index_window",
                &dangling,
                &columns,
                usize::MAX,
                |_| Ok(true),
            )
            .expect("classify missing candidate")
            .is_none(),
            "a missing physical candidate must invalidate the index result"
        );
        let mut visited = Vec::new();
        let records = super::indexed_table_records(
            &runtime.db(),
            "index_window",
            &candidates,
            &columns,
            1,
            |entity| {
                visited.push(entity.id.raw());
                Ok(entity.id.raw() % 2 == 1)
            },
        )
        .expect("filtered prefix")
        .expect("candidate set is valid");
        assert_eq!(ids(records), vec![Value::Integer(1)]);
        assert_eq!(visited, vec![1_000_002, 1_000_004, 1_000_001]);
        let result = super::indexed_table_records(
            &runtime.db(),
            "index_window",
            &candidates,
            &columns,
            usize::MAX,
            |entity| {
                if entity.id.raw() == 1_000_003 {
                    Err(crate::RedDBError::Internal(
                        "injected indexed predicate failure".into(),
                    ))
                } else {
                    Ok(true)
                }
            },
        );
        assert!(
            result.is_err(),
            "a predicate failure must reject the accepted prefix"
        );
        let zero = super::indexed_table_records(
            &runtime.db(),
            "index_window",
            &candidates,
            &columns,
            0,
            |_| panic!("LIMIT 0 must not evaluate candidates"),
        )
        .expect("zero window")
        .expect("zero window is authoritative");
        assert!(zero.is_empty());
    }

    #[test]
    fn index_entries_of_deleted_rows_cost_one_walk_for_all() {
        use crate::storage::unified::store::ROW_VERSION_WALKS;
        let runtime = rt();
        exec(
            &runtime,
            "SET CONFIG runtime.mvcc.autovacuum.enabled = false",
        );
        exec(&runtime, "CREATE TABLE gone (id INTEGER, v INTEGER)");
        exec(&runtime, "CREATE INDEX gone_v ON gone (v) USING BTREE");
        let rows: Vec<String> = (0..600).map(|id| format!("({id}, {id})")).collect();
        exec(
            &runtime,
            &format!("INSERT INTO gone (id, v) VALUES {}", rows.join(", ")),
        );
        // Two entries for one row, and both versions have ended.
        exec(&runtime, "UPDATE gone SET v = v + 1000 WHERE id < 200");
        exec(&runtime, "DELETE FROM gone WHERE id < 200");
        exec(&runtime, "DELETE FROM gone WHERE id >= 200 AND id < 400");
        // These rows live on under a value that one of the reads leaves out.
        exec(
            &runtime,
            "UPDATE gone SET v = v + 2000 WHERE id >= 400 AND id < 500",
        );
        // What a start does: every stored version gets an entry.
        runtime
            .rebuild_runtime_indexes_for_table("gone")
            .expect("rebuild");
        let read = |sql: &str| {
            runtime.invalidate_result_cache();
            ROW_VERSION_WALKS.with(|walks| walks.set(0));
            let result = runtime.execute_query(sql).expect("read");
            let mut ids: Vec<i64> = result
                .result
                .records
                .iter()
                .map(|record| match record.get("id") {
                    Some(Value::Integer(id)) => *id,
                    other => panic!("id: {other:?}"),
                })
                .collect();
            ids.sort_unstable();
            (ids, ROW_VERSION_WALKS.with(|walks| walks.get()))
        };
        let live: Vec<i64> = (400..600).collect();
        let (ids, walks) = read("SELECT id FROM gone WHERE v >= 0 AND v < 5000");
        assert_eq!(ids, live);
        assert_eq!(walks, 1);
        let (ids, walks) = read("SELECT id FROM gone WHERE v >= 0 AND v < 1500");
        assert_eq!(ids, live[100..]);
        assert_eq!(walks, 1);
        let (ids, walks) = read("SELECT id FROM gone WHERE v >= 1000 AND v < 2000");
        assert!(ids.is_empty(), "{ids:?}");
        assert_eq!(walks, 1);
        let (ids, walks) = read("SELECT id FROM gone WHERE v >= 0 AND v < 5000 LIMIT 150");
        assert_eq!(ids.len(), 150);
        assert!(ids.iter().all(|id| live.contains(id)), "{ids:?}");
        assert!((1..=2).contains(&walks), "{walks} walks");
    }

    #[test]
    fn indexed_queries_follow_stale_mvcc_postings_to_the_visible_head() {
        let runtime = rt();
        for (table, method) in [("stale_hash", "HASH"), ("stale_btree", "BTREE")] {
            exec(
                &runtime,
                &format!("CREATE TABLE {table} (id TEXT, org_id TEXT, payload TEXT)"),
            );
            exec(
                &runtime,
                &format!("CREATE INDEX {table}_org ON {table} (org_id) USING {method}"),
            );
            exec(
                &runtime,
                &format!(
                    "INSERT INTO {table} (id, org_id, payload) VALUES ('db-1', 'org-a', 'before')"
                ),
            );
            let manager = runtime
                .db()
                .store()
                .get_collection(table)
                .expect("table manager");
            let old = manager
                .query_all(|entity| entity.xmax == 0)
                .pop()
                .expect("original physical version");

            exec(
                &runtime,
                &format!("UPDATE {table} SET payload = 'after' WHERE org_id = 'org-a'"),
            );
            let current = manager
                .query_all(|entity| entity.xmax == 0)
                .pop()
                .expect("current physical version");
            assert_ne!(old.id, current.id, "UPDATE must create an MVCC version");
            assert_eq!(old.logical_id(), current.logical_id());

            let key = crate::runtime::index_store::value_to_bytes(&Value::text("org-a"));
            let index = runtime
                .index_store_ref()
                .find_index_for_column(table, "org_id")
                .expect("registered index");
            match method {
                "HASH" => {
                    assert!(runtime
                        .index_store_ref()
                        .hash
                        .remove(table, index.hash_lookup_name().as_ref(), &key, current.id,)
                        .expect("remove current HASH posting"));
                    runtime
                        .index_store_ref()
                        .hash
                        .insert(
                            table,
                            index.hash_lookup_name().as_ref(),
                            key.clone(),
                            old.id,
                        )
                        .expect("install stale HASH posting");
                }
                "BTREE" => {
                    runtime.index_store_ref().sorted.delete_one(
                        table,
                        "org_id",
                        &Value::text("org-a"),
                        current.id,
                    );
                    runtime.index_store_ref().sorted.insert_one(
                        table,
                        "org_id",
                        &Value::text("org-a"),
                        old.id,
                    );
                }
                _ => unreachable!(),
            }

            let candidates = if method == "HASH" {
                runtime
                    .index_store_ref()
                    .hash_lookup(table, index.hash_lookup_name().as_ref(), &key)
                    .expect("read injected HASH posting")
                    .iter()
                    .copied()
                    .collect::<Vec<_>>()
            } else {
                runtime
                    .index_store_ref()
                    .sorted
                    .ge_lookup(
                        table,
                        "org_id",
                        crate::runtime::index_store::value_to_sorted_key(&Value::text("org-a"))
                            .expect("ordered key"),
                    )
                    .expect("read injected BTREE posting")
            };
            assert_eq!(candidates, vec![old.id], "{method} stale fixture");
            let resolved = super::indexed_table_records(
                &runtime.db(),
                table,
                &candidates,
                &["payload".to_string()],
                usize::MAX,
                |_| Ok(true),
            )
            .expect("resolve stale posting")
            .expect("stale physical posting retains a logical identity");
            assert_eq!(resolved.len(), 1, "{method} logical head");
            assert_eq!(
                resolved[0].get("payload"),
                Some(&Value::text("after")),
                "{method} stale posting resolves to current payload"
            );

            runtime.invalidate_result_cache();
            let sql = if method == "HASH" {
                format!("SELECT payload FROM {table} WHERE org_id = 'org-a'")
            } else {
                format!("SELECT payload FROM {table} WHERE org_id >= 'org-a'")
            };
            let result = runtime.execute_query(&sql).expect("indexed MVCC lookup");
            assert_eq!(
                result.result.records.len(),
                1,
                "{method} returned {result:?}"
            );
            assert_eq!(
                result.result.records[0].get("payload"),
                Some(&Value::text("after")),
                "{method} must follow the posting's logical identity"
            );
        }
    }

    #[test]
    fn dangling_hash_and_btree_postings_fall_back_to_the_authoritative_scan() {
        let runtime = rt();
        for (table, method) in [("dangling_hash", "HASH"), ("dangling_btree", "BTREE")] {
            exec(
                &runtime,
                &format!("CREATE TABLE {table} (id TEXT, org_id TEXT, payload TEXT)"),
            );
            exec(
                &runtime,
                &format!("CREATE INDEX {table}_org ON {table} (org_id) USING {method}"),
            );
            exec(
                &runtime,
                &format!(
                    "INSERT INTO {table} (id, org_id, payload) VALUES ('db-1', 'org-a', 'present')"
                ),
            );
            let current = runtime
                .db()
                .store()
                .get_collection(table)
                .expect("table manager")
                .query_all(|entity| entity.xmax == 0)
                .pop()
                .expect("current row");
            let dangling = EntityId::new(current.id.raw().saturating_add(1_000_000));
            let key = crate::runtime::index_store::value_to_bytes(&Value::text("org-a"));
            let index = runtime
                .index_store_ref()
                .find_index_for_column(table, "org_id")
                .expect("registered index");
            match method {
                "HASH" => {
                    assert!(runtime
                        .index_store_ref()
                        .hash
                        .remove(table, index.hash_lookup_name().as_ref(), &key, current.id,)
                        .expect("remove current HASH posting"));
                    runtime
                        .index_store_ref()
                        .hash
                        .insert(
                            table,
                            index.hash_lookup_name().as_ref(),
                            key.clone(),
                            dangling,
                        )
                        .expect("install dangling HASH posting");
                }
                "BTREE" => {
                    runtime.index_store_ref().sorted.delete_one(
                        table,
                        "org_id",
                        &Value::text("org-a"),
                        current.id,
                    );
                    runtime.index_store_ref().sorted.insert_one(
                        table,
                        "org_id",
                        &Value::text("org-a"),
                        dangling,
                    );
                }
                _ => unreachable!(),
            }

            let candidates = if method == "HASH" {
                runtime
                    .index_store_ref()
                    .hash_lookup(table, index.hash_lookup_name().as_ref(), &key)
                    .expect("read injected HASH posting")
                    .iter()
                    .copied()
                    .collect::<Vec<_>>()
            } else {
                runtime
                    .index_store_ref()
                    .sorted
                    .ge_lookup(
                        table,
                        "org_id",
                        crate::runtime::index_store::value_to_sorted_key(&Value::text("org-a"))
                            .expect("ordered key"),
                    )
                    .expect("read injected BTREE posting")
            };
            assert_eq!(candidates, vec![dangling], "{method} corruption fixture");
            assert!(
                super::indexed_table_records(
                    &runtime.db(),
                    table,
                    &candidates,
                    &["payload".to_string()],
                    usize::MAX,
                    |_| Ok(true),
                )
                .expect("classify dangling posting")
                .is_none(),
                "{method} dangling posting must invalidate the candidate set"
            );

            runtime.invalidate_result_cache();
            let sql = if method == "HASH" {
                format!("SELECT payload FROM {table} WHERE org_id = 'org-a'")
            } else {
                format!("SELECT payload FROM {table} WHERE org_id >= 'org-a'")
            };
            let result = runtime
                .execute_query(&sql)
                .expect("dangling posting lookup");
            assert_eq!(
                result.result.records.len(),
                1,
                "{method} returned {result:?}"
            );
            assert_eq!(
                result.result.records[0].get("payload"),
                Some(&Value::text("present")),
                "{method} dangling posting must not become an authoritative miss"
            );
        }
    }

    #[test]
    fn indexed_compact_rows_restore_schema_and_selected_payloads() {
        use crate::storage::unified::entity::RowData;
        use crate::storage::{EntityData, UnifiedEntity};
        let runtime = rt();
        exec(
            &runtime,
            "CREATE TABLE compact_index (id INTEGER, tenant_id TEXT, payload BLOB)",
        );
        let manager = runtime
            .db()
            .store()
            .get_collection("compact_index")
            .expect("manager");
        manager.set_column_schema_if_empty(vec!["id".into(), "tenant_id".into(), "payload".into()]);
        let mut entity =
            UnifiedEntity::table_row(EntityId::new(1_000_001), "compact_index", 1, vec![]);
        entity.data = EntityData::Row(RowData::new(vec![
            Value::Integer(1),
            Value::text("tenant-a"),
            Value::Blob(vec![7; 8192]),
        ]));
        manager.insert(entity).expect("compact row");
        manager
            .get_with(EntityId::new(1_000_001), |entity| {
                let EntityData::Row(row) = &entity.data else {
                    panic!("row")
                };
                assert!(row.named.is_none() && row.schema.is_none());
            })
            .expect("resident raw row");
        let candidates = [EntityId::new(1_000_001)];
        for columns in [vec![], vec!["id".into(), "tenant".into(), "payload".into()]] {
            let records = super::indexed_table_records(
                &runtime.db(),
                "compact_index",
                &candidates,
                &columns,
                usize::MAX,
                |_| Ok(true),
            )
            .expect("schema-restored projection")
            .expect("candidate set is valid");
            assert_eq!(records.len(), 1);
            assert_eq!(records[0].get("id"), Some(&Value::Integer(1)));
            assert_eq!(records[0].get("tenant"), Some(&Value::text("tenant-a")));
            assert_eq!(records[0].get("payload"), Some(&Value::Blob(vec![7; 8192])));
        }
    }

    #[test]
    fn canonical_table_plan_keeps_ordering_projection_and_wide_bounds() {
        let runtime = rt();
        exec(&runtime, "CREATE TABLE plan_values (id INT)");
        exec(
            &runtime,
            "INSERT INTO plan_values (id) VALUES (1), (2), (3), (4)",
        );
        let result = runtime.execute_query(
            "SELECT id * 2 AS doubled FROM plan_values WHERE id >= 2 ORDER BY id DESC LIMIT 1 OFFSET 1",
        ).expect("canonical read plan");
        assert_eq!(result.result.records.len(), 1);
        assert_eq!(
            result.result.records[0].get("doubled"),
            Some(&Value::Integer(6))
        );
        let result = runtime.execute_query(
            "SELECT id * 2 AS doubled FROM plan_values LIMIT 9223372036854775807 OFFSET 9223372036854775807",
        ).expect("wide SQL scan bounds must not wrap or panic");
        assert!(result.result.records.is_empty());
    }

    #[test]
    fn document_rid_lookup_survives_paged_checkpoint_and_reopen() {
        let directory = tempfile::tempdir().expect("directory");
        let path = directory.path().join("documents.rdb");
        let open = || {
            RedDBRuntime::with_options(
                RedDBOptions::persistent(&path).with_bounded_disk_residency(true),
            )
            .expect("runtime")
        };
        let runtime = open();
        exec(&runtime, "CREATE DOCUMENT point_docs");
        exec(
            &runtime,
            r#"INSERT INTO point_docs DOCUMENT VALUES ({"seq":1})"#,
        );
        let rows = runtime
            .execute_query("SELECT rid FROM point_docs")
            .expect("document scan");
        let rid = match rows.result.records[0].get("rid") {
            Some(Value::UnsignedInteger(rid)) => *rid,
            Some(Value::Integer(rid)) => u64::try_from(*rid).expect("non-negative RID"),
            other => panic!("expected a native RID, got {other:?}"),
        };
        let assert_point_reads = |runtime: &RedDBRuntime| {
            for key in [rid.to_string(), format!("'{rid}'")] {
                let result = runtime
                    .execute_query(&format!("SELECT seq FROM point_docs WHERE rid = {key}"))
                    .expect("point lookup");
                assert_eq!(result.result.records.len(), 1, "RID {key}");
                assert_eq!(
                    result.result.records[0].get("seq"),
                    Some(&Value::Integer(1))
                );
            }
            let result = runtime
                .execute_query(&format!(
                    "SELECT seq FROM point_docs WHERE rid = {rid} AND seq = 2"
                ))
                .expect("point predicate with residual");
            assert!(result.result.records.is_empty());
        };
        assert_point_reads(&runtime);
        let store = runtime.db().store();
        store.persist().expect("checkpoint");
        let manager = store.get_collection("point_docs").expect("documents");
        assert!(manager.has_backing());
        assert!(manager.query_all(|_| true).is_empty());
        assert_point_reads(&runtime);
        drop(manager);
        drop(store);
        drop(runtime);
        assert_point_reads(&open());
    }

    #[test]
    fn sql_hash_equality_uses_registered_candidates_before_and_after_reopen() {
        let directory = tempfile::tempdir().expect("directory");
        let path = directory.path().join("indexed.rdb");
        let sql = "SELECT seq, item FROM indexed WHERE seq = 42";
        let parsed = reddb_rql::parser::parse(sql).expect("parse").query;
        let QueryExpr::Table(query) = parsed else {
            panic!("table query")
        };
        let filter = reddb_rql::sql_lowering::effective_table_filter(&query).expect("filter");
        let (column, bytes) =
            super::super::helpers::extract_index_candidate(&filter).expect("index candidate");
        assert_eq!(column, "seq");
        for reopen in [false, true] {
            let runtime =
                RedDBRuntime::with_options(RedDBOptions::persistent(&path)).expect("runtime");
            if !reopen {
                runtime
                    .execute_query("CREATE TABLE indexed (seq INTEGER, item TEXT, unused TEXT)")
                    .expect("table");
                runtime.execute_query("INSERT INTO indexed (seq, item, unused) VALUES (42, 'answer', 'unreturned'), (43, 'other', 'unreturned')").expect("rows");
                runtime
                    .execute_query("CREATE INDEX indexed_seq ON indexed (seq) USING HASH")
                    .expect("index");
            }
            let index = runtime
                .index_store_ref()
                .find_index_for_column("indexed", &column)
                .expect("registered index");
            let candidates = runtime
                .index_store_ref()
                .hash_lookup("indexed", index.hash_lookup_name().as_ref(), &bytes)
                .expect("lookup");
            assert_eq!(candidates.len(), 1, "reopen={reopen}, filter={filter:?}");
            let _ = super::take_last_segment_scan_stats();
            let records = super::execute_runtime_canonical_table_query_indexed(
                &runtime.db(),
                &query,
                Some(runtime.index_store_ref()),
            )
            .expect("indexed SQL kernel");
            assert_eq!(records.len(), 1);
            assert_eq!(records[0].get("item"), Some(&Value::text("answer")));
            assert_eq!(
                super::take_last_segment_scan_stats().segments_scanned,
                0,
                "point lookup should not scan; reopen={reopen}"
            );
            let missing = runtime
                .execute_query("SELECT item FROM indexed WHERE seq = 99")
                .expect("indexed miss");
            assert!(missing.result.records.is_empty());
        }
    }

    #[test]
    fn integer_equality_probes_the_index_only_for_lossless_float_literals() {
        use crate::runtime::index_store::HASH_INDEX_SEARCHES;
        let runtime = rt();
        exec(&runtime, "CREATE TABLE numbers (n INT, name TEXT)");
        exec(&runtime, "CREATE INDEX numbers_n ON numbers (n)");
        exec(
            &runtime,
            "INSERT INTO numbers (n, name) VALUES (10, 'ten'), (11, 'eleven')",
        );
        for (literal, expected) in [("10.0", 1), ("10.5", 0)] {
            let sql = format!("SELECT name FROM numbers WHERE n = {literal}");
            let QueryExpr::Table(query) = reddb_rql::modes::parse_multi(&sql).expect("parse")
            else {
                panic!("table query");
            };
            HASH_INDEX_SEARCHES.set(0);
            let _ = super::take_last_segment_scan_stats();
            let rows = super::execute_runtime_canonical_table_query_indexed(
                &runtime.db(),
                &query,
                Some(runtime.index_store_ref()),
            )
            .expect("execute");
            assert_eq!(rows.len(), expected, "{sql}");
            assert_eq!(HASH_INDEX_SEARCHES.get(), expected, "{sql}");
            if expected == 1 {
                assert_eq!(rows[0].get("name"), Some(&Value::text("ten")));
                assert_eq!(super::take_last_segment_scan_stats().segments_scanned, 0);
            }
        }
    }

    #[test]
    fn document_candidate_lookup_matches_the_indexed_path() {
        let runtime = rt();
        exec(&runtime, "CREATE DOCUMENT events");
        exec(
            &runtime,
            r#"INSERT INTO events DOCUMENT VALUES ({"level":"error","service":{"tier":"edge"}}), ({"level":"ok","service":{"tier":"core"}})"#,
        );
        exec(
            &runtime,
            "CREATE INDEX events_tier ON events (body.service.tier)",
        );
        let sql = "SELECT body.level AS severity FROM events WHERE body.service.tier = 'edge'";
        let QueryExpr::Table(query) = reddb_rql::modes::parse_multi(sql).expect("parse") else {
            panic!("table query");
        };
        let filter = super::super::bound_table_filter(&runtime.db(), &query).expect("filter");
        let rows = super::try_execute_indexed_document_projection(
            &runtime.db(),
            &query,
            &filter,
            runtime.index_store_ref(),
        )
        .expect("lookup")
        .expect("index candidates");
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].get("severity"), Some(&Value::text("error")));
    }

    #[test]
    fn document_candidate_lookup_preserves_mixed_numeric_types_and_body_alias() {
        let runtime = rt();
        exec(&runtime, "CREATE DOCUMENT mixed_numbers");
        exec(
            &runtime,
            r#"INSERT INTO mixed_numbers DOCUMENT VALUES
            ({"name":"int","n":10}),
            ({"name":"flt","n":10.0}),
            ({"name":"txt","n":"10"}),
            ({"name":"other","n":11})"#,
        );
        let sql = "SELECT body.name AS name FROM mixed_numbers WHERE body.n = 10";
        let QueryExpr::Table(query) = reddb_rql::modes::parse_multi(sql).expect("parse") else {
            panic!("table query");
        };
        let collect_names = |rows: &[super::UnifiedRecord]| {
            let mut names: Vec<String> = rows
                .iter()
                .map(|r| match r.get("name") {
                    Some(Value::Text(s)) => s.to_string(),
                    other => panic!("expected text name, got {other:?}"),
                })
                .collect();
            names.sort();
            names
        };
        let before = super::execute_runtime_canonical_table_query_indexed(
            &runtime.db(),
            &query,
            Some(runtime.index_store_ref()),
        )
        .expect("unindexed canonical query");
        assert_eq!(collect_names(&before), vec!["flt", "int", "txt"]);

        exec(
            &runtime,
            "CREATE INDEX mixed_numbers_n ON mixed_numbers (body.n)",
        );
        let filter = super::super::bound_table_filter(&runtime.db(), &query).expect("filter");
        assert!(
            super::try_execute_indexed_document_projection(
                &runtime.db(),
                &query,
                &filter,
                runtime.index_store_ref(),
            )
            .expect("document numeric hash lookup")
            .is_none(),
            "schemaless document numeric hash lookup must fail closed for heterogeneous types"
        );
        let after = super::execute_runtime_canonical_table_query_indexed(
            &runtime.db(),
            &query,
            Some(runtime.index_store_ref()),
        )
        .expect("indexed canonical query");
        assert_eq!(
            collect_names(&after),
            vec!["flt", "int", "txt"],
            "indexed document lookup must keep heterogeneous numeric/text matches"
        );

        exec(&runtime, "CREATE DOCUMENT aliased_events");
        exec(
            &runtime,
            r#"INSERT INTO aliased_events DOCUMENT VALUES
            ({"level":"error","service":{"tier":"edge"}}),
            ({"level":"ok","service":{"tier":"core"}})"#,
        );
        exec(
            &runtime,
            "CREATE INDEX aliased_events_tier ON aliased_events (body.service.tier)",
        );
        let aliased = runtime
            .execute_query(
                "SELECT body.level AS severity FROM aliased_events AS body WHERE body.service.tier = 'edge'",
            )
            .expect("body alias query");
        assert_eq!(aliased.result.records.len(), 1);
        assert_eq!(
            aliased.result.records[0].get("severity"),
            Some(&Value::text("error"))
        );
    }

    #[test]
    fn hash_miss_keeps_sql_numeric_equality_fallback() {
        let runtime = rt();
        exec(&runtime, "CREATE TABLE numeric_hash (n FLOAT, item TEXT)");
        exec(
            &runtime,
            "INSERT INTO numeric_hash (n, item) VALUES (42.0, 'answer')",
        );
        let sql = "SELECT item FROM numeric_hash WHERE n = 42";
        let before = runtime.execute_query(sql).expect("scan");
        assert_eq!(before.result.records.len(), 1);
        exec(
            &runtime,
            "CREATE INDEX numeric_hash_n ON numeric_hash (n) USING HASH",
        );
        let after = runtime
            .execute_query(sql)
            .expect("indexed numeric equality");
        assert_eq!(after.result.records.len(), 1);
        assert_eq!(
            after.result.records[0].get("item"),
            Some(&Value::text("answer"))
        );
    }

    fn exec(rt: &RedDBRuntime, sql: &str) {
        rt.execute_query(sql)
            .unwrap_or_else(|err| panic!("{sql}: {err:?}"));
    }

    #[test]
    fn like_prefix_declines_escaped_mixed_and_unbounded_patterns() {
        let runtime = rt();
        exec(&runtime, "CREATE TABLE labels (id INT, label TEXT)");
        let candidates = |column: &str, pattern: &str| {
            super::like_prefix_candidates(
                &runtime.db(),
                "labels",
                &Filter::Like {
                    field: FieldRef::column("labels", column),
                    pattern: pattern.to_string(),
                },
            )
        };
        for pattern in [
            "",
            "%",
            "text",
            "_%",
            "a%b%",
            "a_%",
            r"a\%",
            r"a\_%",
            "\u{10ffff}%",
        ] {
            assert!(candidates("label", pattern).is_none(), "{pattern}");
        }
        assert!(candidates("id", "1%").is_none());
        assert!(candidates("label", "user1038%").is_some());
    }

    #[test]
    fn where_arithmetic_errors_do_not_switch_evaluators() {
        let rt = rt();
        exec(&rt, "CREATE TABLE where_errors (id INT)");
        exec(&rt, "INSERT INTO where_errors (id) VALUES (1)");

        let overflow = rt
            .execute_query("SELECT id FROM where_errors WHERE 9223372036854775807 + 1 > 0")
            .expect_err("WHERE integer overflow must propagate");
        assert!(
            overflow.to_string().contains("numeric overflow"),
            "unexpected overflow error: {overflow}"
        );

        let division = rt
            .execute_query("SELECT id FROM where_errors WHERE 1 / 0 > 0")
            .expect_err("WHERE division by zero must propagate");
        assert!(
            division.to_string().contains("division by zero"),
            "unexpected division error: {division}"
        );
    }

    #[test]
    fn where_sparse_document_fields_are_null_without_hiding_errors() {
        let rt = rt();
        exec(&rt, "CREATE DOCUMENT sparse_values");
        exec(
            &rt,
            r#"INSERT INTO sparse_values DOCUMENT VALUES ({"name":"absent"}), ({"name":"present","n":1})"#,
        );
        for predicate in ["n + 1 > 1", "ABS(n) > 0"] {
            assert_eq!(
                text_values(
                    &rt,
                    &format!("SELECT name FROM sparse_values WHERE {predicate}"),
                    "name",
                ),
                ["present"],
            );
        }
        let error = rt
            .execute_query("SELECT name FROM sparse_values WHERE n / 0 > 0")
            .expect_err("present document values must still report arithmetic errors");
        assert!(error.to_string().contains("division by zero"), "{error}");

        exec(&rt, "CREATE TABLE strict_values (n INT)");
        exec(&rt, "INSERT INTO strict_values (n) VALUES (1)");
        let error = rt
            .execute_query("SELECT n FROM strict_values WHERE missing + 1 > 1")
            .expect_err("unknown table columns must remain errors");
        assert!(error.to_string().contains("unknown column"), "{error}");
    }

    #[test]
    fn where_omitted_nullable_columns_are_null_before_enrichment() {
        let rt = rt();
        exec(&rt, "CREATE TABLE nullable_values (id INT, n INT)");
        exec(&rt, "INSERT INTO nullable_values (id) VALUES (1)");
        exec(&rt, "INSERT INTO nullable_values (id, n) VALUES (2, 1)");
        for predicate in ["n + 1 > 1", "ABS(v.n) > 0"] {
            let result = rt
                .execute_query(&format!(
                    "SELECT id FROM nullable_values AS v WHERE {predicate}"
                ))
                .expect("omitted nullable columns do not reject the query");
            assert_eq!(result.result.records.len(), 1);
            assert_eq!(result.result.records[0].get("id"), Some(&Value::Integer(2)));
        }
        let error = rt
            .execute_query("SELECT id FROM nullable_values WHERE n / 0 > 0")
            .expect_err("present values still report arithmetic failures");
        assert!(error.to_string().contains("division by zero"), "{error}");
    }

    fn rid(rt: &RedDBRuntime, table: &str, id: i64) -> u64 {
        let result = rt
            .execute_query(&format!("SELECT rid FROM {table} WHERE id = {id}"))
            .unwrap_or_else(|err| panic!("select rid from {table}: {err:?}"));
        match result.result.records[0].get("rid") {
            Some(Value::UnsignedInteger(id)) => *id,
            Some(Value::Integer(id)) => *id as u64,
            other => panic!("expected rid, got {other:?}"),
        }
    }

    fn text_values(rt: &RedDBRuntime, sql: &str, column: &str) -> Vec<String> {
        let result = rt
            .execute_query(sql)
            .unwrap_or_else(|err| panic!("{sql}: {err:?}"));
        result
            .result
            .records
            .iter()
            .map(|record| match record.get(column) {
                Some(Value::Text(value)) => value.to_string(),
                other => panic!("expected text column {column}, got {other:?}"),
            })
            .collect()
    }

    #[test]
    fn covered_sorted_index_rejects_tombstoned_stale_candidate() {
        let rt = rt();
        set_current_connection_id(51001);
        exec(
            &rt,
            "CREATE TABLE mvcc_idx_stale (id INT, status TEXT, marker TEXT)",
        );
        exec(
            &rt,
            "INSERT INTO mvcc_idx_stale (id, status, marker) VALUES (1, 'gone', 'stable')",
        );
        exec(
            &rt,
            "CREATE INDEX idx_mvcc_stale_status ON mvcc_idx_stale (status) USING BTREE",
        );
        let stale_id = rid(&rt, "mvcc_idx_stale", 1);

        exec(&rt, "DELETE FROM mvcc_idx_stale WHERE id = 1");
        rt.index_store_ref()
            .index_entity_insert(
                "mvcc_idx_stale",
                EntityId::new(stale_id),
                &[("status".to_string(), Value::text("gone".to_string()))],
            )
            .expect("force stale index entry");

        let indexed = text_values(
            &rt,
            "SELECT status FROM mvcc_idx_stale WHERE status IN ('gone')",
            "status",
        );
        let scanned = text_values(
            &rt,
            "SELECT status FROM mvcc_idx_stale WHERE marker = 'stable'",
            "status",
        );
        assert_eq!(indexed, scanned);
        assert!(indexed.is_empty());
        clear_current_connection_id();
    }

    #[test]
    fn vector_filters_match_projected_content() {
        let rt = rt();
        exec(&rt, "CREATE VECTOR products DIM 4 METRIC cosine");
        let content = format!("sku-1|{}", "x".repeat(200_000));
        for text in ["sku-10|other", content.as_str()] {
            exec(
                &rt,
                &format!("INSERT INTO products VECTOR (dense,content) VALUES ([2,2,2,2],'{text}')"),
            );
        }
        for predicate in [
            format!("content = '{content}'"),
            "content LIKE 'sku-1|%'".to_string(),
            "dimension = 4 AND content LIKE 'sku-1|%'".to_string(),
        ] {
            let sql = format!("SELECT content FROM products WHERE {predicate} LIMIT 5");
            let rows = text_values(&rt, &sql, "content");
            assert_eq!(rows.len(), 1);
            assert!(rows[0] == content);
        }
        let sql = "SELECT content FROM products WHERE content LIKE 'sku%'";
        assert_eq!(text_values(&rt, sql, "content").len(), 2);
    }

    fn assert_b127_row(rt: &RedDBRuntime, predicate: &str, expected: Option<(i64, u64, i64)>) {
        let sql = format!("SELECT id, rid, amount FROM b127_items WHERE {predicate}");
        let result = rt.execute_query(&sql).expect(&sql);
        let actual: Vec<_> = result
            .result
            .records
            .iter()
            .map(|row| {
                let number = |name| match row.get(name) {
                    Some(Value::Integer(n)) => *n,
                    value => panic!("{sql}: unexpected {name} {value:?}"),
                };
                let logical_id = match row.get("rid") {
                    Some(Value::UnsignedInteger(n)) => *n,
                    Some(Value::Integer(n)) => u64::try_from(*n).expect("positive rid"),
                    value => panic!("{sql}: unexpected rid {value:?}"),
                };
                (number("id"), logical_id, number("amount"))
            })
            .collect();
        assert_eq!(actual.as_slice(), expected.as_slice(), "{sql}");
    }

    fn check_b127_rid_reads(rt: &RedDBRuntime, id: i64, logical_id: u64, amount: i64) {
        for cache in [false, true] {
            exec(
                rt,
                &format!("SET CONFIG runtime.result_cache.enabled = {cache}"),
            );
            for begin in [
                None,
                Some("BEGIN"),
                Some("BEGIN ISOLATION LEVEL REPEATABLE READ"),
            ] {
                rt.invalidate_result_cache();
                if let Some(sql) = begin {
                    exec(rt, sql);
                }
                for predicate in [
                    format!("rid = {logical_id} AND id = {id}"),
                    format!("id = {id} AND rid = {logical_id}"),
                    format!("rid = {logical_id} AND amount = {amount}"),
                    format!("rid = {logical_id} AND id >= {id}"),
                ] {
                    assert_b127_row(rt, &predicate, Some((id, logical_id, amount)));
                }
                assert_b127_row(rt, &format!("rid = {logical_id} AND id = {}", id + 1), None);
                if begin.is_some() {
                    exec(rt, "COMMIT");
                }
            }
        }
    }

    #[test]
    fn b127_resident_logical_rid_survives_update_and_vacuum() {
        let rt = rt();
        set_current_connection_id(51270);
        exec(
            &rt,
            "CREATE TABLE b127_items (id INT PRIMARY KEY, amount INT)",
        );
        exec(
            &rt,
            "INSERT INTO b127_items (id, amount) VALUES (1, 10), (2, 20)",
        );
        let original = rid(&rt, "b127_items", 1);
        exec(&rt, "UPDATE b127_items SET amount = 99 WHERE id = 1");
        exec(&rt, "VACUUM b127_items");
        let manager = rt.db().store().get_collection("b127_items").expect("items");
        assert!(!manager.has_backing());
        assert!(
            !manager.bloom_may_contain_key(&original.to_le_bytes()),
            "the old physical version must have been reclaimed"
        );
        check_b127_rid_reads(&rt, 1, original, 99);
        clear_current_connection_id();
    }

    #[test]
    fn b127_paged_logical_rids_with_resident_overlay() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("rows.rdb");
        let rt = RedDBRuntime::with_options(
            RedDBOptions::persistent(&path).with_bounded_disk_residency(true),
        )
        .expect("paged runtime");
        set_current_connection_id(51271);
        exec(&rt, "SET CONFIG runtime.result_cache.enabled = false");
        exec(
            &rt,
            "CREATE TABLE b127_items (id INT PRIMARY KEY, amount INT)",
        );
        let values = (1..=384)
            .map(|id| format!("({id}, {})", id * 10))
            .collect::<Vec<_>>()
            .join(",");
        exec(
            &rt,
            &format!("INSERT INTO b127_items (id, amount) VALUES {values}"),
        );
        let unchanged = (2..=384)
            .map(|id| (id, rid(&rt, "b127_items", id)))
            .collect::<Vec<_>>();
        let original = rid(&rt, "b127_items", 17);
        rt.db().store().persist().expect("checkpoint");
        let manager = rt.db().store().get_collection("b127_items").expect("items");
        assert!(manager.has_backing());
        exec(&rt, "UPDATE b127_items SET amount = 99 WHERE id = 1");
        assert!(manager.has_backing());
        for (id, logical_id) in unchanged {
            assert_b127_row(
                &rt,
                &format!("rid = {logical_id} AND id = {id}"),
                Some((id, logical_id, id * 10)),
            );
        }
        check_b127_rid_reads(&rt, 17, original, 170);
        exec(&rt, "BEGIN");
        exec(&rt, "DELETE FROM b127_items WHERE id = 2");
        exec(&rt, "ROLLBACK");
        check_b127_rid_reads(&rt, 17, original, 170);
        exec(&rt, "VACUUM b127_items");
        check_b127_rid_reads(&rt, 17, original, 170);
        clear_current_connection_id();
    }

    thread_local! {
        static SCAN_RACE: std::cell::Cell<Option<(RedDBRuntime, usize, usize)>> =
            const { std::cell::Cell::new(None) };
    }

    fn insert_document(runtime: &RedDBRuntime, seq: usize) {
        exec(
            runtime,
            &format!(r#"INSERT INTO race_docs DOCUMENT VALUES ({{"seq":{seq},"marker":"match"}})"#),
        );
    }

    // Commit after the first physical scan but before optimistic validation.
    // A DOCUMENT insert advances the unscoped writer watermark.
    pub(super) fn after_universal_scan() {
        let Some((runtime, next, passes)) = SCAN_RACE.take() else {
            return;
        };
        if passes == 0 {
            std::thread::scope(|scope| {
                scope.spawn(|| insert_document(&runtime, next));
            });
        }
        SCAN_RACE.set(Some((runtime, next, passes + 1)));
    }

    fn scan_test_mode(test: &str) -> Option<bool> {
        // Isolate the process-wide OnceLock and environment from parallel tests.
        const CHILD: &str = "REDDB_B131_TEST_MODE";
        let Ok(mode) = std::env::var(CHILD) else {
            for mode in ["default", "opt-in"] {
                let mut child = std::process::Command::new(std::env::current_exe().unwrap());
                child
                    .arg(test)
                    .env(CHILD, mode)
                    .env_remove(super::UNIVERSAL_SCAN_ONCE_ENV);
                if mode == "opt-in" {
                    child.env(super::UNIVERSAL_SCAN_ONCE_ENV, "1");
                }
                let output = child.output().unwrap();
                assert!(
                    output.status.success(),
                    "{mode}: {}{}",
                    String::from_utf8_lossy(&output.stdout),
                    String::from_utf8_lossy(&output.stderr)
                );
            }
            return None;
        };
        let enabled = mode == "opt-in";
        assert_eq!(super::universal_scan_once_enabled(), enabled);
        Some(enabled)
    }

    #[test]
    fn b131_universal_scan_during_document_writes() {
        let Some(enabled) = scan_test_mode("b131_universal_scan_during_document_writes") else {
            return;
        };
        check_indexed_read_retries_after_publication();

        let runtime = rt();
        exec(&runtime, "SET CONFIG runtime.result_cache.enabled = false");
        exec(&runtime, "CREATE DOCUMENT race_docs");
        insert_document(&runtime, 1);
        check_document_scan_race(&runtime, enabled);
    }

    #[test]
    fn b131b_reopened_universal_scan_with_unrelated_paged_hash() {
        let Some(enabled) =
            scan_test_mode("b131b_reopened_universal_scan_with_unrelated_paged_hash")
        else {
            return;
        };
        let dir = tempfile::tempdir().unwrap();
        let options = RedDBOptions::persistent(dir.path().join("paged.rdb"))
            .with_memory_budget(64 * 1024 * 1024)
            .with_storage_profile(
                crate::storage::profile::StorageDeployPreset::PrimaryReplicaDev.selection(),
            )
            .unwrap();
        let seed = RedDBRuntime::with_options(options.clone()).unwrap();
        exec(&seed, "CREATE DOCUMENT race_docs");
        insert_document(&seed, 1);
        exec(&seed, "CREATE TABLE unrelated (id INT, code TEXT)");
        exec(
            &seed,
            "CREATE UNIQUE INDEX by_code ON unrelated (code) USING HASH",
        );
        exec(
            &seed,
            "INSERT INTO unrelated (id, code) VALUES (7, 'seven')",
        );
        seed.checkpoint().unwrap();
        drop(seed);

        let runtime = crate::storage::RedDB::with_disk_residency_for_qualification(|| {
            RedDBRuntime::with_options(options)
        })
        .unwrap();
        exec(&runtime, "SET CONFIG runtime.result_cache.enabled = false");
        let store = runtime.index_store_ref();
        assert!(store.hash.is_paged("unrelated", "by_code"));
        assert!(store.has_any_index_for_collection("any"));
        assert!(runtime
            .db()
            .store()
            .get_collection("race_docs")
            .unwrap()
            .has_backing());
        check_document_scan_race(&runtime, enabled);

        let keeps_indexes = |sql: &str| {
            let QueryExpr::Table(query) = reddb_rql::parser::parse(sql).unwrap().query else {
                panic!("expected table query: {sql}");
            };
            super::canonical_table_indexes(&runtime.db(), &query, Some(store)).is_some()
        };
        assert_eq!(keeps_indexes("SELECT * WHERE marker = 'match'"), !enabled);
        for sql in [
            "SELECT * WHERE rid = 1",
            "SELECT * WHERE marker = 'match' OR seq = 1",
            "SELECT * FROM race_docs WHERE marker = 'match'",
            "SELECT * FROM unrelated WHERE code = 'seven'",
        ] {
            assert!(keeps_indexes(sql), "{sql}");
        }

        // A named read still observes the index publication fence across DDL.
        let sql = "SELECT * FROM unrelated WHERE code = 'seven'";
        let QueryExpr::Table(query) = reddb_rql::parser::parse(sql).unwrap().query else {
            panic!("expected table query");
        };
        for ddl in [
            None,
            Some("DROP INDEX by_code ON unrelated"),
            Some("CREATE INDEX by_code ON unrelated (code) USING HASH"),
        ] {
            if let Some(ddl) = ddl {
                exec(&runtime, ddl);
            }
            assert!(keeps_indexes(sql));
            let (mut snapshot, _retention) = runtime.native_read_snapshot().unwrap();
            snapshot.requires_index_fallback = false;
            let db = runtime.db();
            let attempt = || super::try_indexed_table_query(&db, &query, store, snapshot.clone());
            let publishing = store.begin_indexed_mutation("unrelated");
            assert!(attempt().is_none());
            drop(publishing);
            let rows = attempt().expect("named read stays retryable").unwrap();
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0].get("id"), Some(&Value::Integer(7)));
        }

        // DDL can give a universal source spelling a real collection.
        exec(&runtime, "CREATE TABLE mixed (id INT, marker TEXT)");
        exec(
            &runtime,
            "CREATE INDEX mixed_marker ON mixed (marker) USING HASH",
        );
        assert!(keeps_indexes("SELECT * FROM mixed WHERE marker = 'match'"));
    }

    fn check_document_scan_race(runtime: &RedDBRuntime, enabled: bool) {
        let sql = "SELECT * WHERE marker = 'match'";
        for next in 2..=5 {
            SCAN_RACE.set(Some((runtime.clone(), next, 0)));
            let result = runtime.execute_query(sql);
            let (_, _, passes) = SCAN_RACE.take().unwrap();
            assert_eq!(
                passes,
                if enabled { 1 } else { 2 },
                "inserting document {next}"
            );
            let mut seen = result
                .unwrap()
                .result
                .records
                .iter()
                .map(|row| match row.get("seq") {
                    Some(Value::Integer(seq)) => *seq,
                    other => panic!("expected document sequence, got {other:?}"),
                })
                .collect::<Vec<_>>();
            seen.sort_unstable();
            // Only the default retry may advance to a newer statement snapshot.
            assert!(seen.len() == next - 1 || (!enabled && seen.len() == next));
            assert_eq!(seen, (1..=seen.len() as i64).collect::<Vec<_>>());
        }
        assert_eq!(runtime.execute_query(sql).unwrap().result.records.len(), 5);
    }

    fn check_indexed_read_retries_after_publication() {
        let runtime = rt();
        exec(&runtime, "CREATE TABLE race_items (id INT, marker TEXT)");
        exec(
            &runtime,
            "INSERT INTO race_items (id, marker) VALUES (1, 'match')",
        );
        exec(
            &runtime,
            "CREATE INDEX race_marker ON race_items (marker) USING HASH",
        );
        let sql = "SELECT * FROM race_items WHERE marker = 'match'";
        let QueryExpr::Table(query) = reddb_rql::parser::parse(sql).unwrap().query else {
            panic!("expected a table query")
        };
        let (mut snapshot, _retention) = runtime.native_read_snapshot().unwrap();
        snapshot.requires_index_fallback = false;
        let db = runtime.db();
        let store = runtime.index_store_ref();
        let attempt = || super::try_indexed_table_query(&db, &query, store, snapshot.clone());
        let publication = store.begin_indexed_mutation("race_items");
        assert!(attempt().is_none());
        drop(publication);
        let rows = attempt().expect("retry should use the index").unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].get("id"), Some(&Value::Integer(1)));
    }

    #[test]
    fn b700_an_open_transaction_blocks_only_the_indexes_of_tables_it_changed() {
        let runtime = rt();
        for sql in [
            "SET CONFIG runtime.result_cache.enabled = false",
            "CREATE TABLE items (id INT, marker TEXT)",
            "CREATE TABLE others (id INT, marker TEXT)",
            "INSERT INTO items (id, marker) VALUES (1, 'match'), (2, 'none')",
            "INSERT INTO others (id, marker) VALUES (1, 'match')",
            "CREATE INDEX items_marker ON items (marker) USING HASH",
        ] {
            exec(&runtime, sql);
        }
        let transaction = {
            let runtime = runtime.clone();
            move |sql: &'static str| {
                let runtime = runtime.clone();
                std::thread::spawn(move || {
                    set_current_connection_id(7_001);
                    exec(&runtime, sql);
                    clear_current_connection_id();
                })
                .join()
                .unwrap();
            }
        };
        let sql = "SELECT * FROM items WHERE marker = 'match'";
        let QueryExpr::Table(query) = reddb_rql::parser::parse(sql).unwrap().query else {
            panic!("expected a table query")
        };
        let db = runtime.db();
        let store = runtime.index_store_ref();
        let snapshot = || {
            let (mut context, retention) = runtime.native_read_snapshot().unwrap();
            let hides = context
                .manager
                .snapshot_hides_real_writers(&context.snapshot);
            context.requires_index_fallback = hides;
            context.hidden_writers_only = hides;
            (context, retention)
        };
        let by_index = |context: &crate::runtime::impl_core::SnapshotContext| {
            super::try_indexed_table_query(&db, &query, store, context.clone())
                .map(|rows| rows.unwrap().len())
        };
        let rows = || runtime.execute_query(sql).unwrap().result.records.len();

        transaction("BEGIN");
        assert_eq!(by_index(&snapshot().0), Some(1), "nothing changed yet");
        transaction("UPDATE others SET marker = 'changed' WHERE id = 1");
        assert_eq!(by_index(&snapshot().0), Some(1), "another table changed");

        // The change comes after the snapshot and before the read.
        let earlier = snapshot();
        transaction("SAVEPOINT s");
        transaction("UPDATE items SET marker = 'changed' WHERE id = 1");
        assert_eq!(by_index(&earlier.0), None);
        assert_eq!(by_index(&snapshot().0), None);
        assert_eq!(rows(), 1, "the change is not committed");
        transaction("ROLLBACK TO SAVEPOINT s");
        assert_eq!(by_index(&earlier.0), None);
        assert_eq!(by_index(&snapshot().0), Some(1), "the change is undone");

        // The change comes while the read runs.
        let running = snapshot();
        let change = std::sync::Mutex::new(Some(transaction.clone()));
        *store.mutation_hook.lock() = Some(std::sync::Arc::new(move |table: &str, phase| {
            if table == "items" && phase == crate::runtime::MutationTestPhase::IndexedReadChecked {
                if let Some(transaction) = change.lock().unwrap().take() {
                    transaction("UPDATE items SET marker = 'changed' WHERE id = 1");
                }
            }
        }));
        assert_eq!(by_index(&running.0), None);
        *store.mutation_hook.lock() = None;
        assert_eq!(rows(), 1, "the change is not committed");
        transaction("COMMIT");
        assert_eq!(rows(), 0);
        assert_eq!(by_index(&snapshot().0), Some(0));
        assert_eq!(by_index(&earlier.0), None, "it still sees the old value");
    }

    /// B-1020: a session with a login reads a row by its key on this way, and
    /// waited for every UPDATE of the table, or walked the whole table.
    #[test]
    fn b1020_a_read_by_unique_key_does_not_wait_for_the_writers_of_its_table() {
        let runtime = rt();
        for sql in [
            "SET CONFIG runtime.result_cache.enabled = false",
            "CREATE TABLE items (id INTEGER PRIMARY KEY, code TEXT, marker TEXT)",
            "CREATE UNIQUE INDEX items_code ON items (code) USING HASH",
            "CREATE INDEX items_marker ON items (marker) USING HASH",
            "INSERT INTO items (id, code, marker) VALUES (1, 'a', 'old'), (2, 'b', 'old'), (3, 'c', 'old')",
        ] {
            exec(&runtime, sql);
        }
        let transaction = {
            let runtime = runtime.clone();
            move |sql: &'static str| {
                let runtime = runtime.clone();
                std::thread::spawn(move || {
                    set_current_connection_id(7_020);
                    exec(&runtime, sql);
                    clear_current_connection_id();
                })
                .join()
                .unwrap();
            }
        };
        let db = runtime.db();
        let store = runtime.index_store_ref();
        let snapshot = || {
            let (mut context, retention) = runtime.native_read_snapshot().unwrap();
            let hides = context
                .manager
                .snapshot_hides_real_writers(&context.snapshot);
            context.requires_index_fallback = hides;
            context.hidden_writers_only = hides;
            (context, retention)
        };
        let by_key = |sql: &str, context: &crate::runtime::impl_core::SnapshotContext| {
            let QueryExpr::Table(query) = reddb_rql::parser::parse(sql).unwrap().query else {
                panic!("expected a table query")
            };
            super::try_row_by_unique_key(&db, &query, store, context).map(|rows| {
                (rows.iter())
                    .map(|row| format!("{:?}", row.get("marker")))
                    .collect::<Vec<_>>()
                    .join(",")
            })
        };
        let old = Some(format!("{:?}", Some(Value::text("old"))));
        let new = Some(format!("{:?}", Some(Value::text("new"))));

        let earlier = snapshot();
        transaction("BEGIN");
        transaction("UPDATE items SET marker = 'new' WHERE id = 1");
        transaction("UPDATE items SET code = 'z' WHERE id = 2");
        transaction("DELETE FROM items WHERE id = 3");
        for context in [&earlier.0, &snapshot().0] {
            // A row that nobody changes, one that another writer changes, and
            // rows that another writer is moving or deleting: either the row as
            // the snapshot shows it, or no answer. Never "there is none".
            for sql in [
                "SELECT * FROM items WHERE id = 1",
                "SELECT * FROM items WHERE code = 'a'",
                "SELECT * FROM items WHERE id = 1 AND marker = 'old'",
                "SELECT * FROM items WHERE id = 2",
                "SELECT * FROM items WHERE code = 'b'",
                "SELECT * FROM items WHERE id = 3",
            ] {
                let found = by_key(sql, context);
                assert!(found.is_none() || found == old, "{sql}: {found:?}");
                let rows = runtime.execute_query(sql).unwrap().result.records;
                assert_eq!(rows.len(), 1, "{sql}");
                assert_eq!(rows[0].get("marker"), Some(&Value::text("old")), "{sql}");
            }
            assert_eq!(
                by_key("SELECT * FROM items WHERE code = 'z'", context),
                None
            );
            assert_eq!(by_key("SELECT * FROM items WHERE id = 9", context), None);
            // Two rows can have the same marker.
            assert_eq!(
                by_key("SELECT * FROM items WHERE marker = 'old'", context),
                None
            );
        }
        transaction("COMMIT");
        let sql = "SELECT * FROM items WHERE id = 1";
        assert_eq!(by_key(sql, &snapshot().0), new);
        let found = by_key(sql, &earlier.0);
        assert!(found.is_none() || found == old, "{found:?}");
        assert_eq!(
            by_key("SELECT * FROM items WHERE id = 3", &snapshot().0),
            None
        );
        for sql in [
            "SELECT * FROM items WHERE id = 3",
            "SELECT * FROM items WHERE code = 'b'",
        ] {
            assert!(
                runtime
                    .execute_query(sql)
                    .unwrap()
                    .result
                    .records
                    .is_empty(),
                "{sql}"
            );
        }

        // Another row is open for longer than anybody waits: the read by key
        // still answers at once, and from the index.
        transaction("BEGIN");
        transaction("UPDATE items SET marker = 'open' WHERE id = 2");
        std::thread::sleep(super::TABLE_WRITERS_WAIT);
        assert_eq!(by_key(sql, &snapshot().0), new);
        transaction("ROLLBACK");
        assert_eq!(
            by_key("SELECT * FROM items WHERE id = 2", &snapshot().0),
            old
        );
    }

    /// What a read by a unique key finds from a snapshot taken now.
    fn number_by_key(runtime: &RedDBRuntime, sql: &str) -> Option<Vec<Option<Value>>> {
        let QueryExpr::Table(query) = reddb_rql::parser::parse(sql).unwrap().query else {
            panic!("expected a table query")
        };
        let (mut context, _retention) = runtime.native_read_snapshot().unwrap();
        let hides = context
            .manager
            .snapshot_hides_real_writers(&context.snapshot);
        context.requires_index_fallback = hides;
        context.hidden_writers_only = hides;
        let store = runtime.index_store_ref();
        super::try_row_by_unique_key(&runtime.db(), &query, store, &context)
            .map(|rows| rows.iter().map(|row| row.get("n").cloned()).collect())
    }

    #[test]
    fn b1020_a_read_by_unique_key_beside_a_delete_and_a_moving_key() {
        use crate::runtime::MutationTestPhase;
        let runtime = rt();
        for sql in [
            "SET CONFIG runtime.result_cache.enabled = false",
            "CREATE TABLE items (id INTEGER PRIMARY KEY, n INTEGER)",
            "INSERT INTO items (id, n) VALUES (1, 10), (2, 20), (3, 30)",
        ] {
            exec(&runtime, sql);
        }
        let seen = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let store = runtime.index_store_ref();
        let (probe, phases) = (runtime.clone(), seen.clone());
        *store.mutation_hook.lock() = Some(std::sync::Arc::new(move |table: &str, phase| {
            if table == "items" {
                // On this thread the read would take the snapshot of the write.
                let (send, answer) = std::sync::mpsc::channel();
                let probe = probe.clone();
                std::thread::spawn(move || {
                    let found = [1, 2, 9].map(|id| {
                        number_by_key(&probe, &format!("SELECT * FROM items WHERE id = {id}"))
                    });
                    send.send(found).unwrap();
                });
                let found = answer.recv_timeout(std::time::Duration::from_secs(30));
                let found = found.expect("the read waits for the write");
                phases.lock().unwrap().push((phase, found));
            }
        }));
        exec(&runtime, "DELETE FROM items WHERE id = 1");
        let while_deleting = std::mem::take(&mut *seen.lock().unwrap());
        exec(&runtime, "UPDATE items SET id = 9 WHERE id = 2");
        let while_moving = std::mem::take(&mut *seen.lock().unwrap());
        *store.mutation_hook.lock() = None;

        let row = |n: i64| Some(vec![Some(Value::Integer(n))]);
        assert!(!while_deleting.is_empty() && !while_moving.is_empty());
        for (phase, [deleted, other, none]) in &while_deleting {
            assert!(
                deleted.is_none() || *deleted == row(10),
                "{phase:?} {deleted:?}"
            );
            assert!(other.is_none() || *other == row(20), "{phase:?} {other:?}");
            assert_eq!(*none, None, "{phase:?}");
        }
        // The deletion counts from this moment, and the index still has the row.
        assert!(while_deleting.iter().any(|(phase, [deleted, ..])| {
            *phase == MutationTestPhase::DeleteVisibilityCommitted && deleted.is_none()
        }));
        for (phase, [deleted, from, to]) in &while_moving {
            assert_eq!(*deleted, None, "{phase:?}");
            assert!(from.is_none() || *from == row(20), "{phase:?} {from:?}");
            assert!(to.is_none() || *to == row(20), "{phase:?} {to:?}");
            assert!(from.is_none() || to.is_none(), "{phase:?}: one row twice");
        }
        for (id, expected) in [(1, None), (2, None), (3, row(30)), (9, row(20))] {
            let sql = format!("SELECT * FROM items WHERE id = {id}");
            assert_eq!(number_by_key(&runtime, &sql), expected, "{sql}");
            let rows = runtime.execute_query(&sql).unwrap().result.records;
            assert_eq!(rows.len(), usize::from(expected.is_some()), "{sql}");
        }
    }

    #[test]
    fn b1020_a_read_by_unique_key_still_passes_the_row_policy() {
        use crate::runtime::execution_context::{
            clear_current_auth_identity, set_current_auth_identity,
        };
        let runtime = rt();
        for sql in [
            "SET CONFIG runtime.result_cache.enabled = false",
            "CREATE TABLE plain (id INTEGER PRIMARY KEY, owner TEXT, n INTEGER)",
            "CREATE TABLE session (id INTEGER PRIMARY KEY, owner TEXT, n INTEGER)",
            "INSERT INTO plain (id, owner, n) VALUES (1, 'alice', 0), (2, 'bob', 0), (3, 'alice', 0)",
            "INSERT INTO session (id, owner, n) VALUES (1, 'alice', 0), (2, 'bob', 0), (3, 'alice', 0)",
            "CREATE POLICY own ON plain FOR SELECT TO read USING (owner = 'alice')",
            "CREATE POLICY own ON session FOR SELECT TO read USING (owner = CURRENT_USER())",
            "ALTER TABLE plain ENABLE ROW LEVEL SECURITY",
            "ALTER TABLE session ENABLE ROW LEVEL SECURITY",
        ] {
            exec(&runtime, sql);
        }
        let transaction = |statements: &'static [&'static str]| {
            let runtime = runtime.clone();
            std::thread::spawn(move || {
                set_current_connection_id(7_021);
                for sql in statements {
                    exec(&runtime, sql);
                }
                clear_current_connection_id();
            })
            .join()
            .unwrap();
        };
        let check = |when: &str| {
            set_current_auth_identity("alice".into(), crate::auth::Role::Read);
            for table in ["plain", "session"] {
                for (id, expected) in [(1, 1), (2, 0), (3, 1), (4, 0)] {
                    let sql = format!("SELECT * FROM {table} WHERE id = {id}");
                    let rows = runtime.execute_query(&sql).unwrap().result.records;
                    assert_eq!(rows.len(), expected, "{when}: {sql}");
                }
            }
            clear_current_auth_identity();
        };
        check("nobody writes");
        transaction(&[
            "BEGIN",
            "UPDATE plain SET n = 1 WHERE id = 3",
            "UPDATE session SET n = 1 WHERE id = 3",
            // Not visible to anybody yet: the row is still the one of Bob.
            "UPDATE plain SET owner = 'alice' WHERE id = 2",
            "UPDATE session SET owner = 'alice' WHERE id = 2",
        ]);
        check("a transaction is open");
        transaction(&["ROLLBACK"]);
        check("it was undone");
    }

    /// The policy reads a second table that an open transaction changes.
    #[test]
    fn b1020_a_read_by_unique_key_beside_a_policy_with_a_subquery() {
        use crate::runtime::execution_context::{
            clear_current_auth_identity, set_current_auth_identity,
        };
        let runtime = rt();
        for sql in [
            "SET CONFIG runtime.result_cache.enabled = false",
            "CREATE TABLE notes (id INTEGER PRIMARY KEY, n INTEGER)",
            "CREATE TABLE blocked (id INTEGER PRIMARY KEY, n INTEGER)",
            "INSERT INTO notes (id, n) VALUES (1, 0), (2, 0), (3, 0)",
            "INSERT INTO blocked (id, n) VALUES (2, 0), (3, 0)",
            "CREATE POLICY open_notes ON notes FOR SELECT TO read \
             USING (id NOT IN (SELECT id FROM blocked))",
            "ALTER TABLE notes ENABLE ROW LEVEL SECURITY",
        ] {
            exec(&runtime, sql);
        }
        let transaction = |statements: &'static [&'static str]| {
            let runtime = runtime.clone();
            std::thread::spawn(move || {
                set_current_connection_id(7_022);
                for sql in statements {
                    exec(&runtime, sql);
                }
                clear_current_connection_id();
            })
            .join()
            .unwrap();
        };
        let check = |when: &str| {
            set_current_auth_identity("alice".into(), crate::auth::Role::Read);
            for (id, expected) in [(1, 1), (2, 0), (3, 0)] {
                let sql = format!("SELECT * FROM notes WHERE id = {id}");
                let rows = runtime.execute_query(&sql).unwrap().result.records;
                assert_eq!(rows.len(), expected, "{when}: {sql}");
            }
            clear_current_auth_identity();
        };
        check("nobody writes");
        transaction(&[
            "BEGIN",
            // Nobody else sees any of this yet.
            "DELETE FROM blocked WHERE id = 2",
            "UPDATE blocked SET id = 9 WHERE id = 3",
            "UPDATE notes SET n = 1 WHERE id = 1",
        ]);
        check("a transaction is open");
        transaction(&["ROLLBACK"]);
        check("it was undone");
    }

    #[test]
    fn b127_universal_filters_match_direct_reads_across_checkpoint_and_vacuum() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("universal.rdb");
        let open = || {
            let rt = RedDBRuntime::with_options(
                RedDBOptions::persistent(&path).with_bounded_disk_residency(true),
            )
            .expect("paged runtime");
            exec(&rt, "SET CONFIG runtime.result_cache.enabled = false");
            rt
        };
        let verify = |rt: &RedDBRuntime, phase: &str| {
            for (collection, passport, prefix) in [
                ("travelers", "TAB1", ""),
                ("articles", "ABC123123", ""),
                ("social", "GRAPH1", ""),
                ("social", "GRAPH1", "label = 'person' AND "),
                ("flex_items", "FLEX1", ""),
                ("metrics", "TS1", ""),
                ("travelers", "ABSENT", ""),
            ] {
                let predicate = format!("{prefix}passport = '{passport}'");
                let direct = format!("SELECT * FROM {collection} WHERE {predicate}");
                let global = format!("SELECT * WHERE {predicate}");
                for sql in [&direct, &global] {
                    let result = rt.execute_query(sql).expect(sql);
                    let rows = &result.result.records;
                    assert_eq!(
                        rows.len(),
                        usize::from(passport != "ABSENT"),
                        "{phase}: {sql}"
                    );
                    if let Some(row) = rows.first() {
                        assert_eq!(
                            row.get("passport"),
                            Some(&Value::text(passport)),
                            "{phase}: {sql}"
                        );
                        if sql == &global {
                            assert_eq!(
                                row.get("rcollection"),
                                Some(&Value::text(collection)),
                                "{phase}: {sql}"
                            );
                        }
                    }
                }
            }
        };
        let rt = open();
        for sql in [
            "CREATE TABLE travelers (id INT PRIMARY KEY, passport TEXT) STRICT",
            "INSERT INTO travelers (id, passport) VALUES (1, 'TAB1')",
            "CREATE DOCUMENT articles",
            r#"INSERT INTO articles DOCUMENT VALUES ({"id":9,"passport":"ABC123123"})"#,
            "INSERT INTO social NODE (label, node_type, passport) VALUES ('person', 'Person', 'GRAPH1')",
            "CREATE TABLE flex_items (id INTEGER PRIMARY KEY, price INTEGER) FLEXIBLE",
            "INSERT INTO flex_items (id, price, passport) VALUES (101, 77, 'FLEX1')",
            "CREATE TIMESERIES metrics",
            "INSERT INTO metrics (metric, timestamp, value, passport) VALUES ('load', 1700000000000000000, 3.5, 'TS1')",
        ] {
            exec(&rt, sql);
        }
        verify(&rt, "resident");
        rt.db().store().persist().expect("checkpoint");
        drop(rt);

        let rt = open();
        for collection in ["articles", "social", "flex_items", "metrics"] {
            assert!(
                rt.db()
                    .store()
                    .get_collection(collection)
                    .expect(collection)
                    .has_backing(),
                "expected paged backing for {collection}"
            );
        }
        verify(&rt, "reopened");
        exec(
            &rt,
            r#"INSERT INTO articles DOCUMENT VALUES ({"id":19,"flag":2})"#,
        );
        exec(&rt, "INSERT INTO social NODE (label, node_type, region) VALUES ('other', 'Person', 'south')");
        exec(&rt, "INSERT INTO flex_items (id, price) VALUES (102, 99)");
        exec(&rt, "INSERT INTO metrics (metric, timestamp, value) VALUES ('load', 1700000000000000001, 4.0)");
        verify(&rt, "overlay without passport");
        exec(&rt, "UPDATE flex_items SET price = 33 WHERE id = 101");
        exec(&rt, "VACUUM");
        verify(&rt, "vacuum");
        rt.db().store().persist().expect("checkpoint after vacuum");
        drop(rt);
        verify(&open(), "second reopen");
    }

    #[test]
    fn b127_universal_search_keeps_custom_fields_after_switch_to_strict() {
        let rt = rt();
        exec(&rt, "CREATE TABLE entries (id INT PRIMARY KEY)");
        exec(&rt, "INSERT INTO entries (id, passport) VALUES (1, 'KEPT')");
        let check = || {
            for sql in [
                "SELECT * FROM entries WHERE passport = 'KEPT'",
                "SELECT * WHERE passport = 'KEPT'",
            ] {
                let result = rt.execute_query(sql).expect(sql);
                assert_eq!(result.result.records.len(), 1, "{sql}");
                let row = &result.result.records[0];
                assert_eq!(row.get("id"), Some(&Value::Integer(1)), "{sql}");
                assert_eq!(row.get("passport"), Some(&Value::text("KEPT")), "{sql}");
            }
        };
        check();
        exec(&rt, "ALTER TABLE entries SET STRICT = true");
        check();
    }

    #[test]
    fn global_attribute_candidates_use_declared_columns_but_keep_dynamic_collections() {
        let rt = rt();
        exec(
            &rt,
            "CREATE TABLE travelers (passport TEXT, name TEXT) STRICT",
        );
        exec(&rt, "CREATE TABLE pets (tag TEXT, name TEXT) STRICT");
        exec(&rt, "CREATE VECTOR embeddings DIM 2 METRIC cosine");
        exec(&rt, "CREATE TIMESERIES metrics RETENTION 7 d");
        exec(&rt, "CREATE QUEUE jobs");
        exec(
            &rt,
            "INSERT INTO social NODE (label, node_type, passport) \
             VALUES ('person', 'Person', 'ABC123123')",
        );
        exec(
            &rt,
            "INSERT INTO places NODE (label, node_type, name) \
             VALUES ('city', 'Place', 'Paris')",
        );

        let query = match reddb_rql::parser::parse("SELECT * WHERE passport = 'ABC123123'")
            .expect("parse")
            .query
        {
            QueryExpr::Table(query) => query,
            other => panic!("expected table query, got {other:?}"),
        };
        let filter = Filter::Compare {
            field: FieldRef::column("", "passport"),
            op: CompareOp::Eq,
            value: Value::text("ABC123123"),
        };
        let candidates =
            super::universal_candidate_collections_for_filter(&rt.db(), &query, &filter)
                .expect("plain attribute filter should produce candidates");

        for expected in [
            "travelers",
            "social",
            "places",
            "metrics",
            "embeddings",
            "jobs",
        ] {
            assert!(
                candidates.iter().any(|name| name == expected),
                "missing {expected} from {candidates:?}"
            );
        }
        assert!(!candidates.iter().any(|name| name == "pets"));

        let payload_fields = vec!["payload".to_string()];
        assert!(super::universal_collection_may_have_fields(
            &rt.db(),
            "jobs",
            &payload_fields
        ));
        assert!(!super::universal_collection_may_have_fields(
            &rt.db(),
            "travelers",
            &payload_fields
        ));
    }

    #[test]
    fn a_statement_searches_the_index_of_its_equality_once() {
        use crate::runtime::index_store::HASH_INDEX_SEARCHES;

        let rt = rt();
        exec(
            &rt,
            "CREATE TABLE searched_once (code INTEGER, item TEXT, note TEXT)",
        );
        exec(
            &rt,
            "INSERT INTO searched_once (code, item, note) VALUES
                (1, 'a', 'x'), (2, 'b', 'x'), (2, 'c', 'y')",
        );
        exec(
            &rt,
            "CREATE INDEX searched_once_code ON searched_once (code) USING HASH",
        );
        for (condition, rows) in [
            ("code = 2", 2),
            ("code = 2 LIMIT 1", 1),
            ("code = 9", 0),
            ("code = 2 AND note > 'x'", 1),
            // Without an index the answer "there is none" is kept too.
            ("item = 'b'", 1),
        ] {
            let sql = format!("SELECT item FROM searched_once WHERE {condition}");
            let QueryExpr::Table(query) = reddb_rql::parser::parse(&sql).expect("parse").query
            else {
                panic!("table query")
            };
            HASH_INDEX_SEARCHES.set(0);
            let records = super::execute_runtime_canonical_table_query_indexed(
                &rt.db(),
                &query,
                Some(rt.index_store_ref()),
            )
            .expect(&sql);
            assert_eq!(records.len(), rows, "{sql}");
            assert_eq!(HASH_INDEX_SEARCHES.get(), 1, "{sql}");
        }
    }

    #[test]
    fn bigint_primary_key_uses_hash_index_for_eq_and_in_and_deduplicates() {
        let rt = rt();
        exec(
            &rt,
            "CREATE TABLE pk_big (id BIGINT PRIMARY KEY, label TEXT)",
        );
        let values = (1..=20)
            .map(|i| format!("({i}, 'row-{i}')"))
            .collect::<Vec<_>>()
            .join(", ");
        exec(
            &rt,
            &format!("INSERT INTO pk_big (id, label) VALUES {values}"),
        );

        // Verify BIGINT uses the compact 8-byte hash key encoding and hits the PK hash index directly.
        let key = super::super::helpers::hash_lookup_key(&Value::BigInt(12))
            .expect("BIGINT must produce a hash lookup key");
        assert_eq!(key.as_ref(), &12_i64.to_le_bytes());
        let idx = rt
            .index_store_ref()
            .find_hash_index_for_column("pk_big", "id")
            .expect("BIGINT PRIMARY KEY must register a hash index");
        let hits = rt
            .index_store_ref()
            .hash_lookup("pk_big", idx.hash_lookup_name().as_ref(), key.as_ref())
            .expect("hash lookup");
        assert_eq!(hits.len(), 1, "BIGINT PK hash lookup must find exact row");

        // Point equality hit and miss.
        let hit = rt
            .execute_query("SELECT id, label FROM pk_big WHERE id = 12")
            .expect("pk eq");
        assert_eq!(hit.result.records.len(), 1);
        assert_eq!(hit.result.records[0].get("id"), Some(&Value::BigInt(12)));
        assert_eq!(
            hit.result.records[0].get("label"),
            Some(&Value::text("row-12"))
        );
        let miss = rt
            .execute_query("SELECT id, label FROM pk_big WHERE id = 999999")
            .expect("pk eq miss");
        assert!(miss.result.records.is_empty());

        // IN lookup via hash index deduplicates repeated keys and ignores absent keys.
        let in_hit = rt
            .execute_query(
                "SELECT id, label FROM pk_big WHERE id IN (3, 7, 3, 15, 999) ORDER BY id",
            )
            .expect("pk in");
        let ids: Vec<_> = in_hit
            .result
            .records
            .iter()
            .filter_map(|r| r.get("id").cloned())
            .collect();
        assert_eq!(
            ids,
            vec![Value::BigInt(3), Value::BigInt(7), Value::BigInt(15)]
        );

        let in_miss = rt
            .execute_query("SELECT id FROM pk_big WHERE id IN (998, 999)")
            .expect("pk in miss");
        assert!(in_miss.result.records.is_empty());
    }

    #[test]
    fn parameterized_between_and_in_use_indexes_and_match_literal_results() {
        let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
        rt.execute_query(
            "CREATE TABLE page_items (id BIGINT PRIMARY KEY, org_id BIGINT NOT NULL, score DOUBLE PRECISION NOT NULL, title TEXT NOT NULL)",
        )
        .expect("create table");
        rt.execute_query("CREATE INDEX page_items_org_score_idx ON page_items (org_id, score)")
            .expect("create composite index");

        let mut vals = Vec::new();
        for i in 1..=600i64 {
            let org_id = (i % 10) + 1;
            let score = (i % 100) as f64 * 10.0 + 0.5;
            vals.push(format!("({i}, {org_id}, {score:.1}, 'item-{i}')"));
        }
        rt.execute_query(&format!(
            "INSERT INTO page_items (id, org_id, score, title) VALUES {}",
            vals.join(", ")
        ))
        .expect("seed");

        let lit_page = rt
            .execute_query(
                "SELECT id, title, score FROM page_items \
                 WHERE org_id = 3 AND score BETWEEN 100.0 AND 700.0 \
                 ORDER BY score DESC, id ASC LIMIT 10 OFFSET 2",
            )
            .expect("literal page");
        let param_page = rt
            .execute_query_with_params(
                "SELECT id, title, score FROM page_items \
                 WHERE org_id = $1 AND score BETWEEN $2 AND $3 \
                 ORDER BY score DESC, id ASC LIMIT 10 OFFSET 2",
                &[Value::BigInt(3), Value::Float(100.0), Value::Float(700.0)],
            )
            .expect("param page");
        assert_eq!(
            param_page.result.records.len(),
            lit_page.result.records.len()
        );
        assert!(!param_page.result.records.is_empty());
        for (a, b) in param_page
            .result
            .records
            .iter()
            .zip(lit_page.result.records.iter())
        {
            assert_eq!(a.get("id"), b.get("id"));
            assert_eq!(a.get("score"), b.get("score"));
        }

        // NULL bound on BETWEEN must preserve SQL 3VL (returns 0 rows).
        let null_between = rt
            .execute_query_with_params(
                "SELECT id FROM page_items WHERE org_id = $1 AND score BETWEEN $2 AND $3",
                &[Value::BigInt(3), Value::Null, Value::Float(700.0)],
            )
            .expect("null between");
        assert!(null_between.result.records.is_empty());

        // Parameterized IN ($1, $2, $3) lowers to Filter::In and hits PK Hash index.
        let param_in = rt
            .execute_query_with_params(
                "SELECT id, title FROM page_items WHERE id IN ($1, $2, $3) ORDER BY id",
                &[Value::BigInt(5), Value::BigInt(250), Value::BigInt(599)],
            )
            .expect("param in");
        let ids: Vec<_> = param_in
            .result
            .records
            .iter()
            .filter_map(|r| r.get("id").cloned())
            .collect();
        assert_eq!(
            ids,
            vec![Value::BigInt(5), Value::BigInt(250), Value::BigInt(599)]
        );
    }

    #[test]
    fn skewed_and_disordered_multi_index_intersection_preserves_order_range_and_deletes() {
        let rt = RedDBRuntime::with_options(
            RedDBOptions::in_memory().with_memory_budget(32 * 1024 * 1024),
        )
        .expect("runtime");
        for sql in [
            "CREATE TABLE skew_and (id INT PRIMARY KEY, rare INT, common INT, score INT, tag TEXT)",
            "CREATE INDEX idx_skew_rare ON skew_and (rare) USING HASH",
            "CREATE INDEX idx_skew_common ON skew_and (common) USING HASH",
            "CREATE INDEX idx_skew_score ON skew_and (score) USING BTREE",
        ] {
            rt.execute_query(sql).expect("ddl");
        }

        // 1,024 rows: `common = 1` matches 1,000 rows, `rare = 1` matches 8 rows (IDs 100..=800 step 100).
        for batch in (0..1024i64).step_by(128) {
            let vals: Vec<String> = (batch..batch + 128)
                .map(|id| {
                    let common = if id < 1000 { 1 } else { 2 };
                    let rare = if id >= 100 && id <= 800 && id % 100 == 0 {
                        1
                    } else {
                        0
                    };
                    let tag = if id == 400 { "skip" } else { "keep" };
                    format!("({id}, {rare}, {common}, {id}, '{tag}')")
                })
                .collect();
            rt.execute_query(&format!(
                "INSERT INTO skew_and (id, rare, common, score, tag) VALUES {}",
                vals.join(", ")
            ))
            .expect("seed");
        }

        let extract_ids = |res: &crate::RuntimeQueryResult| -> Vec<i64> {
            res.result
                .records
                .iter()
                .map(|r| match r.get("id") {
                    Some(Value::Integer(v)) => *v,
                    other => panic!("expected Integer id, got {other:?}"),
                })
                .collect()
        };

        // 1. Skewed sorted fast path (8 vs 1,000) with residual filter, ORDER BY, LIMIT, OFFSET.
        let r1 = rt
            .execute_query(
                "SELECT id FROM skew_and WHERE rare = 1 AND common = 1 AND tag = 'keep' \
                 ORDER BY id DESC LIMIT 3 OFFSET 1",
            )
            .expect("skewed eq");
        assert_eq!(extract_ids(&r1), vec![700, 600, 500]);

        // 2. Empty predicate short-circuit.
        let empty = rt
            .execute_query("SELECT id FROM skew_and WHERE rare = 9999 AND common = 1")
            .expect("empty eq");
        assert!(empty.result.records.is_empty());

        // 3. Delete rows in the middle of `common = 1` so HashIndex::swap_remove disorders its
        //    posting list, exercising the tiny 64-bucket unordered bitset path!
        rt.execute_query("DELETE FROM skew_and WHERE id IN (5, 50, 200, 350)")
            .expect("delete to disorder postings");
        let r2 = rt
            .execute_query("SELECT id FROM skew_and WHERE rare = 1 AND common = 1 ORDER BY id ASC")
            .expect("disordered eq");
        assert_eq!(extract_ids(&r2), vec![100, 300, 400, 500, 600, 700, 800]);

        // 4. Combined multi-index eq AND + sorted range filter + ORDER BY + LIMIT/OFFSET.
        let r3 = rt
            .execute_query(
                "SELECT id FROM skew_and \
                 WHERE rare = 1 AND common = 1 AND score BETWEEN 150 AND 750 \
                 ORDER BY id DESC LIMIT 3 OFFSET 1",
            )
            .expect("eq + range");
        assert_eq!(extract_ids(&r3), vec![600, 500, 400]);

        assert_eq!(
            rt.memory_accounting()
                .used_bytes(crate::storage::memory_pools::MemoryPool::QueryBuffers),
            0,
            "all candidate workspaces must be released"
        );
    }

    #[test]
    fn b152_filtered_topk_requires_complete_non_null_timestamps() {
        use crate::runtime::impl_timeseries::hypertable_block_cache as ht_cache;

        // Admission and skip counters are process-wide.
        if crate::ran_with_test_env(&[]) {
            return;
        }
        let dir = tempfile::tempdir().expect("tempdir");
        let rt = RedDBRuntime::with_options(
            RedDBOptions::persistent(dir.path().join("topk.rdb"))
                .with_memory_budget(64 * 1024 * 1024)
                .with_bounded_disk_residency(true)
                .with_auto_checkpoint(0),
        )
        .expect("runtime");
        exec(&rt, "SET CONFIG runtime.result_cache.enabled = false");
        exec(
            &rt,
            "CREATE HYPERTABLE ht_chrono TIME_COLUMN ts CHUNK_INTERVAL '10s'",
        );
        const BASE: i64 = 1_700_000_000_000_000_000;
        for start in (0..2600).step_by(200) {
            let rows = (start..start + 200)
                .map(|i| format!("({},{},{i})", BASE + i * 1_000_000, i % 16))
                .collect::<Vec<_>>();
            exec(
                &rt,
                &format!(
                    "INSERT INTO ht_chrono (ts,device_id,metric_val) VALUES {}",
                    rows.join(",")
                ),
            );
        }
        rt.checkpoint().expect("checkpoint non-null base");
        let check = |device: i64, order: &str, null_first: bool| {
            let sql = format!(
                "SELECT ts, metric_val FROM ht_chrono WHERE device_id = {device} ORDER BY ts {order} LIMIT 10"
            );
            let records = rt
                .execute_query(&sql)
                .expect("filtered top ten")
                .result
                .records;
            assert_eq!(records.len(), 10);
            let mut rows = (device..2600).step_by(16).collect::<Vec<_>>();
            if order.starts_with("DESC") {
                rows.reverse();
            }
            for (rank, record) in records.iter().enumerate() {
                let is_null = null_first && rank == 0;
                let expected = if is_null {
                    999555
                } else {
                    rows[rank - usize::from(null_first)]
                };
                assert_eq!(
                    record.get("metric_val"),
                    Some(&Value::Integer(expected)),
                    "{sql} rank {rank}"
                );
                assert_eq!(
                    record.get("ts") == Some(&Value::Null),
                    is_null,
                    "{sql} rank {rank}"
                );
            }
        };
        let before = ht_cache::telemetry_snapshot();
        for device in 0..16 {
            check(device, "DESC", false);
        }
        let after = ht_cache::telemetry_snapshot();
        assert_eq!(after.topk_admitted - before.topk_admitted, 16);
        assert_eq!(after.topk_blocks_skipped - before.topk_blocks_skipped, 144);
        assert_eq!(after.topk_blocks_total - before.topk_blocks_total, 176);

        // First the matching NULL is resident, then it is in the sealed base.
        exec(
            &rt,
            "INSERT INTO ht_chrono (ts,device_id,metric_val) VALUES (NULL,7,999555)",
        );
        for checkpoint in [false, true] {
            if checkpoint {
                rt.checkpoint().expect("checkpoint NULL");
            }
            for (order, first) in [
                ("DESC", true),
                ("DESC NULLS FIRST", true),
                ("DESC NULLS LAST", false),
                ("ASC NULLS FIRST", true),
            ] {
                check(7, order, first);
            }
            assert_eq!(
                ht_cache::telemetry_snapshot().topk_admitted,
                after.topk_admitted
            );
        }

        // An aggregate can publish a partial fence missing the final NULL row.
        let manager = rt
            .db()
            .store()
            .get_collection("ht_chrono")
            .expect("hypertable");
        manager
            .try_with_pinned_backing(|view| {
                assert_eq!(view.total_entities(), 2601);
                let mut learner = ht_cache::HypertableFenceLearner::new("ts");
                let mut cursor = view.source().cursor()?;
                for _ in 0..2600 {
                    let record = cursor.next_record(usize::MAX)?.expect("base row");
                    learner.observe(&view.decode_base_record(&record, usize::MAX)?);
                }
                let partial = learner.finish_in_range(2600, 2601).expect("partial fence");
                ht_cache::store_cached_fence("ht_chrono", "ts", view, partial, true);
                Ok(())
            })
            .expect("read backing")
            .expect("paged base");
        check(7, "DESC", true);
        assert_eq!(
            ht_cache::telemetry_snapshot().topk_admitted,
            after.topk_admitted
        );
    }

    #[test]
    fn b107_desc_nulls_first_last_and_default_plain_topk_btree_group_window_and_reopen() {
        let dir = tempfile::tempdir().expect("tempdir");
        let db_path = dir.path().join("b107_desc_nulls.rdb");
        let opts = crate::RedDBOptions::persistent(&db_path)
            .with_memory_budget(64 * 1024 * 1024)
            .with_bounded_disk_residency(true)
            .with_auto_checkpoint(0);

        let verify_all = |rt: &crate::runtime::RedDBRuntime, phase: &str| {
            let single = |sql: &str, col: &str| -> Value {
                let res = rt.execute_query(sql).expect(sql);
                assert_eq!(res.result.records.len(), 1, "{phase}: {sql}");
                res.result.records[0]
                    .get(col)
                    .cloned()
                    .unwrap_or(Value::Null)
            };
            let col_vals = |sql: &str, col: &str| -> Vec<Value> {
                let res = rt.execute_query(sql).expect(sql);
                res.result
                    .records
                    .iter()
                    .map(|r| r.get(col).cloned().unwrap_or(Value::Null))
                    .collect()
            };

            // 1. Plain 4-row table: DESC/ASC x NULLS LAST / NULLS FIRST / default
            assert_eq!(
                single(
                    "SELECT amount FROM b107_orders ORDER BY amount DESC NULLS LAST LIMIT 1",
                    "amount"
                ),
                Value::BigInt(23),
                "{phase}: DESC NULLS LAST LIMIT 1"
            );
            assert_eq!(
                single(
                    "SELECT amount FROM b107_orders ORDER BY amount DESC NULLS FIRST LIMIT 1",
                    "amount"
                ),
                Value::Null,
                "{phase}: DESC NULLS FIRST LIMIT 1"
            );
            assert_eq!(
                single(
                    "SELECT amount FROM b107_orders ORDER BY amount DESC LIMIT 1",
                    "amount"
                ),
                Value::Null,
                "{phase}: DESC default (NULLS FIRST) LIMIT 1"
            );
            assert_eq!(
                single(
                    "SELECT amount FROM b107_orders ORDER BY amount ASC NULLS LAST LIMIT 1",
                    "amount"
                ),
                Value::BigInt(10),
                "{phase}: ASC NULLS LAST LIMIT 1"
            );
            assert_eq!(
                single(
                    "SELECT amount FROM b107_orders ORDER BY amount ASC LIMIT 1",
                    "amount"
                ),
                Value::BigInt(10),
                "{phase}: ASC default (NULLS LAST) LIMIT 1"
            );
            assert_eq!(
                single(
                    "SELECT amount FROM b107_orders ORDER BY amount ASC NULLS FIRST LIMIT 1",
                    "amount"
                ),
                Value::Null,
                "{phase}: ASC NULLS FIRST LIMIT 1"
            );
            assert_eq!(
                col_vals(
                    "SELECT amount FROM b107_orders ORDER BY amount DESC NULLS LAST",
                    "amount"
                ),
                vec![
                    Value::BigInt(23),
                    Value::BigInt(18),
                    Value::BigInt(10),
                    Value::Null
                ],
                "{phase}: full DESC NULLS LAST"
            );
            assert_eq!(
                col_vals(
                    "SELECT amount FROM b107_orders ORDER BY amount DESC NULLS FIRST",
                    "amount"
                ),
                vec![
                    Value::Null,
                    Value::BigInt(23),
                    Value::BigInt(18),
                    Value::BigInt(10)
                ],
                "{phase}: full DESC NULLS FIRST"
            );

            // 2. Top-K quickselect & streaming Top-K path (> 50 rows, LIMIT 2)
            assert_eq!(
                col_vals(
                    "SELECT amount FROM b107_big ORDER BY amount DESC NULLS LAST LIMIT 2",
                    "amount"
                ),
                vec![Value::BigInt(560), Value::BigInt(550)],
                "{phase}: big Top-K DESC NULLS LAST"
            );
            assert_eq!(
                col_vals(
                    "SELECT amount FROM b107_big ORDER BY amount DESC NULLS FIRST LIMIT 2",
                    "amount"
                ),
                vec![Value::Null, Value::Null],
                "{phase}: big Top-K DESC NULLS FIRST"
            );
            assert_eq!(
                col_vals(
                    "SELECT amount FROM b107_big ORDER BY amount ASC NULLS LAST LIMIT 2",
                    "amount"
                ),
                vec![Value::BigInt(10), Value::BigInt(20)],
                "{phase}: big Top-K ASC NULLS LAST"
            );
            assert_eq!(
                col_vals(
                    "SELECT amount FROM b107_big ORDER BY amount ASC NULLS FIRST LIMIT 2",
                    "amount"
                ),
                vec![Value::Null, Value::Null],
                "{phase}: big Top-K ASC NULLS FIRST"
            );

            // 3. GROUP BY SUM(amount) DESC NULLS LAST / FIRST + alias + NULL group key
            let grp_last = rt
                .execute_query(
                    "SELECT bucket, SUM(amount) AS s FROM b107_orders \
                     GROUP BY bucket ORDER BY SUM(amount) DESC NULLS LAST, bucket ASC LIMIT 1",
                )
                .expect("group sum desc nulls last");
            assert_eq!(
                (
                    grp_last.result.records[0].get("bucket"),
                    grp_last.result.records[0].get("s")
                ),
                (Some(&Value::Integer(2)), Some(&Value::Integer(33))),
                "{phase}: GROUP BY SUM DESC NULLS LAST"
            );

            let grp_alias_last = rt
                .execute_query(
                    "SELECT bucket, SUM(amount) AS s FROM b107_orders \
                     GROUP BY bucket ORDER BY s DESC NULLS LAST, bucket ASC LIMIT 1",
                )
                .expect("group sum alias desc nulls last");
            assert_eq!(
                (
                    grp_alias_last.result.records[0].get("bucket"),
                    grp_alias_last.result.records[0].get("s")
                ),
                (Some(&Value::Integer(2)), Some(&Value::Integer(33))),
                "{phase}: GROUP BY alias DESC NULLS LAST"
            );

            let grp_first = rt
                .execute_query(
                    "SELECT bucket, SUM(amount) AS s FROM b107_orders \
                     GROUP BY bucket ORDER BY SUM(amount) DESC NULLS FIRST, bucket ASC LIMIT 1",
                )
                .expect("group sum desc nulls first");
            assert_eq!(
                (
                    grp_first.result.records[0].get("bucket"),
                    grp_first.result.records[0].get("s")
                ),
                (Some(&Value::Integer(1)), Some(&Value::Null)),
                "{phase}: GROUP BY SUM DESC NULLS FIRST"
            );

            // GROUP BY nullable key DESC NULLS LAST vs DESC NULLS FIRST
            assert_eq!(
                col_vals(
                    "SELECT grp, COUNT(*) AS c FROM b107_null_grp \
                     GROUP BY grp ORDER BY grp DESC NULLS LAST",
                    "grp"
                ),
                vec![Value::Integer(20), Value::Integer(10), Value::Null],
                "{phase}: GROUP BY key DESC NULLS LAST"
            );
            assert_eq!(
                col_vals(
                    "SELECT grp, COUNT(*) AS c FROM b107_null_grp \
                     GROUP BY grp ORDER BY grp DESC NULLS FIRST",
                    "grp"
                ),
                vec![Value::Null, Value::Integer(20), Value::Integer(10)],
                "{phase}: GROUP BY key DESC NULLS FIRST"
            );

            // 4. Window function OVER (ORDER BY amount DESC NULLS LAST / FIRST)
            let win_last = rt
                .execute_query(
                    "SELECT doc_id, ROW_NUMBER() OVER (ORDER BY amount DESC NULLS LAST) AS rn \
                     FROM b107_orders ORDER BY rn ASC",
                )
                .expect("window desc nulls last");
            let win_ids_last: Vec<Value> = win_last
                .result
                .records
                .iter()
                .map(|r| r.get("doc_id").cloned().unwrap_or(Value::Null))
                .collect();
            assert_eq!(
                win_ids_last,
                vec![
                    Value::Integer(2),
                    Value::Integer(4),
                    Value::Integer(3),
                    Value::Integer(1)
                ],
                "{phase}: window DESC NULLS LAST"
            );
            let win_first = rt
                .execute_query(
                    "SELECT doc_id, ROW_NUMBER() OVER (ORDER BY amount DESC NULLS FIRST) AS rn \
                     FROM b107_orders ORDER BY rn ASC",
                )
                .expect("window desc nulls first");
            let win_ids_first: Vec<Value> = win_first
                .result
                .records
                .iter()
                .map(|r| r.get("doc_id").cloned().unwrap_or(Value::Null))
                .collect();
            assert_eq!(
                win_ids_first,
                vec![
                    Value::Integer(1),
                    Value::Integer(2),
                    Value::Integer(4),
                    Value::Integer(3)
                ],
                "{phase}: window DESC NULLS FIRST"
            );
        };

        // Phase 1: resident without index, then with BTREE(amount), then checkpointed.
        {
            let rt = crate::runtime::RedDBRuntime::with_options(opts.clone()).expect("open");
            rt.execute_query("SET CONFIG runtime.result_cache.enabled = false")
                .expect("disable cache");
            rt.execute_query(
                "CREATE TABLE b107_orders (doc_id INT PRIMARY KEY, score INT, bucket INT, amount BIGINT)",
            )
            .expect("create b107_orders");
            rt.execute_query(
                "INSERT INTO b107_orders (doc_id, score, bucket, amount) VALUES \
                 (1, 10, 1, NULL), (2, 40, 2, 23), (3, 20, 2, 10), (4, 30, 3, 18)",
            )
            .expect("seed b107_orders");

            rt.execute_query("CREATE TABLE b107_big (id INT PRIMARY KEY, amount BIGINT)")
                .expect("create b107_big");
            let mut big_vals = Vec::with_capacity(64);
            for i in 1..=56i64 {
                big_vals.push(format!("({i}, {})", i * 10));
            }
            for i in 57..=64i64 {
                big_vals.push(format!("({i}, NULL)"));
            }
            rt.execute_query(&format!(
                "INSERT INTO b107_big (id, amount) VALUES {}",
                big_vals.join(",")
            ))
            .expect("seed b107_big");

            rt.execute_query("CREATE TABLE b107_null_grp (id INT PRIMARY KEY, grp INT, v INT)")
                .expect("create b107_null_grp");
            rt.execute_query(
                "INSERT INTO b107_null_grp (id, grp, v) VALUES \
                 (1, NULL, 5), (2, 10, 1), (3, 20, 2), (4, NULL, 7)",
            )
            .expect("seed b107_null_grp");

            verify_all(&rt, "resident_noindex");

            rt.execute_query("CREATE INDEX idx_b107_amt ON b107_orders (amount) USING BTREE")
                .expect("create btree on b107_orders");
            rt.execute_query("CREATE INDEX idx_b107_big_amt ON b107_big (amount) USING BTREE")
                .expect("create btree on b107_big");
            rt.execute_query("CREATE INDEX idx_b107_grp_v ON b107_null_grp (grp, v) USING BTREE")
                .expect("create covering btree on b107_null_grp");

            verify_all(&rt, "resident_btree");

            rt.checkpoint().expect("checkpoint");
            verify_all(&rt, "backed_btree");
        }

        // Phase 2: cold reopen from disk.
        {
            let rt = crate::runtime::RedDBRuntime::with_options(opts).expect("reopen");
            rt.execute_query("SET CONFIG runtime.result_cache.enabled = false")
                .expect("disable cache");
            verify_all(&rt, "reopen_btree");
        }
    }

    #[test]
    fn b107_standalone_order_by_output_alias_and_source_col_resident_filtered_and_reopen() {
        let dir = tempfile::tempdir().expect("tempdir");
        let db_path = dir.path().join("b107_alias_order.rdb");
        let opts = crate::RedDBOptions::persistent(&db_path)
            .with_memory_budget(64 * 1024 * 1024)
            .with_bounded_disk_residency(true)
            .with_auto_checkpoint(0);

        let verify_alias_queries = |rt: &crate::runtime::RedDBRuntime, phase: &str| {
            let doc_ids = |sql: &str| -> Vec<i64> {
                let res = rt.execute_query(sql).expect(sql);
                res.result
                    .records
                    .iter()
                    .map(|r| match r.get("doc_id") {
                        Some(Value::Integer(n)) => *n,
                        other => {
                            panic!("{phase}: expected Integer doc_id for `{sql}`, got {other:?}")
                        }
                    })
                    .collect()
            };

            // 1. Unaliased control
            assert_eq!(
                doc_ids(
                    "SELECT doc_id, score FROM b107_docs ORDER BY score DESC, doc_id ASC LIMIT 2"
                ),
                vec![2, 4],
                "{phase}: plain ORDER BY score DESC"
            );
            assert_eq!(
                doc_ids("SELECT doc_id FROM b107_docs ORDER BY score DESC, doc_id ASC LIMIT 2"),
                vec![2, 4],
                "{phase}: non-projected ORDER BY score DESC"
            );

            // 2. ORDER BY source column on aliased projection (must preserve alias output column!)
            let src_res = rt
                .execute_query(
                    "SELECT doc_id, score AS ord_score FROM b107_docs \
                     ORDER BY score DESC, doc_id ASC LIMIT 2",
                )
                .expect("order by source col on aliased projection");
            assert_eq!(src_res.result.columns, vec!["doc_id", "ord_score"]);
            assert_eq!(
                src_res.result.records[0].get("doc_id"),
                Some(&Value::Integer(2)),
                "{phase}: source col row 0"
            );
            assert_eq!(
                src_res.result.records[0].get("ord_score"),
                Some(&Value::Integer(40)),
                "{phase}: source col ord_score 0"
            );
            assert_eq!(
                src_res.result.records[1].get("doc_id"),
                Some(&Value::Integer(4)),
                "{phase}: source col row 1"
            );

            // 3. ORDER BY output alias (unfiltered)
            let alias_res = rt
                .execute_query(
                    "SELECT doc_id, score AS ord_score FROM b107_docs \
                     ORDER BY ord_score DESC, doc_id ASC LIMIT 2",
                )
                .expect("order by output alias unfiltered");
            assert_eq!(alias_res.result.columns, vec!["doc_id", "ord_score"]);
            assert_eq!(
                alias_res.result.records[0].get("doc_id"),
                Some(&Value::Integer(2)),
                "{phase}: output alias row 0"
            );
            assert_eq!(
                alias_res.result.records[0].get("ord_score"),
                Some(&Value::Integer(40)),
                "{phase}: output alias ord_score 0"
            );
            assert_eq!(
                alias_res.result.records[1].get("doc_id"),
                Some(&Value::Integer(4)),
                "{phase}: output alias row 1"
            );
            assert_eq!(
                alias_res.result.records[1].get("ord_score"),
                Some(&Value::Integer(30)),
                "{phase}: output alias ord_score 1"
            );

            // 4. ORDER BY output alias (filtered WHERE clause)
            let filt_res = rt
                .execute_query(
                    "SELECT doc_id, score AS ord_score FROM b107_docs \
                     WHERE bucket >= 1 ORDER BY ord_score DESC, doc_id ASC LIMIT 2",
                )
                .expect("order by output alias filtered");
            assert_eq!(filt_res.result.columns, vec!["doc_id", "ord_score"]);
            assert_eq!(
                filt_res.result.records[0].get("doc_id"),
                Some(&Value::Integer(2)),
                "{phase}: filtered output alias row 0"
            );
            assert_eq!(
                filt_res.result.records[1].get("doc_id"),
                Some(&Value::Integer(4)),
                "{phase}: filtered output alias row 1"
            );

            // 5. ORDER BY output alias with NULLS LAST / FIRST
            let null_alias_res = rt
                .execute_query(
                    "SELECT doc_id, amount AS ord_amt FROM b107_docs \
                     ORDER BY ord_amt DESC NULLS LAST LIMIT 1",
                )
                .expect("order by nullable output alias DESC NULLS LAST");
            assert_eq!(
                null_alias_res.result.records[0].get("doc_id"),
                Some(&Value::Integer(2)),
                "{phase}: nullable output alias DESC NULLS LAST"
            );
            assert_eq!(
                null_alias_res.result.records[0].get("ord_amt"),
                Some(&Value::BigInt(23)),
                "{phase}: nullable output alias value"
            );

            // 6. Computed expression alias in ORDER BY
            let expr_res = rt
                .execute_query(
                    "SELECT doc_id, score + 1 AS ord_score FROM b107_docs \
                     ORDER BY ord_score DESC, doc_id ASC LIMIT 2",
                )
                .expect("order by computed expression alias");
            assert_eq!(
                expr_res.result.records[0].get("doc_id"),
                Some(&Value::Integer(2)),
                "{phase}: computed alias row 0"
            );
            assert_eq!(
                expr_res.result.records[1].get("doc_id"),
                Some(&Value::Integer(4)),
                "{phase}: computed alias row 1"
            );
        };

        {
            let rt = crate::runtime::RedDBRuntime::with_options(opts.clone()).expect("open");
            rt.execute_query("SET CONFIG runtime.result_cache.enabled = false")
                .expect("disable cache");
            rt.execute_query(
                "CREATE TABLE b107_docs (doc_id INT PRIMARY KEY, score INT, bucket INT, amount BIGINT)",
            )
            .expect("create b107_docs");
            rt.execute_query(
                "INSERT INTO b107_docs (doc_id, score, bucket, amount) VALUES \
                 (1, 10, 1, NULL), (2, 40, 2, 23), (3, 20, 2, 10), (4, 30, 3, 18)",
            )
            .expect("seed b107_docs");

            verify_alias_queries(&rt, "resident_noindex");

            rt.execute_query("CREATE INDEX idx_b107_score ON b107_docs (score) USING BTREE")
                .expect("create score btree");
            verify_alias_queries(&rt, "resident_btree");

            rt.checkpoint().expect("checkpoint");
            verify_alias_queries(&rt, "backed_btree");
        }

        {
            let rt = crate::runtime::RedDBRuntime::with_options(opts).expect("reopen");
            rt.execute_query("SET CONFIG runtime.result_cache.enabled = false")
                .expect("disable cache");
            verify_alias_queries(&rt, "reopen_btree");
        }
    }
}
