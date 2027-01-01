#![deny(
    clippy::unwrap_used,
    clippy::too_many_lines,
    clippy::cast_possible_truncation
)]

use std::collections::BTreeSet;

use reddb_rql::ast::{QueryExpr, SystemTimeExpr, TableQuery};
use reddb_rql::modes::QueryMode;
use reddb_types::Value;

use super::distributed_agg::{plan_distributed_agg, DistributedAggPlan};
use super::query_classify::{
    classify_cluster_query_with_expr, is_system_collection, ClusterStatement,
};
use super::{current_cluster_read_preference, node_id_from_identity, LiveClusterCoordinator};
use crate::api::{RedDBError, RedDBResult};
use crate::cluster::distributed_join::{
    explain_distributed_join_plan, plan_multiway_distributed_join, DistributedJoinConfig,
    DistributedJoinExplainNode,
};
use crate::cluster::follower_read::extract_system_time_clause;
use crate::cluster::ownership::{CollectionId, RangeOwnership, RangeRole};
use crate::runtime::RuntimeQueryResult;
use crate::storage::query::unified::{UnifiedRecord, UnifiedResult};

const DEFAULT_EXPLAIN_BYTES_PER_ROW: u64 = 256;

const EXPLAIN_COLUMNS: [&str; 9] = [
    "op",
    "source",
    "estimated_rows",
    "estimated_cost",
    "depth",
    "strategy",
    "target_ranges",
    "target_nodes",
    "details",
];

const _: () = assert!(DEFAULT_EXPLAIN_BYTES_PER_ROW > 0);
const _: () = assert!(EXPLAIN_COLUMNS.len() == 9);

struct ClusterExplainRow {
    op: String,
    source: Option<String>,
    estimated_rows: Option<u64>,
    estimated_cost: u64,
    depth: usize,
    strategy: String,
    target_ranges: Vec<u64>,
    target_nodes: Vec<String>,
    details: String,
}

/// Produce a deterministic distributed EXPLAIN plan for queries touching clustered tables
/// without issuing any remote RPCs or requiring all rows to reside locally.
///
/// Returns `Ok(None)` when no referenced non-system table is clustered so the local runtime
/// `EXPLAIN` path handles local-only queries untouched.
pub(super) fn try_explain_cluster_query(
    coord: &LiveClusterCoordinator,
    raw_sql: &str,
    inner_sql: &str,
    inner_expr: &QueryExpr,
    params: &[Value],
    analyze: bool,
) -> RedDBResult<Option<RuntimeQueryResult>> {
    let tables: Vec<String> = crate::runtime::impl_core::collect_table_refs(inner_expr)
        .into_iter()
        .filter(|table| !is_system_collection(table))
        .collect();
    if tables.is_empty() || !coord.has_any_clustered_table(&tables) {
        return Ok(None);
    }

    let runtime = coord.runtime_ref()?;
    let (classified, bound_inner) = classify_cluster_query_with_expr(
        runtime,
        inner_sql,
        params,
        Some(inner_expr),
        |coll| coord.shard_column_for(coll),
        |coll| coord.time_bucket_ns_for(coll),
    );
    let effective_expr = bound_inner.as_ref().unwrap_or(inner_expr);
    let classified = coord.refine_statement_for_partition_catalog(classified, Some(effective_expr));
    let system_time = extract_system_time_clause(effective_expr).copied();

    let Some(rows) = explain_classified_statement(
        coord,
        classified,
        effective_expr,
        &tables,
        system_time,
        analyze,
    )?
    else {
        return Ok(None);
    };

    Ok(Some(build_explain_result(raw_sql, rows)))
}

fn explain_classified_statement(
    coord: &LiveClusterCoordinator,
    classified: ClusterStatement,
    effective_expr: &QueryExpr,
    tables: &[String],
    system_time: Option<SystemTimeExpr>,
    analyze: bool,
) -> RedDBResult<Option<Vec<ClusterExplainRow>>> {
    let rows = match classified {
        ClusterStatement::SingleKeyOp {
            collection,
            shard_key,
            is_write,
        } => explain_single_key_op(
            coord,
            &collection,
            &shard_key,
            is_write,
            system_time,
            analyze,
        )?,
        ClusterStatement::ScatterRead {
            collection,
            is_count_star,
            has_filter,
            limit,
        } => {
            let parsed_tq = match effective_expr {
                QueryExpr::Table(tq) => Some(tq),
                _ => None,
            };
            explain_scatter_read(
                coord,
                &collection,
                parsed_tq,
                is_count_star,
                has_filter,
                limit,
                system_time,
                analyze,
            )?
        }
        ClusterStatement::ScatterWrite {
            collection,
            is_delete,
        } => explain_scatter_write(coord, &collection, is_delete, analyze)?,
        ClusterStatement::VectorSearch {
            collection,
            k,
            is_hybrid,
        } => explain_vector_search(coord, &collection, k, is_hybrid, analyze)?,
        ClusterStatement::DistributedJoin {
            tables: join_tables,
        } => {
            let QueryExpr::Join(jq) = effective_expr else {
                return Ok(None);
            };
            let Some(join_rows) = explain_distributed_join(coord, jq, &join_tables, analyze)?
            else {
                return Ok(None);
            };
            join_rows
        }
        ClusterStatement::MultiRowInsert {
            collection,
            rows,
            shard_keys,
            ..
        } => explain_multi_row_insert(coord, &collection, rows.len(), &shard_keys, analyze)?,
        ClusterStatement::Unsupported(reason) => vec![ClusterExplainRow {
            op: "DistributedUnsupported".to_owned(),
            source: tables.first().cloned(),
            estimated_rows: None,
            estimated_cost: 0,
            depth: 0,
            strategy: "unsupported_in_cluster".to_owned(),
            target_ranges: Vec::new(),
            target_nodes: Vec::new(),
            details: format!("reason={reason} analyze={analyze}"),
        }],
        ClusterStatement::LocalOnly
        | ClusterStatement::TxnEnd { .. }
        | ClusterStatement::ClusterBroadcastSelect
        | ClusterStatement::Ddl { .. }
        | ClusterStatement::Explain { .. } => return Ok(None),
    };
    Ok(Some(rows))
}

fn explain_single_key_op(
    coord: &LiveClusterCoordinator,
    collection: &str,
    shard_key: &[u8],
    is_write: bool,
    system_time: Option<SystemTimeExpr>,
    analyze: bool,
) -> RedDBResult<Vec<ClusterExplainRow>> {
    let coll_id = CollectionId::new(collection)
        .map_err(|err| RedDBError::InvalidOperation(err.to_string()))?;
    let range_opt = coord
        .catalog
        .read()
        .route_shard_key(&coll_id, shard_key)
        .cloned();
    let Some(range) = range_opt else {
        return Ok(vec![ClusterExplainRow {
            op: "DistributedPointOp".to_owned(),
            source: Some(collection.to_owned()),
            estimated_rows: Some(1),
            estimated_cost: 1,
            depth: 0,
            strategy: if is_write {
                "single_key_write_unplaced".to_owned()
            } else {
                "single_key_read_unplaced".to_owned()
            },
            target_ranges: Vec::new(),
            target_nodes: vec![coord.config.node_id.clone()],
            details: format!(
                "op={} analyze={analyze}",
                if is_write { "write" } else { "read" }
            ),
        }]);
    };

    let range_id = range.range_id().value();
    let owner_id = node_id_from_identity(range.owner());
    let owner_region = node_region_label(coord, &owner_id);
    let read_pref = current_cluster_read_preference();
    let is_local_mirror = !is_write
        && range.role_of(&coord.local_identity) == RangeRole::Replica
        && !coord.range_install_incomplete(collection, range_id);
    let local_safe_hlc = coord.hlc_safe_time.range_safe_hlc(collection, range_id);
    let follower_route = !is_write && (system_time.is_some() || read_pref.uses_mirrors());

    let (strategy, target_node) = if is_write {
        ("single_key_point_write".to_owned(), owner_id.clone())
    } else if follower_route && is_local_mirror {
        ("follower_read_hlc".to_owned(), coord.config.node_id.clone())
    } else if system_time.is_some() {
        ("follower_read_owner_fallback".to_owned(), owner_id.clone())
    } else {
        ("single_key_point_read".to_owned(), owner_id.clone())
    };

    let as_of_desc = system_time
        .as_ref()
        .map(describe_system_time)
        .unwrap_or_else(|| "none".to_owned());
    let safe_hlc_desc = local_safe_hlc
        .map(|h| h.physical_ms.to_string())
        .unwrap_or_else(|| "none".to_owned());
    let details = format!(
        "op={} range_id={range_id} owner={owner_id} region={owner_region} epoch={} \
         follower_read={} as_of={as_of_desc} local_mirror={is_local_mirror} \
         local_safe_hlc_ms={safe_hlc_desc} analyze={analyze}",
        if is_write { "write" } else { "read" },
        range.epoch().value(),
        follower_route,
    );

    Ok(vec![ClusterExplainRow {
        op: "DistributedPointOp".to_owned(),
        source: Some(collection.to_owned()),
        estimated_rows: Some(1),
        estimated_cost: if target_node == coord.config.node_id {
            1
        } else {
            5
        },
        depth: 0,
        strategy,
        target_ranges: vec![range_id],
        target_nodes: vec![target_node],
        details,
    }])
}

#[allow(clippy::too_many_arguments)]
fn explain_scatter_read(
    coord: &LiveClusterCoordinator,
    collection: &str,
    parsed_tq: Option<&TableQuery>,
    is_count_star: bool,
    has_filter: bool,
    limit: Option<u64>,
    system_time: Option<SystemTimeExpr>,
    analyze: bool,
) -> RedDBResult<Vec<ClusterExplainRow>> {
    let coll_id = CollectionId::new(collection)
        .map_err(|err| RedDBError::InvalidOperation(err.to_string()))?;
    let all_ranges = sorted_collection_ranges(coord, &coll_id);
    let total_range_count = all_ranges.len();
    let pruned = coord.plan_pruned_scatter_targets(&coll_id, parsed_tq);
    let (target_ranges, is_pruned): (Vec<RangeOwnership>, bool) = match pruned {
        Some(decision) if decision.is_pruned => {
            let kept = all_ranges
                .into_iter()
                .filter(|r| decision.target_range_ids.contains(&r.range_id().value()))
                .collect();
            (kept, true)
        }
        _ => (all_ranges, false),
    };

    let range_ids: Vec<u64> = target_ranges.iter().map(|r| r.range_id().value()).collect();
    let (nodes, regions) = collect_nodes_and_regions(coord, &target_ranges);
    let est_rows = estimate_ranges_rows(coord, collection, &target_ranges);
    let has_partial_agg = is_count_star
        || parsed_tq
            .is_some_and(|tq| matches!(plan_distributed_agg(tq), DistributedAggPlan::Supported(_)));

    let mut rows = Vec::new();
    let scan_depth = if has_partial_agg && system_time.is_none() {
        rows.push(build_partial_agg_pushdown_row(
            collection,
            &range_ids,
            &nodes,
            is_count_star,
            total_range_count,
            analyze,
        ));
        1
    } else {
        0
    };

    if let Some(sys_time) = system_time {
        rows.push(build_follower_read_scan_row(
            coord,
            collection,
            &target_ranges,
            range_ids,
            nodes,
            &regions,
            est_rows,
            total_range_count,
            scan_depth,
            sys_time,
            has_partial_agg,
            has_filter,
            limit,
            analyze,
        ));
        return Ok(rows);
    }

    rows.push(build_scatter_read_scan_row(
        collection,
        range_ids,
        nodes,
        &regions,
        est_rows,
        total_range_count,
        is_pruned,
        scan_depth,
        has_partial_agg,
        has_filter,
        limit,
        analyze,
    ));
    Ok(rows)
}

fn build_partial_agg_pushdown_row(
    collection: &str,
    range_ids: &[u64],
    nodes: &[String],
    is_count_star: bool,
    total_range_count: usize,
    analyze: bool,
) -> ClusterExplainRow {
    ClusterExplainRow {
        op: "PartialAggregatePushdown".to_owned(),
        source: Some(collection.to_owned()),
        estimated_rows: None,
        estimated_cost: u64::try_from(range_ids.len().max(1))
            .unwrap_or(1)
            .saturating_mul(15),
        depth: 0,
        strategy: "distributed_partial_agg".to_owned(),
        target_ranges: range_ids.to_vec(),
        target_nodes: nodes.to_vec(),
        details: format!(
            "count_star={is_count_star} partition_pruning={}/{total_range_count} analyze={analyze}",
            range_ids.len()
        ),
    }
}

#[allow(clippy::too_many_arguments)]
fn build_scatter_read_scan_row(
    collection: &str,
    range_ids: Vec<u64>,
    nodes: Vec<String>,
    regions: &[String],
    est_rows: Option<u64>,
    total_range_count: usize,
    is_pruned: bool,
    scan_depth: usize,
    has_partial_agg: bool,
    has_filter: bool,
    limit: Option<u64>,
    analyze: bool,
) -> ClusterExplainRow {
    let strategy = if is_pruned {
        "partition_pruned_scatter"
    } else {
        "full_scatter_read"
    };
    let count = range_ids.len();
    ClusterExplainRow {
        op: "DistributedScatterRead".to_owned(),
        source: Some(collection.to_owned()),
        estimated_rows: est_rows,
        estimated_cost: u64::try_from(count.max(1)).unwrap_or(1).saturating_mul(10),
        depth: scan_depth,
        strategy: strategy.to_owned(),
        target_ranges: range_ids,
        target_nodes: nodes,
        details: format!(
            "partition_pruning={count}/{total_range_count} pruned={is_pruned} regions=[{}] \
             partial_agg={has_partial_agg} has_filter={has_filter} limit={limit:?} analyze={analyze}",
            regions.join(",")
        ),
    }
}

#[allow(clippy::too_many_arguments)]
fn build_follower_read_scan_row(
    coord: &LiveClusterCoordinator,
    collection: &str,
    target_ranges: &[RangeOwnership],
    range_ids: Vec<u64>,
    nodes: Vec<String>,
    regions: &[String],
    est_rows: Option<u64>,
    total_range_count: usize,
    scan_depth: usize,
    sys_time: SystemTimeExpr,
    has_partial_agg: bool,
    has_filter: bool,
    limit: Option<u64>,
    analyze: bool,
) -> ClusterExplainRow {
    let local_mirrors = target_ranges
        .iter()
        .filter(|r| {
            r.role_of(&coord.local_identity) == RangeRole::Replica
                && !coord.range_install_incomplete(collection, r.range_id().value())
        })
        .count();
    let local_owners = target_ranges
        .iter()
        .filter(|r| r.owner() == &coord.local_identity)
        .count();
    let count = range_ids.len();
    ClusterExplainRow {
        op: "FollowerReadScan".to_owned(),
        source: Some(collection.to_owned()),
        estimated_rows: est_rows,
        estimated_cost: u64::try_from(count.max(1)).unwrap_or(1).saturating_mul(8),
        depth: scan_depth,
        strategy: "follower_read_hlc".to_owned(),
        target_ranges: range_ids,
        target_nodes: nodes,
        details: format!(
            "as_of={} partition_pruning={count}/{total_range_count} \
             local_mirrors={local_mirrors}/{count} local_owners={local_owners} \
             regions=[{}] partial_agg={has_partial_agg} has_filter={has_filter} \
             limit={limit:?} analyze={analyze}",
            describe_system_time(&sys_time),
            regions.join(",")
        ),
    }
}

fn explain_scatter_write(
    coord: &LiveClusterCoordinator,
    collection: &str,
    is_delete: bool,
    analyze: bool,
) -> RedDBResult<Vec<ClusterExplainRow>> {
    let coll_id = CollectionId::new(collection)
        .map_err(|err| RedDBError::InvalidOperation(err.to_string()))?;
    let all_ranges = sorted_collection_ranges(coord, &coll_id);
    let range_ids: Vec<u64> = all_ranges.iter().map(|r| r.range_id().value()).collect();
    let range_count = range_ids.len();
    let (nodes, regions) = collect_nodes_and_regions(coord, &all_ranges);
    let est_rows = estimate_ranges_rows(coord, collection, &all_ranges);
    Ok(vec![ClusterExplainRow {
        op: "DistributedScatterWrite".to_owned(),
        source: Some(collection.to_owned()),
        estimated_rows: est_rows,
        estimated_cost: u64::try_from(range_count.max(1))
            .unwrap_or(1)
            .saturating_mul(20),
        depth: 0,
        strategy: if is_delete {
            "parallel_scatter_delete".to_owned()
        } else {
            "parallel_scatter_update".to_owned()
        },
        target_ranges: range_ids,
        target_nodes: nodes,
        details: format!(
            "ranges={range_count} regions=[{}] overlap_local_remote=true analyze={analyze}",
            regions.join(",")
        ),
    }])
}

fn explain_vector_search(
    coord: &LiveClusterCoordinator,
    collection: &str,
    k: usize,
    is_hybrid: bool,
    analyze: bool,
) -> RedDBResult<Vec<ClusterExplainRow>> {
    let coll_id = CollectionId::new(collection)
        .map_err(|err| RedDBError::InvalidOperation(err.to_string()))?;
    let all_ranges = sorted_collection_ranges(coord, &coll_id);
    let range_ids: Vec<u64> = all_ranges.iter().map(|r| r.range_id().value()).collect();
    let (nodes, regions) = collect_nodes_and_regions(coord, &all_ranges);
    let k_u64 = u64::try_from(k).unwrap_or(u64::MAX);
    Ok(vec![
        ClusterExplainRow {
            op: "DistributedVectorMerge".to_owned(),
            source: Some(collection.to_owned()),
            estimated_rows: Some(k_u64),
            estimated_cost: 10,
            depth: 0,
            strategy: if is_hybrid {
                "hybrid_topk_merge".to_owned()
            } else {
                "vector_topk_merge".to_owned()
            },
            target_ranges: range_ids.clone(),
            target_nodes: vec![coord.config.node_id.clone()],
            details: format!("k={k} hybrid={is_hybrid} analyze={analyze}"),
        },
        ClusterExplainRow {
            op: "DistributedVectorScan".to_owned(),
            source: Some(collection.to_owned()),
            estimated_rows: estimate_ranges_rows(coord, collection, &all_ranges),
            estimated_cost: u64::try_from(range_ids.len().max(1))
                .unwrap_or(1)
                .saturating_mul(15),
            depth: 1,
            strategy: if is_hybrid {
                "scatter_hybrid_vector".to_owned()
            } else {
                "scatter_vector_knn".to_owned()
            },
            target_ranges: range_ids,
            target_nodes: nodes,
            details: format!("k={k} regions=[{}] analyze={analyze}", regions.join(",")),
        },
    ])
}

fn explain_distributed_join(
    coord: &LiveClusterCoordinator,
    query: &reddb_rql::ast::JoinQuery,
    tables: &[String],
    analyze: bool,
) -> RedDBResult<Option<Vec<ClusterExplainRow>>> {
    let plan = match plan_multiway_distributed_join(coord, query, DistributedJoinConfig::default())
    {
        Ok(plan) => plan,
        Err(err) => {
            if matches!(err, RedDBError::InvalidOperation(_))
                && coord.check_every_row_is_here(tables).is_ok()
            {
                return Ok(None);
            }
            return Err(err);
        }
    };
    let nodes = explain_distributed_join_plan(coord, &plan);
    Ok(Some(
        nodes
            .into_iter()
            .map(|node| join_explain_node_to_row(node, analyze))
            .collect(),
    ))
}

fn join_explain_node_to_row(node: DistributedJoinExplainNode, analyze: bool) -> ClusterExplainRow {
    let details = if analyze {
        format!("{} analyze=true", node.details)
    } else {
        node.details
    };
    ClusterExplainRow {
        op: node.op,
        source: (!node.source.is_empty()).then_some(node.source),
        estimated_rows: node.estimated_rows,
        estimated_cost: node.estimated_cost,
        depth: node.depth,
        strategy: node.strategy,
        target_ranges: node.target_ranges,
        target_nodes: node.target_nodes,
        details,
    }
}

fn explain_multi_row_insert(
    coord: &LiveClusterCoordinator,
    collection: &str,
    row_count: usize,
    shard_keys: &[Vec<u8>],
    analyze: bool,
) -> RedDBResult<Vec<ClusterExplainRow>> {
    let coll_id = CollectionId::new(collection)
        .map_err(|err| RedDBError::InvalidOperation(err.to_string()))?;
    let mut range_ids = BTreeSet::new();
    let mut node_ids = BTreeSet::new();
    {
        let catalog = coord.catalog.read();
        for key in shard_keys {
            if let Some(range) = catalog.route_shard_key(&coll_id, key) {
                range_ids.insert(range.range_id().value());
                node_ids.insert(node_id_from_identity(range.owner()));
            }
        }
    }
    let rows_u64 = u64::try_from(row_count).unwrap_or(u64::MAX);
    Ok(vec![ClusterExplainRow {
        op: "DistributedBatchInsert".to_owned(),
        source: Some(collection.to_owned()),
        estimated_rows: Some(rows_u64),
        estimated_cost: u64::try_from(range_ids.len().max(1))
            .unwrap_or(1)
            .saturating_mul(5),
        depth: 0,
        strategy: "parallel_range_batch_insert".to_owned(),
        target_ranges: range_ids.into_iter().collect(),
        target_nodes: node_ids.into_iter().collect(),
        details: format!("batch_rows={row_count} analyze={analyze}"),
    }])
}

fn sorted_collection_ranges(
    coord: &LiveClusterCoordinator,
    coll_id: &CollectionId,
) -> Vec<RangeOwnership> {
    let mut ranges: Vec<RangeOwnership> =
        coord.catalog.read().ranges_for(coll_id).cloned().collect();
    ranges.sort_by_key(|r| r.range_id().value());
    ranges
}

fn collect_nodes_and_regions(
    coord: &LiveClusterCoordinator,
    ranges: &[RangeOwnership],
) -> (Vec<String>, Vec<String>) {
    let mut nodes = BTreeSet::new();
    let mut regions = BTreeSet::new();
    for range in ranges {
        let owner = node_id_from_identity(range.owner());
        let region = node_region_label(coord, &owner);
        nodes.insert(owner);
        if region != "unknown" {
            regions.insert(region);
        }
    }
    (nodes.into_iter().collect(), regions.into_iter().collect())
}

fn node_region_label(coord: &LiveClusterCoordinator, node_id: &str) -> String {
    coord
        .peer_info(node_id)
        .and_then(|peer| peer.region().map(ToOwned::to_owned))
        .unwrap_or_else(|| "unknown".to_owned())
}

fn estimate_ranges_rows(
    coord: &LiveClusterCoordinator,
    collection: &str,
    ranges: &[RangeOwnership],
) -> Option<u64> {
    let sizes = coord.placement_telemetry.range_size_bytes_snapshot();
    let mut sum = 0u64;
    let mut saw_any = false;
    for range in ranges {
        if let Some(&bytes) =
            sizes.get(&(collection.to_owned(), range.range_id().value().to_string()))
        {
            saw_any = true;
            sum = sum.saturating_add(bytes / DEFAULT_EXPLAIN_BYTES_PER_ROW);
        }
    }
    saw_any.then_some(sum)
}

fn describe_system_time(expr: &SystemTimeExpr) -> String {
    match expr {
        SystemTimeExpr::FollowerReadTimestamp => "follower_read_timestamp()".to_owned(),
        SystemTimeExpr::RelativeOffsetMs(ms) => format!("relative_ms({ms})"),
        SystemTimeExpr::AbsoluteUnixMs(ms) => format!("unix_ms({ms})"),
    }
}

fn build_explain_result(raw_sql: &str, rows: Vec<ClusterExplainRow>) -> RuntimeQueryResult {
    let columns: Vec<String> = EXPLAIN_COLUMNS.into_iter().map(str::to_owned).collect();
    let mut records = Vec::with_capacity(rows.len());
    for row in rows {
        let mut rec = UnifiedRecord::new();
        rec.set("op", Value::text(row.op));
        rec.set("source", row.source.map_or(Value::Null, Value::text));
        rec.set(
            "estimated_rows",
            row.estimated_rows
                .map_or(Value::Null, |n| Value::Float(n as f64)),
        );
        rec.set("estimated_cost", Value::Float(row.estimated_cost as f64));
        rec.set(
            "depth",
            Value::Integer(i64::try_from(row.depth).unwrap_or(i64::MAX)),
        );
        rec.set("strategy", Value::text(row.strategy));
        let ranges_str = row
            .target_ranges
            .iter()
            .map(u64::to_string)
            .collect::<Vec<_>>()
            .join(",");
        rec.set("target_ranges", Value::text(format!("[{ranges_str}]")));
        rec.set("target_nodes", Value::text(row.target_nodes.join(",")));
        rec.set("details", Value::text(row.details));
        records.push(rec);
    }
    RuntimeQueryResult {
        query: raw_sql.to_owned(),
        mode: QueryMode::Sql,
        statement: "explain",
        engine: "cluster-explain",
        result: UnifiedResult {
            columns,
            records,
            ..Default::default()
        },
        affected_rows: 0,
        statement_type: "explain",
        bookmark: None,
        notice: None,
    }
}
