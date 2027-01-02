use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::future::Future;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU16, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};

use crate::server_ports::RedDBRuntimeServerExt;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use parking_lot::{Condvar, Mutex, RwLock};
use reddb_file::{DurableControlPlaneKind, FileControlPlaneLog};
use reddb_grpc_proto::supervisor::{
    ClusterArchiveShardDeleteReply, ClusterArchiveShardDeleteRequest,
    ClusterArchiveShardFetchReply, ClusterArchiveShardFetchRequest, ClusterArchiveShardStoreReply,
    ClusterArchiveShardStoreRequest, ClusterBackfillRangeReply, ClusterBackfillRangeRequest,
    ClusterBulkForwardReply, ClusterBulkForwardRequest, ClusterDdlSyncReply, ClusterDdlSyncRequest,
    ClusterExportRangeArchiveReply, ClusterExportRangeArchiveRequest,
    ClusterFetchRangeWalTailReply, ClusterFetchRangeWalTailRequest, ClusterForwardReply,
    ClusterForwardRequest, ClusterMetricsWrite, ClusterPeerEndpoint, ClusterRangeBatchReply,
    ClusterRangeBatchRequest, ClusterRangeCursorProbeReply, ClusterRangeCursorProbeRequest,
    ClusterRangeStreamAck, ClusterRangeStreamFrame, ClusterTopologyMirror, ClusterTopologyRange,
    ClusterTopologyReply, ClusterTopologyRequest, RangeWatermark,
};
use reddb_rql::ast::{
    BinOp, CompareOp, Expr, Filter, InsertEntityType, InsertQuery, KvCommand, Projection,
    QueryExpr, SelectItem, TableQuery,
};
use reddb_rql::modes::{parse_multi, QueryMode};
use reddb_types::Value;
use reddb_wire::legacy::WireValue;
use reddb_wire::redwire::{
    decode_bulk_binary_payload, encode_bulk_binary_payload, BulkBinaryFlavor,
};
use reddb_wire::replication::range_bookmark::{
    decode_bookmark_compat, DecodedBookmark, RangeBookmarkEntry, RangeCausalBookmark,
};
use reddb_wire::replication::{
    decode_change_batch_binary, encode_change_batch_binary, encode_change_record_fragments,
    frame_change_record_fragments, ChangeOperation, ChangeRecord, RangeAuthority,
    CHANGE_BATCH_CODEC_RAW, CHANGE_BATCH_CODEC_ZSTD, CHANGE_BATCH_MAGIC, CHANGE_BATCH_VERSION,
    DEFAULT_CHANGE_BATCH_COMPRESS_THRESHOLD,
};
use reddb_wire::MovedRedirect;
use serde::{Deserialize, Serialize};
use tokio::task::JoinSet;

use crate::api::{RedDBError, RedDBResult};
use crate::application::ports::RuntimeEntityPort;
use crate::cluster::archive_recovery::{
    recover_archive_replica, ArchiveRecoveryMode, ArchiveRecoveryRequest, ArchivedRangeReplica,
    RestoredArchiveReplica,
};
use crate::cluster::cross_range::{
    KeyTarget, ReadFanoutBudget, ReadFanoutPolicy, WriteTransactionReject,
};
use crate::cluster::erasure::{decode_erasure_shards, encode_erasure_shards, ErasureShard};
use crate::cluster::hot_mirror_failover::{
    execute_hot_mirror_failover, plan_hot_mirror_failover, HotMirrorInputs,
};
use crate::cluster::identity::NodeIdentity;
use crate::cluster::membership::ClusterId;
use crate::cluster::move_range::{split_range, SplitSide};
use crate::cluster::ownership::{
    CollectionId, OwnershipEpoch, PlacementMetadata, RangeBound, RangeBounds, RangeId,
    RangeOwnership, RangeRole, ShardKeyMode, ShardOwnershipCatalog,
};
use crate::cluster::ownership_force::{ForceTransitionCapability, OperatorReason};
use crate::cluster::ownership_transition::{CatchUpEvidence, CommitWatermark};
use crate::cluster::range_causal_wait::{
    CausalReadTimeoutPolicy, CausalReadWaitError, CausalReadWaitOutcome, IndexedWatermarkProvider,
    LocalRangeWatermarkTracker, RangeCausalWaiter, RangeReadinessProbe, RangeWatermarkSnapshot,
};
use crate::cluster::routing::{
    ForwardCoordinator, RedirectReason, RequestOperation, RouteDecision, RoutedRequest,
    RoutingPolicy,
};
use crate::cluster::scatter_partial::{
    build_scatter_report, OmittedPartition, PartialReadReport, ReadCompleteness,
    RegionFreshnessStatus,
};
use crate::cluster::slot::{hash_shard_key_to_slot, HashSlot, PRODUCTION_HASH_SLOT_COUNT};
use crate::cluster::strict_durability::{ReplicaDescriptor, ReplicaDurabilityClass};
use crate::replication::logical::{
    ApplyMode, LogicalApplyError, LogicalChangeApplier, PendingRangeAppliedPublish,
    RANGE_METRICS_FORMAT, RANGE_METRICS_KIND,
};
use crate::replication::supervisor::{ForwardQueryError, SupervisorNode, SupervisorPeer};
use crate::replication::CommitPolicy;
use crate::runtime::{RedDBRuntime, RuntimeQueryResult};
use crate::storage::query::unified::{UnifiedRecord, UnifiedResult};
use crate::storage::unified::store::RangeCursor;
use crate::storage::{EntityId, UnifiedStore};

mod admission_and_shipper;
pub use admission_and_shipper::MirrorShipperBackpressureSnapshot;
mod batch_insert;
pub(crate) use batch_insert::{capture_insert_ids, record_insert_ids, record_skipped_row};
#[cfg(test)]
mod confirmed_writes;
#[cfg(test)]
pub(crate) mod deterministic_sim;
pub mod dist_telemetry_agg;
pub mod dist_txn_client;
pub use dist_txn_client::{DistTxnClientError, DistTxnRpcClient};
pub mod dist_txn_participant;
pub use dist_txn_participant::{
    AnchorRecordError, AnchorTxnRecordTable, BlockingIntentOutcome, CommitRangeOutcome,
    DistTxnParticipantEngine, FinalizedRangeDecision, InDoubtTxnSummary, PrepareRollbackToken,
    PreparedIntentBatch, RangeAuthorityContext, RangeIntentTable, RangeReplicationStamp,
    RehydratedRangeSummary,
};
pub mod dist_txn_coordinator;
pub use dist_txn_coordinator::{
    ActiveDistTxn, BufferedDistWriteLeg, BufferedDistWritePayload, DistTxnCommitOutcome,
    DistTxnCoordinator, DistTxnState,
};
pub mod dist_txn_recovery;
pub use dist_txn_recovery::{
    rehydrate_participant_from_change_records, resolve_blocking_intent_if_decided,
    resolve_single_in_doubt_txn, spawn_dist_txn_recovery_loop, sweep_in_doubt_intents,
    DistTxnRecoveryConfig, InDoubtResolution, RecoverySweepStats, RehydrationSummary,
};
mod distributed_explain;
mod distributed_join_host;
mod drain_member;
pub use drain_member::LiveDrainReport;
pub(crate) use drain_member::{drain_status_json, force_remove_audit_json};
mod changefeed_host;
pub(crate) use changefeed_host::classify_changefeed_create_error_status;
mod e2e_wiring;
mod failure_domains;
mod identity_binding;
mod managed;
mod mirror_rebalance;
mod multi_raft_host;
pub(crate) use multi_raft_host::{
    classify_block3_error_status, decode_block3_admin_reply, encode_block3_admin_rpc,
    Block3AdminRpc, Block3AdminRpcReply, BLOCK3_ADMIN_REPLY_COLUMN,
};
mod online_schema_host;
pub(crate) use online_schema_host::{
    classify_start_error_status, decode_schema_change_admin_reply, encode_schema_change_admin_rpc,
    SchemaChangeAdminRpc, SchemaChangeAdminRpcReply, SCHEMA_ADMIN_REPLY_COLUMN,
};
pub use online_schema_host::{
    parse_sql_to_online_schema_change, ENV_ONLINE_SCHEMA_LEASE_WINDOW_MS,
};
pub mod placement_advice_live;
mod read_coalescer;
pub use read_coalescer::ReadCoalescerTelemetry;
#[cfg(test)]
mod caller_rights_tests;
mod repair_slots;
pub mod single_range_txn;
mod snapshot_batches;
mod snapshot_installs;
mod snapshot_throttle;
pub use snapshot_throttle::{
    SnapshotBandwidthLimiter, SnapshotThrottleConfig, SnapshotThrottleMetrics,
};
mod voter_ops;
pub use voter_ops::VoterStatusReport;
pub mod strict_recovery;
pub mod strict_write;
mod wal_recovery;
use failure_domains::FailureDomains;
use mirror_rebalance::RangeWriteState;

use dist_telemetry_agg::OrdGroupValueV2 as OrdGroupValue;
mod archive_and_backup;
pub(crate) use archive_and_backup::{sanitize_archive_segment, write_file_atomic};
mod ddl_and_forward;
mod distributed_agg;
#[cfg(test)]
use distributed_agg::extract_distributed_agg_spec;
use distributed_agg::{
    apply_scatter_order_offset_limit, apply_scatter_order_offset_limit_planned,
    encode_partial_agg_result, eval_dist_group_expr_on_record, extract_bloom_shadow_eq_predicate,
    field_ref_column_name, fmt_i64_stack, fmt_u64_stack, merge_partial_agg_results,
    order_clause_column_key, plan_distributed_agg, plan_local_agg_topk_prune,
    prune_local_partial_agg_top_k, record_get_ci, row_field_ci, scatter_leg_topk_budget,
    truncate_scatter_leg_to_topk, ClusterBloomShadowMetrics, ClusterRangeBloomCache, DistAggItem,
    DistAggKind, DistributedAggPlan, DistributedAggPruneMetrics, LocalAggTopKPruneMode,
    OwnedHashFilter, PartialAggState, ResolvedAggOrderBy, CLUSTER_BLOOM_DEFAULT_MAX_ENTRIES,
};
pub use distributed_agg::{
    ClusterBloomShadowMetricsSnapshot, ClusterBloomShadowMode, DistributedAggPruneMetricsSnapshot,
    CLUSTER_BLOOM_SHADOW_CONFIG_KEY,
};
mod mirror_framing;
#[cfg(test)]
use mirror_framing::frame_mirror_batch_parts;
pub use mirror_framing::MirrorFrameMetricsSnapshot;
use mirror_framing::{
    frame_mirror_batch_parts_async, mirror_fnv1a_str, mirror_share_key_hash,
    snapshot_batch_payload_bytes, MirrorFrameEncoder, MirrorFrameMetrics, MirrorFrameShareCache,
    MirrorFrameShareKey, ShareProbe, SnapshotApplyGate, MAX_RETAINED_MIRROR_SCRATCH_BYTES,
    MAX_RETAINED_ZSTD_CTX_BYTES, MAX_REUSED_ZSTD_BATCH_BYTES, MIRROR_ENCODER_IDLE_RELEASE,
    MIRROR_SHARE_CACHE_MAX_BYTES,
};
mod placement_ops;
mod query_classify;
#[cfg(test)]
use query_classify::build_count_star_result;
pub(crate) use query_classify::is_missing_forwarded_range;
use query_classify::{
    add_columns, build_count_star_result_with_name, build_sub_insert_sql, checked_count_star,
    classify_cluster_query_with_expr, cmp_range_bound, count_star_output_name,
    decode_forward_reply_to_runtime_result, decode_values_json, drops_a_collection,
    encode_runtime_result_to_forward_reply, encode_values_json, extract_count_star,
    extract_entity_shard_key_for_collection, extract_scatter_entity_shard_key, field_ref_matches,
    forward_error, is_count_star_query, is_system_collection, metrics_shard_key,
    native_document_key, parsed_definition, placing_column, plan_and_inject_scatter_sort_keys,
    project_shard_field, ranges_cover_full_keyspace, scatter_shard_field,
    strip_hidden_scatter_sort_columns, value_to_shard_key_bytes_bucketed,
    wire_value_to_shard_key_bytes, ClusterStatement, ScatterSortPlan, DOCUMENT_SHARD_COLUMN,
};
pub use query_classify::{slot_for_key, value_to_shard_key_bytes};
mod range_transfer;
use range_transfer::{next_rebalance_move, rebalance_target_proven_caught_up};
mod regional_failover_live;
mod scatter_exec;
use scatter_exec::{is_transient_epoch_transition_error, scatter_partition_is_exact};
#[cfg(test)]
mod agg_and_scan_tests;
#[cfg(test)]
mod failover_and_rebalance_tests;
#[cfg(test)]
mod mirror_and_snapshot_tests;
#[cfg(test)]
mod routing_and_scatter_tests;

fn cmp_mirror_by_lag_and_node_id(
    a: &ClusterTopologyMirror,
    b: &ClusterTopologyMirror,
) -> std::cmp::Ordering {
    a.lag_ms.cmp(&b.lag_ms).then(a.node_id.cmp(&b.node_id))
}

const CLUSTER_RPC_TIMEOUT_MS: u64 = 5_000;
const MIRROR_DELIVERY_TIMEOUT: Duration = Duration::from_secs(30);
const SNAPSHOT_CHUNK_TIMEOUT: Duration = Duration::from_secs(30);
const BACKFILL_TIMEOUT: Duration = Duration::from_secs(120);
const TRANSFER_PRE_CUTOVER_MAX_ROUNDS: usize = 4;
const TRANSFER_PRE_CUTOVER_CONVERGENCE_LAG: u64 = 32;
const _: () = assert!(TRANSFER_PRE_CUTOVER_MAX_ROUNDS > 0);
const _: () = assert!(TRANSFER_PRE_CUTOVER_CONVERGENCE_LAG > 0);
pub(crate) const CLUSTER_NOT_READY: &str = "waiting for cluster admission and a valid lease";
const INTERNAL_FANOUT_GROUP_SYNC_PREFIX: &str = "--__REDDB_INTERNAL_FANOUT_GROUP_SYNC__:";

#[derive(Debug, Clone, Serialize, Deserialize)]
struct ReplicatedFanoutGroupSync {
    queue: String,
    group: String,
    range_id: u64,
    ownership_epoch: u64,
    sync_seq: u64,
    allow_regression: bool,
    state: crate::runtime::primary_queue_store::FanoutGroupDurableState,
}

pub(crate) const SCATTER_UNAVAILABLE: &str = "range ownership changed during distributed read";
pub(crate) const LOCAL_INSTALL_PENDING: &str = "LOCAL_INSTALL_PENDING";
pub(crate) const OWNER_UNAVAILABLE: &str = "range owner unavailable before dispatch";
pub(crate) const MIRROR_QUORUM_UNAVAILABLE: &str = "insufficient hot mirrors for write quorum";
pub(crate) const FORWARD_UNCERTAIN: &str = "forwarded query outcome unknown after dispatch";
pub const CAUSAL_BOOKMARK_TIMEOUT: &str = "cluster causal bookmark timeout";
const DEFAULT_BOOKMARK_WAIT_TIMEOUT_MS: u64 = 2_000;
const CATALOG_SYNC_WAIT_MS: u64 = 3_000;
const LEG_CUT_V1_PREFIX: &str = "__reddb_leg_cut_v1:";
const LEG_CUT_ANY_PREFIX: &str = "__reddb_leg_cut_v";
const LEG_SERVED_V1_PREFIX: &str = "__reddb_leg_served_v1:";
const REMOTE_TXN_V1_PREFIX: &str = "__reddb_txn_v1:";
const OP_DEDUP_LIVE_OUTCOME_DOMAIN: &[u8] = b"reddb.live_coordinator.op_dedup.outcome.v1";

fn encode_remote_txn_v1(raw_commit_policy: &str, remote_conn_id: u64) -> String {
    format!("{REMOTE_TXN_V1_PREFIX}{raw_commit_policy}|{remote_conn_id}")
}

fn decode_remote_txn_v1(encoded: &str) -> Result<Option<(String, u64)>, String> {
    let Some(rest) = encoded.strip_prefix(REMOTE_TXN_V1_PREFIX) else {
        return Ok(None);
    };
    let (raw_policy, conn_raw) = rest
        .rsplit_once('|')
        .ok_or_else(|| "malformed remote transaction envelope".to_string())?;
    let conn_id = conn_raw
        .parse::<u64>()
        .ok()
        .filter(|&id| id > 0)
        .ok_or_else(|| format!("invalid remote transaction connection id '{conn_raw}'"))?;
    Ok(Some((raw_policy.to_string(), conn_id)))
}

fn durability_class_to_wire(class: ReplicaDurabilityClass) -> u32 {
    match class {
        ReplicaDurabilityClass::FullDurable => 1,
        ReplicaDurabilityClass::AsyncWal => 2,
        ReplicaDurabilityClass::InMemory => 3,
        ReplicaDurabilityClass::Witness => 4,
        ReplicaDurabilityClass::Archive => 5,
        ReplicaDurabilityClass::Relay => 6,
    }
}

fn durability_class_from_wire(code: u32) -> Option<ReplicaDurabilityClass> {
    match code {
        1 => Some(ReplicaDurabilityClass::FullDurable),
        2 => Some(ReplicaDurabilityClass::AsyncWal),
        3 => Some(ReplicaDurabilityClass::InMemory),
        4 => Some(ReplicaDurabilityClass::Witness),
        5 => Some(ReplicaDurabilityClass::Archive),
        6 => Some(ReplicaDurabilityClass::Relay),
        _ => None,
    }
}

pub(super) fn parse_durability_class(raw: &str) -> Option<ReplicaDurabilityClass> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "full_durable" => Some(ReplicaDurabilityClass::FullDurable),
        "async_wal" => Some(ReplicaDurabilityClass::AsyncWal),
        "in_memory" => Some(ReplicaDurabilityClass::InMemory),
        "witness" => Some(ReplicaDurabilityClass::Witness),
        "archive" => Some(ReplicaDurabilityClass::Archive),
        "relay" => Some(ReplicaDurabilityClass::Relay),
        _ => None,
    }
}

fn same_grpc_endpoint(left: &str, right: &str) -> bool {
    fn authority(addr: &str) -> &str {
        let addr = addr.split_once("://").map_or(addr, |(_, rest)| rest);
        addr.split(['/', '?', '#']).next().unwrap_or_default()
    }
    let a = authority(left);
    let b = authority(right);
    !a.is_empty() && a.eq_ignore_ascii_case(b)
}

fn canonical_op_dedup_payload(sql: &str, params: &[Value]) -> RedDBResult<Vec<u8>> {
    let params_json = encode_values_json(params)?;
    let sql_bytes = sql.as_bytes();
    let sql_len = u64::try_from(sql_bytes.len())
        .map_err(|_| RedDBError::Internal("op_dedup SQL length overflow".into()))?;
    let mut out = Vec::with_capacity(8 + sql_bytes.len() + params_json.len());
    out.extend_from_slice(&sql_len.to_le_bytes());
    out.extend_from_slice(sql_bytes);
    out.extend_from_slice(&params_json);
    Ok(out)
}

fn compute_op_dedup_outcome_digest(
    collection: &str,
    range_id: u64,
    epoch: u64,
    lsn: u64,
    affected_rows: u64,
    payload_hash: [u8; 32],
) -> [u8; 32] {
    let mut hasher = blake3::Hasher::new();
    hasher.update(OP_DEDUP_LIVE_OUTCOME_DOMAIN);
    let coll_len = u64::try_from(collection.len()).expect("invariant: usize fits u64");
    hasher.update(&coll_len.to_le_bytes());
    hasher.update(collection.as_bytes());
    hasher.update(&range_id.to_le_bytes());
    hasher.update(&epoch.to_le_bytes());
    hasher.update(&lsn.to_le_bytes());
    hasher.update(&affected_rows.to_le_bytes());
    hasher.update(&payload_hash);
    *hasher.finalize().as_bytes()
}

fn classify_write_statement_type(sql: &str, parsed_expr: Option<&QueryExpr>) -> &'static str {
    if let Some(expr) = parsed_expr {
        return match expr {
            QueryExpr::Insert(_) => "insert",
            QueryExpr::Update(_) => "update",
            QueryExpr::Delete(_) => "delete",
            QueryExpr::KvCommand(_) => "kv",
            QueryExpr::ConfigCommand(_) => "config",
            QueryExpr::QueueCommand(_) => "queue",
            _ => "write",
        };
    }
    let first = sql.split_whitespace().next().unwrap_or_default();
    if first.eq_ignore_ascii_case("INSERT") {
        "insert"
    } else if first.eq_ignore_ascii_case("UPDATE") {
        "update"
    } else if first.eq_ignore_ascii_case("DELETE") {
        "delete"
    } else {
        "write"
    }
}

struct ForwardedConnectionIdGuard {
    previous: u64,
}

impl ForwardedConnectionIdGuard {
    fn enter(connection_id: u64) -> Self {
        let previous = crate::runtime::execution_context::current_connection_id();
        crate::runtime::execution_context::set_current_connection_id(connection_id);
        Self { previous }
    }
}

impl Drop for ForwardedConnectionIdGuard {
    fn drop(&mut self) {
        crate::runtime::execution_context::set_current_connection_id(self.previous);
    }
}

#[derive(Debug, Clone)]
struct RemoteTxnSession {
    owner_id: String,
    remote_conn_id: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct LegRangeCut {
    range_id: u64,
    slot_start: u16,
    slot_end: u16,
    epoch: u64,
}

impl LegRangeCut {
    fn from_range(range: &RangeOwnership) -> Self {
        if range.shard_key_mode() == ShardKeyMode::Ordered {
            return Self {
                range_id: range.range_id().value(),
                slot_start: 0,
                slot_end: PRODUCTION_HASH_SLOT_COUNT,
                epoch: range.epoch().value(),
            };
        }
        let slot_start = match range.bounds().lower() {
            RangeBound::Min => 0,
            RangeBound::Key(bytes) if bytes.len() >= 2 => u16::from_be_bytes([bytes[0], bytes[1]]),
            _ => 0,
        };
        let slot_end = match range.bounds().upper() {
            RangeBound::Max => PRODUCTION_HASH_SLOT_COUNT,
            RangeBound::Key(bytes) if bytes.len() >= 2 => u16::from_be_bytes([bytes[0], bytes[1]]),
            _ => PRODUCTION_HASH_SLOT_COUNT,
        };
        Self {
            range_id: range.range_id().value(),
            slot_start,
            slot_end,
            epoch: range.epoch().value(),
        }
    }
}

struct DecodedLegCut {
    raw_commit_policy: String,
    collection: String,
    owner_id: String,
    pruned: bool,
    ranges: Vec<LegRangeCut>,
}

fn encode_leg_cut_v2(
    collection: &str,
    owner_id: &str,
    pruned: bool,
    ranges: &[RangeOwnership],
) -> Result<String, String> {
    let mut v2_ranges: Vec<crate::cluster::partitioning::LegCutV2Range> = ranges
        .iter()
        .map(|range| crate::cluster::partitioning::LegCutV2Range {
            range_id: range.range_id().value(),
            logical_partition_id: range.logical_partition_id().map(ToOwned::to_owned),
            bounds: range.bounds().clone(),
            ownership_epoch: range.epoch().value(),
        })
        .collect();
    v2_ranges.sort();
    let cut = crate::cluster::partitioning::LegCutV2 {
        version: crate::cluster::partitioning::LEG_CUT_V2_VERSION,
        collection: collection.to_string(),
        owner_id: owner_id.to_string(),
        pruned,
        ranges: v2_ranges,
    };
    cut.encode().map_err(|err| err.to_string())
}

fn encode_leg_cut_v1(
    raw_commit_policy: &str,
    collection: &str,
    owner_id: &str,
    cuts: &[LegRangeCut],
) -> String {
    let mut out = format!("{LEG_CUT_V1_PREFIX}{raw_commit_policy}|{collection}|{owner_id}|");
    for (idx, cut) in cuts.iter().enumerate() {
        if idx > 0 {
            out.push(',');
        }
        use std::fmt::Write as _;
        let _ = write!(
            out,
            "{}:{}:{}:{}",
            cut.range_id, cut.slot_start, cut.slot_end, cut.epoch
        );
    }
    out
}

fn parse_leg_range_cuts(raw: &str) -> Result<Vec<LegRangeCut>, String> {
    if raw.is_empty() {
        return Err("empty leg range cut vector".to_string());
    }
    let mut cuts = Vec::new();
    for item in raw.split(',') {
        let mut parts = item.split(':');
        let range_id = parts
            .next()
            .and_then(|s| s.parse::<u64>().ok())
            .ok_or_else(|| format!("invalid range_id in leg cut '{item}'"))?;
        let slot_start = parts
            .next()
            .and_then(|s| s.parse::<u16>().ok())
            .ok_or_else(|| format!("invalid slot_start in leg cut '{item}'"))?;
        let slot_end = parts
            .next()
            .and_then(|s| s.parse::<u16>().ok())
            .ok_or_else(|| format!("invalid slot_end in leg cut '{item}'"))?;
        let epoch = parts
            .next()
            .and_then(|s| s.parse::<u64>().ok())
            .ok_or_else(|| format!("invalid epoch in leg cut '{item}'"))?;
        if parts.next().is_some() || epoch == 0 || slot_start >= slot_end {
            return Err(format!("invalid range bounds/epoch in leg cut '{item}'"));
        }
        cuts.push(LegRangeCut {
            range_id,
            slot_start,
            slot_end,
            epoch,
        });
    }
    let mut sorted = cuts.clone();
    sorted.sort_unstable();
    sorted.dedup_by_key(|c| c.range_id);
    if sorted.len() != cuts.len() {
        return Err("duplicate range_id in leg cut vector".to_string());
    }
    Ok(sorted)
}

fn with_its_tenant(sql: &str) -> std::borrow::Cow<'_, str> {
    let within = sql.trim_start().get(..6);
    match crate::runtime::mvcc::current_tenant() {
        Some(tenant) if !within.is_some_and(|word| word.eq_ignore_ascii_case("within")) => {
            format!("WITHIN TENANT '{}' {sql}", tenant.replace('\'', "''")).into()
        }
        _ => sql.into(),
    }
}

#[test]
fn members_learn_the_tenant_of_a_create() {
    use crate::runtime::mvcc::{clear_current_tenant, set_current_tenant};
    let create = "CREATE TABLE orders (id INT)";
    assert_eq!(with_its_tenant(create), create);
    let member = crate::RedDBRuntime::in_memory().expect("runtime");
    set_current_tenant("o'neil".into());
    let sql = with_its_tenant(create).into_owned();
    assert_eq!(with_its_tenant(&sql), sql);
    clear_current_tenant();
    let run = |sql: &str| member.execute_query_with_params(sql, &[]).expect("create");
    run(&sql);
    let owner = member.db().store().get_config("collection_tenants.orders");
    assert_eq!(owner, Some(Value::text("o'neil")));
}

fn decode_leg_cut(encoded: &str) -> Result<Option<DecodedLegCut>, String> {
    if !encoded.starts_with(LEG_CUT_ANY_PREFIX) {
        return Ok(None);
    }
    if encoded.starts_with(crate::cluster::partitioning::LEG_CUT_V2_PREFIX) {
        let cut = crate::cluster::partitioning::LegCutV2::decode(encoded)
            .map_err(|err| err.to_string())?;
        let mut ranges: Vec<LegRangeCut> = cut
            .ranges
            .iter()
            .map(|r| {
                let is_hash_bounds = match (r.bounds.lower(), r.bounds.upper()) {
                    (RangeBound::Min, RangeBound::Max) => true,
                    (RangeBound::Min, RangeBound::Key(u)) => u.len() == 2,
                    (RangeBound::Key(l), RangeBound::Max) => l.len() == 2,
                    (RangeBound::Key(l), RangeBound::Key(u)) => l.len() == 2 && u.len() == 2,
                    _ => false,
                };
                let (slot_start, slot_end) = if is_hash_bounds {
                    let lo = match r.bounds.lower() {
                        RangeBound::Min => 0,
                        RangeBound::Key(bytes) if bytes.len() == 2 => {
                            u16::from_be_bytes([bytes[0], bytes[1]])
                        }
                        _ => 0,
                    };
                    let hi = match r.bounds.upper() {
                        RangeBound::Max => PRODUCTION_HASH_SLOT_COUNT,
                        RangeBound::Key(bytes) if bytes.len() == 2 => {
                            u16::from_be_bytes([bytes[0], bytes[1]])
                        }
                        _ => PRODUCTION_HASH_SLOT_COUNT,
                    };
                    if lo < hi && hi <= PRODUCTION_HASH_SLOT_COUNT {
                        (lo, hi)
                    } else {
                        (0, PRODUCTION_HASH_SLOT_COUNT)
                    }
                } else {
                    (0, PRODUCTION_HASH_SLOT_COUNT)
                };
                LegRangeCut {
                    range_id: r.range_id,
                    slot_start,
                    slot_end,
                    epoch: r.ownership_epoch,
                }
            })
            .collect();
        ranges.sort_unstable();
        return Ok(Some(DecodedLegCut {
            raw_commit_policy: String::new(),
            collection: cut.collection,
            owner_id: cut.owner_id,
            pruned: cut.pruned,
            ranges,
        }));
    }
    let Some(rest) = encoded.strip_prefix(LEG_CUT_V1_PREFIX) else {
        return Err(format!(
            "incompatible scatter leg cut version in '{encoded}'"
        ));
    };
    let mut parts = rest.splitn(4, '|');
    let raw_commit_policy = parts
        .next()
        .ok_or_else(|| "missing commit_policy in leg cut".to_string())?;
    let collection = parts
        .next()
        .filter(|s| !s.is_empty())
        .ok_or_else(|| "missing collection in leg cut".to_string())?;
    let owner_id = parts
        .next()
        .filter(|s| !s.is_empty())
        .ok_or_else(|| "missing owner_id in leg cut".to_string())?;
    let ranges_str = parts
        .next()
        .ok_or_else(|| "missing ranges in leg cut".to_string())?;
    let ranges = parse_leg_range_cuts(ranges_str)?;
    Ok(Some(DecodedLegCut {
        raw_commit_policy: raw_commit_policy.to_string(),
        collection: collection.to_string(),
        owner_id: owner_id.to_string(),
        pruned: false,
        ranges,
    }))
}

fn encode_leg_served_v1(
    collection: &str,
    owner_id: &str,
    cuts: &[LegRangeCut],
    inner_bookmark: &str,
) -> String {
    let mut out = format!("{LEG_SERVED_V1_PREFIX}{collection}|{owner_id}|");
    for (idx, cut) in cuts.iter().enumerate() {
        if idx > 0 {
            out.push(',');
        }
        use std::fmt::Write as _;
        let _ = write!(
            out,
            "{}:{}:{}:{}",
            cut.range_id, cut.slot_start, cut.slot_end, cut.epoch
        );
    }
    if !inner_bookmark.is_empty() {
        out.push('\0');
        out.push_str(inner_bookmark);
    }
    out
}

fn decode_leg_served_v1(
    encoded: &str,
) -> Result<(String, String, Vec<LegRangeCut>, String), String> {
    let Some(rest) = encoded.strip_prefix(LEG_SERVED_V1_PREFIX) else {
        return Err("missing or incompatible served leg cut envelope".to_string());
    };
    let (header, inner_bookmark) = match rest.split_once('\0') {
        Some((h, inner)) => (h, inner),
        None => (rest, ""),
    };
    let mut parts = header.splitn(3, '|');
    let collection = parts
        .next()
        .filter(|s| !s.is_empty())
        .ok_or_else(|| "missing collection in served leg cut".to_string())?;
    let owner_id = parts
        .next()
        .filter(|s| !s.is_empty())
        .ok_or_else(|| "missing owner_id in served leg cut".to_string())?;
    let ranges_str = parts
        .next()
        .ok_or_else(|| "missing ranges in served leg cut".to_string())?;
    let ranges = parse_leg_range_cuts(ranges_str)?;
    Ok((
        collection.to_string(),
        owner_id.to_string(),
        ranges,
        inner_bookmark.to_string(),
    ))
}

fn collection_cut_is_complete(cuts: &[LegRangeCut]) -> bool {
    if cuts.is_empty() {
        return false;
    }
    let mut by_slot: Vec<LegRangeCut> = cuts.to_vec();
    by_slot.sort_unstable_by_key(|c| (c.slot_start, c.slot_end, c.range_id));
    let mut cursor = 0u16;
    for cut in by_slot {
        if cut.epoch == 0 || cut.slot_start != cursor || cut.slot_end <= cut.slot_start {
            return false;
        }
        cursor = cut.slot_end;
    }
    cursor == PRODUCTION_HASH_SLOT_COUNT
}

fn is_copy(role: RangeRole) -> bool {
    matches!(role, RangeRole::Owner | RangeRole::Replica)
}

fn is_pure_local_read(expr: Option<&QueryExpr>) -> bool {
    matches!(
        expr,
        Some(
            QueryExpr::KvCommand(reddb_rql::ast::KvCommand::List { .. })
                | QueryExpr::ConfigCommand(reddb_rql::ast::ConfigCommand::List { .. })
                | QueryExpr::Table(_)
        )
    )
}

thread_local! {
    static IN_CLUSTER_LOCAL_EXEC: Cell<bool> = const { Cell::new(false) };
    static CLUSTER_RANGE_WRITE_SCOPE: RefCell<Option<ClusterRangeWriteScope>> =
        const { RefCell::new(None) };
    static CLUSTER_SCATTER_READ_SCOPE: RefCell<Option<ClusterScatterReadScope>> =
        const { RefCell::new(None) };
    #[cfg(test)]
    static LAST_CLUSTER_SCATTER_READ_OUTCOME: Cell<ClusterScatterReadOutcome> =
        const { Cell::new(ClusterScatterReadOutcome::EMPTY) };
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct ClusterScatterReadOutcome {
    pub(crate) enforced: bool,
    pub(crate) saw_missing_key: bool,
    pub(crate) hash_index_probes: u64,
    pub(crate) sorted_index_probes: u64,
    pub(crate) entities_checked: u64,
    pub(crate) entities_accepted: u64,
}

impl ClusterScatterReadOutcome {
    #[cfg(test)]
    const EMPTY: Self = Self {
        enforced: false,
        saw_missing_key: false,
        hash_index_probes: 0,
        sorted_index_probes: 0,
        entities_checked: 0,
        entities_accepted: 0,
    };
}

struct ClusterScatterReadScope {
    collection: String,
    shard_col: String,
    time_bucket_ns: Option<u64>,
    optional_vector_content: bool,
    owned_spans: Vec<(u16, u16)>,
    enforced: bool,
    saw_missing_key: bool,
    hash_index_probes: u64,
    sorted_index_probes: u64,
    entities_checked: u64,
    entities_accepted: u64,
}

struct ClusterScatterReadScopeGuard {
    prev: Option<ClusterScatterReadScope>,
}

impl ClusterScatterReadScopeGuard {
    fn enter(
        collection: String,
        shard_col: String,
        time_bucket_ns: Option<u64>,
        optional_vector_content: bool,
        owned_spans: Vec<(u16, u16)>,
    ) -> Self {
        let scope = ClusterScatterReadScope {
            collection,
            shard_col,
            time_bucket_ns,
            optional_vector_content,
            owned_spans,
            enforced: false,
            saw_missing_key: false,
            hash_index_probes: 0,
            sorted_index_probes: 0,
            entities_checked: 0,
            entities_accepted: 0,
        };
        crate::server_ports::install_server_ports();
        let prev = CLUSTER_SCATTER_READ_SCOPE.with(|cell| cell.borrow_mut().replace(scope));
        Self { prev }
    }
    fn take_outcome(&self) -> ClusterScatterReadOutcome {
        CLUSTER_SCATTER_READ_SCOPE.with(|cell| {
            cell.borrow()
                .as_ref()
                .map(|scope| ClusterScatterReadOutcome {
                    enforced: scope.enforced,
                    saw_missing_key: scope.saw_missing_key,
                    hash_index_probes: scope.hash_index_probes,
                    sorted_index_probes: scope.sorted_index_probes,
                    entities_checked: scope.entities_checked,
                    entities_accepted: scope.entities_accepted,
                })
                .unwrap_or_default()
        })
    }
}

impl Drop for ClusterScatterReadScopeGuard {
    fn drop(&mut self) {
        let prev = self.prev.take();
        CLUSTER_SCATTER_READ_SCOPE.with(|cell| {
            *cell.borrow_mut() = prev;
        });
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ClusterReadPreference {
    #[default]
    OwnerStrong,
    MirrorBounded {
        max_lag_ms: u64,
    },
    MirrorOnly,
}

impl ClusterReadPreference {
    pub fn uses_mirrors(self) -> bool {
        matches!(self, Self::MirrorOnly | Self::MirrorBounded { .. })
    }
    pub(crate) fn as_proto(self) -> (&'static str, u64) {
        match self {
            Self::OwnerStrong => ("owner_strong", 0),
            Self::MirrorOnly => ("mirror_only", 0),
            Self::MirrorBounded { max_lag_ms } => ("mirror_bounded", max_lag_ms),
        }
    }
    pub(crate) fn from_proto(raw: &str, max_lag_ms: u64) -> Result<Self, String> {
        match raw.trim() {
            "" | "owner_strong" => Ok(Self::OwnerStrong),
            "mirror_only" => Ok(Self::MirrorOnly),
            "mirror_bounded" => Ok(Self::MirrorBounded { max_lag_ms }),
            other => Err(format!("unsupported cluster read_preference '{other}'")),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
struct ClusterReadContext {
    preference: ClusterReadPreference,
    read_only: bool,
}

thread_local! {
    static CLUSTER_READ_CONTEXT: Cell<ClusterReadContext> =
        const { Cell::new(ClusterReadContext { preference: ClusterReadPreference::OwnerStrong, read_only: false }) };
    static MIRROR_SCATTER_RANGE_SCOPE: RefCell<Option<Vec<LegRangeCut>>> =
        const { RefCell::new(None) };
    static FORWARDED_ORIGIN_REGION: RefCell<Option<String>> = const { RefCell::new(None) };
    static OWNER_PRUNED_SCATTER_RANGE_SCOPE: RefCell<Option<Vec<LegRangeCut>>> =
        const { RefCell::new(None) };
}

pub struct ClusterReadContextGuard {
    previous: ClusterReadContext,
    _session_ro: crate::runtime::execution_context::SessionReadOnlyGuard,
}

impl ClusterReadContextGuard {
    pub fn enter(preference: ClusterReadPreference, read_only: bool) -> Self {
        let effective_ro = read_only || preference.uses_mirrors();
        let next = ClusterReadContext {
            preference,
            read_only: effective_ro,
        };
        let previous = CLUSTER_READ_CONTEXT.with(|cell| cell.replace(next));
        let session_ro =
            crate::runtime::execution_context::SessionReadOnlyGuard::install(effective_ro);
        Self {
            previous,
            _session_ro: session_ro,
        }
    }
}

impl Drop for ClusterReadContextGuard {
    fn drop(&mut self) {
        CLUSTER_READ_CONTEXT.with(|cell| cell.set(self.previous));
    }
}

pub fn current_cluster_read_preference() -> ClusterReadPreference {
    CLUSTER_READ_CONTEXT.with(|cell| cell.get().preference)
}

pub fn current_cluster_read_only() -> bool {
    CLUSTER_READ_CONTEXT.with(|cell| cell.get().read_only)
        || crate::runtime::execution_context::session_read_only_active()
}

struct MirrorScatterRangeScopeGuard {
    previous: Option<Vec<LegRangeCut>>,
}

impl MirrorScatterRangeScopeGuard {
    fn enter(cuts: Vec<LegRangeCut>) -> Self {
        let previous = MIRROR_SCATTER_RANGE_SCOPE.with(|cell| cell.borrow_mut().replace(cuts));
        Self { previous }
    }
}

impl Drop for MirrorScatterRangeScopeGuard {
    fn drop(&mut self) {
        let prev = self.previous.take();
        MIRROR_SCATTER_RANGE_SCOPE.with(|cell| {
            *cell.borrow_mut() = prev;
        });
    }
}

fn current_mirror_scatter_cuts() -> Option<Vec<LegRangeCut>> {
    MIRROR_SCATTER_RANGE_SCOPE.with(|cell| cell.borrow().clone())
}

struct ForwardedOriginRegionGuard {
    previous: Option<String>,
}

impl ForwardedOriginRegionGuard {
    fn enter(origin_region: Option<String>) -> Self {
        let normalized = origin_region.and_then(|raw| {
            let trimmed = raw.trim();
            (!trimmed.is_empty()).then(|| trimmed.to_owned())
        });
        let previous = FORWARDED_ORIGIN_REGION.with(|cell| cell.replace(normalized));
        Self { previous }
    }
}

impl Drop for ForwardedOriginRegionGuard {
    fn drop(&mut self) {
        let prev = self.previous.take();
        FORWARDED_ORIGIN_REGION.with(|cell| {
            *cell.borrow_mut() = prev;
        });
    }
}

fn current_forwarded_origin_region() -> Option<String> {
    FORWARDED_ORIGIN_REGION.with(|cell| cell.borrow().clone())
}

struct OwnerPrunedScatterRangeScopeGuard {
    previous: Option<Vec<LegRangeCut>>,
}

impl OwnerPrunedScatterRangeScopeGuard {
    fn enter(cuts: Vec<LegRangeCut>) -> Self {
        let previous =
            OWNER_PRUNED_SCATTER_RANGE_SCOPE.with(|cell| cell.borrow_mut().replace(cuts));
        Self { previous }
    }
}

impl Drop for OwnerPrunedScatterRangeScopeGuard {
    fn drop(&mut self) {
        let prev = self.previous.take();
        OWNER_PRUNED_SCATTER_RANGE_SCOPE.with(|cell| {
            *cell.borrow_mut() = prev;
        });
    }
}

fn current_owner_pruned_range_ids() -> Option<BTreeSet<u64>> {
    OWNER_PRUNED_SCATTER_RANGE_SCOPE.with(|cell| {
        cell.borrow()
            .as_ref()
            .map(|cuts| cuts.iter().map(|c| c.range_id).collect())
    })
}

struct ForwardedContextGuard {
    prev_auth_identity: Option<(String, crate::auth::Role)>,
    prev_auth_principal: Option<crate::auth::UserId>,
    prev_anonymous: bool,
    prev_tenant: Option<String>,
    _read_ctx: ClusterReadContextGuard,
    _masking: crate::runtime::masking::ActiveMaskingGuard,
    _peer: crate::runtime::execution_context::RequestPeerGuard,
}

impl ForwardedContextGuard {
    fn enter(
        runtime: &RedDBRuntime,
        verified_identity: Option<(crate::auth::UserId, crate::auth::Role)>,
        anonymous_request: bool,
        tenant: Option<String>,
        client_ip: Option<std::net::IpAddr>,
        preference: ClusterReadPreference,
        read_only: bool,
    ) -> Self {
        let prev_auth_identity = crate::runtime::execution_context::current_auth_identity();
        let prev_auth_principal = crate::runtime::execution_context::current_auth_principal();
        let prev_tenant = crate::runtime::execution_context::current_tenant();
        let prev_anonymous = match verified_identity {
            Some((principal, role)) => {
                crate::runtime::execution_context::set_current_auth_principal(principal, role);
                crate::runtime::execution_context::set_anonymous_request(false)
            }
            None => {
                crate::runtime::execution_context::clear_current_auth_identity();
                crate::runtime::execution_context::set_anonymous_request(anonymous_request)
            }
        };
        match tenant {
            Some(t) => crate::runtime::execution_context::set_current_tenant(t),
            None => crate::runtime::execution_context::clear_current_tenant(),
        }
        let read_ctx = ClusterReadContextGuard::enter(preference, read_only);
        let masking = crate::runtime::masking::ActiveMaskingGuard::enter(runtime);
        Self {
            prev_auth_identity,
            prev_auth_principal,
            prev_anonymous,
            prev_tenant,
            _read_ctx: read_ctx,
            _masking: masking,
            _peer: crate::runtime::execution_context::RequestPeerGuard::install(client_ip),
        }
    }
}

impl Drop for ForwardedContextGuard {
    fn drop(&mut self) {
        match (
            self.prev_auth_principal.take(),
            self.prev_auth_identity.take(),
        ) {
            (Some(principal), Some((proj_user, role))) => {
                crate::runtime::execution_context::set_current_auth_principal(principal, role);
                crate::runtime::execution_context::set_current_auth_projection(proj_user, role);
            }
            (None, Some((user, role))) => {
                crate::runtime::execution_context::set_current_auth_identity(user, role);
            }
            _ => {
                crate::runtime::execution_context::clear_current_auth_identity();
            }
        }
        let _ = crate::runtime::execution_context::set_anonymous_request(self.prev_anonymous);
        match self.prev_tenant.take() {
            Some(t) => crate::runtime::execution_context::set_current_tenant(t),
            None => crate::runtime::execution_context::clear_current_tenant(),
        }
    }
}

#[derive(Debug, Clone, Default)]
struct ForwardedIdentitySnapshot {
    principal: String,
    principal_tenant: String,
    role: String,
    tenant: String,
    read_only: bool,
    anonymous_request: bool,
    read_preference: String,
    max_lag_ms: u64,
    client_ip: String,
    allow_partial_regions: bool,
    min_bookmark: String,
    bookmark_wait_timeout_ms: u64,
    causal_fallback: String,
    operation_id: String,
    operation_created_at_ms: u64,
    origin_region: String,
}

impl ForwardedIdentitySnapshot {
    fn apply_to(&self, req: &mut ClusterForwardRequest) {
        req.principal = self.principal.clone();
        req.principal_tenant = self.principal_tenant.clone();
        req.role = self.role.clone();
        req.tenant = self.tenant.clone();
        req.read_only = self.read_only;
        req.anonymous_request = self.anonymous_request;
        req.read_preference = self.read_preference.clone();
        req.max_lag_ms = self.max_lag_ms;
        req.client_ip = self.client_ip.clone();
        req.allow_partial_regions = self.allow_partial_regions;
        req.min_bookmark = self.min_bookmark.clone();
        req.bookmark_wait_timeout_ms = self.bookmark_wait_timeout_ms;
        req.causal_fallback = self.causal_fallback.clone();
        req.operation_id = self.operation_id.clone();
        req.operation_created_at_ms = self.operation_created_at_ms;
        req.origin_region = self.origin_region.clone();
    }
}

struct RuntimeIndexStoreProvider {
    runtime: RedDBRuntime,
}

impl IndexedWatermarkProvider for RuntimeIndexStoreProvider {
    fn collection_indexed_lsn(&self, collection: &str) -> u64 {
        self.runtime
            .index_store_ref()
            .collection_indexed_lsn(collection)
    }
    fn collection_indexed_notify(&self, collection: &str) -> Arc<tokio::sync::Notify> {
        self.runtime
            .index_store_ref()
            .collection_indexed_notify(collection)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CausalFallbackMode {
    RouteOwner,
    FailClosed,
    ServeStale,
}

#[derive(Debug, Clone)]
struct CausalReadRequirement {
    raw_bookmark: String,
    decoded: DecodedBookmark,
    wait_timeout_ms: u64,
    fallback: CausalFallbackMode,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LocalCausalGateOutcome {
    ProceedFresh,
    RouteToOwner,
    ProceedStale { observed: RangeWatermarkSnapshot },
}

fn parse_causal_read_requirement() -> RedDBResult<Option<CausalReadRequirement>> {
    let Some(opts) = crate::server::query_envelope::current_query_request_options() else {
        return Ok(None);
    };
    let Some(raw_bookmark) = opts.min_bookmark else {
        return Ok(None);
    };
    let decoded = decode_bookmark_compat(&raw_bookmark)
        .map_err(|err| RedDBError::Query(format!("invalid min_bookmark: {err}")))?;
    let wait_timeout_ms = opts
        .bookmark_wait_timeout_ms
        .unwrap_or(DEFAULT_BOOKMARK_WAIT_TIMEOUT_MS)
        .min(crate::runtime::MAX_BOOKMARK_WAIT_TIMEOUT_MS);
    let fallback = match opts.causal_fallback.as_deref() {
        None | Some("") | Some("wait_then_forward") | Some("route_owner") => {
            CausalFallbackMode::RouteOwner
        }
        Some("fail_closed") | Some("fail") => CausalFallbackMode::FailClosed,
        Some("serve_stale") => CausalFallbackMode::ServeStale,
        Some(other) => {
            return Err(RedDBError::Query(format!(
                "invalid causal_fallback '{other}'; expected 'wait_then_forward', 'route_owner', 'fail_closed', 'fail', or 'serve_stale'"
            )));
        }
    };
    Ok(Some(CausalReadRequirement {
        raw_bookmark,
        decoded,
        wait_timeout_ms,
        fallback,
    }))
}

fn current_allow_partial_regions() -> bool {
    crate::server::query_envelope::current_query_request_options().is_some_and(|opts| opts.allow_partial_regions)
}

fn is_partial_omittable_reply_error(error: &str) -> bool {
    error == SCATTER_UNAVAILABLE
        || error == OWNER_UNAVAILABLE
        || error == CLUSTER_NOT_READY
        || error == MIRROR_QUORUM_UNAVAILABLE
        || error.starts_with(LOCAL_INSTALL_PENDING)
        || error.starts_with("MOVED ")
}

fn is_causal_timeout_error(err: &RedDBError) -> bool {
    matches!(err, RedDBError::Query(msg) if msg.starts_with(CAUSAL_BOOKMARK_TIMEOUT))
}

fn merge_optional_bookmark(
    frontier: &mut Option<RangeCausalBookmark>,
    incoming: RangeCausalBookmark,
) {
    match frontier {
        Some(existing) => {
            let _ = existing.merge_frontier(&incoming);
        }
        None => {
            *frontier = Some(incoming);
        }
    }
}

#[inline]
fn now_epoch_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

pub(crate) fn is_cluster_scatter_read_scoped(table: &str) -> bool {
    CLUSTER_SCATTER_READ_SCOPE.with(|cell| {
        cell.borrow()
            .as_ref()
            .is_some_and(|scope| scope.collection == table)
    })
}

pub(crate) fn reset_cluster_scatter_read_attempt(table: &str) {
    CLUSTER_SCATTER_READ_SCOPE.with(|cell| {
        if let Some(scope) = cell.borrow_mut().as_mut() {
            if scope.collection == table {
                scope.enforced = false;
                scope.saw_missing_key = false;
            }
        }
    });
}

pub(crate) fn cluster_scatter_read_accepts_entity(
    table: &str,
    entity: &crate::storage::UnifiedEntity,
    fallback_schema: Option<&[String]>,
) -> bool {
    CLUSTER_SCATTER_READ_SCOPE.with(|cell| {
        let mut borrow = cell.borrow_mut();
        let Some(scope) = borrow.as_mut() else {
            return true;
        };
        if scope.collection != table {
            return true;
        }
        scope.entities_checked = scope.entities_checked.saturating_add(1);
        let Some(key_bytes) = extract_scatter_entity_shard_key(
            entity,
            &scope.shard_col,
            scope.time_bucket_ns,
            scope.optional_vector_content,
            fallback_schema,
        ) else {
            scope.saw_missing_key = true;
            return false;
        };
        let slot = hash_shard_key_to_slot(&key_bytes).value();
        let owned = scope
            .owned_spans
            .iter()
            .any(|&(start, end)| slot >= start && slot < end);
        if owned {
            scope.entities_accepted = scope.entities_accepted.saturating_add(1);
        }
        owned
    })
}

pub(crate) fn mark_cluster_scatter_read_enforced(table: &str) {
    CLUSTER_SCATTER_READ_SCOPE.with(|cell| {
        if let Some(scope) = cell.borrow_mut().as_mut() {
            if scope.collection == table {
                scope.enforced = true;
            }
        }
    });
}

pub(crate) fn record_cluster_scatter_read_hash_probe(table: &str) {
    CLUSTER_SCATTER_READ_SCOPE.with(|cell| {
        if let Some(scope) = cell.borrow_mut().as_mut() {
            if scope.collection == table {
                scope.hash_index_probes = scope.hash_index_probes.saturating_add(1);
            }
        }
    });
}

pub(crate) fn record_cluster_scatter_read_sorted_probe(table: &str) {
    CLUSTER_SCATTER_READ_SCOPE.with(|cell| {
        if let Some(scope) = cell.borrow_mut().as_mut() {
            if scope.collection == table {
                scope.sorted_index_probes = scope.sorted_index_probes.saturating_add(1);
            }
        }
    });
}

#[cfg(test)]
fn take_last_cluster_scatter_read_outcome() -> ClusterScatterReadOutcome {
    LAST_CLUSTER_SCATTER_READ_OUTCOME.with(|cell| cell.replace(ClusterScatterReadOutcome::EMPTY))
}

struct ClusterRangeWriteScope {
    collection: String,
    shard_col: String,
    time_bucket_ns: Option<u64>,
    slot_start: u16,
    slot_end: u16,
    ordered_filter: Option<(crate::cluster::partitioning::PartitionSpec, RangeBounds)>,
    matched_entity_ids: HashSet<u64>,
}

struct ClusterRangeWriteScopeGuard {
    prev: Option<ClusterRangeWriteScope>,
}

impl ClusterRangeWriteScopeGuard {
    fn enter(
        collection: String,
        shard_col: String,
        time_bucket_ns: Option<u64>,
        slot_start: u16,
        slot_end: u16,
        ordered_filter: Option<(crate::cluster::partitioning::PartitionSpec, RangeBounds)>,
    ) -> Self {
        let scope = ClusterRangeWriteScope {
            collection,
            shard_col,
            time_bucket_ns,
            slot_start,
            slot_end,
            ordered_filter,
            matched_entity_ids: HashSet::new(),
        };
        crate::server_ports::install_server_ports();
        let prev = CLUSTER_RANGE_WRITE_SCOPE.with(|cell| cell.borrow_mut().replace(scope));
        Self { prev }
    }
    fn take_matched_ids(&mut self) -> HashSet<u64> {
        CLUSTER_RANGE_WRITE_SCOPE.with(|cell| {
            cell.borrow_mut()
                .as_mut()
                .map(|s| std::mem::take(&mut s.matched_entity_ids))
                .unwrap_or_default()
        })
    }
}

impl Drop for ClusterRangeWriteScopeGuard {
    fn drop(&mut self) {
        let prev = self.prev.take();
        CLUSTER_RANGE_WRITE_SCOPE.with(|cell| {
            *cell.borrow_mut() = prev;
        });
    }
}

pub(crate) fn is_cluster_range_write_scoped(table: &str) -> bool {
    CLUSTER_RANGE_WRITE_SCOPE.with(|cell| {
        cell.borrow()
            .as_ref()
            .is_some_and(|scope| scope.collection == table)
    })
}

pub(crate) fn filter_cluster_range_write_targets(
    store: &UnifiedStore,
    table: &str,
    ids: Vec<EntityId>,
) -> RedDBResult<Vec<EntityId>> {
    let active = CLUSTER_RANGE_WRITE_SCOPE.with(|cell| {
        cell.borrow()
            .as_ref()
            .filter(|scope| scope.collection == table)
            .map(|scope| {
                (
                    scope.shard_col.clone(),
                    scope.time_bucket_ns,
                    scope.slot_start,
                    scope.slot_end,
                    scope.ordered_filter.clone(),
                )
            })
    });
    let Some((shard_col, time_bucket_ns, slot_start, slot_end, ordered_filter)) = active else {
        return Ok(ids);
    };
    let mut kept = Vec::with_capacity(ids.len());
    let mut matched = Vec::with_capacity(ids.len() * 2);
    for id in ids {
        let Some(entity) = store.try_get(table, id, usize::MAX)? else {
            continue;
        };
        let in_range = if let Some((ref pspec, ref bounds)) = ordered_filter {
            LiveClusterCoordinator::encode_entity_partition_routing_key(pspec, &entity)
                .is_some_and(|kb| bounds.contains(&kb))
        } else {
            let Some(ent_key) =
                extract_entity_shard_key_for_collection(&entity, &shard_col, time_bucket_ns)
            else {
                continue;
            };
            let slot = hash_shard_key_to_slot(&ent_key).value();
            slot >= slot_start && slot < slot_end
        };
        if in_range {
            matched.push(entity.id.raw());
            matched.push(entity.logical_id().raw());
            kept.push(id);
        }
    }
    if !matched.is_empty() {
        CLUSTER_RANGE_WRITE_SCOPE.with(|cell| {
            if let Some(scope) = cell.borrow_mut().as_mut() {
                if scope.collection == table {
                    scope.matched_entity_ids.extend(matched);
                }
            }
        });
    }
    Ok(kept)
}

struct ClusterWrite<'a>(&'a AtomicU64);

impl Drop for ClusterWrite<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}

pub(crate) struct LocalExecGuard {
    prev: bool,
}

impl LocalExecGuard {
    fn enter() -> Self {
        let prev = IN_CLUSTER_LOCAL_EXEC.with(|flag| {
            let p = flag.get();
            flag.set(true);
            p
        });
        Self { prev }
    }
}

impl Drop for LocalExecGuard {
    fn drop(&mut self) {
        IN_CLUSTER_LOCAL_EXEC.with(|flag| flag.set(self.prev));
    }
}

pub(crate) fn enter_cluster_local_exec() -> LocalExecGuard {
    crate::server_ports::install_server_ports();
    LocalExecGuard::enter()
}

pub(crate) fn in_cluster_local_exec() -> bool {
    IN_CLUSTER_LOCAL_EXEC.with(Cell::get)
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClusterPeerInfo {
    pub node_id: String,
    pub grpc_addr: String,
    pub http_addr: String,
    pub redwire_addr: String,
    pub is_witness: bool,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub failure_domains: BTreeMap<String, String>,
}

impl ClusterPeerInfo {
    pub fn data(
        node_id: impl Into<String>,
        grpc_addr: impl Into<String>,
        http_addr: impl Into<String>,
        redwire_addr: impl Into<String>,
    ) -> Self {
        Self {
            node_id: node_id.into(),
            grpc_addr: normalize_http_url(&grpc_addr.into()),
            http_addr: normalize_http_url(&http_addr.into()),
            redwire_addr: redwire_addr.into(),
            is_witness: false,
            failure_domains: BTreeMap::new(),
        }
    }
    pub fn witness(node_id: impl Into<String>, grpc_addr: impl Into<String>) -> Self {
        Self {
            node_id: node_id.into(),
            grpc_addr: normalize_http_url(&grpc_addr.into()),
            http_addr: String::new(),
            redwire_addr: String::new(),
            is_witness: true,
            failure_domains: BTreeMap::new(),
        }
    }
    pub fn with_failure_domains(mut self, failure_domains: BTreeMap<String, String>) -> Self {
        self.failure_domains = failure_domains;
        self
    }
    pub fn region(&self) -> Option<&str> {
        self.failure_domains
            .get(crate::cluster::failure_domain::FAILURE_DOMAIN_KEY_REGION)
            .map(|region| region.trim())
            .filter(|region| !region.is_empty())
    }
    pub fn identity(&self) -> NodeIdentity {
        node_identity_for_id(&self.node_id)
    }
    pub fn to_supervisor_peer(&self) -> SupervisorPeer {
        if self.is_witness {
            SupervisorPeer::witness(&self.node_id, &self.grpc_addr)
        } else {
            SupervisorPeer::data(&self.node_id, &self.grpc_addr)
        }
    }
    pub fn preferred_client_addr(&self) -> String {
        if !self.http_addr.is_empty() {
            self.http_addr.clone()
        } else if !self.redwire_addr.is_empty() {
            self.redwire_addr.clone()
        } else {
            self.grpc_addr.clone()
        }
    }
}

#[derive(Debug, Clone)]
pub struct ClusterConfig {
    pub cluster_id: String,
    pub node_id: String,
    pub grpc_advertise_addr: String,
    pub http_advertise_addr: String,
    pub redwire_advertise_addr: String,
    pub peers: Vec<ClusterPeerInfo>,
    pub replication_factor: usize,
    pub ranges_per_collection: usize,
    pub routing_policy: RoutingPolicy,
    pub default_commit_policy: CommitPolicy,
    pub failover_unreachable_ms: u64,
    pub repair_after_ms: Option<u64>,
    pub spread_key: Option<crate::cluster::failure_domain::SpreadLevel>,
    pub allow_single_node_dev: bool,
    pub failure_domains: BTreeMap<String, crate::cluster::failure_domain::FailureDomainMap>,
    pub regional_failover: crate::cluster::regional_failover::RegionalFailoverConfig,
    pub snapshot_throttle: SnapshotThrottleConfig,
    pub enable_distributed_txn: bool,
    pub multi_raft_config: crate::cluster::multi_raft_runtime::MultiRaftRuntimeConfig,
}

impl ClusterConfig {
    fn repair_after_ms(&self) -> u64 {
        self.repair_after_ms.unwrap_or(self.failover_unreachable_ms)
    }
    pub fn new(
        cluster_id: impl Into<String>,
        node_id: impl Into<String>,
        grpc_advertise_addr: impl Into<String>,
        http_advertise_addr: impl Into<String>,
        redwire_advertise_addr: impl Into<String>,
        peers: Vec<ClusterPeerInfo>,
    ) -> Self {
        Self {
            cluster_id: cluster_id.into(),
            node_id: node_id.into(),
            grpc_advertise_addr: normalize_http_url(&grpc_advertise_addr.into()),
            http_advertise_addr: normalize_http_url(&http_advertise_addr.into()),
            redwire_advertise_addr: redwire_advertise_addr.into(),
            peers,
            replication_factor: 3,
            ranges_per_collection: 0,
            routing_policy: RoutingPolicy::forwarding(),
            default_commit_policy: CommitPolicy::Quorum,
            failover_unreachable_ms: 600,
            repair_after_ms: None,
            spread_key: None,
            allow_single_node_dev: false,
            failure_domains: BTreeMap::new(),
            regional_failover: crate::cluster::regional_failover::RegionalFailoverConfig::default(),
            snapshot_throttle: SnapshotThrottleConfig::default(),
            enable_distributed_txn: false,
            multi_raft_config: crate::cluster::multi_raft_runtime::MultiRaftRuntimeConfig::default(
            ),
        }
    }
    pub fn with_replication_factor(mut self, rf: usize) -> Self {
        self.replication_factor = rf.max(1);
        self
    }
    pub fn with_ranges_per_collection(mut self, count: usize) -> Self {
        self.ranges_per_collection = count;
        self
    }
    pub fn with_routing_policy(mut self, policy: RoutingPolicy) -> Self {
        self.routing_policy = policy;
        self
    }
    pub fn with_default_commit_policy(mut self, policy: CommitPolicy) -> Self {
        self.default_commit_policy = policy;
        self
    }
    pub fn with_failover_unreachable_ms(mut self, ms: u64) -> Self {
        self.failover_unreachable_ms = ms.max(120);
        self
    }
    pub fn with_spread_key(
        mut self,
        spread_key: crate::cluster::failure_domain::SpreadLevel,
    ) -> Self {
        self.spread_key = Some(spread_key);
        self
    }
    pub fn with_allow_single_node_dev(mut self, allow: bool) -> Self {
        self.allow_single_node_dev = allow;
        self
    }
    pub fn with_failure_domains(
        mut self,
        domains: BTreeMap<String, crate::cluster::failure_domain::FailureDomainMap>,
    ) -> Self {
        for peer in &mut self.peers {
            if let Some(fd) = domains.get(&peer.node_id) {
                peer.failure_domains = fd.as_map().clone();
            }
        }
        self.failure_domains = domains;
        self
    }
    pub fn with_regional_failover(
        mut self,
        regional_failover: crate::cluster::regional_failover::RegionalFailoverConfig,
    ) -> Self {
        self.regional_failover = regional_failover;
        self
    }
    pub fn with_snapshot_throttle(mut self, snapshot_throttle: SnapshotThrottleConfig) -> Self {
        self.snapshot_throttle = snapshot_throttle;
        self
    }
    pub fn with_distributed_txn(mut self, enabled: bool) -> Self {
        self.enable_distributed_txn = enabled;
        self
    }
    pub fn with_multi_raft_config(
        mut self,
        multi_raft_config: crate::cluster::multi_raft_runtime::MultiRaftRuntimeConfig,
    ) -> Self {
        self.multi_raft_config = multi_raft_config.sanitized();
        self
    }
    pub fn validate_layout(&self, voters: Option<&BTreeSet<String>>) -> Result<(), String> {
        use crate::cluster::failure_domain::{
            validate_cluster_layout, FailureDomainMap, LayoutConstraint, MemberLayoutView,
        };
        let mut views = Vec::with_capacity(self.peers.len());
        for peer in &self.peers {
            let failure_domains = if let Some(fd) = self.failure_domains.get(&peer.node_id) {
                fd.clone()
            } else if !peer.failure_domains.is_empty() {
                FailureDomainMap::from_map(peer.failure_domains.clone()).map_err(|err| {
                    format!("invalid failure domains for `{}`: {err}", peer.node_id)
                })?
            } else {
                FailureDomainMap::default()
            };
            views.push(MemberLayoutView {
                node_id: peer.node_id.clone(),
                is_witness: peer.is_witness,
                is_voter: voters.is_none_or(|set| set.contains(&peer.node_id)),
                is_active: true,
                is_draining: false,
                grpc_addr: peer.grpc_addr.clone(),
                failure_domains,
            });
        }
        let constraint = LayoutConstraint {
            replication_factor: self.replication_factor,
            spread_key: self
                .spread_key
                .as_ref()
                .map(|level| level.as_key().to_owned()),
            require_distinct_voter_domains: voters.is_some(),
            allow_single_node_dev: self.allow_single_node_dev,
        };
        validate_cluster_layout(&views, &constraint).map_err(|err| err.to_string())
    }
    pub fn from_env(
        default_node_id: &str,
        default_grpc_addr: &str,
        default_http_addr: &str,
        default_redwire_addr: &str,
    ) -> Result<Option<Self>, String> {
        let topology_cluster = std::env::var("REDDB_TOPOLOGY")
            .ok()
            .is_some_and(|v| v.trim().eq_ignore_ascii_case("cluster"));
        let peers_raw = crate::utils::secret_from_env("REDDB_CLUSTER_PEERS")?;
        if !topology_cluster && peers_raw.is_none() {
            return Ok(None);
        }
        let sup_peers_raw = crate::utils::secret_from_env("REDDB_SUPERVISOR_PEERS")?;
        let peers = Self::parse_peers(peers_raw.as_deref(), sup_peers_raw.as_deref())?;
        Self::from_env_with_peers(
            peers,
            default_node_id,
            default_grpc_addr,
            default_http_addr,
            default_redwire_addr,
        )
        .map(Some)
    }
    pub(crate) fn parse_peers(
        peers_raw: Option<&str>,
        sup_peers_raw: Option<&str>,
    ) -> Result<Vec<ClusterPeerInfo>, String> {
        let peers = if let Some(raw) = peers_raw {
            parse_cluster_peers(raw)?
        } else if let Some(raw) = sup_peers_raw {
            crate::replication::supervisor::parse_supervisor_peers(raw)?
                .into_iter()
                .map(|p| {
                    if matches!(p.kind, crate::replication::election::MemberKind::Witness) {
                        ClusterPeerInfo::witness(p.id, p.addr)
                    } else {
                        ClusterPeerInfo::data(p.id, p.addr, "", "")
                    }
                })
                .collect()
        } else {
            Vec::new()
        };
        Ok(peers)
    }
    pub(crate) fn from_env_with_peers(
        mut peers: Vec<ClusterPeerInfo>,
        default_node_id: &str,
        default_grpc_addr: &str,
        default_http_addr: &str,
        default_redwire_addr: &str,
    ) -> Result<Self, String> {
        let node_id = std::env::var("REDDB_NODE_ID")
            .ok()
            .filter(|v| !v.trim().is_empty())
            .unwrap_or_else(|| default_node_id.to_string());
        let cluster_id = std::env::var("REDDB_CLUSTER_ID")
            .ok()
            .filter(|v| !v.trim().is_empty())
            .unwrap_or_else(|| "reddb-cluster".to_string());
        let grpc_addr = std::env::var("REDDB_GRPC_ADVERTISE_ADDR")
            .ok()
            .filter(|v| !v.trim().is_empty())
            .unwrap_or_else(|| default_grpc_addr.to_string());
        let http_addr = std::env::var("REDDB_HTTP_ADVERTISE_ADDR")
            .ok()
            .filter(|v| !v.trim().is_empty())
            .unwrap_or_else(|| default_http_addr.to_string());
        let redwire_addr = std::env::var("REDDB_REDWIRE_ADVERTISE_ADDR")
            .ok()
            .filter(|v| !v.trim().is_empty())
            .unwrap_or_else(|| default_redwire_addr.to_string());
        let self_info = ClusterPeerInfo::data(
            node_id.clone(),
            grpc_addr.clone(),
            http_addr.clone(),
            redwire_addr.clone(),
        );
        if let Some(existing) = peers.iter_mut().find(|p| p.node_id == node_id) {
            if existing.grpc_addr.is_empty() {
                existing.grpc_addr = self_info.grpc_addr.clone();
            }
            if existing.http_addr.is_empty() {
                existing.http_addr = self_info.http_addr.clone();
            }
            if existing.redwire_addr.is_empty() {
                existing.redwire_addr = self_info.redwire_addr.clone();
            }
        } else {
            peers.push(self_info);
        }
        let mut cfg = Self::new(
            cluster_id,
            node_id,
            grpc_addr,
            http_addr,
            redwire_addr,
            peers,
        );
        if let Ok(raw) = std::env::var("REDDB_CLUSTER_REPLICATION_FACTOR") {
            if let Ok(rf) = raw.trim().parse::<usize>() {
                cfg.replication_factor = rf.max(1);
            }
        }
        if let Ok(raw) = std::env::var("REDDB_CLUSTER_RANGES_PER_COLLECTION") {
            if let Ok(cnt) = raw.trim().parse::<usize>() {
                cfg.ranges_per_collection = cnt;
            }
        }
        if let Ok(raw) = std::env::var("REDDB_CLUSTER_ROUTING_POLICY") {
            if raw.trim().eq_ignore_ascii_case("redirect_only")
                || raw.trim().eq_ignore_ascii_case("redirect")
            {
                cfg.routing_policy = RoutingPolicy::redirect_only();
            }
        }
        if let Ok(raw) = std::env::var("REDDB_CLUSTER_COMMIT_POLICY") {
            let trimmed = raw.trim();
            if !trimmed.is_empty() {
                cfg.default_commit_policy =
                    CommitPolicy::parse_strict(trimmed).ok_or_else(|| {
                        format!("REDDB_CLUSTER_COMMIT_POLICY: invalid policy `{trimmed}`")
                    })?;
            }
        }
        if let Ok(raw) = std::env::var("REDDB_CLUSTER_FAILOVER_MS") {
            if let Ok(ms) = raw.trim().parse::<u64>() {
                cfg.failover_unreachable_ms = ms.max(120);
            }
        }
        if let Ok(raw) = std::env::var("REDDB_CLUSTER_SPREAD_KEY") {
            let trimmed = raw.trim();
            if !trimmed.is_empty() {
                let level = crate::cluster::failure_domain::SpreadLevel::parse(trimmed)
                    .map_err(|err| format!("REDDB_CLUSTER_SPREAD_KEY: {err}"))?;
                cfg.spread_key = Some(level);
            }
        }
        if let Ok(raw) = std::env::var("REDDB_CLUSTER_FAILURE_DOMAINS") {
            let trimmed = raw.trim();
            if !trimmed.is_empty() {
                let domains =
                    crate::cluster::failure_domain::FailureDomainMap::parse_cluster_env(trimmed)
                        .map_err(|err| format!("REDDB_CLUSTER_FAILURE_DOMAINS: {err}"))?;
                cfg = cfg.with_failure_domains(domains);
            }
        }
        if let Ok(raw) = std::env::var("REDDB_CLUSTER_ALLOW_SINGLE_NODE_DEV") {
            let trimmed = raw.trim();
            if !trimmed.is_empty() {
                cfg.allow_single_node_dev = match trimmed.to_ascii_lowercase().as_str() {
                    "1" | "true" | "yes" | "on" => true,
                    "0" | "false" | "no" | "off" => false,
                    _ => {
                        return Err(format!(
                            "REDDB_CLUSTER_ALLOW_SINGLE_NODE_DEV: invalid boolean `{trimmed}`"
                        ));
                    }
                };
            }
        }
        if let Ok(raw) = std::env::var("REDDB_CLUSTER_DISTRIBUTED_TXN") {
            let trimmed = raw.trim();
            if !trimmed.is_empty() {
                cfg.enable_distributed_txn = match trimmed.to_ascii_lowercase().as_str() {
                    "1" | "true" | "yes" | "on" => true,
                    "0" | "false" | "no" | "off" => false,
                    _ => {
                        return Err(format!(
                            "REDDB_CLUSTER_DISTRIBUTED_TXN: invalid boolean `{trimmed}`"
                        ));
                    }
                };
            }
        }
        cfg.snapshot_throttle = SnapshotThrottleConfig::from_env();
        cfg.multi_raft_config =
            crate::cluster::multi_raft_runtime::MultiRaftRuntimeConfig::from_env();
        Ok(cfg)
    }
    pub fn data_peers_sorted(&self) -> Vec<ClusterPeerInfo> {
        let mut out: Vec<_> = self
            .peers
            .iter()
            .filter(|p| !p.is_witness)
            .cloned()
            .collect();
        out.sort_by(|a, b| a.node_id.cmp(&b.node_id));
        out.dedup_by(|a, b| a.node_id == b.node_id);
        out
    }
    pub fn entity_id_node_tag(&self) -> u16 {
        let sorted = self.data_peers_sorted();
        if let Some(pos) = sorted.iter().position(|p| p.node_id == self.node_id) {
            return ((pos as u16) + 1).max(1);
        }
        let digest = blake3::hash(self.node_id.as_bytes());
        let raw = u16::from_be_bytes([digest.as_bytes()[0], digest.as_bytes()[1]]);
        if raw == 0 {
            1
        } else {
            raw
        }
    }
}

pub fn parse_cluster_peers(raw: &str) -> Result<Vec<ClusterPeerInfo>, String> {
    let mut peers = Vec::new();
    for entry in raw.split(',') {
        let entry = entry.trim();
        if entry.is_empty() {
            continue;
        }
        let (node_id_raw, spec) = entry.split_once('=').ok_or_else(|| {
            format!("invalid cluster peer `{entry}` (expected `node_id=<addr-or-kv-spec>`)")
        })?;
        let node_id = node_id_raw.trim();
        if node_id.is_empty() {
            return Err(format!("cluster peer `{entry}` has an empty node_id"));
        }
        if spec.contains(';') || spec.starts_with("grpc=") || spec.starts_with("http=") {
            let mut grpc_addr = String::new();
            let mut http_addr = String::new();
            let mut redwire_addr = String::new();
            let mut is_witness = false;
            for part in spec.split(';') {
                let part = part.trim();
                if part.is_empty() {
                    continue;
                }
                if part.eq_ignore_ascii_case("witness") {
                    is_witness = true;
                    continue;
                }
                if let Some((k, v)) = part.split_once('=') {
                    match k.trim().to_ascii_lowercase().as_str() {
                        "grpc" => grpc_addr = normalize_http_url(v.trim()),
                        "http" => http_addr = normalize_http_url(v.trim()),
                        "wire" | "redwire" => redwire_addr = v.trim().to_string(),
                        "role" | "kind" => is_witness = v.trim().eq_ignore_ascii_case("witness"),
                        other => {
                            return Err(format!(
                                "unknown cluster peer attribute `{other}` in `{entry}`"
                            ));
                        }
                    }
                }
            }
            if grpc_addr.is_empty() {
                return Err(format!("cluster peer `{entry}` is missing `grpc=<addr>`"));
            }
            peers.push(ClusterPeerInfo {
                node_id: node_id.to_string(),
                grpc_addr,
                http_addr,
                redwire_addr,
                is_witness,
                failure_domains: BTreeMap::new(),
            });
        } else {
            let (addr_part, is_witness) = match spec.rsplit_once('|') {
                Some((addr, kind)) => (addr.trim(), kind.trim().eq_ignore_ascii_case("witness")),
                None => (spec.trim(), false),
            };
            if is_witness {
                peers.push(ClusterPeerInfo::witness(node_id, addr_part));
            } else {
                peers.push(ClusterPeerInfo::data(node_id, addr_part, "", ""));
            }
        }
    }
    Ok(peers)
}

pub fn node_identity_for_id(node_id: &str) -> NodeIdentity {
    let subject = if node_id.contains('=') {
        node_id.to_string()
    } else {
        format!("CN={node_id}")
    };
    NodeIdentity::from_certificate_subject(&subject)
        .unwrap_or_else(|_| NodeIdentity::from_certificate_subject("CN=unknown").expect("valid"))
}

pub fn node_id_from_identity(identity: &NodeIdentity) -> String {
    let raw = identity.as_str();
    raw.strip_prefix("CN=").unwrap_or(raw).to_string()
}

fn normalize_http_url(raw: &str) -> String {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return String::new();
    }
    if trimmed.starts_with("http://") || trimmed.starts_with("https://") {
        trimmed.to_string()
    } else {
        format!("http://{trimmed}")
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct WireRangeOwnership {
    pub collection: String,
    pub range_id: u64,
    pub shard_key_mode: String,
    pub slot_start: u16,
    pub slot_end: u16,
    pub owner_id: String,
    pub hot_mirror_replicas: Vec<String>,
    pub replication_factor: u16,
    pub ownership_epoch: u64,
    pub catalog_version: u64,
}

impl WireRangeOwnership {
    pub fn from_range(range: &RangeOwnership) -> Self {
        let (slot_start, slot_end) = match range.shard_key_mode() {
            ShardKeyMode::Ordered => (0, PRODUCTION_HASH_SLOT_COUNT),
            ShardKeyMode::Hash => {
                let start = match range.bounds().lower() {
                    RangeBound::Min => 0,
                    RangeBound::Key(bytes) if bytes.len() >= 2 => {
                        u16::from_be_bytes([bytes[0], bytes[1]])
                    }
                    _ => 0,
                };
                let end = match range.bounds().upper() {
                    RangeBound::Max => PRODUCTION_HASH_SLOT_COUNT,
                    RangeBound::Key(bytes) if bytes.len() >= 2 => {
                        u16::from_be_bytes([bytes[0], bytes[1]])
                    }
                    _ => PRODUCTION_HASH_SLOT_COUNT,
                };
                (start, end)
            }
        };
        Self {
            collection: range.collection().as_str().to_string(),
            range_id: range.range_id().value(),
            shard_key_mode: match range.shard_key_mode() {
                ShardKeyMode::Hash => "hash".to_string(),
                ShardKeyMode::Ordered => "ordered".to_string(),
            },
            slot_start,
            slot_end,
            owner_id: node_id_from_identity(range.owner()),
            hot_mirror_replicas: range
                .hot_mirror_replicas()
                .iter()
                .map(node_id_from_identity)
                .collect(),
            replication_factor: range.placement().replication_factor() as u16,
            ownership_epoch: range.epoch().value(),
            catalog_version: range.version().value(),
        }
    }
    pub fn to_range_ownership(&self) -> Result<RangeOwnership, String> {
        self.to_range_ownership_with_metadata(None, None, None)
    }
    pub(crate) fn to_range_ownership_with_metadata(
        &self,
        explicit_bounds: Option<RangeBounds>,
        range_bounds: Option<RangeBounds>,
        logical_partition_id: Option<String>,
    ) -> Result<RangeOwnership, String> {
        let collection = CollectionId::new(&self.collection).map_err(|e| e.to_string())?;
        let mode = if self.shard_key_mode.eq_ignore_ascii_case("ordered") {
            ShardKeyMode::Ordered
        } else {
            ShardKeyMode::Hash
        };
        let bounds = match explicit_bounds {
            Some(b) => b,
            None => {
                let lower = if self.slot_start == 0 {
                    RangeBound::Min
                } else {
                    RangeBound::key(self.slot_start.to_be_bytes())
                };
                let upper = if self.slot_end >= PRODUCTION_HASH_SLOT_COUNT {
                    RangeBound::Max
                } else {
                    RangeBound::key(self.slot_end.to_be_bytes())
                };
                RangeBounds::new(lower, upper).map_err(|e| e.to_string())?
            }
        };
        let owner = node_identity_for_id(&self.owner_id);
        let replicas: Vec<NodeIdentity> = self
            .hot_mirror_replicas
            .iter()
            .filter(|id| id.as_str() != self.owner_id.as_str())
            .map(|id| node_identity_for_id(id))
            .collect();
        let placement =
            PlacementMetadata::with_replication_factor(usize::from(self.replication_factor.max(1)));
        let mut entry = RangeOwnership::establish(
            collection,
            RangeId::new(self.range_id),
            mode,
            bounds,
            owner.clone(),
            replicas.clone(),
            placement,
        );
        if let Some(rb) = range_bounds {
            entry = entry.with_range_bounds(rb);
        }
        if let Some(pid) = logical_partition_id {
            entry = entry.with_logical_partition_id(pid);
        }
        while entry.epoch().value() < self.ownership_epoch {
            entry = entry.transfer_to(owner.clone(), replicas.clone());
        }
        while entry.version().value() < self.catalog_version {
            entry = entry.update_replicas(replicas.clone());
        }
        Ok(entry)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct WireRangePartitionMeta {
    pub range_id: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub range_bounds: Option<RangeBounds>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub logical_partition_id: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WireRangeArchiveManifest {
    pub archive_id: String,
    pub collection: String,
    pub range_id: u64,
    pub shard_column: String,
    #[serde(default)]
    pub ddl_sql: String,
    pub records_count: u64,
    pub watermark_term: u64,
    pub watermark_lsn: u64,
    pub ownership_epoch: u64,
    pub raw_bytes_len: u64,
    pub raw_crc32: u32,
    pub compressed_bytes_len: u64,
    pub compressed_crc32: u32,
    pub data_shards: u8,
    pub parity_shards: u8,
    pub shard_nodes: Vec<String>,
    pub total_erasure_bytes: u64,
    pub created_at_ms: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RangeFileBackupOutcome {
    pub archive_id: String,
    pub collection: String,
    pub range_id: u64,
    pub path: String,
    pub records_count: u64,
    pub watermark_term: u64,
    pub watermark_lsn: u64,
    pub ownership_epoch: u64,
    pub raw_bytes_len: u64,
    pub compressed_bytes_len: u64,
    pub raw_crc32: u32,
    pub compressed_crc32: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RangeRestoreOutcome {
    pub archive_id: String,
    pub collection: String,
    pub range_id: u64,
    pub records_restored: u64,
    pub restored_watermark_term: u64,
    pub restored_watermark_lsn: u64,
    pub latest_watermark_term: u64,
    pub latest_watermark_lsn: u64,
    pub is_zero_rpo: bool,
    pub rpo_lsn: u64,
    pub repaired_nodes: Vec<String>,
    pub ownership_promoted_to: Option<String>,
    pub new_ownership_epoch: u64,
    pub data_shards_used: usize,
    pub parity_shards_used: usize,
    pub corrupt_shards_rejected: usize,
}

pub(crate) const RANGE_BACKUP_MAGIC: [u8; 4] = *b"RDAR";
pub(crate) const RANGE_BACKUP_VERSION: u8 = 1;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct PhysicalRangeBackupHeader {
    pub(crate) archive_id: String,
    pub(crate) collection: String,
    pub(crate) range_id: u64,
    pub(crate) shard_column: String,
    pub(crate) ddl_sql: String,
    pub(crate) records_count: u64,
    pub(crate) watermark_term: u64,
    pub(crate) watermark_lsn: u64,
    pub(crate) ownership_epoch: u64,
    pub(crate) raw_bytes_len: u64,
    pub(crate) raw_crc32: u32,
    pub(crate) compressed_crc32: u32,
    pub(crate) created_at_ms: u64,
}

fn default_tiering_enabled() -> bool {
    true
}

fn default_tiering_min_rows() -> u64 {
    1
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct WireTieringPolicy {
    pub collection: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub replication_factor: Option<u16>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub compress_third_replica: bool,
    #[serde(default = "default_tiering_enabled")]
    pub enabled: bool,
    #[serde(default)]
    pub data_shards: u8,
    #[serde(default)]
    pub parity_shards: u8,
    #[serde(default)]
    pub seal_interval_ms: u64,
    #[serde(default = "default_tiering_min_rows")]
    pub min_rows: u64,
    #[serde(default)]
    pub retain_archives_max: u32,
    #[serde(default)]
    pub auto_split_rows: u64,
}

impl WireTieringPolicy {
    pub fn validate(&self) -> Result<(), String> {
        if self.collection.trim().is_empty() {
            return Err("tiering policy requires a non-empty `collection`".to_string());
        }
        if self.replication_factor == Some(0) {
            return Err("replication_factor must include at least the owner".to_string());
        }
        if self.compress_third_replica && self.replication_factor != Some(3) {
            return Err("compress_third_replica requires replication_factor 3".to_string());
        }
        if self.seal_interval_ms > 0 || self.data_shards > 0 || self.parity_shards > 0 {
            let total = usize::from(self.data_shards) + usize::from(self.parity_shards);
            if self.data_shards == 0 || self.parity_shards == 0 || total > 255 {
                return Err(format!(
                    "invalid Reed-Solomon scheme {}+{} in tiering policy (require k >= 1, m >= 1, k+m <= 255)",
                    self.data_shards, self.parity_shards
                ));
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type")]
pub enum ClusterCatalogEvent {
    EstablishCollection {
        collection: String,
        shard_column: String,
        shard_key_mode: String,
        ranges: Vec<WireRangeOwnership>,
        #[serde(default)]
        time_bucket_ns: Option<u64>,
    },
    EstablishPartitionedCollection {
        collection: String,
        shard_column: String,
        shard_key_mode: String,
        ranges: Vec<WireRangeOwnership>,
        #[serde(default)]
        time_bucket_ns: Option<u64>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        range_metadata: Vec<WireRangePartitionMeta>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        colocated_with: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        effective_policy: Option<crate::cluster::placement_policy::EffectivePlacementPolicy>,
        #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
        partition_policies:
            BTreeMap<String, crate::cluster::placement_policy::EffectivePlacementPolicy>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        partition_spec: Option<crate::cluster::partitioning::PartitionSpec>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        partition_mappings: Vec<crate::cluster::partitioning::PartitionRangeMapping>,
    },
    UpdateRange {
        range: WireRangeOwnership,
    },
    FailoverRanges {
        ranges: Vec<WireRangeOwnership>,
    },
    RegisterPeers {
        peers: Vec<ClusterPeerInfo>,
    },
    JoinMember {
        peer: ClusterPeerInfo,
    },
    SplitRange {
        retained: WireRangeOwnership,
        moved: WireRangeOwnership,
    },
    RegisterArchive {
        manifest: WireRangeArchiveManifest,
    },
    RemoveArchive {
        archive_id: String,
    },
    SetTieringPolicy {
        policy: WireTieringPolicy,
    },
    RecordDdl {
        collection: String,
        sql: String,
        shard_column: String,
    },
    DropDdl {
        collection: String,
    },
    BeginDrainMember {
        node_id: String,
    },
    RemoveMember {
        node_id: String,
    },
    ForceRemoveMember {
        node_id: String,
        operator: String,
        reason: String,
        promoted_ranges: Vec<WireRangeOwnership>,
        replica_drops: Vec<WireRangeOwnership>,
    },
    OnlineSchemaChange {
        event: crate::cluster::online_schema_change::SchemaChangeCatalogEvent,
    },
    Changefeed {
        event: crate::cluster::changefeed::ChangefeedCatalogEvent,
    },
    MergeRanges {
        surviving: WireRangeOwnership,
        absorbed_range_id: u64,
    },
    AdvertiseProtocolVersion {
        advertisement: crate::cluster::protocol_version::NodeProtocolAdvertisement,
    },
}

fn establish_ranges(
    catalog: &mut ShardOwnershipCatalog,
    collection: &str,
    shard_key_mode: &str,
    ranges: Vec<WireRangeOwnership>,
    range_metadata: Vec<WireRangePartitionMeta>,
) {
    let meta_by_id: BTreeMap<u64, WireRangePartitionMeta> = range_metadata
        .into_iter()
        .map(|m| (m.range_id, m))
        .collect();
    let is_ordered = shard_key_mode.eq_ignore_ascii_case("ordered");
    if let Ok(coll_id) = CollectionId::new(collection) {
        let mode = if is_ordered {
            ShardKeyMode::Ordered
        } else {
            ShardKeyMode::Hash
        };
        let _ = catalog.declare_collection(coll_id, mode);
    }
    for wire_range in ranges {
        let meta = meta_by_id.get(&wire_range.range_id);
        let explicit_bounds = is_ordered
            .then(|| meta.and_then(|m| m.range_bounds.clone()))
            .flatten();
        let range_bounds = meta.and_then(|m| m.range_bounds.clone());
        let logical_partition_id = meta.and_then(|m| m.logical_partition_id.clone());
        if let Ok(range) = wire_range.to_range_ownership_with_metadata(
            explicit_bounds,
            range_bounds,
            logical_partition_id,
        ) {
            let _ = catalog.apply_update(range);
        }
    }
}

fn merge_ranges(
    catalog: &mut ShardOwnershipCatalog,
    surviving: WireRangeOwnership,
    absorbed_range_id: u64,
) {
    let surviving_entry = if let Ok(coll_id) = CollectionId::new(&surviving.collection) {
        let existing_surv = catalog
            .range(&coll_id, RangeId::new(surviving.range_id))
            .cloned();
        let existing_abs = catalog
            .range(&coll_id, RangeId::new(absorbed_range_id))
            .cloned();
        let explicit_bounds = existing_surv
            .as_ref()
            .zip(existing_abs.as_ref())
            .filter(|(s, _)| s.shard_key_mode() == ShardKeyMode::Ordered)
            .and_then(|(s, a)| s.bounds().merge_adjacent(a.bounds()).ok());
        let range_bounds = existing_surv
            .as_ref()
            .and_then(|s| s.range_bounds())
            .zip(existing_abs.as_ref().and_then(|a| a.range_bounds()))
            .and_then(|(lb, rb)| lb.merge_adjacent(rb).ok());
        let logical_partition_id = existing_surv
            .as_ref()
            .and_then(|s| s.logical_partition_id().map(ToOwned::to_owned));
        surviving.to_range_ownership_with_metadata(
            explicit_bounds,
            range_bounds,
            logical_partition_id,
        )
    } else {
        surviving.to_range_ownership()
    };
    if let Ok(entry) = surviving_entry {
        let _ = catalog.apply_merge(entry, RangeId::new(absorbed_range_id));
    }
}

impl WireRangeOwnership {
    fn updated_entry(&self, prior: Option<&RangeOwnership>) -> Result<RangeOwnership, String> {
        let explicit_bounds = prior
            .filter(|old| old.shard_key_mode() == ShardKeyMode::Ordered)
            .map(|old| old.bounds().clone());
        let range_bounds = prior.and_then(|old| old.range_bounds().cloned());
        let logical_partition_id =
            prior.and_then(|old| old.logical_partition_id().map(ToOwned::to_owned));
        self.to_range_ownership_with_metadata(explicit_bounds, range_bounds, logical_partition_id)
    }
}

pub(crate) fn initial_catalog_safe(
    node_id: &str,
    entries: &[reddb_grpc_proto::supervisor::SupervisorControlPlaneEntry],
    commit_index: u64,
    synchronized_term: Option<u64>,
) -> bool {
    use ClusterCatalogEvent::*;

    let mut catalog = ShardOwnershipCatalog::new();
    for entry in entries {
        if entry.kind != u32::from(DurableControlPlaneKind::OwnershipTransition.as_u8()) {
            continue;
        }
        if entry.index > commit_index {
            if Some(entry.term) != synchronized_term {
                return false;
            }
            continue;
        }
        let mut update = |range: WireRangeOwnership| {
            let prior = CollectionId::new(&range.collection)
                .ok()
                .and_then(|cid| catalog.range(&cid, RangeId::new(range.range_id)));
            if let Ok(entry) = range.updated_entry(prior) {
                let _ = catalog.apply_update(entry);
            }
        };
        let Ok(event) = serde_json::from_slice::<ClusterCatalogEvent>(&entry.payload) else {
            return false;
        };
        match event {
            EstablishCollection {
                collection,
                shard_key_mode,
                ranges,
                ..
            } => {
                establish_ranges(&mut catalog, &collection, &shard_key_mode, ranges, vec![]);
            }
            EstablishPartitionedCollection {
                collection,
                shard_key_mode,
                ranges,
                range_metadata,
                ..
            } => {
                establish_ranges(
                    &mut catalog,
                    &collection,
                    &shard_key_mode,
                    ranges,
                    range_metadata,
                );
            }
            FailoverRanges { ranges } => ranges.into_iter().for_each(update),
            UpdateRange { range } => update(range),
            SplitRange { retained, moved } => {
                for range in [retained, moved] {
                    if let Ok(entry) = range.to_range_ownership() {
                        let _ = catalog.apply_update(entry);
                    }
                }
            }
            MergeRanges {
                surviving,
                absorbed_range_id,
            } => {
                merge_ranges(&mut catalog, surviving, absorbed_range_id);
            }
            ForceRemoveMember {
                promoted_ranges,
                replica_drops,
                ..
            } => {
                promoted_ranges
                    .into_iter()
                    .chain(replica_drops)
                    .for_each(update);
            }
            RegisterPeers { .. }
            | JoinMember { .. }
            | RegisterArchive { .. }
            | RemoveArchive { .. }
            | SetTieringPolicy { .. }
            | RecordDdl { .. }
            | DropDdl { .. }
            | BeginDrainMember { .. }
            | RemoveMember { .. }
            | OnlineSchemaChange { .. }
            | Changefeed { .. }
            | AdvertiseProtocolVersion { .. } => {}
        }
    }
    let local = node_identity_for_id(node_id);
    let owns_ranges = catalog.entries().any(|range| range.owner() == &local);
    !owns_ranges
}

type Evictions = BTreeMap<(String, u64), (WireRangeOwnership, bool)>;
type RangeMirrors = Mutex<HashMap<(String, u64), Arc<RangeMirror>>>;

enum SnapshotInstall {
    Idle,
    NeedsReset,
    Receiving {
        watermark: u64,
        rows: u64,
        owner: String,
        bounds: (u16, u16),
        receipts: Vec<blake3::Hash>,
        next: usize,
    },
}

struct RangeMirrorState {
    applier: LogicalChangeApplier,
    pending: BTreeMap<u64, ChangeRecord>,
    snapshot: SnapshotInstall,
    applied_tail: VecDeque<ChangeRecord>,
    resume_epoch: Option<u64>,
    resume_predecessor: Option<u64>,
    last_epoch: u64,
    last_term: u64,
    epoch_start: Option<EpochStart>,
}

#[derive(Clone, Copy, Default)]
struct EpochStart {
    epoch: u64,
    first_lsn: u64,
    previous: u64,
}

impl RangeMirrorState {
    fn agrees_with(&self, start: EpochStart) -> bool {
        self.last_epoch == 0
            || self.last_epoch >= start.epoch
            || (self.last_epoch == start.previous
                && self.applier.last_applied_lsn() < start.first_lsn)
    }
    fn remember_applied(&mut self, records: Vec<ChangeRecord>, req: &ClusterRangeBatchRequest) {
        self.remember_applied_for(records, &req.collection, req.range_id, req.ownership_epoch);
    }
    fn remember_applied_for(
        &mut self,
        records: Vec<ChangeRecord>,
        collection: &str,
        range_id: u64,
        ownership_epoch: u64,
    ) {
        const KEEP: usize = 16;
        let skip = records.len().saturating_sub(KEEP);
        for rec in records.into_iter().skip(skip) {
            if rec.collection != collection
                || rec.range_id != Some(range_id)
                || rec.ownership_epoch != Some(ownership_epoch)
                || rec.entity_bytes.as_ref().map_or(0, Vec::capacity)
                    + rec.collection.capacity()
                    + rec.entity_kind.capacity()
                    > 4096
                || rec
                    .metadata
                    .as_ref()
                    .is_some_and(|m| !m.as_object().is_some_and(|o| o.is_empty()))
                || rec.old_key.is_some()
                || rec.publication.is_some()
                || rec.refresh_records.is_some()
            {
                self.applied_tail.clear();
                continue;
            }
            if self.applied_tail.len() == KEEP {
                self.applied_tail.pop_front();
            }
            self.applied_tail.push_back(rec);
        }
    }
    fn record_owner_batch(
        &mut self,
        term: u64,
        epoch: u64,
        last_lsn: u64,
        count: usize,
    ) -> VecDeque<ChangeRecord> {
        if epoch > self.last_epoch && self.epoch_start.is_none_or(|start| start.epoch < epoch) {
            self.epoch_start = Some(EpochStart {
                epoch,
                first_lsn: self.applier.last_applied_lsn() + 1,
                previous: self.last_epoch,
            });
        }
        if term < self.last_term
            || epoch < self.last_epoch
            || self.applier.last_applied_lsn().checked_add(count as u64) != Some(last_lsn)
        {
            return VecDeque::new();
        }
        let mut tail = std::mem::take(&mut self.applied_tail);
        if self.last_epoch.checked_add(1) != Some(epoch)
            || tail.back().map(|r| r.lsn) != Some(self.applier.last_applied_lsn())
        {
            tail.clear();
        }
        if epoch > self.last_epoch {
            self.pending.clear();
        }
        self.applier.set_snapshot_watermark(term, last_lsn);
        self.last_epoch = epoch;
        self.last_term = term;
        tail
    }
    fn new() -> Self {
        Self {
            applier: LogicalChangeApplier::new(0),
            pending: BTreeMap::new(),
            snapshot: SnapshotInstall::Idle,
            applied_tail: VecDeque::new(),
            resume_epoch: None,
            resume_predecessor: None,
            last_epoch: 0,
            last_term: 0,
            epoch_start: None,
        }
    }
}

struct RangeMirror {
    state: Mutex<RangeMirrorState>,
    applied_cv: Condvar,
    waiting_for_base: AtomicU64,
}

impl RangeMirror {
    fn new() -> Self {
        Self {
            state: Mutex::new(RangeMirrorState::new()),
            applied_cv: Condvar::new(),
            waiting_for_base: AtomicU64::new(0),
        }
    }
}

enum MirrorWait {
    Woken,
    TimedOut,
    Stopped,
}

#[derive(Debug, Clone)]
enum MirrorShipOutcome {
    Accepted,
    Fenced(String),
    Failed(String),
}

#[derive(Debug, Clone)]
struct MirrorAckReceipt {
    node_id: String,
    durability_class: Option<ReplicaDurabilityClass>,
    gap_free: bool,
    replicated_lsn: u64,
}

#[derive(Debug, Clone)]
enum MirrorAckOutcome {
    Accepted(MirrorAckReceipt),
    Fenced(String),
    Failed(String),
}

enum MirrorAckSender {
    Simple(tokio::sync::oneshot::Sender<MirrorShipOutcome>),
    Detailed(tokio::sync::oneshot::Sender<MirrorAckOutcome>),
}

impl MirrorAckSender {
    fn send_outcome(self, outcome: MirrorAckOutcome) {
        match self {
            Self::Simple(tx) => {
                let simple = match outcome {
                    MirrorAckOutcome::Accepted(_) => MirrorShipOutcome::Accepted,
                    MirrorAckOutcome::Fenced(msg) => MirrorShipOutcome::Fenced(msg),
                    MirrorAckOutcome::Failed(err) => MirrorShipOutcome::Failed(err),
                };
                let _ = tx.send(simple);
            }
            Self::Detailed(tx) => {
                let _ = tx.send(outcome);
            }
        }
    }
}

struct StrictAckContext<'a> {
    collection: &'a str,
    range_id: u64,
    owner_replica: ReplicaDescriptor,
    config: strict_write::StrictRangeWriteConfig,
    target_lsn: u64,
}

#[cfg(test)]
async fn wait_for_mirror_acks(
    mut waiters: Vec<tokio::sync::oneshot::Receiver<MirrorShipOutcome>>,
    needed: usize,
    timeout: Duration,
    mut on_failure: impl FnMut(String),
) -> (usize, Option<String>) {
    use std::task::Poll;
    let mut acks = 0;
    let mut fence = None;
    let mut uncertain = false;
    let replies = std::future::poll_fn(|cx| {
        waiters.retain_mut(|rx| {
            if acks >= needed {
                return false;
            }
            match std::pin::Pin::new(rx).poll(cx) {
                Poll::Pending => return true,
                Poll::Ready(Err(_)) => uncertain = true,
                Poll::Ready(Ok(MirrorShipOutcome::Accepted)) => acks += 1,
                Poll::Ready(Ok(MirrorShipOutcome::Fenced(msg))) => fence = Some(msg),
                Poll::Ready(Ok(MirrorShipOutcome::Failed(err))) => {
                    uncertain = true;
                    on_failure(err);
                }
            }
            false
        });
        if acks >= needed || waiters.is_empty() {
            Poll::Ready((
                acks,
                if uncertain && acks == 0 {
                    None
                } else {
                    fence.take()
                },
            ))
        } else {
            Poll::Pending
        }
    });
    match tokio::time::timeout(timeout, replies).await {
        Ok(result) => result,
        Err(_) => {
            on_failure("mirror acknowledgement timeout".into());
            (acks, None)
        }
    }
}

struct MirrorShipItem {
    collection: String,
    range_id: u64,
    term: u64,
    ownership_epoch: u64,
    epoch_start: EpochStart,
    known_committed_lsn: u64,
    record_count: u32,
    encoded_fragments: Arc<Vec<u8>>,
    expected_peers: u8,
    ack_tx: Option<MirrorAckSender>,
}

struct MergedFrame {
    collection: String,
    range_id: u64,
    term: u64,
    ownership_epoch: u64,
    epoch_start: EpochStart,
    known_committed_lsn: u64,
    total_records: u32,
    expected_peers: u8,
    fragments: Vec<Arc<Vec<u8>>>,
    waiters: Vec<MirrorAckSender>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClusterReadinessSnapshot {
    pub node_id: String,
    pub has_quorum_lease: bool,
    pub catalog_version: u64,
    pub applied_cp_index: u64,
    pub owned_ranges: usize,
    pub mirror_ranges: usize,
    pub incomplete_snapshot_installs: usize,
    pub data_complete: bool,
    pub start_copies_done: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ClusterPrometheusMetrics {
    pub supervisor_term: u64,
    pub is_leader: bool,
    pub lease_valid: bool,
    pub admitted: bool,
    pub control_plane_commit_index: u64,
    pub control_plane_applied_index: u64,
    pub peers_total: usize,
    pub ranges_total: usize,
    pub degraded_ranges: usize,
    pub healed_ranges_total: u64,
    pub evicted_range_rows_total: u64,
    pub auto_splits_total: u64,
    pub snapshot_send: SnapshotThrottleMetrics,
    pub snapshot_recv: SnapshotThrottleMetrics,
    pub snapshot_apply_in_flight: usize,
    pub snapshot_apply_limit: usize,
    pub parallel_commits_total: u64,
    pub mirror_inflight_bytes: usize,
    pub mirror_backpressure_waits_total: u64,
    pub autonomous_placement_cycles_total: u64,
    pub autonomous_placement_actions_applied_total: u64,
    pub autonomous_placement_circuit_open: bool,
    pub follower_reads_local_total: u64,
    pub follower_reads_fallback_total: u64,
    pub gossip_rounds_total: u64,
    pub gossip_frames_sent_total: u64,
    pub gossip_signals_received_total: u64,
    pub gossip_catalog_sync_triggers_total: u64,
    pub backups_total: u64,
    pub restores_total: u64,
    pub distributed_join: crate::cluster::distributed_join::DistributedJoinMetricsSnapshot,
    pub online_schema_change:
        crate::cluster::online_schema_change::OnlineSchemaChangeMetricsSnapshot,
    pub multi_raft: crate::cluster::multi_raft_runtime::MultiRaftMetricsSnapshot,
    pub changefeed: crate::cluster::changefeed::ChangefeedMetricsSnapshot,
    pub auto_merges_total: u64,
    pub protocol_effective_version: u32,
}

pub struct LiveClusterCoordinator {
    config: ClusterConfig,
    cluster_id: ClusterId,
    local_identity: NodeIdentity,
    supervisor: Arc<SupervisorNode>,
    runtime: OnceLock<RedDBRuntime>,
    tokio_handle: OnceLock<tokio::runtime::Handle>,
    catalog: Arc<RwLock<ShardOwnershipCatalog>>,
    shard_columns: RwLock<BTreeMap<String, String>>,
    hypertable_time_buckets: RwLock<BTreeMap<String, u64>>,
    known_ddl_sqls: RwLock<BTreeMap<String, (String, String)>>,
    peers: RwLock<BTreeMap<String, ClusterPeerInfo>>,
    draining_peers: RwLock<BTreeSet<String>>,
    failure_domains: RwLock<FailureDomains>,
    regional_failover_cfg: RwLock<crate::cluster::regional_failover::RegionalFailoverConfig>,
    regional_strict_ranges:
        RwLock<BTreeMap<(String, u64), crate::cluster::strict_durability::StrictQuorumSpec>>,
    regional_halts:
        RwLock<BTreeMap<(String, u64), crate::cluster::regional_failover::StrictWriteHaltReason>>,
    placement_policies: RwLock<crate::cluster::placement_policy::PlacementPolicyStore>,
    partition_catalog: RwLock<crate::cluster::partitioning::PartitionCatalog>,
    collection_partition_schemes:
        RwLock<BTreeMap<String, crate::cluster::partitioning::CompositePartitionScheme>>,
    pinned_entity_id_node_tag: AtomicU16,
    bound_identity: OnceLock<reddb_file::ClusterNodeIdentityRecord>,
    managed: managed::Reconciliation,
    routing_policy: RwLock<RoutingPolicy>,
    forward_coordinator: ForwardCoordinator,
    applied_cp_index: AtomicU64,
    ever_admitted: AtomicBool,
    apply_cp_lock: Mutex<()>,
    catalog_applied: tokio::sync::Notify,
    active_writes: Arc<AtomicU64>,
    range_write_locks: RwLock<HashMap<String, HashMap<u64, Arc<Mutex<RangeWriteState>>>>>,
    handoff_fences: Mutex<reddb_file::control_store::PendingRangeHandoffs>,
    range_lsn_counters: Arc<Mutex<HashMap<String, HashMap<u64, u64>>>>,
    range_mirrors: Arc<RangeMirrors>,
    waiting_mirrors: Mutex<Vec<Arc<RangeMirror>>>,
    snapshot_installs: snapshot_installs::SnapshotInstalls,
    recovery_wal: Mutex<wal_recovery::RecoveryWal>,
    mirror_base: Mutex<Option<Arc<wal_recovery::MirrorBase>>>,
    paged_proof_scan: Mutex<()>,
    mirror_shippers: RwLock<
        HashMap<String, tokio::sync::mpsc::Sender<admission_and_shipper::BoundedMirrorShipItem>>,
    >,
    mirror_shipper_backpressure: Arc<admission_and_shipper::MirrorShipperBackpressure>,
    mirror_frame_share_cache: Arc<MirrorFrameShareCache>,
    distributed_agg_prune_metrics: DistributedAggPruneMetrics,
    document_direct_partial_agg_legs_total: AtomicU64,
    local_handled_requests_total: AtomicU64,
    forwarded_requests_total: AtomicU64,
    cluster_bloom_shadow_mode: std::sync::atomic::AtomicU8,
    cluster_bloom_shadow_metrics: ClusterBloomShadowMetrics,
    cluster_bloom_cache: RwLock<ClusterRangeBloomCache>,
    range_watermarks: Arc<RwLock<HashMap<(String, u64), (u64, u64, u64)>>>,
    causal_range_watermarks: Arc<LocalRangeWatermarkTracker>,
    range_last_write_ms: Arc<RwLock<HashMap<(String, u64), u64>>>,
    #[cfg(test)]
    mirror_lag_overrides: Mutex<HashMap<(String, String, u64), u64>>,
    owner_issued_lsns: Arc<RwLock<HashMap<(String, u64), u64>>>,
    range_committed_lsns: Arc<RwLock<HashMap<(String, u64), u64>>>,
    strict_writes: strict_write::StrictWriteRegistry,
    op_dedup: strict_write::LiveOpDedupCoordinator,
    single_range_txns: single_range_txn::SingleRangeTxnRegistry,
    txn_aborted: Mutex<HashSet<u64>>,
    txn_bound_ranges: Mutex<HashMap<u64, BTreeMap<String, (RangeId, OwnershipEpoch)>>>,
    txn_begin_sqls: Mutex<HashMap<u64, String>>,
    remote_txn_sessions: Mutex<HashMap<u64, RemoteTxnSession>>,
    next_remote_txn_conn_seq: AtomicU64,
    fanout_sync_seqs: Mutex<HashMap<(String, String), u64>>,
    fanout_sync_fences: Mutex<HashMap<(String, String), (u64, u64)>>,
    failover_in_progress: Mutex<BTreeSet<String>>,
    active_backfills: Mutex<BTreeSet<(String, String, u64)>>,
    reconcile_in_progress: AtomicBool,
    repair_cursor: AtomicU64,
    repair_slots: repair_slots::RepairSlots,
    blocked_mirror_writes: AtomicU64,
    blocked_batches: Mutex<HashMap<(String, u64), usize>>,
    lag_first_seen: Mutex<HashMap<(String, String, u64), (Instant, u64)>>,
    evicted_range_rows_total: Arc<AtomicU64>,
    background_eviction_lock: Arc<Mutex<()>>,
    snapshot_apply_gate: SnapshotApplyGate,
    snapshot_send_limiter: Arc<SnapshotBandwidthLimiter>,
    snapshot_recv_limiter: Arc<SnapshotBandwidthLimiter>,
    install_progress: Arc<(std::sync::Mutex<u64>, std::sync::Condvar)>,
    healed_ranges_total: AtomicU64,
    cluster_backups_total: AtomicU64,
    cluster_restores_total: AtomicU64,
    range_archives: RwLock<BTreeMap<String, WireRangeArchiveManifest>>,
    tiering_policies: RwLock<BTreeMap<String, WireTieringPolicy>>,
    placement_proposal: tokio::sync::Mutex<()>,
    rebalance_pass: tokio::sync::Mutex<()>,
    auto_seal_seq: AtomicU64,
    auto_sealed_archives_total: AtomicU64,
    auto_splits_total: AtomicU64,
    auto_merges_total: AtomicU64,
    read_coalescer: read_coalescer::SingleFlightReadCoalescer,
    placement_telemetry: Arc<placement_advice_live::LivePlacementTelemetryHub>,
    last_synced_peer_rtt: Mutex<HashMap<String, (Instant, u64)>>,
    hlc: Arc<reddb_engine::hlc::HybridLogicalClock>,
    hlc_safe_time: Arc<crate::cluster::range_causal_wait::HlcSafeTimeTracker>,
    follower_read_metrics: Arc<crate::cluster::follower_read::FollowerReadMetrics>,
    gossip_state: Arc<crate::cluster::gossip_loop::GossipAdvisoryState>,
    gossip_client: Arc<crate::cluster::gossip_loop::GossipRpcClient>,
    distributed_join_metrics: Arc<crate::cluster::distributed_join::DistributedJoinMetrics>,
    online_schema_changes: Arc<crate::cluster::online_schema_change::OnlineSchemaChangeManager>,
    multi_raft: RwLock<Option<Arc<crate::cluster::multi_raft_runtime::MultiRaftEngine>>>,
    changefeeds: Arc<crate::cluster::changefeed::ClusterChangefeedManager>,
    protocol_state: RwLock<crate::cluster::protocol_version::ClusterProtocolState>,
    dist_txn_participant: Arc<dist_txn_participant::DistTxnParticipantEngine>,
    dist_txn_client: Arc<dist_txn_client::DistTxnRpcClient>,
    dist_txn_coordinator: Arc<dist_txn_coordinator::DistTxnCoordinator>,
    topology_broadcaster: Arc<crate::cluster::topology_stream::TopologyBroadcaster>,
    booted_at: Instant,
    #[cfg(test)]
    sim_hook: Mutex<Option<Arc<deterministic_sim::CoordinatorSimHook>>>,
}

impl LiveClusterCoordinator {
    pub fn new(config: ClusterConfig, supervisor: Arc<SupervisorNode>) -> Arc<Self> {
        let cluster_id = ClusterId::new(&config.cluster_id)
            .unwrap_or_else(|_| ClusterId::new("reddb-cluster").expect("valid default cluster id"));
        let local_identity = node_identity_for_id(&config.node_id);
        let mut peer_map: BTreeMap<_, _> = config
            .peers
            .iter()
            .filter(|p| supervisor.is_voter(&p.node_id))
            .map(|p| (p.node_id.clone(), p.clone()))
            .collect();
        if supervisor.is_voter(&config.node_id) {
            peer_map.entry(config.node_id.clone()).or_insert_with(|| {
                ClusterPeerInfo::data(
                    config.node_id.clone(),
                    config.grpc_advertise_addr.clone(),
                    config.http_advertise_addr.clone(),
                    config.redwire_advertise_addr.clone(),
                )
            });
        }
        let forward_coordinator = ForwardCoordinator::new(config.routing_policy);
        let routing_policy = RwLock::new(config.routing_policy);
        let failure_domains = if !config.failure_domains.is_empty() {
            FailureDomains::from_map(config.failure_domains.clone())
        } else {
            let mut from_peers = BTreeMap::new();
            for peer in &config.peers {
                if !peer.failure_domains.is_empty() {
                    if let Ok(fd) = crate::cluster::failure_domain::FailureDomainMap::from_map(
                        peer.failure_domains.clone(),
                    ) {
                        from_peers.insert(peer.node_id.clone(), fd);
                    }
                }
            }
            if !from_peers.is_empty() {
                FailureDomains::from_map(from_peers)
            } else {
                FailureDomains::from_env().unwrap_or_else(|err| {
                    tracing::warn!(
                        target: "reddb::cluster",
                        error = %err,
                        "invalid REDDB_CLUSTER_FAILURE_DOMAINS; using node placement"
                    );
                    FailureDomains::default()
                })
            }
        };
        let regional_failover_cfg = config.regional_failover;
        let snapshot_throttle_cfg = config.snapshot_throttle;
        let snapshot_apply_limit = snapshot_throttle_cfg.clamped_max_concurrent_applies();
        let snapshot_send_limiter = Arc::new(SnapshotBandwidthLimiter::new(snapshot_throttle_cfg));
        let snapshot_recv_limiter = Arc::new(SnapshotBandwidthLimiter::new(snapshot_throttle_cfg));
        let mirror_shipper_cfg =
            crate::replication::mirror_shipper::MirrorShipperConfig::from_env();
        let mirror_shipper_backpressure = Arc::new(
            admission_and_shipper::MirrorShipperBackpressure::from_config(&mirror_shipper_cfg),
        );
        let hlc = Arc::new(reddb_engine::hlc::HybridLogicalClock::new());
        let hlc_safe_time = Arc::new(crate::cluster::range_causal_wait::HlcSafeTimeTracker::new());
        let follower_read_metrics =
            Arc::new(crate::cluster::follower_read::FollowerReadMetrics::new());
        let gossip_cfg =
            crate::cluster::gossip_loop::GossipLoopConfig::from_env().unwrap_or_else(|err| {
                tracing::warn!(
                    error = %err,
                    "invalid REDDB_CLUSTER_GOSSIP_* environment config; using defaults"
                );
                crate::cluster::gossip_loop::GossipLoopConfig::default()
            });
        let gossip_state = Arc::new(crate::cluster::gossip_loop::GossipAdvisoryState::new(
            gossip_cfg,
        ));
        let gossip_client =
            Arc::new(crate::cluster::gossip_loop::GossipRpcClient::from_supervisor(&supervisor));
        let distributed_join_metrics =
            Arc::new(crate::cluster::distributed_join::DistributedJoinMetrics::new());
        let online_schema_changes =
            Arc::new(crate::cluster::online_schema_change::OnlineSchemaChangeManager::new());
        let changefeeds = Arc::new(crate::cluster::changefeed::ClusterChangefeedManager::new());
        let mut protocol_state = crate::cluster::protocol_version::ClusterProtocolState::new();
        let boot_ms = now_epoch_ms();
        let binary_version = env!("CARGO_PKG_VERSION");
        let _ = protocol_state.upsert_peer(
            crate::cluster::protocol_version::NodeProtocolAdvertisement::for_current_binary(
                config.node_id.clone(),
                binary_version,
                boot_ms,
            ),
        );
        for peer_id in peer_map.keys() {
            if peer_id != &config.node_id {
                let _ = protocol_state.upsert_peer(
                    crate::cluster::protocol_version::NodeProtocolAdvertisement::for_current_binary(
                        peer_id.clone(),
                        binary_version,
                        boot_ms,
                    ),
                );
            }
        }
        let dist_txn_participant = Arc::new(dist_txn_participant::DistTxnParticipantEngine::new());
        let dist_txn_client = Arc::new(dist_txn_client::DistTxnRpcClient::from_supervisor(
            &supervisor,
            Arc::clone(&hlc),
        ));
        let dist_txn_coordinator = Arc::new(dist_txn_coordinator::DistTxnCoordinator::new(
            &config.node_id,
        ));
        let topology_broadcaster =
            Arc::new(crate::cluster::topology_stream::TopologyBroadcaster::new());
        let coord = Arc::new(Self {
            config,
            cluster_id,
            local_identity,
            supervisor: Arc::clone(&supervisor),
            runtime: OnceLock::new(),
            tokio_handle: OnceLock::new(),
            catalog: Arc::new(RwLock::new(ShardOwnershipCatalog::new())),
            shard_columns: RwLock::new(BTreeMap::new()),
            hypertable_time_buckets: RwLock::new(BTreeMap::new()),
            known_ddl_sqls: RwLock::new(BTreeMap::new()),
            peers: RwLock::new(peer_map),
            draining_peers: RwLock::new(BTreeSet::new()),
            failure_domains: RwLock::new(failure_domains),
            regional_failover_cfg: RwLock::new(regional_failover_cfg),
            regional_strict_ranges: RwLock::new(BTreeMap::new()),
            regional_halts: RwLock::new(BTreeMap::new()),
            placement_policies: RwLock::new(
                crate::cluster::placement_policy::PlacementPolicyStore::new(),
            ),
            partition_catalog: RwLock::new(
                crate::cluster::partitioning::PartitionCatalog::multi_collection(),
            ),
            collection_partition_schemes: RwLock::new(BTreeMap::new()),
            pinned_entity_id_node_tag: AtomicU16::new(0),
            bound_identity: OnceLock::new(),
            managed: managed::Reconciliation::default(),
            routing_policy,
            forward_coordinator,
            applied_cp_index: AtomicU64::new(0),
            ever_admitted: AtomicBool::new(false),
            apply_cp_lock: Mutex::new(()),
            catalog_applied: tokio::sync::Notify::new(),
            active_writes: Arc::new(AtomicU64::new(0)),
            range_write_locks: RwLock::new(HashMap::new()),
            handoff_fences: Mutex::default(),
            range_lsn_counters: Arc::new(Mutex::new(HashMap::new())),
            range_mirrors: Default::default(),
            waiting_mirrors: Mutex::new(Vec::new()),
            snapshot_installs: Default::default(),
            recovery_wal: Default::default(),
            mirror_base: Default::default(),
            paged_proof_scan: Default::default(),
            mirror_shippers: RwLock::new(HashMap::new()),
            mirror_shipper_backpressure,
            mirror_frame_share_cache: Arc::new(MirrorFrameShareCache::new()),
            distributed_agg_prune_metrics: DistributedAggPruneMetrics::default(),
            document_direct_partial_agg_legs_total: AtomicU64::new(0),
            local_handled_requests_total: AtomicU64::new(0),
            forwarded_requests_total: AtomicU64::new(0),
            cluster_bloom_shadow_mode: std::sync::atomic::AtomicU8::new(
                ClusterBloomShadowMode::Off.as_u8(),
            ),
            cluster_bloom_shadow_metrics: ClusterBloomShadowMetrics::default(),
            cluster_bloom_cache: RwLock::new(ClusterRangeBloomCache::new(
                CLUSTER_BLOOM_DEFAULT_MAX_ENTRIES,
            )),
            range_watermarks: Arc::new(RwLock::new(HashMap::new())),
            causal_range_watermarks: Arc::new(LocalRangeWatermarkTracker::new()),
            range_last_write_ms: Arc::new(RwLock::new(HashMap::new())),
            #[cfg(test)]
            mirror_lag_overrides: Mutex::new(HashMap::new()),
            owner_issued_lsns: Arc::new(RwLock::new(HashMap::new())),
            range_committed_lsns: Arc::new(RwLock::new(HashMap::new())),
            strict_writes: strict_write::StrictWriteRegistry::new(),
            op_dedup: strict_write::LiveOpDedupCoordinator::new(),
            single_range_txns: single_range_txn::SingleRangeTxnRegistry::new(),
            txn_aborted: Mutex::new(HashSet::new()),
            txn_bound_ranges: Mutex::new(HashMap::new()),
            txn_begin_sqls: Mutex::new(HashMap::new()),
            remote_txn_sessions: Mutex::new(HashMap::new()),
            next_remote_txn_conn_seq: AtomicU64::new(1),
            fanout_sync_seqs: Mutex::new(HashMap::new()),
            fanout_sync_fences: Mutex::new(HashMap::new()),
            failover_in_progress: Mutex::new(BTreeSet::new()),
            active_backfills: Mutex::new(BTreeSet::new()),
            reconcile_in_progress: AtomicBool::new(false),
            repair_cursor: AtomicU64::new(0),
            repair_slots: Default::default(),
            blocked_mirror_writes: AtomicU64::new(0),
            blocked_batches: Mutex::default(),
            lag_first_seen: Mutex::new(HashMap::new()),
            evicted_range_rows_total: Arc::new(AtomicU64::new(0)),
            background_eviction_lock: Arc::new(Mutex::new(())),
            snapshot_apply_gate: SnapshotApplyGate::new(snapshot_apply_limit),
            snapshot_send_limiter,
            snapshot_recv_limiter,
            install_progress: Arc::new((std::sync::Mutex::new(0), std::sync::Condvar::new())),
            healed_ranges_total: AtomicU64::new(0),
            cluster_backups_total: AtomicU64::new(0),
            cluster_restores_total: AtomicU64::new(0),
            range_archives: RwLock::new(BTreeMap::new()),
            tiering_policies: RwLock::new(BTreeMap::new()),
            placement_proposal: tokio::sync::Mutex::new(()),
            rebalance_pass: tokio::sync::Mutex::new(()),
            auto_seal_seq: AtomicU64::new(0),
            auto_sealed_archives_total: AtomicU64::new(0),
            auto_splits_total: AtomicU64::new(0),
            auto_merges_total: AtomicU64::new(0),
            read_coalescer: read_coalescer::SingleFlightReadCoalescer::new(),
            placement_telemetry: Arc::new(placement_advice_live::LivePlacementTelemetryHub::new(
                now_epoch_ms(),
            )),
            last_synced_peer_rtt: Mutex::new(HashMap::new()),
            hlc,
            hlc_safe_time,
            follower_read_metrics,
            gossip_state,
            gossip_client,
            distributed_join_metrics,
            online_schema_changes,
            multi_raft: RwLock::new(None),
            changefeeds,
            protocol_state: RwLock::new(protocol_state),
            dist_txn_participant,
            dist_txn_client,
            dist_txn_coordinator,
            topology_broadcaster,
            booted_at: Instant::now(),
            #[cfg(test)]
            sim_hook: Mutex::new(None),
        });
        supervisor.attach_cluster_coordinator(&coord);
        coord.publish_topology_snapshot();
        coord
    }
    #[cfg(test)]
    pub(crate) fn install_sim_hook(
        &self,
        hook: Option<Arc<deterministic_sim::CoordinatorSimHook>>,
    ) {
        *self.sim_hook.lock() = hook;
    }
    #[cfg(test)]
    pub(crate) fn sim_arrive(
        &self,
        point: deterministic_sim::Point,
    ) -> deterministic_sim::Decision {
        let hook = self.sim_hook.lock().clone();
        match hook {
            Some(hook) => hook.arrive_inline(point),
            None => deterministic_sim::Decision::Continue,
        }
    }
    pub fn readiness_snapshot(&self) -> ClusterReadinessSnapshot {
        let (catalog_version, owned_ranges, mirror_ranges) = {
            let catalog = self.catalog.read();
            let mut owned = 0usize;
            let mut mirrors = 0usize;
            for range in catalog.entries() {
                match range.role_of(&self.local_identity) {
                    RangeRole::Owner => owned += 1,
                    RangeRole::Replica => mirrors += 1,
                    _ => {}
                }
            }
            (
                catalog.topology_snapshot().version().value(),
                owned,
                mirrors,
            )
        };
        let incomplete_snapshot_installs = self.snapshot_installs.incomplete_count();
        let _ = self.is_admitted_and_leased();
        ClusterReadinessSnapshot {
            node_id: self.config.node_id.clone(),
            has_quorum_lease: self.supervisor.has_valid_cluster_lease(),
            catalog_version,
            applied_cp_index: self.applied_cp_index.load(Ordering::Acquire),
            owned_ranges,
            mirror_ranges,
            incomplete_snapshot_installs,
            data_complete: incomplete_snapshot_installs == 0,
            start_copies_done: self.start_copies_done(),
        }
    }
    pub fn prometheus_metrics_snapshot(&self) -> ClusterPrometheusMetrics {
        let (peers_total, admitted, data_peers) = {
            let peers = self.peers.read();
            (
                peers.len(),
                peers.contains_key(&self.config.node_id),
                peers.values().filter(|peer| !peer.is_witness).count(),
            )
        };
        let (ranges_total, degraded_ranges) = {
            let catalog = self.catalog.read();
            let mut total = 0usize;
            let mut degraded = 0usize;
            for range in catalog.entries() {
                total += 1;
                if data_peers > 1 {
                    let desired_rf = range
                        .placement()
                        .replication_factor()
                        .min(data_peers)
                        .max(1);
                    if 1usize.saturating_add(range.hot_mirror_replicas().len()) < desired_rf {
                        degraded += 1;
                    }
                }
            }
            (total, degraded)
        };
        let control_plane_applied_index = self.applied_cp_index.load(Ordering::Acquire);
        let control_plane_commit_index = self
            .supervisor
            .cached_control_plane_commit_index()
            .max(control_plane_applied_index);
        let lease_valid = self.supervisor.has_valid_cluster_lease();
        if admitted && lease_valid && !self.supervisor.is_stopped() {
            self.ever_admitted.store(true, Ordering::Release);
        }
        let mirror_bp = self.mirror_shipper_backpressure_snapshot();
        let reconciler = self.autonomous_placement_reconciler();
        let reconciler_telemetry = reconciler.telemetry_snapshot();
        let autonomous_placement_circuit_open = matches!(
            reconciler.circuit_breaker_state(),
            crate::cluster::placement_reconciler::CircuitBreakerState::Open { .. }
        );
        let follower_reads = self.follower_read_metrics.snapshot();
        let gossip = self.gossip_state.metrics_snapshot();
        ClusterPrometheusMetrics {
            supervisor_term: self.supervisor.current_term(),
            is_leader: self.supervisor.is_control_leader(),
            lease_valid,
            admitted,
            control_plane_commit_index,
            control_plane_applied_index,
            peers_total,
            ranges_total,
            degraded_ranges,
            healed_ranges_total: self.healed_ranges_total(),
            evicted_range_rows_total: self.evicted_range_rows_total(),
            auto_splits_total: self.auto_splits_total(),
            snapshot_send: self.snapshot_send_limiter.snapshot_metrics(),
            snapshot_recv: self.snapshot_recv_limiter.snapshot_metrics(),
            snapshot_apply_in_flight: self.snapshot_apply_gate.active_count(),
            snapshot_apply_limit: self.snapshot_apply_gate.current_limit(),
            parallel_commits_total: self.dist_txn_coordinator.parallel_commits_count(),
            mirror_inflight_bytes: mirror_bp.inflight_bytes,
            mirror_backpressure_waits_total: mirror_bp.backpressure_waits_total,
            autonomous_placement_cycles_total: reconciler_telemetry.cycles_total,
            autonomous_placement_actions_applied_total: reconciler_telemetry.actions_applied_total,
            autonomous_placement_circuit_open,
            follower_reads_local_total: follower_reads.local_mirror_reads_total,
            follower_reads_fallback_total: follower_reads.owner_fallback_reads_total,
            gossip_rounds_total: gossip.rounds_total,
            gossip_frames_sent_total: gossip.frames_sent_total,
            gossip_signals_received_total: gossip.signals_received_total,
            gossip_catalog_sync_triggers_total: gossip.catalog_sync_triggers_total,
            backups_total: self.cluster_backups_total(),
            restores_total: self.cluster_restores_total(),
            distributed_join: self.distributed_join_metrics_snapshot(),
            online_schema_change: self.online_schema_change_metrics_snapshot(),
            multi_raft: self.multi_raft_metrics_snapshot(),
            changefeed: self.changefeed_metrics_snapshot(),
            auto_merges_total: self.auto_merges_total(),
            protocol_effective_version: self.effective_protocol_version_u32(),
        }
    }
    pub fn multi_raft_engine(
        &self,
    ) -> Option<Arc<crate::cluster::multi_raft_runtime::MultiRaftEngine>> {
        self.multi_raft.read().clone()
    }
    pub fn multi_raft_metrics_snapshot(
        &self,
    ) -> crate::cluster::multi_raft_runtime::MultiRaftMetricsSnapshot {
        self.multi_raft
            .read()
            .as_ref()
            .map_or_else(Default::default, |engine| engine.metrics_snapshot())
    }
    pub fn changefeeds(&self) -> &Arc<crate::cluster::changefeed::ClusterChangefeedManager> {
        &self.changefeeds
    }
    pub fn changefeed_metrics_snapshot(
        &self,
    ) -> crate::cluster::changefeed::ChangefeedMetricsSnapshot {
        self.changefeeds.metrics_snapshot()
    }
    pub fn protocol_state(
        &self,
    ) -> &RwLock<crate::cluster::protocol_version::ClusterProtocolState> {
        &self.protocol_state
    }
    pub fn effective_protocol_version_u32(&self) -> u32 {
        self.protocol_state
            .read()
            .effective_version()
            .map_or(0, |v| v.as_u32())
    }
    pub fn protocol_status_json(&self) -> serde_json::Value {
        self.sync_from_supervisor_log();
        let summary = self.protocol_state.read().summary();
        let effective = summary.effective_version.map_or(0, |v| v.as_u32());
        let active_capabilities: Vec<&'static str> = summary
            .active_capabilities
            .iter()
            .map(|cap| cap.as_str())
            .collect();
        serde_json::json!({
            "ok": true,
            "node_id": self.config.node_id,
            "current_binary_version": crate::cluster::protocol_version::CURRENT_CLUSTER_PROTOCOL_VERSION.as_u32(),
            "cluster_protocol_version": effective,
            "active_capabilities": active_capabilities,
            "protocol": summary,
        })
    }
    pub fn advertise_local_protocol_version(&self) -> Result<(), String> {
        let advertisement =
            crate::cluster::protocol_version::NodeProtocolAdvertisement::for_current_binary(
                self.config.node_id.clone(),
                env!("CARGO_PKG_VERSION"),
                now_epoch_ms(),
            );
        let event = ClusterCatalogEvent::AdvertiseProtocolVersion { advertisement };
        let payload = serde_json::to_vec(&event)
            .map_err(|err| format!("serialize AdvertiseProtocolVersion: {err}"))?;
        let reply = self
            .block_on_cluster(
                self.supervisor
                    .propose_to_leader(DurableControlPlaneKind::OwnershipTransition, payload),
            )
            .map_err(|err| err.to_string())?
            .map_err(|err| format!("propose AdvertiseProtocolVersion: {err}"))?;
        if !reply.committed {
            return Err(format!(
                "AdvertiseProtocolVersion not committed by supervisor quorum: {}",
                reply.error
            ));
        }
        self.sync_from_supervisor_log();
        Ok(())
    }
    pub fn distributed_join_metrics(
        &self,
    ) -> &crate::cluster::distributed_join::DistributedJoinMetrics {
        &self.distributed_join_metrics
    }
    pub fn distributed_join_metrics_snapshot(
        &self,
    ) -> crate::cluster::distributed_join::DistributedJoinMetricsSnapshot {
        self.distributed_join_metrics.snapshot()
    }
    pub fn online_schema_changes(
        &self,
    ) -> &Arc<crate::cluster::online_schema_change::OnlineSchemaChangeManager> {
        &self.online_schema_changes
    }
    pub fn online_schema_change_metrics_snapshot(
        &self,
    ) -> crate::cluster::online_schema_change::OnlineSchemaChangeMetricsSnapshot {
        self.online_schema_changes.metrics_snapshot()
    }
    pub fn singleflight_read_metrics(&self) -> (u64, u64) {
        self.read_coalescer.metrics()
    }
    pub fn singleflight_read_telemetry(&self) -> ReadCoalescerTelemetry {
        self.read_coalescer.telemetry()
    }
    #[cfg(test)]
    pub(crate) fn set_local_read_coalescing_for_test(&self, enabled: bool) {
        self.read_coalescer
            .set_local_coalescing_override(Some(enabled));
    }
    fn local_mirror_ranges(&self) -> Vec<WireRangeOwnership> {
        self.catalog
            .read()
            .entries()
            .filter(|range| range.role_of(&self.local_identity) == RangeRole::Replica)
            .map(WireRangeOwnership::from_range)
            .collect()
    }
    pub fn attach_runtime(
        self: &Arc<Self>,
        runtime: RedDBRuntime,
        handle: tokio::runtime::Handle,
    ) -> Result<(), String> {
        if let Some(path) = runtime.db().options().data_path.as_deref() {
            self.bind_durable_identity(path)?;
            self.snapshot_installs.load(path)?;
            self.restore_handoff_fences(path)?;
        }
        let tag = self.effective_entity_id_node_tag();
        {
            use crate::cluster::storage_port::{RangeStoragePort as _, RuntimeStoragePort};
            RuntimeStoragePort::new(runtime.clone()).set_cluster_entity_id_prefix(tag);
        }
        if self.config.snapshot_throttle.max_concurrent_applies
            == snapshot_throttle::DEFAULT_SNAPSHOT_MAX_CONCURRENT_APPLIES
            && std::env::var_os(snapshot_throttle::ENV_SNAPSHOT_MAX_CONCURRENT_APPLIES).is_none()
        {
            let tuning = runtime.auto_tuning_plan();
            self.snapshot_apply_gate
                .set_limit(snapshot_throttle::clamp_max_concurrent_applies(
                    tuning.snapshot_apply_concurrency,
                ));
        }
        let _ = self.runtime.set(runtime.clone());
        let recovery_handle = handle.clone();
        let _ = self.tokio_handle.set(handle);
        self.causal_range_watermarks
            .set_index_provider(Some(Arc::new(RuntimeIndexStoreProvider {
                runtime: runtime.clone(),
            })));
        self.sync_from_supervisor_log();
        self.replay_missing_persisted_ddls(&runtime);
        if runtime.db().options().data_path.is_some()
            && self.applied_cp_index.load(Ordering::Acquire) != 0
        {
            self.recover_persisted_owner_cursors(&runtime);
            for wire in self.local_mirror_ranges() {
                if !self.range_install_incomplete(&wire.collection, wire.range_id) {
                    let mirror = self.range_mirror_state(&wire.collection, wire.range_id);
                    mirror.state.lock().resume_epoch = Some(wire.ownership_epoch);
                    let position = runtime
                        .db()
                        .store()
                        .range_cursor(&wire.collection, wire.range_id)
                        .ok()
                        .flatten();
                    tracing::info!(target: "reddb::cluster", collection = %wire.collection,
                        range_id = wire.range_id, epoch = wire.ownership_epoch, ?position,
                        "mirror range position recovered");
                }
                self.snapshot_installs.begin(
                    None,
                    &wire.collection,
                    wire.range_id,
                    wire.slot_end,
                )?;
            }
        }
        runtime.db().store().set_hlc_stamping_enabled(true);
        runtime.attach_cluster_coordinator(Arc::clone(self));
        if self.config.enable_distributed_txn {
            let _ = dist_txn_recovery::spawn_dist_txn_recovery_loop_on(
                &recovery_handle,
                Arc::downgrade(self),
                dist_txn_recovery::DistTxnRecoveryConfig::default(),
            );
        }
        if self.autonomous_placement_reconciler().config().enabled {
            let _ = placement_advice_live::spawn_autonomous_placement_reconciler_loop_on(
                &recovery_handle,
                Arc::downgrade(self),
            );
        }
        if self.gossip_state.config().enabled {
            let _ = crate::cluster::gossip_loop::spawn_gossip_loop_with_client_on(
                &recovery_handle,
                Arc::downgrade(self),
                Arc::clone(&self.gossip_client),
            );
        }
        let _ = online_schema_host::spawn_online_schema_change_loop_on(
            &recovery_handle,
            Arc::downgrade(self),
        );
        self.init_multi_raft_runtime(&runtime, &recovery_handle);
        let _ = changefeed_host::spawn_changefeed_loop_on(&recovery_handle, Arc::downgrade(self));
        Ok(())
    }
    pub fn config(&self) -> &ClusterConfig {
        &self.config
    }
    pub fn cluster_id(&self) -> &ClusterId {
        &self.cluster_id
    }
    pub fn node_id(&self) -> &str {
        &self.config.node_id
    }
    pub fn local_identity(&self) -> &NodeIdentity {
        &self.local_identity
    }
    pub fn supervisor(&self) -> &Arc<SupervisorNode> {
        &self.supervisor
    }
    pub fn storage_port(&self) -> Option<crate::cluster::storage_port::RuntimeStoragePort> {
        self.runtime
            .get()
            .cloned()
            .map(crate::cluster::storage_port::RuntimeStoragePort::new)
    }
    pub fn strict_writes(
        &self,
    ) -> &crate::cluster::live_coordinator::strict_write::StrictWriteRegistry {
        &self.strict_writes
    }
    pub fn op_dedup(
        &self,
    ) -> &crate::cluster::live_coordinator::strict_write::LiveOpDedupCoordinator {
        &self.op_dedup
    }
    pub fn single_range_txns(
        &self,
    ) -> &crate::cluster::live_coordinator::single_range_txn::SingleRangeTxnRegistry {
        &self.single_range_txns
    }
    pub fn hlc(&self) -> &Arc<reddb_engine::hlc::HybridLogicalClock> {
        &self.hlc
    }
    pub fn hlc_safe_time(&self) -> &Arc<crate::cluster::range_causal_wait::HlcSafeTimeTracker> {
        &self.hlc_safe_time
    }
    pub fn follower_read_metrics(
        &self,
    ) -> &Arc<crate::cluster::follower_read::FollowerReadMetrics> {
        &self.follower_read_metrics
    }
    pub fn gossip_state(&self) -> &Arc<crate::cluster::gossip_loop::GossipAdvisoryState> {
        &self.gossip_state
    }
    pub(crate) fn evict_gossip_peer_channel(&self, addr: &str) {
        self.gossip_client.evict_peer_channel(addr);
    }
    pub fn gossip_status_json(&self) -> serde_json::Value {
        self.gossip_state.status_json(now_epoch_ms())
    }
    pub fn dist_txn_participant(&self) -> &Arc<dist_txn_participant::DistTxnParticipantEngine> {
        &self.dist_txn_participant
    }
    pub fn dist_txn_client(&self) -> &Arc<dist_txn_client::DistTxnRpcClient> {
        &self.dist_txn_client
    }
    pub fn dist_txn_coordinator(&self) -> &Arc<dist_txn_coordinator::DistTxnCoordinator> {
        &self.dist_txn_coordinator
    }
    pub fn topology_broadcaster(
        &self,
    ) -> Arc<crate::cluster::topology_stream::TopologyBroadcaster> {
        Arc::clone(&self.topology_broadcaster)
    }
    pub fn has_attached_runtime(&self) -> bool {
        self.runtime.get().is_some()
    }
    pub async fn run_dist_txn_recovery_sweep(&self) -> dist_txn_recovery::RecoverySweepStats {
        dist_txn_recovery::sweep_in_doubt_intents(self, now_epoch_ms()).await
    }
    pub async fn run_dist_txn_recovery_sweep_at(
        &self,
        now_ms: u64,
    ) -> dist_txn_recovery::RecoverySweepStats {
        dist_txn_recovery::sweep_in_doubt_intents(self, now_ms).await
    }
    fn range_has_hot_mirrors(&self, collection: &str, range_id: u64) -> bool {
        CollectionId::new(collection).ok().is_some_and(|coll_id| {
            let catalog = self.catalog.read();
            catalog
                .range(&coll_id, RangeId::new(range_id))
                .is_some_and(|range| !range.hot_mirror_replicas().is_empty())
        })
    }
    pub fn observe_inbound_hlc(
        &self,
        sender_hlc: Option<&reddb_grpc_proto::dist_txn::HlcTimestampProto>,
    ) -> Result<reddb_engine::hlc::HlcTimestamp, reddb_engine::hlc::HlcError> {
        dist_txn_participant::observe_remote_hlc(&self.hlc, sender_hlc)
    }
    fn dist_txn_range_authority(
        &self,
        collection: &str,
        range_id: u64,
    ) -> dist_txn_participant::RangeAuthorityContext {
        let lease_valid = self.supervisor.has_valid_cluster_lease();
        let current_lsn = self.local_range_applied_lsn(collection, range_id);
        let (is_owner, current_epoch) = CollectionId::new(collection)
            .ok()
            .and_then(|coll_id| {
                let catalog = self.catalog.read();
                catalog
                    .range(&coll_id, RangeId::new(range_id))
                    .map(|range| {
                        (
                            range.role_of(&self.local_identity) == RangeRole::Owner,
                            range.epoch().value(),
                        )
                    })
            })
            .unwrap_or((false, 0));
        dist_txn_participant::RangeAuthorityContext {
            is_owner,
            current_epoch,
            current_lsn,
            lease_valid,
        }
    }
    pub fn dist_txn_prepare_range(
        &self,
        req: reddb_grpc_proto::dist_txn::PrepareRangeRequest,
    ) -> reddb_grpc_proto::dist_txn::PrepareRangeReply {
        let authority = self.dist_txn_range_authority(&req.collection, req.range_id);
        let term = self.supervisor.current_term().max(1);
        let (reply, staged) = self
            .dist_txn_participant
            .prepare_range(req, authority, &self.hlc, term);
        if let Some((batch, rollback)) = staged {
            if self.range_has_hot_mirrors(&batch.collection, batch.range_id) {
                let replicated = self
                    .block_on_cluster(self.replicate_prepared_intent_batch(&batch))
                    .and_then(|res| res);
                if let Err(err) = replicated {
                    self.dist_txn_participant.rollback_staged_prepare(rollback);
                    return reddb_grpc_proto::dist_txn::PrepareRangeReply {
                        prepared: false,
                        prepare_hlc: None,
                        responder_hlc: Some(dist_txn_participant::hlc_to_proto(self.hlc.current())),
                        error_code: dist_txn_participant::ERR_CODE_LEASE_INVALID.to_string(),
                        error_message: format!("prepare mirror replication failed: {err}"),
                        current_epoch: authority.current_epoch,
                        current_lsn: authority.current_lsn,
                    };
                }
            }
        }
        reply
    }
    pub async fn dist_txn_prepare_range_async(
        &self,
        req: reddb_grpc_proto::dist_txn::PrepareRangeRequest,
    ) -> reddb_grpc_proto::dist_txn::PrepareRangeReply {
        let authority = self.dist_txn_range_authority(&req.collection, req.range_id);
        let term = self.supervisor.current_term().max(1);
        let (reply, staged) = self
            .dist_txn_participant
            .prepare_range(req, authority, &self.hlc, term);
        if let Some((batch, rollback)) = staged {
            if self.range_has_hot_mirrors(&batch.collection, batch.range_id) {
                if let Err(err) = self.replicate_prepared_intent_batch(&batch).await {
                    self.dist_txn_participant.rollback_staged_prepare(rollback);
                    return reddb_grpc_proto::dist_txn::PrepareRangeReply {
                        prepared: false,
                        prepare_hlc: None,
                        responder_hlc: Some(dist_txn_participant::hlc_to_proto(self.hlc.current())),
                        error_code: dist_txn_participant::ERR_CODE_LEASE_INVALID.to_string(),
                        error_message: format!("prepare mirror replication failed: {err}"),
                        current_epoch: authority.current_epoch,
                        current_lsn: authority.current_lsn,
                    };
                }
            }
        }
        reply
    }
    pub(super) fn execute_dist_txn_local_sql_leg(
        self: &Arc<Self>,
        collection: &str,
        range_id: u64,
        expected_epoch: u64,
        shard_key: &[u8],
        sql: &str,
        params: &[Value],
    ) -> RedDBResult<RuntimeQueryResult> {
        let coll_id = CollectionId::new(collection)
            .map_err(|err| RedDBError::InvalidOperation(err.to_string()))?;
        let rid = RangeId::new(range_id);
        let live_epoch = {
            let catalog = self.catalog.read();
            let range = catalog.range(&coll_id, rid).ok_or_else(|| {
                RedDBError::Query(format!(
                    "{OWNER_UNAVAILABLE}: missing range `{collection}:{range_id}` during 2PC commit"
                ))
            })?;
            if range.role_of(&self.local_identity) != RangeRole::Owner {
                return Err(RedDBError::Query(format!(
                    "{OWNER_UNAVAILABLE}: local node no longer owns `{collection}:{range_id}` during 2PC commit"
                )));
            }
            let epoch = range.epoch();
            if expected_epoch != 0 && epoch.value() != expected_epoch {
                return Err(RedDBError::Query(format!(
                    "DIST_TXN_EPOCH_MISMATCH: range `{collection}:{range_id}` moved from epoch {expected_epoch} to {}",
                    epoch.value()
                )));
            }
            epoch
        };
        self.execute_local_single_key(
            &coll_id, shard_key, rid, live_epoch, sql, params, None, true, None,
        )
    }
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn execute_dist_txn_remote_sql_leg(
        &self,
        owner_id: &str,
        collection: &str,
        range_id: u64,
        expected_epoch: u64,
        sql: &str,
        params: &[Value],
        fwd_snap: &ForwardedIdentitySnapshot,
    ) -> RedDBResult<RuntimeQueryResult> {
        let owner_peer = self.peer_info(owner_id).ok_or_else(|| {
            RedDBError::Query(format!(
                "{OWNER_UNAVAILABLE}: unknown range owner peer `{owner_id}`"
            ))
        })?;
        let params_json = encode_values_json(params)?;
        let mut req = ClusterForwardRequest {
            sql: sql.to_string(),
            params_json,
            commit_policy: self.config.default_commit_policy.detail_label().to_string(),
            hop: 1,
            collection: collection.to_string(),
            expected_range_id: range_id,
            expected_epoch,
            local_only: false,
            ..Default::default()
        };
        fwd_snap.apply_to(&mut req);
        self.forwarded_requests_total
            .fetch_add(1, Ordering::Relaxed);
        let reply = self
            .supervisor
            .send_forward_query_rpc(
                &owner_peer.grpc_addr,
                req,
                Duration::from_millis(CLUSTER_RPC_TIMEOUT_MS),
            )
            .await
            .map_err(|err| {
                RedDBError::Internal(format!("dist txn forward SQL RPC to {owner_id}: {err}"))
            })?;
        if !reply.ok {
            return Err(RedDBError::InvalidOperation(reply.error));
        }
        decode_forward_reply_to_runtime_result(sql, reply)
    }
    fn apply_dist_txn_mirror_record(
        &self,
        state: &mut RangeMirrorState,
        rec: &ChangeRecord,
        authority: &RangeAuthority,
    ) -> Result<(), LogicalApplyError> {
        authority
            .admit(rec)
            .map_err(|reason| LogicalApplyError::RangeFenced {
                range_id: authority.range_id,
                lsn: rec.lsn,
                reason,
            })?;
        let summary = self
            .dist_txn_participant
            .rehydrate_range_intents(std::slice::from_ref(rec));
        if summary.decode_errors > 0 {
            return Err(LogicalApplyError::Apply {
                lsn: rec.lsn,
                source: RedDBError::InvalidOperation(
                    "invalid replicated distributed transaction record".to_string(),
                ),
            });
        }
        let next_term = rec.term.max(state.applier.last_applied_term());
        let next_lsn = rec.lsn.max(state.applier.last_applied_lsn());
        state.applier.set_snapshot_watermark(next_term, next_lsn);
        Ok(())
    }
    fn apply_range_batch_with_dist_txn(
        &self,
        state: &mut RangeMirrorState,
        db: &crate::storage::RedDB,
        ready_batch: &[ChangeRecord],
        authority: &RangeAuthority,
    ) -> Result<(), LogicalApplyError> {
        if !ready_batch
            .iter()
            .any(|rec| rec.is_write_intent() || rec.is_dist_txn_record())
        {
            let _ = state
                .applier
                .apply_range_batch(db, ready_batch, authority)?;
            return Ok(());
        }
        let mut idx = 0usize;
        while idx < ready_batch.len() {
            let start = idx;
            while idx < ready_batch.len()
                && !ready_batch[idx].is_write_intent()
                && !ready_batch[idx].is_dist_txn_record()
            {
                idx += 1;
            }
            if idx > start {
                let _ = state
                    .applier
                    .apply_range_batch(db, &ready_batch[start..idx], authority)?;
            }
            while idx < ready_batch.len()
                && (ready_batch[idx].is_write_intent() || ready_batch[idx].is_dist_txn_record())
            {
                self.apply_dist_txn_mirror_record(state, &ready_batch[idx], authority)?;
                idx += 1;
            }
        }
        Ok(())
    }
    fn apply_range_batch_staged_with_dist_txn(
        &self,
        state: &mut RangeMirrorState,
        db: &crate::storage::RedDB,
        ready_batch: &[ChangeRecord],
        authority: &RangeAuthority,
    ) -> Result<Option<PendingRangeAppliedPublish>, LogicalApplyError> {
        if !ready_batch
            .iter()
            .any(|rec| rec.is_write_intent() || rec.is_dist_txn_record())
        {
            let (_, pending) =
                state
                    .applier
                    .apply_range_batch_staged(db, ready_batch, authority)?;
            return Ok(pending);
        }
        let mut idx = 0usize;
        while idx < ready_batch.len() {
            let start = idx;
            while idx < ready_batch.len()
                && !ready_batch[idx].is_write_intent()
                && !ready_batch[idx].is_dist_txn_record()
            {
                idx += 1;
            }
            if idx > start {
                if idx == ready_batch.len() {
                    let (_, pending) = state.applier.apply_range_batch_staged(
                        db,
                        &ready_batch[start..idx],
                        authority,
                    )?;
                    return Ok(pending);
                }
                let _ = state
                    .applier
                    .apply_range_batch(db, &ready_batch[start..idx], authority)?;
            }
            while idx < ready_batch.len()
                && (ready_batch[idx].is_write_intent() || ready_batch[idx].is_dist_txn_record())
            {
                self.apply_dist_txn_mirror_record(state, &ready_batch[idx], authority)?;
                idx += 1;
            }
        }
        Ok(None)
    }
    pub fn dist_txn_commit_range(
        &self,
        req: reddb_grpc_proto::dist_txn::CommitRangeRequest,
    ) -> reddb_grpc_proto::dist_txn::CommitRangeReply {
        let collection = req.collection.clone();
        let range_id = req.range_id;
        let commit_hlc = req
            .commit_hlc
            .as_ref()
            .map(|ts| reddb_engine::hlc::HlcTimestamp::new(ts.physical_ms, ts.logical));
        let authority = self.dist_txn_range_authority(&collection, range_id);
        let reply = self
            .dist_txn_participant
            .commit_range(req, authority, &self.hlc)
            .reply;
        let committed_hlc = reply
            .committed
            .then_some(commit_hlc)
            .flatten()
            .filter(|ts| !ts.is_zero());
        if let Some(ts) = committed_hlc {
            self.hlc_safe_time
                .advance_range_hlc(&collection, range_id, ts);
        }
        reply
    }
    pub fn dist_txn_abort_range(
        &self,
        req: reddb_grpc_proto::dist_txn::AbortRangeRequest,
    ) -> reddb_grpc_proto::dist_txn::AbortRangeReply {
        let authority = self.dist_txn_range_authority(&req.collection, req.range_id);
        self.dist_txn_participant
            .abort_range(req, authority, &self.hlc)
    }
    pub fn dist_txn_query_txn_status(
        &self,
        req: reddb_grpc_proto::dist_txn::QueryTxnStatusRequest,
    ) -> reddb_grpc_proto::dist_txn::QueryTxnStatusReply {
        let authority = self.dist_txn_range_authority(&req.anchor_collection, req.anchor_range_id);
        self.dist_txn_participant
            .query_txn_status(req, authority, &self.hlc)
    }
    pub fn dist_txn_heartbeat_txn(
        &self,
        req: reddb_grpc_proto::dist_txn::HeartbeatTxnRequest,
    ) -> reddb_grpc_proto::dist_txn::HeartbeatTxnReply {
        let authority = self.dist_txn_range_authority(&req.anchor_collection, req.anchor_range_id);
        self.dist_txn_participant
            .heartbeat_txn(req, authority, &self.hlc, now_epoch_ms())
    }
    pub async fn replicate_prepared_intent_batch(
        &self,
        batch: &dist_txn_participant::PreparedIntentBatch,
    ) -> RedDBResult<u64> {
        self.replicate_dist_txn_change_records(
            &batch.collection,
            batch.range_id,
            batch.expected_epoch,
            batch.change_records.clone(),
        )
        .await
    }
    pub async fn replicate_dist_txn_change_records(
        &self,
        collection: &str,
        range_id: u64,
        expected_epoch: u64,
        mut records: Vec<ChangeRecord>,
    ) -> RedDBResult<u64> {
        if records.is_empty() {
            return Ok(self.local_range_applied_lsn(collection, range_id));
        }
        if !self.supervisor.has_valid_cluster_lease() {
            return Err(RedDBError::read_only(format!(
                "cluster owner lease expired for {collection}/{range_id}"
            )));
        }
        let coll_id =
            CollectionId::new(collection).map_err(|err| RedDBError::invalid_op(err.to_string()))?;
        let term = self.supervisor.current_term().max(1);
        let write_lock = self.range_write_lock(collection, range_id);
        let (waiters, needed_remote_acks, highest_lsn, pending_ack) = {
            let mut write_state = write_lock.lock();
            let (replica_addrs, needed_remote_acks) = {
                let catalog = self.catalog.read();
                let Some(range) = catalog.range(&coll_id, RangeId::new(range_id)) else {
                    return Err(RedDBError::invalid_op(format!(
                        "range {collection}/{range_id} not found in ownership catalog"
                    )));
                };
                if range.role_of(&self.local_identity) != RangeRole::Owner {
                    return Err(RedDBError::read_only(format!(
                        "local node is not owner of {collection}/{range_id}"
                    )));
                }
                if range.epoch().value() != expected_epoch {
                    return Err(RedDBError::read_only(format!(
                        "ownership epoch mismatch for {collection}/{range_id}: expected \
                         {expected_epoch}, actual {}",
                        range.epoch().value()
                    )));
                }
                write_state.targets(self, range, self.config.default_commit_policy)?
            };
            let timestamp = now_epoch_ms();
            let mut highest_lsn = 0u64;
            for record in &mut records {
                let lsn = self.next_range_lsn(collection, range_id);
                highest_lsn = highest_lsn.max(lsn);
                record.lsn = lsn;
                record.term = term;
                record.timestamp = timestamp;
                record.range_id = Some(range_id);
                record.ownership_epoch = Some(expected_epoch);
            }
            let batch_new_records = records.len();
            self.record_owner_commit(
                collection,
                range_id,
                term,
                highest_lsn,
                expected_epoch,
                &mut records,
            );
            let encoded_fragments = self.encode_for_mirrors(&records, batch_new_records);
            let mut waiters = Vec::with_capacity(replica_addrs.len());
            let need_wait = needed_remote_acks > 0;
            if !replica_addrs.is_empty() {
                let record_count = u32::try_from(records.len()).map_err(|_| {
                    RedDBError::Internal("dist txn mirror batch record count overflow".into())
                })?;
                let expected_peers =
                    u8::try_from(replica_addrs.len().min(usize::from(u8::MAX))).unwrap_or(u8::MAX);
                for addr in &replica_addrs {
                    if let Some(rx) = self.enqueue_mirror_batch_with_receipt(
                        collection,
                        range_id,
                        addr,
                        term,
                        expected_epoch,
                        record_count,
                        Arc::clone(&encoded_fragments),
                        expected_peers,
                        need_wait,
                    ) {
                        waiters.push(rx);
                    }
                }
            }
            let pending_ack = need_wait.then(|| write_state.await_ack());
            (waiters, needed_remote_acks, highest_lsn, pending_ack)
        };
        let _pending_ack = pending_ack;
        if needed_remote_acks > 0 {
            let mut failures = Vec::new();
            let (acks, fenced_err, _) = self
                .wait_for_mirror_acks_detailed(
                    waiters,
                    needed_remote_acks,
                    MIRROR_DELIVERY_TIMEOUT,
                    None,
                    |err| failures.push(err),
                )
                .await;
            if let Some(fenced) = fenced_err {
                return Err(RedDBError::read_only(fenced));
            }
            if acks < needed_remote_acks {
                return Err(RedDBError::Internal(format!(
                    "dist txn mirror quorum failed for {collection}/{range_id}: \
                     {acks}/{needed_remote_acks} acks ({})",
                    failures.join("; ")
                )));
            }
        }
        self.record_local_range_committed_lsn(collection, range_id, highest_lsn);
        Ok(highest_lsn)
    }
    pub fn configure_strict_range(
        &self,
        collection: &str,
        range_id: u64,
        cfg: crate::cluster::live_coordinator::strict_write::StrictRangeWriteConfig,
    ) -> RedDBResult<()> {
        self.strict_writes
            .configure_range(collection, range_id, cfg)
    }
    pub fn configure_colocated_collections(
        &self,
        database: &str,
        collection: &str,
        target_collection: &str,
    ) -> RedDBResult<()> {
        let effective_db = if database.trim().is_empty() {
            single_range_txn::DEFAULT_POLICY_DATABASE
        } else {
            database.trim()
        };
        self.configure_collection_colocation(effective_db, collection, target_collection)
    }
    pub fn execute_manual_strict_recovery(
        &self,
        req: crate::cluster::live_coordinator::strict_recovery::StrictRecoveryRequest,
    ) -> Result<
        crate::cluster::live_coordinator::strict_recovery::StrictRecoveryResponse,
        crate::cluster::live_coordinator::strict_recovery::StrictRecoveryError,
    > {
        strict_recovery::execute_manual_strict_recovery_impl(self, req)
    }
    pub(super) fn retarget_strict_config_owner(
        &self,
        collection: &str,
        range_id: u64,
        new_owner_id: &str,
    ) {
        let Some(mut cfg) = self.strict_writes.range_config(collection, range_id) else {
            return;
        };
        let mut changed = false;
        if cfg.spec.owner_id != new_owner_id {
            if let Some(rerooted) = self.reroot_strict_spec_to_owner(&cfg.spec, new_owner_id) {
                cfg.spec = rerooted;
                changed = true;
            }
        }
        if let Some(ref new_spec) = cfg.joint_new_spec {
            if new_spec.owner_id != new_owner_id {
                if let Some(rerooted) = self.reroot_strict_spec_to_owner(new_spec, new_owner_id) {
                    cfg.joint_new_spec = Some(rerooted);
                    changed = true;
                }
            }
        }
        if changed {
            if let Err(err) = self
                .strict_writes
                .configure_range(collection, range_id, cfg)
            {
                tracing::warn!(
                    target: "reddb::cluster",
                    collection,
                    range_id,
                    new_owner = new_owner_id,
                    %err,
                    "failed to retarget strict quorum spec after ownership transition"
                );
            }
        }
    }
    fn reroot_strict_spec_to_owner(
        &self,
        spec: &crate::cluster::strict_durability::StrictQuorumSpec,
        new_owner_id: &str,
    ) -> Option<crate::cluster::strict_durability::StrictQuorumSpec> {
        use crate::cluster::strict_durability::{StrictQuorumError, StrictQuorumSpec};
        let mut all_members: BTreeMap<String, ReplicaDescriptor> = BTreeMap::new();
        all_members.insert(
            spec.owner_id.clone(),
            ReplicaDescriptor::new(
                spec.owner_id.clone(),
                spec.owner_region.clone(),
                ReplicaDurabilityClass::FullDurable,
            ),
        );
        for replica in spec
            .local_replicas
            .iter()
            .chain(spec.remote_replicas.iter())
        {
            all_members
                .entry(replica.node_id.clone())
                .or_insert_with(|| replica.clone());
        }
        let new_owner_region = self
            .failure_domains
            .read()
            .domain_value(new_owner_id, "region")
            .map(str::to_owned)
            .or_else(|| all_members.get(new_owner_id).map(|m| m.region.clone()))
            .filter(|r| !r.trim().is_empty())?;
        all_members.remove(new_owner_id);
        let mut local_replicas = Vec::new();
        let mut remote_replicas = Vec::new();
        for (_, desc) in all_members {
            if desc.region == new_owner_region {
                local_replicas.push(desc);
            } else {
                remote_replicas.push(desc);
            }
        }
        let eligible_local_count = 1usize
            + local_replicas
                .iter()
                .filter(|r| r.is_strict_data_eligible())
                .count();
        let eligible_remote_count = remote_replicas
            .iter()
            .filter(|r| r.is_strict_data_eligible())
            .count();
        let eligible_remote_region_count = remote_replicas
            .iter()
            .filter(|r| r.is_strict_data_eligible())
            .map(|r| r.region.as_str())
            .collect::<BTreeSet<&str>>()
            .len();
        if eligible_remote_count == 0 || eligible_remote_region_count == 0 {
            return None;
        }
        let mut candidate = StrictQuorumSpec {
            owner_id: new_owner_id.to_owned(),
            owner_region: new_owner_region,
            local_replicas,
            remote_replicas,
            local_write_quorum: spec.local_write_quorum.clamp(1, eligible_local_count),
            remote_write_regions_min: spec
                .remote_write_regions_min
                .clamp(1, eligible_remote_region_count),
            remote_recovery_quorum_min: spec
                .remote_recovery_quorum_min
                .clamp(1, eligible_remote_count),
        };
        match candidate.validate() {
            Ok(()) => Some(candidate),
            Err(StrictQuorumError::QuorumIntersectionViolated {
                minimum_required_recovery_quorum,
                ..
            }) => {
                candidate.remote_recovery_quorum_min =
                    minimum_required_recovery_quorum.clamp(1, eligible_remote_count);
                candidate.validate().ok().map(|()| candidate)
            }
            Err(_) => None,
        }
    }
    pub(super) fn local_durability_class(&self) -> ReplicaDurabilityClass {
        if !self.supervisor.boots_data_plane()
            || self
                .peer_info(&self.config.node_id)
                .is_some_and(|peer| peer.is_witness)
        {
            return ReplicaDurabilityClass::Witness;
        }
        let Ok(runtime) = self.runtime_ref() else {
            return ReplicaDurabilityClass::InMemory;
        };
        let db = runtime.db();
        let opts = db.options();
        let is_non_durable_mem = !opts.mode.is_persistent()
            || opts.data_path.is_none()
            || opts
                .metadata
                .get(crate::api::EPHEMERAL_RUNTIME_METADATA_KEY)
                .is_some_and(|v| v == "true");
        if is_non_durable_mem {
            ReplicaDurabilityClass::InMemory
        } else {
            match db.store().effective_durability_mode() {
                crate::api::DurabilityMode::Strict
                | crate::api::DurabilityMode::WalDurableGrouped => {
                    ReplicaDurabilityClass::FullDurable
                }
                crate::api::DurabilityMode::Async => ReplicaDurabilityClass::AsyncWal,
            }
        }
    }
    fn replica_region_for(
        &self,
        node_id: &str,
        strict_cfg: &strict_write::StrictRangeWriteConfig,
    ) -> String {
        if let Some(region) = self.failure_domains.read().domain_value(node_id, "region") {
            return region.to_owned();
        }
        if strict_cfg.spec.owner_id == node_id {
            return strict_cfg.spec.owner_region.clone();
        }
        if let Some(replica) = strict_cfg
            .spec
            .local_replicas
            .iter()
            .chain(strict_cfg.spec.remote_replicas.iter())
            .find(|replica| replica.node_id == node_id)
        {
            return replica.region.clone();
        }
        if let Some(new_spec) = strict_cfg.joint_new_spec.as_ref() {
            if new_spec.owner_id == node_id {
                return new_spec.owner_region.clone();
            }
            if let Some(replica) = new_spec
                .local_replicas
                .iter()
                .chain(new_spec.remote_replicas.iter())
                .find(|replica| replica.node_id == node_id)
            {
                return replica.region.clone();
            }
        }
        String::new()
    }
    fn node_id_for_grpc_addr(&self, addr: &str) -> Option<String> {
        let peers = self.peers.read();
        peers
            .values()
            .find(|peer| same_grpc_endpoint(&peer.grpc_addr, addr))
            .map(|peer| peer.node_id.clone())
    }
    fn extend_strict_replica_addrs(
        &self,
        strict_cfg: &strict_write::StrictRangeWriteConfig,
        addrs: &mut Vec<String>,
    ) {
        let peers = self.peers.read();
        let mut add_node = |node_id: &str| {
            if node_id == self.config.node_id {
                return;
            }
            let Some(peer) = peers.get(node_id) else {
                return;
            };
            if peer.is_witness
                || peer.grpc_addr.is_empty()
                || same_grpc_endpoint(&peer.grpc_addr, &self.config.grpc_advertise_addr)
                || addrs
                    .iter()
                    .any(|existing| same_grpc_endpoint(existing, &peer.grpc_addr))
            {
                return;
            }
            addrs.push(peer.grpc_addr.clone());
        };
        for replica in strict_cfg
            .spec
            .local_replicas
            .iter()
            .chain(strict_cfg.spec.remote_replicas.iter())
        {
            if replica.is_strict_data_eligible() {
                add_node(&replica.node_id);
            }
        }
        if let Some(new_spec) = strict_cfg.joint_new_spec.as_ref() {
            add_node(&new_spec.owner_id);
            for replica in new_spec
                .local_replicas
                .iter()
                .chain(new_spec.remote_replicas.iter())
            {
                if replica.is_strict_data_eligible() {
                    add_node(&replica.node_id);
                }
            }
        }
    }
    fn local_range_committed_lsn(&self, collection: &str, range_id: u64) -> u64 {
        self.range_committed_lsns
            .read()
            .get(&(collection.to_owned(), range_id))
            .copied()
            .unwrap_or(0)
    }
    fn record_local_range_committed_lsn(
        &self,
        collection: &str,
        range_id: u64,
        committed_lsn: u64,
    ) {
        if committed_lsn == 0 {
            return;
        }
        let mut map = self.range_committed_lsns.write();
        let entry = map.entry((collection.to_owned(), range_id)).or_insert(0);
        if committed_lsn > *entry {
            *entry = committed_lsn;
        }
    }
    fn allocate_remote_txn_conn_id(&self) -> u64 {
        let digest = blake3::hash(self.config.node_id.as_bytes());
        let bytes = digest.as_bytes();
        let node_tag = u64::from(u16::from_be_bytes([bytes[0], bytes[1]]));
        let seq = self
            .next_remote_txn_conn_seq
            .fetch_add(1, Ordering::Relaxed)
            & 0x0000_7FFF_FFFF_FFFF;
        (1u64 << 63) | (node_tag << 47) | seq.max(1)
    }
    async fn wait_for_mirror_acks_detailed(
        &self,
        mut waiters: Vec<tokio::sync::oneshot::Receiver<MirrorAckOutcome>>,
        needed: usize,
        timeout: Duration,
        strict_ctx: Option<StrictAckContext<'_>>,
        mut on_failure: impl FnMut(String),
    ) -> (
        usize,
        Option<String>,
        Option<RedDBResult<strict_write::StrictAckVerdict>>,
    ) {
        use std::task::Poll;
        let mut acks = 0usize;
        let mut fence: Option<String> = None;
        let mut uncertain = false;
        let mut acked_peers: Vec<ReplicaDescriptor> = Vec::with_capacity(waiters.len());
        let mut strict_verdict: Option<RedDBResult<strict_write::StrictAckVerdict>> = None;
        if let Some(ref ctx) = strict_ctx {
            if waiters.is_empty() {
                let verdict = self.strict_writes.evaluate_write_acks(
                    ctx.collection,
                    ctx.range_id,
                    &ctx.owner_replica,
                    &acked_peers,
                );
                return (0, None, Some(verdict));
            }
        }
        let replies = std::future::poll_fn(|cx| {
            let mut strict_done = false;
            waiters.retain_mut(|rx| {
                if strict_ctx.is_none() && acks >= needed {
                    return false;
                }
                if strict_done {
                    return false;
                }
                match std::pin::Pin::new(rx).poll(cx) {
                    Poll::Pending => return true,
                    Poll::Ready(Err(_)) => uncertain = true,
                    Poll::Ready(Ok(MirrorAckOutcome::Accepted(receipt))) => {
                        acks += 1;
                        if let Some(ref ctx) = strict_ctx {
                            if receipt.gap_free && receipt.replicated_lsn >= ctx.target_lsn {
                                let class = receipt
                                    .durability_class
                                    .unwrap_or(ReplicaDurabilityClass::InMemory);
                                let region = self.replica_region_for(&receipt.node_id, &ctx.config);
                                acked_peers.push(ReplicaDescriptor::new(
                                    receipt.node_id,
                                    region,
                                    class,
                                ));
                            } else {
                                on_failure(format!(
                                    "replica {} ack ineligible for strict quorum \
                                     (gap_free={}, replicated_lsn={}, target_lsn={})",
                                    receipt.node_id,
                                    receipt.gap_free,
                                    receipt.replicated_lsn,
                                    ctx.target_lsn
                                ));
                            }
                            let eval = self.strict_writes.evaluate_write_acks(
                                ctx.collection,
                                ctx.range_id,
                                &ctx.owner_replica,
                                &acked_peers,
                            );
                            let finished = match &eval {
                                Err(_) => true,
                                Ok(v) => v.is_satisfied() && acks >= needed,
                            };
                            strict_verdict = Some(eval);
                            if finished {
                                strict_done = true;
                            }
                        }
                    }
                    Poll::Ready(Ok(MirrorAckOutcome::Fenced(msg))) => fence = Some(msg),
                    Poll::Ready(Ok(MirrorAckOutcome::Failed(err))) => {
                        uncertain = true;
                        on_failure(err);
                    }
                }
                false
            });
            let done = if strict_ctx.is_some() {
                strict_done || waiters.is_empty()
            } else {
                acks >= needed || waiters.is_empty()
            };
            if done {
                let final_verdict = strict_ctx.as_ref().map(|ctx| match strict_verdict.take() {
                    Some(verdict) => verdict,
                    None => self.strict_writes.evaluate_write_acks(
                        ctx.collection,
                        ctx.range_id,
                        &ctx.owner_replica,
                        &acked_peers,
                    ),
                });
                Poll::Ready((
                    acks,
                    if uncertain && acks == 0 {
                        None
                    } else {
                        fence.take()
                    },
                    final_verdict,
                ))
            } else {
                Poll::Pending
            }
        });
        let timed = tokio::time::timeout(timeout, replies).await;
        match timed {
            Ok(result) => result,
            Err(_) => {
                on_failure("mirror acknowledgement timeout".into());
                let final_verdict = strict_ctx.as_ref().map(|ctx| {
                    self.strict_writes.evaluate_write_acks(
                        ctx.collection,
                        ctx.range_id,
                        &ctx.owner_replica,
                        &acked_peers,
                    )
                });
                (acks, None, final_verdict)
            }
        }
    }
    pub fn range_watermarks(&self) -> &Arc<LocalRangeWatermarkTracker> {
        &self.causal_range_watermarks
    }
    fn node_region_label(&self, node_id: &str) -> String {
        self.failure_domains
            .read()
            .domain_value(node_id, "region")
            .filter(|r| !r.is_empty())
            .map(str::to_owned)
            .unwrap_or_else(|| node_id.to_owned())
    }
    fn record_stale_read_freshness(&self, node_id: &str, applied_lsn: u64, lag_ms: u64) {
        let catalog_version = self.catalog.read().topology_snapshot().version().value();
        let region = self.node_region_label(node_id);
        let mut regions = BTreeMap::new();
        regions.insert(
            region,
            RegionFreshnessStatus::Stale {
                applied_lsn,
                lag_ms,
            },
        );
        crate::server::query_envelope::record_query_freshness(PartialReadReport {
            completeness: ReadCompleteness::Complete,
            catalog_version,
            omitted_partitions: Vec::new(),
            regions,
        });
    }
    fn gate_local_causal_read(
        &self,
        collection: &str,
        range_ids: &[u64],
        requires_index: bool,
        owner_id: Option<&str>,
    ) -> RedDBResult<LocalCausalGateOutcome> {
        let Some(req) = parse_causal_read_requirement()? else {
            return Ok(LocalCausalGateOutcome::ProceedFresh);
        };
        if range_ids.is_empty() {
            return Ok(LocalCausalGateOutcome::ProceedFresh);
        }
        let timeout_policy = match req.fallback {
            CausalFallbackMode::FailClosed => CausalReadTimeoutPolicy::FailClosed,
            CausalFallbackMode::RouteOwner | CausalFallbackMode::ServeStale => {
                CausalReadTimeoutPolicy::WaitThenForward
            }
        };
        let owner_addr = owner_id
            .and_then(|oid| self.peer_info(oid))
            .map(|peer| peer.grpc_addr);
        let waiter = RangeCausalWaiter::new(
            Arc::clone(&self.causal_range_watermarks) as Arc<dyn RangeReadinessProbe>
        );
        let deadline = Instant::now() + Duration::from_millis(req.wait_timeout_ms);
        for &range_id in range_ids {
            match &req.decoded {
                DecodedBookmark::Sharded(bm) => {
                    if bm.entry_for(collection, range_id).is_none() {
                        continue;
                    }
                }
                DecodedBookmark::LegacyLsn(0) => continue,
                DecodedBookmark::LegacyLsn(_) => {}
            }
            let remaining_ms = u64::try_from(
                deadline
                    .saturating_duration_since(Instant::now())
                    .as_millis(),
            )
            .unwrap_or(u64::MAX);
            let wait_res = self.block_on_cluster(waiter.wait_for_raw_bookmark(
                collection,
                range_id,
                &req.raw_bookmark,
                requires_index,
                remaining_ms,
                timeout_policy,
                owner_addr.as_deref(),
            ))?;
            match wait_res {
                Ok(CausalReadWaitOutcome::Ready { .. }) => {}
                Ok(CausalReadWaitOutcome::ForwardToOwner {
                    observed,
                    required_lsn,
                    ..
                }) => match req.fallback {
                    CausalFallbackMode::RouteOwner => {
                        return Ok(LocalCausalGateOutcome::RouteToOwner);
                    }
                    CausalFallbackMode::ServeStale => {
                        return Ok(LocalCausalGateOutcome::ProceedStale { observed });
                    }
                    CausalFallbackMode::FailClosed => {
                        return Err(RedDBError::Query(format!(
                            "{CAUSAL_BOOKMARK_TIMEOUT}: {collection}[range {range_id}] behind required_lsn={required_lsn} (observed applied_lsn={} indexed_lsn={})",
                            observed.applied_lsn, observed.indexed_lsn
                        )));
                    }
                },
                Err(CausalReadWaitError::InvalidBookmark(err)) => {
                    return Err(RedDBError::Query(format!("invalid min_bookmark: {err}")));
                }
                Err(err @ CausalReadWaitError::Timeout { .. }) => {
                    return Err(RedDBError::Query(format!(
                        "{CAUSAL_BOOKMARK_TIMEOUT}: {err}"
                    )));
                }
            }
        }
        Ok(LocalCausalGateOutcome::ProceedFresh)
    }
    pub fn set_routing_policy(&self, policy: RoutingPolicy) {
        *self.routing_policy.write() = policy;
    }
    pub fn routing_policy(&self) -> RoutingPolicy {
        *self.routing_policy.read()
    }
    pub fn catalog_snapshot(&self) -> ShardOwnershipCatalog {
        self.catalog.read().clone()
    }
    pub fn is_member_draining(&self, node_id: &str) -> bool {
        self.draining_peers.read().contains(node_id)
    }
    pub fn draining_peer_ids(&self) -> BTreeSet<String> {
        self.draining_peers.read().clone()
    }
    pub fn placement_telemetry(&self) -> &Arc<placement_advice_live::LivePlacementTelemetryHub> {
        &self.placement_telemetry
    }
    fn resolve_member_region(&self, node_id: &str) -> Option<String> {
        let normalized = node_id.strip_prefix("CN=").unwrap_or(node_id).trim();
        if normalized.is_empty() {
            return None;
        }
        if let Some(region) = self.failure_domains.read().domain_value(
            normalized,
            crate::cluster::failure_domain::FAILURE_DOMAIN_KEY_REGION,
        ) {
            let trimmed = region.trim();
            if !trimmed.is_empty() {
                return Some(trimmed.to_owned());
            }
        }
        if let Some(region) = self
            .peers
            .read()
            .get(normalized)
            .and_then(ClusterPeerInfo::region)
        {
            return Some(region.to_owned());
        }
        self.config
            .peers
            .iter()
            .find(|peer| peer.node_id == normalized)
            .and_then(ClusterPeerInfo::region)
            .map(str::to_owned)
    }
    fn local_origin_region(&self) -> String {
        self.resolve_member_region(&self.config.node_id)
            .unwrap_or_else(|| "default".to_owned())
    }
    fn effective_origin_region(&self) -> String {
        current_forwarded_origin_region().unwrap_or_else(|| self.local_origin_region())
    }
    fn record_scatter_fresh_reads(&self, collection: &str, cuts: &[LegRangeCut]) {
        if cuts.is_empty() {
            return;
        }
        let origin_region = self.effective_origin_region();
        let now_ms = now_epoch_ms();
        for cut in cuts {
            self.placement_telemetry.record_range_fresh_read(
                collection,
                cut.range_id,
                &origin_region,
                1,
                now_ms,
            );
        }
    }
    pub fn sync_passive_rtt_from_supervisor(&self, now_ms: u64) {
        let Some(local_region) = self.resolve_member_region(&self.config.node_id) else {
            return;
        };
        let samples = self.supervisor.peer_rtt_snapshot();
        if samples.is_empty() {
            return;
        }
        let now_instant = Instant::now();
        let mut last_synced = self.last_synced_peer_rtt.lock();
        for (peer_id, rtt_ms, observed_at) in samples {
            if !rtt_ms.is_finite() || rtt_ms < 0.0 {
                continue;
            }
            let rtt_bits = rtt_ms.to_bits();
            if last_synced
                .get(&peer_id)
                .is_some_and(|&(prev_at, prev_bits)| {
                    prev_at == observed_at && prev_bits == rtt_bits
                })
            {
                continue;
            }
            let age_ms = u64::try_from(
                now_instant
                    .saturating_duration_since(observed_at)
                    .as_millis(),
            )
            .unwrap_or(u64::MAX);
            if age_ms > crate::cluster::demand_telemetry::DEFAULT_RTT_SAMPLE_MAX_AGE_MS {
                continue;
            }
            let Some(peer_region) = self.resolve_member_region(&peer_id) else {
                continue;
            };
            let sample_ts_ms = now_ms.saturating_sub(age_ms);
            self.placement_telemetry.record_passive_peer_rtt(
                &local_region,
                &peer_region,
                rtt_ms,
                sample_ts_ms,
                true,
            );
            last_synced.insert(peer_id, (observed_at, rtt_bits));
        }
    }
    pub fn build_placement_advice_json(
        &self,
        collection_filter: Option<&str>,
        now_ms: u64,
    ) -> serde_json::Value {
        self.sync_from_supervisor_log();
        self.sync_passive_rtt_from_supervisor(now_ms);
        let catalog = self.catalog_snapshot();
        let peers = self.peers.read().clone();
        let draining_peers = self.draining_peers.read().clone();
        let failure_domains = self.failure_domains.read().clone();
        let ranges = placement_advice_live::build_range_placement_states(
            &catalog,
            &peers,
            &failure_domains,
            None,
            "default",
        );
        let members = placement_advice_live::build_region_capacity_views(
            &peers,
            &draining_peers,
            &failure_domains,
            None,
        );
        let payload = self.placement_telemetry.build_advice_json(
            now_ms,
            collection_filter,
            &ranges,
            &members,
            None,
        );
        assert_eq!(
            payload
                .get("auto_apply")
                .and_then(serde_json::Value::as_bool),
            Some(false),
            "invariant: coordinator placement advice must keep auto_apply == false"
        );
        payload
    }
    fn remove_failure_domain(&self, node_id: &str) {
        let normalized = node_id.strip_prefix("CN=").unwrap_or(node_id);
        let remaining_peers: Vec<ClusterPeerInfo> = self
            .peers
            .read()
            .values()
            .filter(|peer| peer.node_id.strip_prefix("CN=").unwrap_or(&peer.node_id) != normalized)
            .cloned()
            .collect();
        let mut domains = self.failure_domains.write();
        let mut rebuilt = BTreeMap::new();
        for peer in &remaining_peers {
            let peer_norm = peer.node_id.strip_prefix("CN=").unwrap_or(&peer.node_id);
            if let Some(existing) = domains.get(&peer.node_id) {
                rebuilt.insert(peer_norm.to_owned(), existing.clone());
            } else if !peer.failure_domains.is_empty() {
                if let Ok(fd) = crate::cluster::failure_domain::FailureDomainMap::from_map(
                    peer.failure_domains.clone(),
                ) {
                    rebuilt.insert(peer_norm.to_owned(), fd);
                }
            }
        }
        for id in self.config.failure_domains.keys() {
            let id_norm = id.strip_prefix("CN=").unwrap_or(id);
            if id_norm != normalized {
                if let Some(existing) = domains.get(id) {
                    rebuilt
                        .entry(id_norm.to_owned())
                        .or_insert_with(|| existing.clone());
                }
            }
        }
        *domains = FailureDomains::from_map(rebuilt);
    }
    pub fn placement_policies(
        &self,
    ) -> &RwLock<crate::cluster::placement_policy::PlacementPolicyStore> {
        &self.placement_policies
    }
    pub fn partition_catalog(&self) -> &RwLock<crate::cluster::partitioning::PartitionCatalog> {
        &self.partition_catalog
    }
    pub fn configure_database_placement_policy(
        &self,
        database: &str,
        policy: crate::cluster::placement_policy::PlacementPolicyLayer,
    ) -> RedDBResult<()> {
        self.placement_policies
            .write()
            .set_database_policy(database, policy)
            .map(|_| ())
            .map_err(|err| RedDBError::InvalidOperation(err.to_string()))
    }
    pub fn configure_collection_placement_policy(
        &self,
        database: &str,
        collection: &str,
        policy: crate::cluster::placement_policy::PlacementPolicyLayer,
    ) -> RedDBResult<()> {
        self.placement_policies
            .write()
            .set_collection_policy(database, collection, policy)
            .map(|_| ())
            .map_err(|err| RedDBError::InvalidOperation(err.to_string()))
    }
    pub fn configure_partition_placement_policy(
        &self,
        database: &str,
        collection: &str,
        partition_id: &str,
        policy: crate::cluster::placement_policy::PlacementPolicyLayer,
    ) -> RedDBResult<()> {
        self.placement_policies
            .write()
            .set_partition_policy(database, collection, partition_id, policy)
            .map(|_| ())
            .map_err(|err| RedDBError::InvalidOperation(err.to_string()))
    }
    pub fn configure_collection_colocation(
        &self,
        database: &str,
        collection: &str,
        target_collection: &str,
    ) -> RedDBResult<()> {
        self.placement_policies
            .write()
            .set_colocate_with(database, collection, target_collection)
            .map_err(|err| RedDBError::InvalidOperation(err.to_string()))
    }
    pub fn register_collection_partition_scheme(
        &self,
        collection: &str,
        scheme: crate::cluster::partitioning::CompositePartitionScheme,
    ) -> RedDBResult<()> {
        let trimmed = collection.trim();
        if trimmed.is_empty() {
            return Err(RedDBError::InvalidOperation(
                "partition scheme collection name must not be empty".to_string(),
            ));
        }
        let spec = crate::cluster::partitioning::PartitionSpec::from_composite(scheme.clone());
        spec.validate()
            .map_err(|err| RedDBError::InvalidOperation(err.to_string()))?;
        self.collection_partition_schemes
            .write()
            .insert(trimmed.to_string(), scheme.clone());
        if let Ok(coll_id) = CollectionId::new(trimmed) {
            let placed: Vec<RangeOwnership> =
                self.catalog.read().ranges_for(&coll_id).cloned().collect();
            if !placed.is_empty() {
                if let Some((built_spec, mappings)) =
                    self.build_partition_mappings_for_existing_ranges(&scheme, &placed)
                {
                    let _ = self
                        .partition_catalog
                        .write()
                        .register_collection(trimmed, built_spec, mappings);
                    self.publish_topology_snapshot();
                }
            }
        }
        Ok(())
    }
    pub fn member_layout_views(&self) -> Vec<crate::cluster::failure_domain::MemberLayoutView> {
        use crate::cluster::failure_domain::{FailureDomainMap, MemberLayoutView};
        let peers = self.peers.read();
        let draining = self.draining_peers.read();
        let domains = self.failure_domains.read();
        peers
            .values()
            .map(|peer| {
                let failure_domains = domains
                    .get(&peer.node_id)
                    .cloned()
                    .or_else(|| FailureDomainMap::from_map(peer.failure_domains.clone()).ok())
                    .unwrap_or_default();
                MemberLayoutView {
                    node_id: peer.node_id.clone(),
                    is_witness: peer.is_witness,
                    is_voter: self.supervisor.is_voter(&peer.node_id),
                    is_active: true,
                    is_draining: draining.contains(&peer.node_id),
                    grpc_addr: peer.grpc_addr.clone(),
                    failure_domains,
                }
            })
            .collect()
    }
    fn live_member_layout_views(&self) -> Vec<crate::cluster::failure_domain::MemberLayoutView> {
        let mut views = self.member_layout_views();
        let max_age = Duration::from_millis(self.config.failover_unreachable_ms.max(1));
        let live_peers = self.supervisor.recently_seen_peers(max_age);
        let ever_seen = self
            .supervisor
            .recently_seen_peers(Duration::from_secs(86_400));
        if self.supervisor.is_control_leader() {
            if !ever_seen.is_empty() {
                for view in &mut views {
                    if view.node_id != self.config.node_id {
                        view.is_active = live_peers.contains(&view.node_id);
                    }
                }
            }
        } else if !ever_seen.is_empty() {
            for view in &mut views {
                if view.node_id != self.config.node_id && ever_seen.contains(&view.node_id) {
                    view.is_active = live_peers.contains(&view.node_id);
                }
            }
        }
        views
    }
    pub fn known_ddl_collections(&self) -> Vec<String> {
        self.sync_from_supervisor_log();
        self.known_ddl_sqls.read().keys().cloned().collect()
    }
    fn replay_missing_persisted_ddls(&self, runtime: &RedDBRuntime) {
        let ddls: Vec<(String, String)> = self
            .known_ddl_sqls
            .read()
            .iter()
            .map(|(coll, (sql, _))| (coll.clone(), sql.clone()))
            .collect();
        if ddls.is_empty() {
            return;
        }
        let _guard = LocalExecGuard::enter();
        for (collection, sql) in ddls {
            let is_hypertable = sql.to_ascii_uppercase().contains("HYPERTABLE");
            let already_exists = if is_hypertable {
                runtime.db().hypertables().get(&collection).is_some()
            } else {
                runtime.db().store().get_collection(&collection).is_some()
            };
            if already_exists {
                continue;
            }
            match runtime.execute_query_with_params(&sql, &[]) {
                Ok(_) => {
                    tracing::info!(
                        target: "reddb::cluster",
                        collection = %collection,
                        "replayed persisted cluster DDL into local runtime"
                    );
                }
                Err(err) => {
                    let lower = err.to_string().to_ascii_lowercase();
                    if !lower.contains("already exists") {
                        tracing::warn!(
                            target: "reddb::cluster",
                            collection = %collection,
                            error = %err,
                            "failed to replay persisted cluster DDL"
                        );
                    }
                }
            }
        }
    }
    fn no_room_for_copy(&self) -> Option<String> {
        let runtime = self.runtime_ref().ok()?;
        let answer = runtime.check_room_for_copy();
        answer.err().map(|error| error.to_string())
    }
    fn track_write(&self) -> ClusterWrite<'_> {
        self.active_writes.fetch_add(1, Ordering::Relaxed);
        ClusterWrite(&self.active_writes)
    }
    pub(crate) fn snapshot_install_active(&self) -> bool {
        if self.snapshot_apply_gate.active_count() > 0 {
            return true;
        }
        self.has_active_incomplete_snapshot_installs()
    }
    pub(crate) fn catalog_has_degraded_ranges(&self) -> bool {
        let Some(peers) = self.peers.try_read() else {
            return true;
        };
        let data_peers = peers.values().filter(|peer| !peer.is_witness).count();
        drop(peers);
        if data_peers <= 1 {
            return false;
        }
        let Some(catalog) = self.catalog.try_read() else {
            return true;
        };
        let degraded = catalog.entries().any(|range| {
            let desired_rf = range
                .placement()
                .replication_factor()
                .min(data_peers)
                .max(1);
            1usize.saturating_add(range.hot_mirror_replicas().len()) < desired_rf
        });
        degraded
    }
    pub(crate) fn checkpoint_recovery_pending(&self) -> bool {
        if self.snapshot_install_active() || self.catalog_has_degraded_ranges() {
            return true;
        }
        if self
            .active_backfills
            .try_lock()
            .is_none_or(|jobs| !jobs.is_empty())
        {
            return true;
        }
        if self.supervisor.inventory_id().is_none() || !self.supervisor.is_control_leader() {
            return false;
        }
        let threshold = Duration::from_millis(self.config.failover_unreachable_ms);
        let seen = self.supervisor.recently_seen_peers(threshold);
        self.peers.try_read().is_none_or(|peers| {
            peers.values().any(|peer| {
                !peer.is_witness
                    && peer.node_id != self.config.node_id
                    && !seen.contains(&peer.node_id)
            })
        })
    }
    pub(crate) fn checkpoint_quiet_period(&self) -> Option<Duration> {
        if self.active_writes.load(Ordering::Relaxed) != 0
            || !self.supervisor.has_valid_cluster_lease()
            || self.checkpoint_recovery_pending()
        {
            return None;
        }
        Some(Duration::from_millis(self.config.failover_unreachable_ms) + Duration::from_secs(1))
    }
    pub(crate) fn third_replica_rows(
        &self,
        collection: &str,
    ) -> Option<crate::storage::unified::store::DenseCheckpointRows> {
        if !self
            .tiering_policies
            .read()
            .get(collection)?
            .compress_third_replica
        {
            return None;
        }
        let id = CollectionId::new(collection).ok()?;
        let mut slots = None;
        for range in self.catalog.read().ranges_for(&id) {
            if range.shard_key_mode() != ShardKeyMode::Hash
                || range.placement().replication_factor() != 3
                || range.hot_mirror_replicas().len() != 2
                || range.hot_mirror_replicas()[1] != self.local_identity
            {
                continue;
            }
            let wire = WireRangeOwnership::from_range(range);
            let mask =
                slots.get_or_insert_with(|| vec![false; usize::from(PRODUCTION_HASH_SLOT_COUNT)]);
            mask.get_mut(usize::from(wire.slot_start)..usize::from(wire.slot_end))?
                .fill(true);
        }
        let slots = slots?;
        let column = self.shard_column_for(collection);
        let bucket = self.time_bucket_ns_for(collection);
        let active_writes = Arc::clone(&self.active_writes);
        Some(Box::new(move |entity| {
            use reddb_file::native_value::ReplicaCompression;
            let key = extract_entity_shard_key_for_collection(entity, &column, bucket)?;
            if !slots[usize::from(hash_shard_key_to_slot(&key).value())] {
                return None;
            }
            Some(if active_writes.load(Ordering::Relaxed) == 0 {
                ReplicaCompression::Dense
            } else {
                ReplicaCompression::Fast
            })
        }))
    }
    pub fn shard_column_for(&self, collection: &str) -> String {
        let column = self
            .shard_columns
            .read()
            .get(collection)
            .cloned()
            .unwrap_or_else(|| "id".to_string());
        if column == "id" {
            use crate::catalog::CollectionModel;
            if let Some(contract) = self
                .runtime
                .get()
                .and_then(|rt| rt.db().collection_contract_arc(collection))
            {
                match contract.declared_model {
                    CollectionModel::Kv(_) => return "key".into(),
                    CollectionModel::Graph(_) => return "label".into(),
                    CollectionModel::Document => return DOCUMENT_SHARD_COLUMN.into(),
                    _ => {}
                }
            }
        }
        column
    }
    pub fn time_bucket_ns_for(&self, collection: &str) -> Option<u64> {
        self.hypertable_time_buckets.read().get(collection).copied()
    }
    pub fn local_node_owns_entity(
        &self,
        collection: &str,
        entity: &crate::storage::UnifiedEntity,
    ) -> bool {
        let Ok(coll_id) = CollectionId::new(collection) else {
            return true;
        };
        let shard_col = self.shard_column_for(collection);
        let bucket_ns = self.time_bucket_ns_for(collection);
        let catalog = self.catalog.read();
        if catalog.ranges_for(&coll_id).next().is_none() {
            return true;
        }
        let Some(shard_key) =
            extract_entity_shard_key_for_collection(entity, &shard_col, bucket_ns)
        else {
            return false;
        };
        catalog
            .route_shard_key(&coll_id, &shard_key)
            .is_some_and(|range| range.owner() == &self.local_identity)
    }
    pub fn local_node_owns_collection_range(
        &self,
        collection: &str,
        shard_key: Option<&[u8]>,
    ) -> bool {
        let Ok(coll_id) = CollectionId::new(collection) else {
            return true;
        };
        let catalog = self.catalog.read();
        let mut ranges = catalog.ranges_for(&coll_id).peekable();
        if ranges.peek().is_none() {
            return true;
        }
        match shard_key {
            Some(key) => catalog
                .route_shard_key(&coll_id, key)
                .is_some_and(|range| range.owner() == &self.local_identity),
            None => ranges.any(|range| range.owner() == &self.local_identity),
        }
    }
    pub fn peer_info(&self, node_id: &str) -> Option<ClusterPeerInfo> {
        self.peers.read().get(node_id).cloned()
    }
    pub fn forward_metrics(&self) -> crate::cluster::routing::ForwardMetricsSnapshot {
        self.forward_coordinator.metrics()
    }
    pub fn evicted_range_rows_total(&self) -> u64 {
        self.evicted_range_rows_total.load(Ordering::Relaxed)
    }
    pub fn healed_ranges_total(&self) -> u64 {
        self.healed_ranges_total.load(Ordering::Relaxed)
    }
    pub fn cluster_backups_total(&self) -> u64 {
        self.cluster_backups_total.load(Ordering::Relaxed)
    }
    pub fn cluster_restores_total(&self) -> u64 {
        self.cluster_restores_total.load(Ordering::Relaxed)
    }
    pub(crate) fn record_cluster_backup_completed(&self) {
        self.cluster_backups_total.fetch_add(1, Ordering::Relaxed);
    }
    pub(crate) fn record_cluster_restore_completed(&self) {
        self.cluster_restores_total.fetch_add(1, Ordering::Relaxed);
    }
    pub(crate) fn store_format_version(&self) -> RedDBResult<u32> {
        Ok(self.runtime_ref()?.db().store().format_version())
    }
    pub(crate) fn backup_metadata_snapshot(
        &self,
    ) -> (
        BTreeMap<String, (String, String)>,
        BTreeMap<String, String>,
        BTreeMap<String, u64>,
        BTreeMap<String, crate::cluster::partitioning::CompositePartitionScheme>,
    ) {
        (
            self.known_ddl_sqls.read().clone(),
            self.shard_columns.read().clone(),
            self.hypertable_time_buckets.read().clone(),
            self.collection_partition_schemes.read().clone(),
        )
    }
    pub(crate) fn restore_local_collection_metadata(
        &self,
        shard_columns: &BTreeMap<String, String>,
        time_buckets: &BTreeMap<String, Option<u64>>,
        ddls: &BTreeMap<String, (String, String)>,
        partition_schemes: &BTreeMap<
            String,
            crate::cluster::partitioning::CompositePartitionScheme,
        >,
    ) {
        {
            let mut cols = self.shard_columns.write();
            for (coll, col) in shard_columns {
                cols.insert(coll.clone(), col.clone());
            }
        }
        {
            let mut buckets = self.hypertable_time_buckets.write();
            for (coll, bucket) in time_buckets {
                if let Some(ns) = bucket.filter(|&v| v > 0) {
                    buckets.insert(coll.clone(), ns);
                } else {
                    buckets.remove(coll);
                }
            }
        }
        {
            let mut known = self.known_ddl_sqls.write();
            for (coll, entry) in ddls {
                known.insert(coll.clone(), entry.clone());
            }
        }
        {
            let mut schemes = self.collection_partition_schemes.write();
            for (coll, scheme) in partition_schemes {
                schemes.insert(coll.clone(), scheme.clone());
            }
        }
    }
    pub(crate) fn live_data_node_ids(&self) -> Vec<String> {
        let mut nodes: Vec<String> = self
            .peers
            .read()
            .values()
            .filter(|peer| !peer.is_witness)
            .map(|peer| peer.node_id.clone())
            .collect();
        nodes.sort();
        nodes.dedup();
        if nodes.is_empty() {
            nodes.push(self.config.node_id.clone());
        }
        nodes
    }
    pub(crate) fn latest_range_watermark(
        &self,
        collection: &str,
        range_id: u64,
    ) -> CommitWatermark {
        let mut latest_wm = CommitWatermark::new(0, 0);
        if let Some(&(term, lsn, _)) = self
            .range_watermarks
            .read()
            .get(&(collection.to_string(), range_id))
        {
            latest_wm = CommitWatermark::new(term, lsn);
        }
        for ((_, coll, rid), (term, lsn)) in self.supervisor.peer_range_watermarks() {
            if coll == collection
                && rid == range_id
                && (term > latest_wm.term || (term == latest_wm.term && lsn > latest_wm.lsn))
            {
                latest_wm = CommitWatermark::new(term, lsn);
            }
        }
        latest_wm
    }
    pub(crate) async fn commit_catalog_event_for_restore(
        self: &Arc<Self>,
        event: ClusterCatalogEvent,
    ) -> RedDBResult<()> {
        if self.peers.read().len() <= 1 && !self.supervisor.is_control_leader() {
            self.apply_catalog_event(event);
            return Ok(());
        }
        let payload = serde_json::to_vec(&event).map_err(|err| {
            RedDBError::Internal(format!("serialize restore catalog event: {err}"))
        })?;
        let reply = self
            .supervisor
            .propose_to_leader(DurableControlPlaneKind::OwnershipTransition, payload)
            .await
            .map_err(|err| RedDBError::Internal(format!("propose restore catalog event: {err}")))?;
        if !reply.committed {
            return Err(RedDBError::Internal(format!(
                "restore catalog event not committed by supervisor quorum: {}",
                reply.error
            )));
        }
        let deadline = Instant::now() + Duration::from_millis(CATALOG_SYNC_WAIT_MS);
        while Instant::now() < deadline {
            self.sync_from_supervisor_log();
            if self.applied_cp_index.load(Ordering::Acquire) >= reply.index {
                return Ok(());
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
        self.apply_catalog_event(event);
        Ok(())
    }
    pub(crate) async fn broadcast_restored_ddl(
        self: &Arc<Self>,
        collection: &str,
        sql: &str,
        shard_column: &str,
    ) {
        let local_req = ClusterDdlSyncRequest {
            collection: collection.to_string(),
            sql: sql.to_string(),
            shard_column: shard_column.to_string(),
            origin_node_id: self.config.node_id.clone(),
        };
        let _ = self.handle_replicate_range_ddl(local_req);
        let remote_peers: Vec<ClusterPeerInfo> = self
            .peers
            .read()
            .values()
            .filter(|peer| !peer.is_witness && peer.node_id != self.config.node_id)
            .cloned()
            .collect();
        if remote_peers.is_empty() {
            return;
        }
        let timeout = Duration::from_millis(CLUSTER_RPC_TIMEOUT_MS);
        let mut set = JoinSet::new();
        for peer in remote_peers {
            let sup = Arc::clone(&self.supervisor);
            let req = ClusterDdlSyncRequest {
                collection: collection.to_string(),
                sql: sql.to_string(),
                shard_column: shard_column.to_string(),
                origin_node_id: self.config.node_id.clone(),
            };
            set.spawn(async move {
                let _ = sup
                    .send_replicate_range_ddl_rpc(&peer.grpc_addr, req, timeout)
                    .await;
            });
        }
        while set.join_next().await.is_some() {}
    }
    pub fn mirror_frame_metrics(&self) -> MirrorFrameMetricsSnapshot {
        self.mirror_frame_share_cache.metrics_snapshot()
    }
    pub fn distributed_agg_prune_metrics(&self) -> DistributedAggPruneMetricsSnapshot {
        self.distributed_agg_prune_metrics.snapshot()
    }
    pub fn document_direct_partial_agg_legs_total(&self) -> u64 {
        self.document_direct_partial_agg_legs_total
            .load(Ordering::Relaxed)
    }
    pub fn local_handled_total(&self) -> u64 {
        self.local_handled_requests_total.load(Ordering::Relaxed)
    }
    pub fn forwarded_requests_total(&self) -> u64 {
        self.forwarded_requests_total.load(Ordering::Relaxed)
    }
    pub fn cluster_bloom_shadow_mode(&self) -> ClusterBloomShadowMode {
        ClusterBloomShadowMode::from_u8(self.cluster_bloom_shadow_mode.load(Ordering::Acquire))
    }
    pub fn set_cluster_bloom_shadow_mode(&self, mode: ClusterBloomShadowMode) {
        let prev = ClusterBloomShadowMode::from_u8(
            self.cluster_bloom_shadow_mode
                .swap(mode.as_u8(), Ordering::AcqRel),
        );
        if mode == ClusterBloomShadowMode::Off && prev != ClusterBloomShadowMode::Off {
            let removed = self.cluster_bloom_cache.write().clear_all();
            if removed > 0 {
                self.cluster_bloom_shadow_metrics
                    .invalidations_total
                    .fetch_add(removed, Ordering::Relaxed);
            }
        }
    }
    pub fn cluster_bloom_shadow_metrics(&self) -> ClusterBloomShadowMetricsSnapshot {
        let enabled = self.cluster_bloom_shadow_mode() == ClusterBloomShadowMode::Shadow;
        self.cluster_bloom_shadow_metrics.snapshot(enabled)
    }
    pub fn render_cluster_bloom_shadow_prometheus(&self) -> String {
        self.cluster_bloom_shadow_metrics().render_prometheus()
    }
    fn invalidate_bloom_range(&self, collection: &str, range_id: u64) {
        let removed = self
            .cluster_bloom_cache
            .write()
            .invalidate_range(collection, range_id);
        if removed > 0 {
            self.cluster_bloom_shadow_metrics
                .invalidations_total
                .fetch_add(removed, Ordering::Relaxed);
        }
    }
    fn invalidate_bloom_collection(&self, collection: &str) {
        let removed = self
            .cluster_bloom_cache
            .write()
            .invalidate_collection(collection);
        if removed > 0 {
            self.cluster_bloom_shadow_metrics
                .invalidations_total
                .fetch_add(removed, Ordering::Relaxed);
        }
    }
    pub(crate) fn clear_mirror_shippers(&self) {
        self.mirror_shippers.write().clear();
        self.mirror_frame_share_cache.clear();
    }
    pub(crate) fn wake_waits_of_stopped_node(&self) {
        self.catalog_applied.notify_waiters();
        self.snapshot_apply_gate.wake_all();
        let waiting = self.waiting_mirrors.lock().clone();
        for mirror in waiting {
            drop(mirror.state.lock());
            mirror.applied_cv.notify_all();
        }
    }
    fn wait_for_mirror(
        &self,
        mirror: &Arc<RangeMirror>,
        state: &mut parking_lot::MutexGuard<'_, RangeMirrorState>,
        deadline: Instant,
    ) -> MirrorWait {
        self.waiting_mirrors.lock().push(Arc::clone(mirror));
        let timed_out = !self.supervisor.is_stopped()
            && mirror.applied_cv.wait_until(state, deadline).timed_out();
        {
            let mut waiting = self.waiting_mirrors.lock();
            if let Some(at) = waiting.iter().position(|m| Arc::ptr_eq(m, mirror)) {
                waiting.swap_remove(at);
            }
        }
        if self.supervisor.is_stopped() {
            MirrorWait::Stopped
        } else if timed_out {
            MirrorWait::TimedOut
        } else {
            MirrorWait::Woken
        }
    }
    fn stopped_batch_reply() -> ClusterRangeBatchReply {
        ClusterRangeBatchReply {
            error: "node stopped while the batch waited".into(),
            ..Default::default()
        }
    }
    fn runtime_ref(&self) -> RedDBResult<&RedDBRuntime> {
        self.runtime
            .get()
            .ok_or_else(|| RedDBError::Internal("cluster coordinator runtime not attached".into()))
    }
    fn block_on_cluster<F: Future>(&self, fut: F) -> RedDBResult<F::Output> {
        if let Ok(current) = tokio::runtime::Handle::try_current() {
            if matches!(
                current.runtime_flavor(),
                tokio::runtime::RuntimeFlavor::MultiThread
            ) {
                let handle = self.tokio_handle.get().unwrap_or(&current);
                return Ok(tokio::task::block_in_place(|| handle.block_on(fut)));
            }
        }
        let handle = self.tokio_handle.get().ok_or_else(|| {
            RedDBError::Internal("cluster coordinator tokio handle not attached".into())
        })?;
        Ok(handle.block_on(fut))
    }
    pub fn sync_from_supervisor_log(&self) {
        let latest_committed = self.supervisor.cached_control_plane_commit_index();
        let already = self.applied_cp_index.load(Ordering::Acquire);
        if latest_committed <= already {
            return;
        }
        if let Ok((commit_index, entries)) = self.supervisor.control_log_entries() {
            self.apply_committed_entries(commit_index, &entries);
        }
    }
    pub fn sync_from_control_log(&self, log: &FileControlPlaneLog) {
        if let Ok(state) = log.load_state() {
            self.apply_committed_entries(state.commit_index, &state.entries);
        }
    }
    pub(crate) fn apply_committed_entries(
        &self,
        commit_index: u64,
        entries: &[reddb_file::DurableControlPlaneEntry],
    ) {
        let _apply = self.apply_cp_lock.lock();
        let already = self.applied_cp_index.load(Ordering::Acquire);
        if commit_index <= already {
            return;
        }
        let mut evictions = Evictions::new();
        let mut max_applied = already;
        let mut saw_membership_change = false;
        for entry in entries {
            if entry.index <= already || entry.index > commit_index {
                continue;
            }
            match entry.kind {
                DurableControlPlaneKind::OwnershipTransition => {
                    if let Ok(event) = serde_json::from_slice::<ClusterCatalogEvent>(&entry.payload)
                    {
                        self.apply_catalog_change_inner(event, true, &mut evictions);
                    }
                }
                DurableControlPlaneKind::MembershipChange => {
                    saw_membership_change = true;
                }
                DurableControlPlaneKind::LeaderConfiguration => {}
            }
            max_applied = max_applied.max(entry.index);
        }
        if saw_membership_change {
            self.supervisor.sync_voter_config_from_log();
        }
        if already == 0
            && self.supervisor.inventory_id().is_some()
            && self
                .runtime
                .get()
                .is_some_and(RedDBRuntime::has_cluster_coordinator)
        {
            for wire in self.local_mirror_ranges() {
                self.snapshot_installs
                    .begin(None, &wire.collection, wire.range_id, wire.slot_end)
                    .expect("in-memory snapshot fence cannot fail");
            }
        }
        self.schedule_evictions(evictions);
        self.applied_cp_index.store(max_applied, Ordering::Release);
        if max_applied > already {
            if let Some(runtime) = self.runtime.get() {
                if runtime.db().options().data_path.is_some() {
                    self.recover_persisted_owner_cursors(runtime);
                }
            }
            self.catalog_applied.notify_waiters();
        }
        let _ = self.is_admitted_and_leased();
        drop(_apply);
        if max_applied > already {
            self.publish_topology_snapshot();
        }
    }
    fn apply_catalog_event(&self, event: ClusterCatalogEvent) {
        let mut evictions = Evictions::new();
        self.apply_catalog_change(event, &mut evictions);
        self.schedule_evictions(evictions);
        self.publish_topology_snapshot();
    }
    fn apply_catalog_change(&self, event: ClusterCatalogEvent, evictions: &mut Evictions) {
        self.apply_catalog_change_inner(event, false, evictions);
    }
    fn apply_catalog_change_inner(
        &self,
        event: ClusterCatalogEvent,
        from_committed_log: bool,
        evictions: &mut Evictions,
    ) {
        match event {
            ClusterCatalogEvent::EstablishCollection {
                collection,
                shard_column,
                shard_key_mode,
                ranges,
                time_bucket_ns,
            } => {
                self.shard_columns
                    .write()
                    .insert(collection.clone(), shard_column);
                if let Some(interval) = time_bucket_ns.filter(|&v| v > 0) {
                    self.hypertable_time_buckets
                        .write()
                        .insert(collection.clone(), interval);
                } else {
                    self.hypertable_time_buckets.write().remove(&collection);
                }
                establish_ranges(
                    &mut self.catalog.write(),
                    &collection,
                    &shard_key_mode,
                    ranges,
                    vec![],
                );
                self.invalidate_bloom_collection(&collection);
                self.sync_catalog_ranges_to_multi_raft();
            }
            ClusterCatalogEvent::EstablishPartitionedCollection {
                collection,
                shard_column,
                shard_key_mode,
                ranges,
                time_bucket_ns,
                range_metadata,
                partition_spec,
                partition_mappings,
                ..
            } => {
                self.shard_columns
                    .write()
                    .insert(collection.clone(), shard_column);
                if let Some(interval) = time_bucket_ns.filter(|&v| v > 0) {
                    self.hypertable_time_buckets
                        .write()
                        .insert(collection.clone(), interval);
                } else {
                    self.hypertable_time_buckets.write().remove(&collection);
                }
                establish_ranges(
                    &mut self.catalog.write(),
                    &collection,
                    &shard_key_mode,
                    ranges,
                    range_metadata,
                );
                if let Some(spec) = partition_spec {
                    if let crate::cluster::partitioning::PartitionSpec::Composite {
                        ref scheme,
                        ..
                    } = spec
                    {
                        self.collection_partition_schemes
                            .write()
                            .entry(collection.clone())
                            .or_insert_with(|| scheme.clone());
                    }
                    if !partition_mappings.is_empty() {
                        let _ = self.partition_catalog.write().register_collection(
                            &collection,
                            spec,
                            partition_mappings,
                        );
                    }
                }
                self.invalidate_bloom_collection(&collection);
                self.sync_catalog_ranges_to_multi_raft();
            }
            ClusterCatalogEvent::UpdateRange { range } => {
                let target = (
                    range.collection.clone(),
                    range.range_id,
                    range.owner_id.clone(),
                );
                self.apply_range_updates_batch(vec![range], false, false, evictions);
                let is_current_owner = CollectionId::new(&target.0).ok().is_some_and(|cid| {
                    self.catalog
                        .read()
                        .range(&cid, RangeId::new(target.1))
                        .is_some_and(|r| node_id_from_identity(r.owner()) == target.2)
                });
                if is_current_owner {
                    self.retarget_strict_config_owner(&target.0, target.1, &target.2);
                }
            }
            ClusterCatalogEvent::FailoverRanges { ranges } => {
                let targets: Vec<(String, u64, String)> = ranges
                    .iter()
                    .map(|w| (w.collection.clone(), w.range_id, w.owner_id.clone()))
                    .collect();
                self.apply_range_updates_batch(ranges, true, from_committed_log, evictions);
                for (collection, range_id, owner_id) in targets {
                    let is_current_owner = CollectionId::new(&collection).ok().is_some_and(|cid| {
                        self.catalog
                            .read()
                            .range(&cid, RangeId::new(range_id))
                            .is_some_and(|r| node_id_from_identity(r.owner()) == owner_id)
                    });
                    if is_current_owner {
                        self.strict_writes.clear_halt(&collection, range_id);
                        self.retarget_strict_config_owner(&collection, range_id, &owner_id);
                    }
                }
                self.repair_cursor.store(0, Ordering::Relaxed);
            }
            ClusterCatalogEvent::RegisterPeers { peers } => {
                if self.supervisor.inventory_id().is_some() {
                    return;
                }
                let mut map = self.peers.write();
                let mut domains = self.failure_domains.write();
                let mut proto = self.protocol_state.write();
                let adv_ms = now_epoch_ms();
                for peer in peers {
                    self.supervisor.add_dynamic_peer(peer.to_supervisor_peer());
                    domains.upsert_labels(&peer.node_id, &peer.failure_domains);
                    if !proto.peers().contains_key(&peer.node_id) {
                        let _ = proto.upsert_peer(
                            crate::cluster::protocol_version::NodeProtocolAdvertisement::for_current_binary(
                                peer.node_id.clone(),
                                env!("CARGO_PKG_VERSION"),
                                adv_ms,
                            ),
                        );
                    }
                    map.insert(peer.node_id.clone(), peer);
                }
            }
            ClusterCatalogEvent::JoinMember { peer } => {
                if self.supervisor.inventory_id().is_some() && !self.config.peers.contains(&peer) {
                    tracing::error!(node = %peer.node_id, "ignoring unconfigured cluster peer");
                    return;
                }
                let node_id = peer.node_id.clone();
                self.supervisor.add_dynamic_peer(peer.to_supervisor_peer());
                self.failure_domains
                    .write()
                    .upsert_labels(&node_id, &peer.failure_domains);
                {
                    let mut proto = self.protocol_state.write();
                    if !proto.peers().contains_key(&node_id) {
                        let _ = proto.upsert_peer(
                            crate::cluster::protocol_version::NodeProtocolAdvertisement::for_current_binary(
                                node_id.clone(),
                                env!("CARGO_PKG_VERSION"),
                                now_epoch_ms(),
                            ),
                        );
                    }
                }
                let was_present = self.peers.write().insert(node_id.clone(), peer).is_some();
                if !was_present {
                    self.draining_peers.write().remove(&node_id);
                }
            }
            ClusterCatalogEvent::SplitRange { retained, moved } => {
                let collection = retained.collection.clone();
                let parent_range_id = retained.range_id;
                let right_range_id = moved.range_id;
                let new_epoch = retained.ownership_epoch.max(moved.ownership_epoch);
                {
                    let mut catalog = self.catalog.write();
                    self.snapshot_installs.split(&retained, &moved);
                    if let Ok(ret_entry) = retained.to_range_ownership() {
                        let _ = catalog.apply_update(ret_entry);
                    }
                    if let Ok(moved_entry) = moved.to_range_ownership() {
                        let _ = catalog.apply_update(moved_entry);
                    }
                }
                self.changefeeds.observe_range_split_local(
                    &collection,
                    parent_range_id,
                    right_range_id,
                    new_epoch,
                );
                self.sync_catalog_ranges_to_multi_raft();
            }
            ClusterCatalogEvent::RegisterArchive { manifest } => {
                self.range_archives
                    .write()
                    .insert(manifest.archive_id.clone(), manifest);
            }
            ClusterCatalogEvent::RemoveArchive { archive_id } => {
                self.range_archives.write().remove(&archive_id);
            }
            ClusterCatalogEvent::SetTieringPolicy { policy } => {
                self.tiering_policies
                    .write()
                    .insert(policy.collection.clone(), policy);
            }
            ClusterCatalogEvent::RecordDdl {
                collection,
                sql,
                shard_column,
            } => {
                if !collection.is_empty() && !sql.is_empty() {
                    if !shard_column.is_empty() {
                        self.shard_columns
                            .write()
                            .insert(collection.clone(), shard_column.clone());
                    }
                    self.known_ddl_sqls
                        .write()
                        .insert(collection, (sql, shard_column));
                }
            }
            ClusterCatalogEvent::DropDdl { collection } => {
                if !collection.is_empty() {
                    self.known_ddl_sqls.write().remove(&collection);
                }
            }
            ClusterCatalogEvent::BeginDrainMember { node_id } => {
                if !node_id.is_empty() {
                    self.draining_peers.write().insert(node_id);
                }
            }
            ClusterCatalogEvent::RemoveMember { node_id } => {
                if !node_id.is_empty() {
                    self.draining_peers.write().remove(&node_id);
                    let removed = self.peers.write().remove(&node_id);
                    if let Some(peer) = removed {
                        self.mirror_shippers.write().remove(&peer.grpc_addr);
                    }
                    self.protocol_state.write().remove_peer(&node_id);
                    self.remove_failure_domain(&node_id);
                    self.supervisor.remove_dynamic_peer(&node_id);
                }
            }
            ClusterCatalogEvent::ForceRemoveMember {
                node_id,
                operator,
                reason,
                promoted_ranges,
                replica_drops,
            } => {
                if !promoted_ranges.is_empty() {
                    self.apply_range_updates_batch(
                        promoted_ranges,
                        true,
                        from_committed_log,
                        evictions,
                    );
                    self.repair_cursor.store(0, Ordering::Relaxed);
                }
                if !replica_drops.is_empty() {
                    self.apply_range_updates_batch(replica_drops, false, false, evictions);
                }
                if !node_id.is_empty() {
                    tracing::warn!(
                        target: "reddb::cluster",
                        node_id = %node_id,
                        operator = %operator,
                        reason = %reason,
                        "applied ForceRemoveMember control-plane event"
                    );
                    self.draining_peers.write().remove(&node_id);
                    let removed = self.peers.write().remove(&node_id);
                    if let Some(peer) = removed {
                        self.mirror_shippers.write().remove(&peer.grpc_addr);
                    }
                    self.protocol_state.write().remove_peer(&node_id);
                    self.remove_failure_domain(&node_id);
                    self.supervisor.remove_dynamic_peer(&node_id);
                }
            }
            ClusterCatalogEvent::OnlineSchemaChange { event } => {
                self.online_schema_changes.apply_catalog_event(&event);
            }
            ClusterCatalogEvent::Changefeed { event } => {
                self.changefeeds.apply_catalog_event(&event);
            }
            ClusterCatalogEvent::MergeRanges {
                surviving,
                absorbed_range_id,
            } => {
                let collection = surviving.collection.clone();
                let surviving_id = surviving.range_id;
                let new_epoch = surviving.ownership_epoch;
                merge_ranges(&mut self.catalog.write(), surviving, absorbed_range_id);
                self.invalidate_bloom_collection(&collection);
                self.changefeeds.observe_range_merge_local(
                    &collection,
                    surviving_id,
                    absorbed_range_id,
                    new_epoch,
                );
                self.sync_catalog_ranges_to_multi_raft();
            }
            ClusterCatalogEvent::AdvertiseProtocolVersion { advertisement } => {
                if let Err(err) = self.protocol_state.write().upsert_peer(advertisement) {
                    tracing::warn!(
                        target: "reddb::cluster",
                        error = %err,
                        "rejected incompatible protocol version advertisement"
                    );
                }
            }
        }
    }
    fn apply_range_updates_batch(
        &self,
        ranges: Vec<WireRangeOwnership>,
        failover: bool,
        from_committed_log: bool,
        evictions: &mut Evictions,
    ) {
        let mut resume_epochs = Vec::new();
        let mut promoted_resumes = Vec::new();
        let mut release_displaced = Vec::new();
        let mut applied_versions: Vec<(String, u64, u64)> = Vec::new();
        let mut regional_owner_changes: Vec<((String, u64), String)> = Vec::new();
        let rebalance_on_return = failover && self.supervisor.inventory_id().is_none();
        let mut partition_updates: Vec<(String, u64, String, u64)> = Vec::new();
        {
            let mut catalog = self.catalog.write();
            for range in ranges {
                let prior = CollectionId::new(&range.collection)
                    .ok()
                    .and_then(|cid| catalog.range(&cid, RangeId::new(range.range_id)).cloned());
                if let Ok(entry) = range.updated_entry(prior.as_ref()) {
                    let previous = prior
                        .as_ref()
                        .map_or(RangeRole::NoCopy, |r| r.role_of(&self.local_identity));
                    let current = entry.role_of(&self.local_identity);
                    let resume_from = prior
                        .as_ref()
                        .filter(|old| {
                            failover
                                && previous == RangeRole::Replica
                                && current == RangeRole::Replica
                                && old.bounds() == entry.bounds()
                                && old.owner() != entry.owner()
                                && old.epoch().value().checked_add(1) == Some(range.ownership_epoch)
                        })
                        .map(|old| old.epoch().value());
                    let promoted_from = prior
                        .filter(|old| {
                            from_committed_log
                                && failover
                                && previous == RangeRole::Replica
                                && current == RangeRole::Owner
                                && old.bounds() == entry.bounds()
                                && old.owner() != entry.owner()
                                && old.epoch().value().checked_add(1) == Some(range.ownership_epoch)
                        })
                        .map(|old| (old.epoch().value(), range.slot_end));
                    let coll_name = entry.collection().as_str().to_string();
                    let rid = entry.range_id().value();
                    let entry_version = entry.version().value();
                    let regional_owner_id = range.owner_id.clone();
                    let new_owner_id = node_id_from_identity(entry.owner());
                    let new_epoch = entry.epoch().value();
                    if catalog.apply_update(entry).is_err() {
                        continue;
                    }
                    applied_versions.push((coll_name.clone(), rid, entry_version));
                    if failover {
                        regional_owner_changes.push(((coll_name.clone(), rid), regional_owner_id));
                    }
                    partition_updates.push((coll_name.clone(), rid, new_owner_id, new_epoch));
                    self.invalidate_bloom_range(&coll_name, rid);
                    if rebalance_on_return {
                        self.managed.note_displacement(&coll_name);
                    }
                    let key = (coll_name, rid);
                    if current != RangeRole::NoCopy {
                        evictions.remove(&key);
                        if let Some(old_epoch) = resume_from {
                            resume_epochs.push((key.clone(), old_epoch, range.ownership_epoch));
                        }
                        if let Some((old_epoch, slot_end)) = promoted_from {
                            promoted_resumes.push((key, old_epoch, slot_end));
                        }
                    } else if previous != RangeRole::NoCopy {
                        self.range_watermarks.write().remove(&key);
                        self.range_mirrors.lock().remove(&key);
                        let displaced = failover && previous == RangeRole::Owner;
                        evictions.insert(key, (range, displaced));
                    } else if let Some((pending, _)) = evictions.get_mut(&key) {
                        if pending.ownership_epoch == range.ownership_epoch
                            && pending.owner_id == range.owner_id
                            && pending.slot_start == range.slot_start
                            && pending.slot_end == range.slot_end
                        {
                            *pending = range;
                        }
                    } else if range.hot_mirror_replicas.len() + 1
                        >= usize::from(range.replication_factor)
                        && self.range_install_incomplete(&key.0, rid)
                    {
                        release_displaced.push((key, range));
                    }
                }
            }
        }
        if !partition_updates.is_empty() {
            let mut by_coll: BTreeMap<String, Vec<(u64, String, u64)>> = BTreeMap::new();
            for (coll, rid, owner_id, epoch) in partition_updates {
                by_coll
                    .entry(coll)
                    .or_default()
                    .push((rid, owner_id, epoch));
            }
            let mut part_cat = self.partition_catalog.write();
            for (coll, updates) in by_coll {
                let Some(spec) = part_cat.collection_spec(&coll).cloned() else {
                    continue;
                };
                let Some(mut mappings) = part_cat.collection_ranges(&coll).map(|r| r.to_vec())
                else {
                    continue;
                };
                let mut changed = false;
                for (rid, owner_id, epoch) in updates {
                    if let Some(m) = mappings.iter_mut().find(|m| m.range_id == rid) {
                        if m.owner_id != owner_id || m.epoch != epoch {
                            m.owner_id = owner_id;
                            m.epoch = epoch;
                            changed = true;
                        }
                    }
                }
                if changed {
                    let _ = part_cat.register_collection(&coll, spec, mappings);
                }
            }
        }
        for (key, range) in release_displaced {
            let displaced_fence =
                self.range_mirrors
                    .lock()
                    .get(&key)
                    .cloned()
                    .is_some_and(|mirror| {
                        mirror.state.try_lock().is_some_and(|state| {
                            state.resume_epoch.is_some()
                                && matches!(state.snapshot, SnapshotInstall::NeedsReset)
                        })
                    });
            if displaced_fence {
                self.range_mirrors.lock().remove(&key);
                let data_path = self
                    .runtime
                    .get()
                    .and_then(|rt| rt.db().options().data_path.clone());
                let _ = self.finish_snapshot_install(
                    data_path.as_deref(),
                    &key.0,
                    key.1,
                    range.slot_end,
                );
                evictions.insert(key, (range, false));
            }
        }
        for (key, old_epoch, slot_end) in promoted_resumes {
            let Some(mirror) = self.range_mirrors.lock().get(&key).cloned() else {
                continue;
            };
            let clear_restart_fence = {
                let state = mirror.state.lock();
                state.resume_epoch == Some(old_epoch)
                    && matches!(state.snapshot, SnapshotInstall::Idle)
            };
            if clear_restart_fence {
                {
                    let mut mirrors = self.range_mirrors.lock();
                    if mirrors
                        .get(&key)
                        .is_some_and(|current| Arc::ptr_eq(current, &mirror))
                    {
                        mirrors.remove(&key);
                    }
                }
                let _ = self.finish_snapshot_install(None, &key.0, key.1, slot_end);
            }
        }
        for (key, old_epoch, new_epoch) in resume_epochs {
            let Some(mirror) = self.range_mirrors.lock().get(&key).cloned() else {
                continue;
            };
            let Some(mut state) = mirror.state.try_lock() else {
                continue;
            };
            if state.resume_epoch == Some(old_epoch) {
                state.resume_epoch = Some(new_epoch);
                state.resume_predecessor = Some(old_epoch);
            }
        }
        if !applied_versions.is_empty() && !self.handoff_fences.lock().is_empty() {
            if let Some(path) = self
                .runtime
                .get()
                .and_then(|rt| rt.db().options().data_path.clone())
            {
                for (coll_name, rid, entry_version) in applied_versions {
                    let _ = self.clear_handoff_fence_if_superseded(
                        &path,
                        &coll_name,
                        rid,
                        entry_version,
                    );
                }
            }
        }
        for (key, new_owner_id) in regional_owner_changes {
            let updated_spec = {
                let existing = self.regional_strict_ranges.read().get(&key).cloned();
                existing.and_then(|spec| {
                    if spec.owner_id == new_owner_id {
                        return None;
                    }
                    let surviving: Vec<crate::cluster::strict_durability::ReplicaDescriptor> = spec
                        .local_replicas
                        .iter()
                        .chain(spec.remote_replicas.iter())
                        .filter(|r| r.node_id != spec.owner_id && r.region != spec.owner_region)
                        .cloned()
                        .collect();
                    crate::cluster::regional_failover::build_post_failover_spec(
                        &spec,
                        &new_owner_id,
                        &surviving,
                    )
                    .ok()
                })
            };
            if let Some(post_spec) = updated_spec {
                self.regional_strict_ranges
                    .write()
                    .insert(key.clone(), post_spec);
                self.regional_halts.write().remove(&key);
            }
        }
    }
    fn schedule_evictions(&self, evictions: Evictions) {
        for (wire, displaced) in evictions.into_values() {
            if displaced && self.retain_displaced_base(&wire) {
                continue;
            }
            self.evict_range_if_unowned(wire, self.tokio_handle.get());
        }
    }
    fn promotion_watermark(&self, range: &RangeOwnership, node_id: &str) -> Option<(u64, u64)> {
        let collection = range.collection().as_str();
        let rid = range.range_id().value();
        let active = self.active_backfills.lock();
        if !active.is_empty() && active.contains(&(node_id.to_owned(), collection.to_owned(), rid))
        {
            return None;
        }
        if node_id != self.config.node_id {
            return self.supervisor.peer_promotion_watermark(
                node_id,
                collection,
                rid,
                range.epoch().value(),
                Duration::from_millis(self.config.failover_unreachable_ms),
            );
        }
        if range.role_of(&self.local_identity) == RangeRole::NoCopy {
            return None;
        }
        let watermark = self
            .range_watermarks
            .read()
            .get(&(collection.to_owned(), rid))
            .map(|&(term, lsn, _)| (term.max(1), lsn))
            .unwrap_or((1, 0));
        (!self.range_install_incomplete(collection, rid)).then_some(watermark)
    }
    pub fn local_range_watermarks_proto(&self) -> Vec<RangeWatermark> {
        self.catalog
            .read()
            .entries()
            .filter_map(|range| {
                let (term, lsn) = self.promotion_watermark(range, &self.config.node_id)?;
                let coll_name = range.collection().as_str();
                let rid = range.range_id().value();
                let indexed_lsn = self.causal_range_watermarks.indexed_lsn(coll_name, rid);
                Some(RangeWatermark {
                    collection: coll_name.to_owned(),
                    range_id: rid,
                    applied_term: term,
                    applied_lsn: lsn,
                    applied_epoch: range.epoch().value(),
                    pending_write: self.batch_waiting(range),
                    indexed_lsn,
                })
            })
            .collect()
    }
    pub fn execute_with_read_preference<F, T>(
        &self,
        preference: ClusterReadPreference,
        read_only: bool,
        f: F,
    ) -> T
    where
        F: FnOnce() -> T,
    {
        let _guard = ClusterReadContextGuard::enter(preference, read_only);
        f()
    }
    #[cfg(test)]
    pub fn set_mirror_lag_override_for_test(
        &self,
        node_id: &str,
        collection: &str,
        range_id: u64,
        lag_ms: Option<u64>,
    ) {
        let mut map = self.mirror_lag_overrides.lock();
        let key = (node_id.to_string(), collection.to_string(), range_id);
        match lag_ms {
            Some(ms) => {
                map.insert(key, ms);
            }
            None => {
                map.remove(&key);
            }
        }
    }
    fn mirror_readiness_for_range(
        &self,
        range: &RangeOwnership,
        mirror_id: &str,
        owner_applied_lsn: u64,
        reachable_peers: &HashSet<String>,
        peers_map: &BTreeMap<String, ClusterPeerInfo>,
    ) -> ClusterTopologyMirror {
        let coll_name = range.collection().as_str();
        let rid = range.range_id().value();
        let peer = peers_map.get(mirror_id);
        let applied_opt = self
            .promotion_watermark(range, mirror_id)
            .map(|(_, lsn)| lsn);
        let is_live = mirror_id == self.config.node_id || reachable_peers.contains(mirror_id);
        let healthy = is_live && applied_opt.is_some();
        let applied_lsn = applied_opt.unwrap_or(0);
        #[cfg(test)]
        let override_lag = self
            .mirror_lag_overrides
            .lock()
            .get(&(mirror_id.to_string(), coll_name.to_string(), rid))
            .copied();
        #[cfg(not(test))]
        let override_lag: Option<u64> = None;
        let lag_ms = if let Some(forced) = override_lag {
            forced
        } else if !healthy {
            self.config.failover_unreachable_ms.max(1)
        } else if applied_lsn >= owner_applied_lsn {
            0
        } else {
            let last_ms = self
                .range_last_write_ms
                .read()
                .get(&(coll_name.to_string(), rid))
                .copied()
                .unwrap_or(0);
            if last_ms > 0 {
                now_epoch_ms().saturating_sub(last_ms).max(1)
            } else {
                owner_applied_lsn.saturating_sub(applied_lsn).max(1)
            }
        };
        ClusterTopologyMirror {
            node_id: mirror_id.to_string(),
            grpc_addr: peer.map(|p| p.grpc_addr.clone()).unwrap_or_default(),
            http_addr: peer.map(|p| p.http_addr.clone()).unwrap_or_default(),
            redwire_addr: peer.map(|p| p.redwire_addr.clone()).unwrap_or_default(),
            applied_lsn,
            lag_ms,
            healthy,
        }
    }
    fn mirror_eligible_for_preference(
        state: &ClusterTopologyMirror,
        pref: ClusterReadPreference,
    ) -> bool {
        match pref {
            ClusterReadPreference::OwnerStrong => false,
            ClusterReadPreference::MirrorOnly => state.healthy,
            ClusterReadPreference::MirrorBounded { max_lag_ms } => {
                state.healthy && state.lag_ms <= max_lag_ms
            }
        }
    }
    pub fn build_topology_reply(&self, filter_collection: &str) -> ClusterTopologyReply {
        self.sync_from_supervisor_log();
        self.build_topology_reply_inner(filter_collection)
    }
    fn build_topology_reply_inner(&self, filter_collection: &str) -> ClusterTopologyReply {
        let catalog = self.catalog.read();
        let peers_map = self.peers.read();
        let snapshot = catalog.topology_snapshot();
        let reachable_peers = self
            .supervisor
            .recently_seen_peers(Duration::from_millis(self.config.failover_unreachable_ms));
        let failure_domains = self.failure_domains.read();
        let peers: Vec<ClusterPeerEndpoint> = peers_map
            .values()
            .map(|p| ClusterPeerEndpoint {
                node_id: p.node_id.clone(),
                grpc_addr: p.grpc_addr.clone(),
                http_addr: p.http_addr.clone(),
                redwire_addr: p.redwire_addr.clone(),
                is_witness: p.is_witness,
                region_id: failure_domains
                    .domain_value(&p.node_id, "region")
                    .unwrap_or_default()
                    .to_string(),
            })
            .collect();
        drop(failure_domains);
        let mut ranges = Vec::new();
        for range in snapshot.ranges() {
            let coll_name = range.collection().as_str();
            if !filter_collection.is_empty() && coll_name != filter_collection {
                continue;
            }
            let owner_id = node_id_from_identity(range.owner());
            let owner_peer = peers_map.get(&owner_id);
            let ownership = catalog.range(range.collection(), range.range_id());
            let owner_applied_lsn = ownership
                .and_then(|ro| self.promotion_watermark(ro, &owner_id))
                .map(|(_, lsn)| lsn)
                .unwrap_or(0);
            let hot_mirror_replicas: Vec<String> = range
                .hot_mirror_replicas()
                .iter()
                .map(node_id_from_identity)
                .collect();
            let hot_mirror_states: Vec<ClusterTopologyMirror> = hot_mirror_replicas
                .iter()
                .map(|mirror_id| match ownership {
                    Some(ro) => self.mirror_readiness_for_range(
                        ro,
                        mirror_id,
                        owner_applied_lsn,
                        &reachable_peers,
                        &peers_map,
                    ),
                    None => {
                        let peer = peers_map.get(mirror_id);
                        ClusterTopologyMirror {
                            node_id: mirror_id.clone(),
                            grpc_addr: peer.map(|p| p.grpc_addr.clone()).unwrap_or_default(),
                            http_addr: peer.map(|p| p.http_addr.clone()).unwrap_or_default(),
                            redwire_addr: peer.map(|p| p.redwire_addr.clone()).unwrap_or_default(),
                            applied_lsn: 0,
                            lag_ms: self.config.failover_unreachable_ms.max(1),
                            healthy: false,
                        }
                    }
                })
                .collect();
            let slot_start = match range.bounds().lower() {
                RangeBound::Min => 0u32,
                RangeBound::Key(bytes) if bytes.len() >= 2 => {
                    u32::from(u16::from_be_bytes([bytes[0], bytes[1]]))
                }
                _ => 0,
            };
            let slot_end = match range.bounds().upper() {
                RangeBound::Max => u32::from(PRODUCTION_HASH_SLOT_COUNT),
                RangeBound::Key(bytes) if bytes.len() >= 2 => {
                    u32::from(u16::from_be_bytes([bytes[0], bytes[1]]))
                }
                _ => u32::from(PRODUCTION_HASH_SLOT_COUNT),
            };
            let effective_bounds = ownership
                .and_then(RangeOwnership::range_bounds)
                .unwrap_or_else(|| range.bounds());
            let (has_lower_bound, lower_bound) = match effective_bounds.lower() {
                RangeBound::Key(bytes) => (true, bytes.clone()),
                RangeBound::Min | RangeBound::Max => (false, Vec::new()),
            };
            let (has_upper_bound, upper_bound) = match effective_bounds.upper() {
                RangeBound::Key(bytes) => (true, bytes.clone()),
                RangeBound::Min | RangeBound::Max => (false, Vec::new()),
            };
            let logical_partition_id = ownership
                .and_then(RangeOwnership::logical_partition_id)
                .unwrap_or_default()
                .to_string();
            ranges.push(ClusterTopologyRange {
                collection: coll_name.to_string(),
                range_id: range.range_id().value(),
                shard_key_mode: match range.shard_key_mode() {
                    ShardKeyMode::Hash => "hash".to_string(),
                    ShardKeyMode::Ordered => "ordered".to_string(),
                },
                slot_start,
                slot_end,
                owner_id: owner_id.clone(),
                owner_grpc_addr: owner_peer.map(|p| p.grpc_addr.clone()).unwrap_or_default(),
                owner_http_addr: owner_peer.map(|p| p.http_addr.clone()).unwrap_or_default(),
                owner_redwire_addr: owner_peer
                    .map(|p| p.redwire_addr.clone())
                    .unwrap_or_default(),
                hot_mirror_replicas,
                ownership_epoch: range.epoch().value(),
                catalog_version: range.version().value(),
                shard_column: self.shard_column_for(coll_name),
                hot_mirror_states,
                owner_applied_lsn,
                lower_bound,
                upper_bound,
                logical_partition_id,
                has_lower_bound,
                has_upper_bound,
            });
        }
        ClusterTopologyReply {
            cluster_id: self.cluster_id.as_str().to_string(),
            supervisor_term: self.supervisor.current_term(),
            catalog_version: snapshot.version().value(),
            supervisor_leader_id: self.supervisor.leader_id().unwrap_or_default(),
            supervisor_leader_addr: self.supervisor.leader_addr().unwrap_or_default(),
            peers,
            ranges,
        }
    }
    fn build_list_partition_maps(
        &self,
        reply: &ClusterTopologyReply,
    ) -> Vec<reddb_grpc_proto::topology::TopologyListPartitionMap> {
        use crate::cluster::partitioning::{PartitionSpec, DEFAULT_LIST_GROUP};
        use reddb_grpc_proto::topology::TopologyListPartitionMap;

        let mut collections: BTreeSet<String> = reply
            .ranges
            .iter()
            .map(|range| range.collection.clone())
            .collect();
        {
            let shard_cols = self.shard_columns.read();
            for coll in shard_cols.keys() {
                collections.insert(coll.clone());
            }
        }
        let part_cat = self.partition_catalog.read();
        let mut maps = Vec::new();
        for collection in collections {
            let Some(spec) = part_cat.collection_spec(&collection) else {
                continue;
            };
            let list_def = match spec {
                PartitionSpec::List {
                    column,
                    groups,
                    allow_default,
                    ..
                } => Some((column.as_str(), groups, *allow_default)),
                PartitionSpec::Composite { scheme, .. } => scheme.list_level(),
                PartitionSpec::Hash { .. } | PartitionSpec::Range { .. } => None,
            };
            let Some((column, groups, allow_default)) = list_def else {
                continue;
            };
            let mut value_to_partition = HashMap::new();
            for (group, values) in groups {
                for value in values {
                    value_to_partition.insert(value.clone(), group.clone());
                }
            }
            if value_to_partition.is_empty() && !allow_default {
                continue;
            }
            maps.push(TopologyListPartitionMap {
                collection,
                column: column.to_string(),
                value_to_partition,
                default_partition: if allow_default {
                    DEFAULT_LIST_GROUP.to_string()
                } else {
                    String::new()
                },
            });
        }
        maps
    }
    pub(crate) fn publish_topology_snapshot(&self) {
        let reply = self.build_topology_reply_inner("");
        let list_partitions = self.build_list_partition_maps(&reply);
        let inventory_id = self.supervisor.inventory_id().unwrap_or_default();
        let mut next =
            crate::cluster::topology_stream::TopologySnapshotState::from_cluster_topology_reply(
                &reply,
                inventory_id,
                list_partitions,
            );
        {
            let draining = self.draining_peers.read();
            for (node_id, peer) in &mut next.peers {
                peer.draining = draining.contains(node_id);
            }
        }
        if let Some(current) = self.topology_broadcaster.current_snapshot() {
            if next.catalog_version <= current.catalog_version
                && current.cluster_id == next.cluster_id
                && current.inventory_id == next.inventory_id
                && current.supervisor_term == next.supervisor_term
                && current.supervisor_leader_id == next.supervisor_leader_id
                && current.peers == next.peers
                && current.ranges == next.ranges
                && current.list_partitions == next.list_partitions
            {
                return;
            }
        }
        let _ = self.topology_broadcaster.publish_snapshot(next);
    }
    fn topology_local_applied_lsn(&self, projected: &ClusterTopologyRange) -> Option<u64> {
        let collection = CollectionId::new(&projected.collection).ok()?;
        let catalog = self.catalog.read();
        let range = catalog.range(&collection, RangeId::new(projected.range_id))?;
        if range.epoch().value() != projected.ownership_epoch
            || range.version().value() != projected.catalog_version
            || node_id_from_identity(range.owner()) != projected.owner_id
        {
            return None;
        }
        let before = self.collection_read_generation(&projected.collection);
        let (_, lsn) = self.promotion_watermark(range, &self.config.node_id)?;
        self.check_read_generation(&projected.collection, before)
            .ok()?;
        Some(lsn)
    }
    pub fn topology_json(&self, filter_collection: &str) -> crate::json::Value {
        let reply = self.build_topology_reply(filter_collection);
        let draining = self.draining_peers.read().clone();
        let peers_json: Vec<crate::json::Value> = reply
            .peers
            .iter()
            .map(|p| {
                let mut m = crate::json::Map::new();
                m.insert(
                    "node_id".into(),
                    crate::json::Value::String(p.node_id.clone()),
                );
                m.insert(
                    "grpc_addr".into(),
                    crate::json::Value::String(p.grpc_addr.clone()),
                );
                m.insert(
                    "http_addr".into(),
                    crate::json::Value::String(p.http_addr.clone()),
                );
                m.insert(
                    "redwire_addr".into(),
                    crate::json::Value::String(p.redwire_addr.clone()),
                );
                m.insert("is_witness".into(), crate::json::Value::Bool(p.is_witness));
                let state = if draining.contains(&p.node_id) {
                    "draining"
                } else {
                    "active"
                };
                m.insert("state".into(), crate::json::Value::String(state.into()));
                if self.supervisor.inventory_id().is_some() {
                    self.describe_placement(&p.node_id, &mut m);
                } else {
                    let labels = self.failure_domains.read().labels_for(&p.node_id);
                    if !labels.is_empty() {
                        let fd_map = labels
                            .into_iter()
                            .map(|(k, v)| (k, crate::json::Value::String(v)))
                            .collect();
                        m.insert("failure_domains".into(), crate::json::Value::Object(fd_map));
                    }
                }
                crate::json::Value::Object(m)
            })
            .collect();
        let ranges_json: Vec<crate::json::Value> = reply
            .ranges
            .iter()
            .map(|r| {
                let mut m = crate::json::Map::new();
                m.insert(
                    "collection".into(),
                    crate::json::Value::String(r.collection.clone()),
                );
                m.insert(
                    "range_id".into(),
                    crate::json::Value::Integer(r.range_id as i64),
                );
                m.insert(
                    "shard_key_mode".into(),
                    crate::json::Value::String(r.shard_key_mode.clone()),
                );
                m.insert(
                    "shard_column".into(),
                    crate::json::Value::String(r.shard_column.clone()),
                );
                m.insert(
                    "slot_start".into(),
                    crate::json::Value::Integer(r.slot_start as i64),
                );
                m.insert(
                    "slot_end".into(),
                    crate::json::Value::Integer(r.slot_end as i64),
                );
                m.insert(
                    "owner_id".into(),
                    crate::json::Value::String(r.owner_id.clone()),
                );
                m.insert(
                    "owner_grpc_addr".into(),
                    crate::json::Value::String(r.owner_grpc_addr.clone()),
                );
                m.insert(
                    "owner_http_addr".into(),
                    crate::json::Value::String(r.owner_http_addr.clone()),
                );
                m.insert(
                    "owner_redwire_addr".into(),
                    crate::json::Value::String(r.owner_redwire_addr.clone()),
                );
                m.insert(
                    "hot_mirror_replicas".into(),
                    crate::json::Value::Array(
                        r.hot_mirror_replicas
                            .iter()
                            .cloned()
                            .map(crate::json::Value::String)
                            .collect(),
                    ),
                );
                m.insert(
                    "owner_applied_lsn".into(),
                    crate::json::Value::Integer(r.owner_applied_lsn as i64),
                );
                m.insert(
                    "hot_mirror_states".into(),
                    crate::json::Value::Array(
                        r.hot_mirror_states
                            .iter()
                            .map(|ms| {
                                let mut mm = crate::json::Map::new();
                                mm.insert(
                                    "node_id".into(),
                                    crate::json::Value::String(ms.node_id.clone()),
                                );
                                mm.insert(
                                    "grpc_addr".into(),
                                    crate::json::Value::String(ms.grpc_addr.clone()),
                                );
                                mm.insert(
                                    "http_addr".into(),
                                    crate::json::Value::String(ms.http_addr.clone()),
                                );
                                mm.insert(
                                    "redwire_addr".into(),
                                    crate::json::Value::String(ms.redwire_addr.clone()),
                                );
                                mm.insert(
                                    "applied_lsn".into(),
                                    crate::json::Value::Integer(ms.applied_lsn as i64),
                                );
                                mm.insert(
                                    "lag_ms".into(),
                                    crate::json::Value::Integer(ms.lag_ms as i64),
                                );
                                mm.insert("healthy".into(), crate::json::Value::Bool(ms.healthy));
                                crate::json::Value::Object(mm)
                            })
                            .collect(),
                    ),
                );
                m.insert(
                    "ownership_epoch".into(),
                    crate::json::Value::Integer(r.ownership_epoch as i64),
                );
                m.insert(
                    "local_applied_lsn".into(),
                    self.topology_local_applied_lsn(r)
                        .map(|lsn| crate::json::Value::String(lsn.to_string()))
                        .unwrap_or(crate::json::Value::Null),
                );
                m.insert(
                    "catalog_version".into(),
                    crate::json::Value::Integer(r.catalog_version as i64),
                );
                crate::json::Value::Object(m)
            })
            .collect();
        let mut root = crate::json::Map::new();
        root.insert(
            "cluster_id".into(),
            crate::json::Value::String(reply.cluster_id),
        );
        root.insert(
            "node_id".into(),
            crate::json::Value::String(self.config.node_id.clone()),
        );
        root.insert(
            "entity_id_node_tag".into(),
            crate::json::Value::Integer(i64::from(self.effective_entity_id_node_tag())),
        );
        if self.supervisor.inventory_id().is_some() {
            self.describe_membership(&mut root);
        }
        root.insert(
            "slot_count".into(),
            crate::json::Value::Integer(i64::from(PRODUCTION_HASH_SLOT_COUNT)),
        );
        root.insert(
            "supervisor_term".into(),
            crate::json::Value::Integer(reply.supervisor_term as i64),
        );
        root.insert(
            "catalog_version".into(),
            crate::json::Value::Integer(reply.catalog_version as i64),
        );
        root.insert(
            "supervisor_leader_id".into(),
            crate::json::Value::String(reply.supervisor_leader_id),
        );
        root.insert(
            "supervisor_leader_addr".into(),
            crate::json::Value::String(reply.supervisor_leader_addr),
        );
        root.insert(
            "evicted_range_rows_total".into(),
            crate::json::Value::Integer(self.evicted_range_rows_total() as i64),
        );
        root.insert(
            "healed_ranges_total".into(),
            crate::json::Value::Integer(self.healed_ranges_total() as i64),
        );
        root.insert(
            "auto_sealed_archives_total".into(),
            crate::json::Value::Integer(self.auto_sealed_archives_total() as i64),
        );
        root.insert(
            "auto_splits_total".into(),
            crate::json::Value::Integer(self.auto_splits_total() as i64),
        );
        root.insert(
            "auto_merges_total".into(),
            crate::json::Value::Integer(self.auto_merges_total() as i64),
        );
        let proto_summary = self.protocol_state.read().summary();
        let proto_effective = proto_summary.effective_version.map_or(0, |v| v.as_u32());
        root.insert(
            "cluster_protocol_version".into(),
            crate::json::Value::Integer(i64::from(proto_effective)),
        );
        root.insert(
            "active_capabilities".into(),
            crate::json::Value::Array(
                proto_summary
                    .active_capabilities
                    .iter()
                    .map(|cap| crate::json::Value::String(cap.as_str().to_owned()))
                    .collect(),
            ),
        );
        if let Some(proto_json) = serde_json::to_string(&proto_summary)
            .ok()
            .and_then(|s| crate::json::from_str(&s).ok())
        {
            root.insert("protocol".into(), proto_json);
        }
        let archives_json: Vec<crate::json::Value> = self
            .range_archives
            .read()
            .values()
            .filter(|a| filter_collection.is_empty() || a.collection == filter_collection)
            .filter_map(|a| {
                serde_json::to_string(a)
                    .ok()
                    .and_then(|s| crate::json::from_str(&s).ok())
            })
            .collect();
        let tiering_policies_json: Vec<crate::json::Value> = self
            .tiering_policies
            .read()
            .values()
            .filter(|p| filter_collection.is_empty() || p.collection == filter_collection)
            .filter_map(|p| {
                serde_json::to_string(p)
                    .ok()
                    .and_then(|s| crate::json::from_str(&s).ok())
            })
            .collect();
        root.insert("peers".into(), crate::json::Value::Array(peers_json));
        root.insert("ranges".into(), crate::json::Value::Array(ranges_json));
        root.insert("archives".into(), crate::json::Value::Array(archives_json));
        root.insert(
            "tiering_policies".into(),
            crate::json::Value::Array(tiering_policies_json),
        );
        crate::json::Value::Object(root)
    }
    pub fn tiering_policies(&self) -> Vec<WireTieringPolicy> {
        self.sync_from_supervisor_log();
        self.tiering_policies.read().values().cloned().collect()
    }
    pub fn auto_sealed_archives_total(&self) -> u64 {
        self.auto_sealed_archives_total.load(Ordering::Relaxed)
    }
    pub fn auto_splits_total(&self) -> u64 {
        self.auto_splits_total.load(Ordering::Relaxed)
    }
    pub fn auto_merges_total(&self) -> u64 {
        self.auto_merges_total.load(Ordering::Relaxed)
    }
    pub async fn join_member(
        self: &Arc<Self>,
        peer: ClusterPeerInfo,
    ) -> RedDBResult<ClusterTopologyReply> {
        self.join_member_with_options(peer, false).await
    }
    pub async fn join_member_with_options(
        self: &Arc<Self>,
        peer: ClusterPeerInfo,
        auto_rebalance: bool,
    ) -> RedDBResult<ClusterTopologyReply> {
        if let Some(member) = self.admit_member(peer).await? {
            self.prepare_joined_member(&member, auto_rebalance).await?;
        }
        Ok(self.build_topology_reply(""))
    }
    pub(crate) fn join_member_for_http(
        self: &Arc<Self>,
        peer: ClusterPeerInfo,
        auto_rebalance: bool,
    ) -> RedDBResult<&'static str> {
        self.block_on_cluster(async {
            let Some(member) = self.admit_member(peer).await? else {
                return Ok("already_joined");
            };
            if !auto_rebalance || member.is_witness {
                self.prepare_joined_member(&member, false).await?;
                return Ok("not_requested");
            }
            let Some(handle) = self.tokio_handle.get() else {
                tracing::warn!(node = %member.node_id, "join committed without a cluster runtime for rebalance");
                self.prepare_joined_member(&member, false).await?;
                return Ok("not_started");
            };
            let coord = Arc::clone(self);
            handle.spawn(async move {
                if let Err(error) = coord.prepare_joined_member(&member, true).await {
                    tracing::warn!(node = %member.node_id, %error, "rebalance failed after committed join");
                } else {
                    tracing::info!(node = %member.node_id, "rebalance finished after committed join");
                }
            });
            Ok("scheduled")
        })?
    }
    async fn admit_member(
        self: &Arc<Self>,
        peer: ClusterPeerInfo,
    ) -> RedDBResult<Option<ClusterPeerInfo>> {
        if peer.node_id.trim().is_empty() || peer.grpc_addr.trim().is_empty() {
            return Err(RedDBError::InvalidOperation(
                "join_member requires non-empty `node_id` and `grpc_addr`".into(),
            ));
        }
        let normalized_id = peer.node_id.trim().to_string();
        let failure_domains = if peer.failure_domains.is_empty() {
            self.failure_domains.read().labels_for(&normalized_id)
        } else {
            peer.failure_domains
        };
        let normalized = ClusterPeerInfo {
            node_id: normalized_id,
            grpc_addr: normalize_http_url(&peer.grpc_addr),
            http_addr: normalize_http_url(&peer.http_addr),
            redwire_addr: peer.redwire_addr.trim().to_string(),
            is_witness: peer.is_witness,
            failure_domains,
        };
        if self.supervisor.inventory_id().is_some() {
            self.check_inventory_peer(&normalized)
                .map_err(RedDBError::InvalidOperation)?;
            if self.peer_info(&normalized.node_id).is_some() {
                return Ok(None);
            }
            if !self
                .supervisor
                .matches_inventory(&normalized.to_supervisor_peer())
                .await
            {
                return Err(RedDBError::InvalidOperation(
                    "candidate is unavailable or has a different inventory".into(),
                ));
            }
            if !self.supervisor.is_control_leader() || !self.supervisor.has_valid_cluster_lease() {
                return Err(RedDBError::ReadOnly(
                    "managed admission requires a leased leader".into(),
                ));
            }
        }
        let event = ClusterCatalogEvent::JoinMember {
            peer: normalized.clone(),
        };
        let payload = serde_json::to_vec(&event)
            .map_err(|err| RedDBError::Internal(format!("serialize JoinMember: {err}")))?;
        let reply = self
            .supervisor
            .propose_to_leader(DurableControlPlaneKind::OwnershipTransition, payload)
            .await
            .map_err(|err| RedDBError::Internal(format!("propose JoinMember: {err}")))?;
        if !reply.committed {
            return Err(RedDBError::Internal(format!(
                "JoinMember not committed by supervisor quorum: {}",
                reply.error
            )));
        }
        let deadline = Instant::now() + Duration::from_millis(CATALOG_SYNC_WAIT_MS);
        while Instant::now() < deadline {
            self.sync_from_supervisor_log();
            if self.peers.read().contains_key(&normalized.node_id) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
        self.apply_catalog_event(event);
        if self.supervisor.is_control_leader() && self.supervisor.has_valid_cluster_lease() {
            let adv_event = ClusterCatalogEvent::AdvertiseProtocolVersion {
                advertisement:
                    crate::cluster::protocol_version::NodeProtocolAdvertisement::for_current_binary(
                        self.config.node_id.clone(),
                        env!("CARGO_PKG_VERSION"),
                        now_epoch_ms(),
                    ),
            };
            if let Ok(adv_payload) = serde_json::to_vec(&adv_event) {
                let _ = self
                    .supervisor
                    .propose_to_leader(DurableControlPlaneKind::OwnershipTransition, adv_payload)
                    .await;
            }
        }
        Ok(Some(normalized))
    }
    async fn prepare_joined_member(
        self: &Arc<Self>,
        normalized: &ClusterPeerInfo,
        auto_rebalance: bool,
    ) -> RedDBResult<()> {
        if !normalized.is_witness {
            let ddls: Vec<(String, String, String)> = self
                .known_ddl_sqls
                .read()
                .iter()
                .map(|(coll, (sql, shard_col))| (coll.clone(), sql.clone(), shard_col.clone()))
                .collect();
            let timeout = Duration::from_millis(CLUSTER_RPC_TIMEOUT_MS);
            for (coll, sql, shard_col) in ddls {
                let req = ClusterDdlSyncRequest {
                    collection: coll,
                    sql,
                    shard_column: shard_col,
                    origin_node_id: self.config.node_id.clone(),
                };
                let _ = self
                    .supervisor
                    .send_replicate_range_ddl_rpc(&normalized.grpc_addr, req, timeout)
                    .await;
            }
            if auto_rebalance {
                if self.supervisor.inventory_id().is_none() {
                    for range in self.catalog.read().entries() {
                        self.managed.note_displacement(range.collection().as_str());
                    }
                }
                let _ = self.rebalance_cluster_online(None).await?;
            }
        }
        Ok(())
    }
    fn evict_range_if_unowned(
        &self,
        wire: WireRangeOwnership,
        background: Option<&tokio::runtime::Handle>,
    ) -> usize {
        let Ok(runtime) = self.runtime_ref() else {
            return 0;
        };
        let runtime = runtime.clone();
        let catalog = Arc::clone(&self.catalog);
        let local_id = self.local_identity.clone();
        let shard_col = self.shard_column_for(&wire.collection);
        let time_bucket = self.time_bucket_ns_for(&wire.collection);
        let ordered_spec = self.ordered_partition_spec_for(&wire.collection);
        let counter = Arc::clone(&self.evicted_range_rows_total);
        let bg_lock = background.map(|_| Arc::clone(&self.background_eviction_lock));
        let range_lock = self.range_write_lock(&wire.collection, wire.range_id);
        let mirrors = Arc::clone(&self.range_mirrors);
        let evict = move || {
            let _bg_guard = bg_lock.as_ref().map(|lock| lock.lock());
            let Some(_write) = range_lock.try_lock() else {
                tracing::debug!(target: "reddb::cluster", collection = %wire.collection,
                    range_id = wire.range_id, "skipped eviction of busy range");
                return 0;
            };
            if mirrors
                .lock()
                .contains_key(&(wire.collection.clone(), wire.range_id))
            {
                tracing::info!(target: "reddb::cluster", collection = %wire.collection,
                    range_id = wire.range_id, epoch = wire.ownership_epoch,
                    "skipped stale eviction after mirror installation started");
                return 0;
            }
            evict_range_if_unowned_impl(
                &runtime,
                &catalog,
                &local_id,
                &wire,
                &shard_col,
                time_bucket,
                ordered_spec.as_ref(),
                &counter,
            )
        };
        if let Some(handle) = background {
            handle.spawn_blocking(evict);
            0
        } else {
            evict()
        }
    }
    fn evict_range_slot_rows(
        &self,
        collection: &str,
        range_id: u64,
        slot_start: u16,
        slot_end: u16,
    ) -> RedDBResult<usize> {
        let runtime = self.runtime_ref()?;
        self.recovery_wal.lock().forget_range(collection, range_id);
        let shard_col = self.shard_column_for(collection);
        let time_bucket = self.time_bucket_ns_for(collection);
        let ordered_filter: Option<(crate::cluster::partitioning::PartitionSpec, RangeBounds)> =
            self.ordered_partition_spec_for(collection)
                .and_then(|spec| {
                    let coll_id = CollectionId::new(collection).ok()?;
                    let bounds = self
                        .catalog
                        .read()
                        .range(&coll_id, RangeId::new(range_id))?
                        .bounds()
                        .clone();
                    Some((spec, bounds))
                });
        let db = runtime.db();
        let store = db.store();
        let Some(coll) = store.get_collection(collection) else {
            return Ok(0);
        };
        let mut to_delete = Vec::new();
        coll.try_scan_for_each(None, usize::MAX, |entity| {
            let in_range = if let Some((ref pspec, ref bounds)) = ordered_filter {
                Self::encode_entity_partition_routing_key(pspec, entity)
                    .is_some_and(|kb| bounds.contains(&kb))
            } else {
                extract_entity_shard_key_for_collection(entity, &shard_col, time_bucket)
                    .is_some_and(|ent_key| {
                        let slot = hash_shard_key_to_slot(&ent_key).value();
                        slot >= slot_start && slot < slot_end
                    })
            };
            if in_range {
                to_delete.push(entity.id);
            }
            true
        })
        .map_err(|err| RedDBError::Internal(format!("scan reset {collection}: {err}")))?;
        if to_delete.is_empty() {
            return Ok(0);
        }
        let _guard = LocalExecGuard::enter();
        store
            .stage_range_cursor(collection, range_id, None)
            .map_err(|err| RedDBError::Internal(format!("reset {collection} position: {err}")))?;
        store
            .delete_batch(collection, &to_delete)
            .map(|deleted| deleted.len())
            .map_err(|err| RedDBError::Internal(format!("reset {collection} range: {err}")))
    }
    pub fn evict_unowned_ranges(&self) -> usize {
        self.sync_from_supervisor_log();
        let targets: Vec<_> = {
            let catalog = self.catalog.read();
            catalog
                .entries()
                .filter(|r| r.role_of(&self.local_identity) == RangeRole::NoCopy)
                .map(WireRangeOwnership::from_range)
                .collect()
        };
        let mut total = 0usize;
        for wire in targets {
            total += self.evict_range_if_unowned(wire, None);
        }
        total
    }
    pub fn quarantine_local_range_rows(&self, collection: &str, range_id: u64) -> usize {
        self.sync_from_supervisor_log();
        let Ok(coll_id) = CollectionId::new(collection) else {
            return 0;
        };
        let lock = self.range_write_lock(collection, range_id);
        let _write = lock.lock();
        let mirror = self.range_mirror_state(collection, range_id);
        let mut state = mirror.state.lock();
        let bounds = {
            let catalog = self.catalog.read();
            catalog.range(&coll_id, RangeId::new(range_id)).map(|r| {
                let wire = WireRangeOwnership::from_range(r);
                (
                    wire.slot_start,
                    wire.slot_end,
                    r.role_of(&self.local_identity),
                )
            })
        };
        match bounds {
            Some((slot_start, slot_end, role)) => {
                if role == RangeRole::Replica {
                    let Ok(runtime) = self.runtime_ref() else {
                        return 0;
                    };
                    let db = runtime.db();
                    if self
                        .snapshot_installs
                        .begin(
                            db.options().data_path.as_deref(),
                            collection,
                            range_id,
                            slot_end,
                        )
                        .is_err()
                    {
                        return 0;
                    }
                    state.resume_epoch = None;
                    state.snapshot = SnapshotInstall::NeedsReset;
                }
                let removed = self
                    .evict_range_slot_rows(collection, range_id, slot_start, slot_end)
                    .unwrap_or(0);
                tracing::info!(target: "reddb::cluster", %collection, range_id,
                    rows = removed, "quarantined local range rows");
                removed
            }
            None => 0,
        }
    }
    pub async fn stream_range_snapshot_to_peer(
        self: &Arc<Self>,
        collection: &str,
        range_id: u64,
        target_node_id: &str,
        target_grpc_addr: &str,
    ) -> RedDBResult<(u64, u64)> {
        self.sync_from_supervisor_log();
        let coll_id = CollectionId::new(collection)
            .map_err(|e| RedDBError::InvalidOperation(e.to_string()))?;
        let range = {
            let catalog = self.catalog.read();
            catalog
                .range(&coll_id, RangeId::new(range_id))
                .cloned()
                .ok_or_else(|| {
                    RedDBError::InvalidOperation(format!(
                        "range {collection}/{range_id} not found for backfill"
                    ))
                })?
        };
        if range.role_of(&self.local_identity) == RangeRole::NoCopy {
            return Err(RedDBError::InvalidOperation(format!(
                "node `{}` holds no copy of {collection}/{range_id} for backfill",
                self.config.node_id
            )));
        }
        if node_id_from_identity(range.owner()) == target_node_id {
            return Err(RedDBError::InvalidOperation(format!(
                "cannot backfill the current owner of {collection}/{range_id}"
            )));
        }
        self.stream_snapshot(&range, target_node_id, target_grpc_addr, false, None)
            .await
    }
    fn snapshot_rows(
        &self,
        store: &UnifiedStore,
        range: &WireRangeOwnership,
        term: u64,
    ) -> RedDBResult<Vec<ChangeRecord>> {
        let collection = &range.collection;
        let Some(coll) = store.get_collection(collection) else {
            return Ok(Vec::new());
        };
        let version = store.format_version();
        let timestamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64;
        let shard = self.shard_column_for(collection);
        let bucket = self.time_bucket_ns_for(collection);
        let ordered_filter: Option<(crate::cluster::partitioning::PartitionSpec, RangeBounds)> =
            self.ordered_partition_spec_for(collection)
                .and_then(|spec| {
                    let coll_id = CollectionId::new(collection).ok()?;
                    let bounds = self
                        .catalog
                        .read()
                        .range(&coll_id, RangeId::new(range.range_id))?
                        .bounds()
                        .clone();
                    Some((spec, bounds))
                });
        let mut records = Vec::new();
        let mut interned = Vec::new();
        let mut resident_meta_indices = Vec::new();
        coll.try_for_each_projected_record(
            usize::MAX,
            |_| false,
            |_, entity_opt, cold_meta| {
                let Some(entity) = entity_opt else {
                    return true;
                };
                if !crate::storage::SegmentManager::scan_entity_visible(None, &entity) {
                    return true;
                }
                let in_range = if let Some((ref pspec, ref bounds)) = ordered_filter {
                    Self::encode_entity_partition_routing_key(pspec, &entity)
                        .is_some_and(|kb| bounds.contains(&kb))
                } else {
                    extract_entity_shard_key_for_collection(&entity, &shard, bucket).is_some_and(
                        |key| {
                            let slot = hash_shard_key_to_slot(&key).value();
                            (range.slot_start..range.slot_end).contains(&slot)
                        },
                    )
                };
                if !in_range {
                    return true;
                }
                let record_index = records.len();
                let entity_id = entity.id.raw();
                let is_resident = matches!(entity, std::borrow::Cow::Borrowed(_));
                let metadata = if is_resident {
                    resident_meta_indices.push(record_index);
                    None
                } else {
                    cold_meta.map(|m| {
                        crate::replication::cdc::server_json_to_wire_json(
                            crate::application::entity::metadata_to_json(&m),
                        )
                    })
                };
                let (entity_kind, bytes) = match &entity.data {
                    crate::storage::EntityData::TimeSeries(point) if point.series_id.is_some() => {
                        interned.push((record_index, entity.into_owned()));
                        ("timeseries".to_string(), Vec::new())
                    }
                    _ => snapshot_entity(&entity, version),
                };
                records.push(ChangeRecord {
                    term,
                    lsn: record_index as u64 + 1,
                    timestamp,
                    operation: ChangeOperation::Insert,
                    collection: collection.clone(),
                    entity_id,
                    entity_kind,
                    entity_bytes: Some(bytes),
                    metadata,
                    range_id: Some(range.range_id),
                    ownership_epoch: Some(range.ownership_epoch),
                    ..Default::default()
                });
                true
            },
        )
        .map_err(|err| RedDBError::Internal(format!("scan snapshot {collection}: {err}")))?;
        if !interned.is_empty() {
            let mut series_tags = Some(crate::runtime::load_timeseries_series_tags_map(
                store, collection,
            )?);
            for (index, mut entity) in interned {
                inline_mirror_series_tags_cached(store, &mut entity, &mut series_tags)?;
                records[index].entity_bytes =
                    Some(UnifiedStore::serialize_entity(&entity, version));
            }
        }
        for index in resident_meta_indices {
            let id = EntityId::new(records[index].entity_id);
            records[index].metadata = Self::snapshot_metadata(&coll, id)?;
        }
        Ok(records)
    }
    fn scan_snapshot_range(
        &self,
        coll: &crate::storage::SegmentManager,
        range: &WireRangeOwnership,
        mut visit: impl FnMut(&crate::storage::UnifiedEntity),
    ) -> RedDBResult<()> {
        let collection = &range.collection;
        let shard = self.shard_column_for(collection);
        let bucket = self.time_bucket_ns_for(collection);
        let ordered_filter: Option<(crate::cluster::partitioning::PartitionSpec, RangeBounds)> =
            self.ordered_partition_spec_for(collection)
                .and_then(|spec| {
                    let coll_id = CollectionId::new(collection).ok()?;
                    let bounds = self
                        .catalog
                        .read()
                        .range(&coll_id, RangeId::new(range.range_id))?
                        .bounds()
                        .clone();
                    Some((spec, bounds))
                });
        coll.try_scan_for_each(None, usize::MAX, |entity| {
            let in_range = if let Some((ref pspec, ref bounds)) = ordered_filter {
                Self::encode_entity_partition_routing_key(pspec, entity)
                    .is_some_and(|kb| bounds.contains(&kb))
            } else {
                extract_entity_shard_key_for_collection(entity, &shard, bucket).is_some_and(|key| {
                    let slot = hash_shard_key_to_slot(&key).value();
                    (range.slot_start..range.slot_end).contains(&slot)
                })
            };
            if in_range {
                visit(entity);
            }
            true
        })
        .map_err(|err| RedDBError::Internal(format!("scan snapshot {collection}: {err}")))
    }
    fn snapshot_metadata(
        coll: &crate::storage::SegmentManager,
        id: EntityId,
    ) -> RedDBResult<Option<reddb_wire::replication::ChangeRecordJsonValue>> {
        Ok(coll
            .try_get_metadata(id, usize::MAX)
            .map_err(|err| RedDBError::Internal(format!("snapshot metadata: {err}")))?
            .map(|m| {
                crate::replication::cdc::server_json_to_wire_json(
                    crate::application::entity::metadata_to_json(&m),
                )
            }))
    }
    async fn stream_snapshot(
        &self,
        range: &RangeOwnership,
        target_node_id: &str,
        target_grpc_addr: &str,
        filling_vacancy: bool,
        handoff_revision: Option<u64>,
    ) -> RedDBResult<(u64, u64)> {
        let collection = range.collection().as_str();
        let range_id = range.range_id().value();
        let started = Instant::now();
        let timeout = Duration::from_millis(CLUSTER_RPC_TIMEOUT_MS);
        let ddl_opt = self.known_ddl_sqls.read().get(collection).cloned();
        if let Some((sql, shard_col)) = ddl_opt {
            let req = ClusterDdlSyncRequest {
                collection: collection.to_string(),
                sql,
                shard_column: shard_col,
                origin_node_id: self.config.node_id.clone(),
            };
            let _ = self
                .supervisor
                .send_replicate_range_ddl_rpc(target_grpc_addr, req, timeout)
                .await;
        }
        let wire_cur = WireRangeOwnership::from_range(range);
        let owner_id = wire_cur.owner_id.clone();
        let runtime = self.runtime_ref()?;
        let term = self.supervisor.current_term().max(1);
        let cur_epoch = range.epoch().value();
        if handoff_revision.is_none()
            && range.owner() == &self.local_identity
            && range.role_of(&node_identity_for_id(target_node_id)) == RangeRole::Replica
            && self.supervisor.has_valid_cluster_lease()
        {
            if let Some((sent, lsn)) = self.try_range_position(range, target_grpc_addr, term).await
            {
                tracing::info!(target: "reddb::cluster", %collection, range_id, target_node_id,
                    lsn, sent, "mirror resumed from its durable position");
                return Ok((sent, lsn));
            }
        }
        if filling_vacancy
            && range.owner() == &self.local_identity
            && self.supervisor.has_valid_cluster_lease()
        {
            let check = || self.range_hashes(range, &wire_cur, false);
            let prepared = if tokio::runtime::Handle::try_current()
                .is_ok_and(|rt| rt.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread)
            {
                tokio::task::block_in_place(check)
            } else {
                check()
            };
            if let Some((lsn, hashes)) = prepared {
                let base = wal_recovery::WalBase::Verified(range, hashes);
                if lsn > 0 {
                    if let Some(sent) = self
                        .try_range_wal(&wire_cur, target_grpc_addr, term, lsn, base)
                        .await
                    {
                        tracing::info!(target: "reddb::cluster", %collection, range_id, target_node_id,
                            lsn, sent, "mirror resumed from verified range hashes");
                        return Ok((sent, lsn));
                    }
                }
            }
        }
        let range_lock = self.range_write_lock(collection, range_id);
        let capture = || {
            let waiting = Instant::now();
            let write_state = range_lock.lock();
            if let Some(revision) = handoff_revision {
                if write_state.handoff_revision()? != revision {
                    return Err(RedDBError::InvalidOperation(
                        "range changed during handoff".into(),
                    ));
                }
            }
            if self
                .catalog
                .read()
                .range(range.collection(), range.range_id())
                != Some(range)
            {
                return Err(RedDBError::InvalidOperation(format!(
                    "placement changed before backfill of {collection}/{range_id}"
                )));
            }
            let mirror = self.range_mirror_state(collection, range_id);
            let state = mirror.state.lock();
            if !matches!(state.snapshot, SnapshotInstall::Idle)
                || self.range_install_incomplete(collection, range_id)
            {
                return Err(RedDBError::InvalidOperation(format!(
                    "snapshot incomplete for {collection}/{range_id}"
                )));
            }
            let snap_lsn = self.local_range_applied_lsn(collection, range_id);
            let lock_ms = waiting.elapsed().as_millis() as u64;
            let records = self.snapshot_rows(&runtime.db().store(), &wire_cur, term)?;
            Ok((snap_lsn, records, lock_ms))
        };
        let (snapshot_lsn, snapshot_records, lock_ms) = if tokio::runtime::Handle::try_current()
            .is_ok_and(|rt| rt.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread)
        {
            tokio::task::block_in_place(capture)?
        } else {
            capture()?
        };
        let total_sent = snapshot_records.len() as u64;
        let capture_ms = started.elapsed().as_millis() as u64;
        if range.owner() == &self.local_identity
            && (filling_vacancy
                || range.role_of(&node_identity_for_id(target_node_id)) == RangeRole::Replica)
            && snapshot_lsn > 0
            && self.supervisor.has_valid_cluster_lease()
        {
            if let Some(sent) = self
                .try_range_wal(
                    &wire_cur,
                    target_grpc_addr,
                    term,
                    snapshot_lsn,
                    wal_recovery::WalBase::Rows(&snapshot_records),
                )
                .await
            {
                tracing::info!(target: "reddb::cluster", %collection, range_id, target_node_id,
                    snapshot_lsn, sent, total_sent, lock_ms, capture_ms, wal_ms = started.elapsed().as_millis() as u64 - capture_ms,
                    "mirror resumed from logical WAL");
                return Ok((sent, snapshot_lsn));
            }
        }
        let batches = snapshot_batches::stream(
            snapshot_records,
            ClusterRangeBatchRequest {
                collection: collection.to_string(),
                range_id,
                term,
                ownership_epoch: cur_epoch,
                owner_id,
                snapshot_watermark_lsn: snapshot_lsn,
                ..Default::default()
            },
            crate::transport::grpc_max_message_bytes(),
        )?;
        for (idx, req) in batches.enumerate() {
            let req = req?;
            let is_final = req.snapshot_final;
            let chunk_bytes = snapshot_batch_payload_bytes(&req);
            if chunk_bytes > 0 {
                self.snapshot_send_limiter.acquire(chunk_bytes).await;
            }
            let reply = self
                .supervisor
                .send_replicate_range_batch_rpc(target_grpc_addr, req, SNAPSHOT_CHUNK_TIMEOUT)
                .await
                .map_err(|err| {
                    RedDBError::Internal(format!(
                        "backfill {collection}/{range_id} chunk {idx} to {target_node_id}: {err}"
                    ))
                })?;
            if !reply.accepted || (is_final && reply.range_applied_lsn < snapshot_lsn) {
                return Err(RedDBError::Internal(format!(
                    "backfill {collection}/{range_id} on {target_node_id}: expected LSN {snapshot_lsn}, got {} ({})",
                    reply.range_applied_lsn, reply.error
                )));
            }
        }
        Ok((total_sent, snapshot_lsn))
    }
    pub async fn handle_backfill_range(
        self: &Arc<Self>,
        req: ClusterBackfillRangeRequest,
    ) -> ClusterBackfillRangeReply {
        let replace = !req.replace_mirror_id.is_empty()
            || (req.expected_catalog_version != 0 && req.target_grpc_addr.is_empty());
        let result = if replace {
            self.replace_hot_mirror(&req).await
        } else {
            self.stream_range_snapshot_to_peer(
                &req.collection,
                req.range_id,
                &req.target_node_id,
                &req.target_grpc_addr,
            )
            .await
        };
        match result {
            Ok((records_sent, snapshot_lsn)) => ClusterBackfillRangeReply {
                ok: true,
                records_sent,
                snapshot_lsn,
                error: String::new(),
                mirror_replaced: replace,
            },
            Err(err) => ClusterBackfillRangeReply {
                error: err.to_string(),
                ..Default::default()
            },
        }
    }
    async fn backfill_range_from_source(
        self: &Arc<Self>,
        expected: &RangeOwnership,
        target_node_id: &str,
        fill_version: Option<u64>,
        handoff_revision: Option<u64>,
    ) -> RedDBResult<(u64, u64)> {
        let collection = expected.collection().as_str();
        let range_id = expected.range_id().value();
        let source_node_id = node_id_from_identity(expected.owner());
        let target_peer = self.peer_info(target_node_id).ok_or_else(|| {
            RedDBError::InvalidOperation(format!("unknown backfill target `{target_node_id}`"))
        })?;
        struct Backfill<'a> {
            active: &'a Mutex<BTreeSet<(String, String, u64)>>,
            key: (String, String, u64),
        }
        impl Drop for Backfill<'_> {
            fn drop(&mut self) {
                self.active.lock().remove(&self.key);
            }
        }
        let placement = self.placement_proposal.lock().await;
        self.sync_from_supervisor_log();
        if self
            .catalog
            .read()
            .range(expected.collection(), expected.range_id())
            != Some(expected)
        {
            return Err(RedDBError::InvalidOperation(format!(
                "placement changed before backfill of {collection}/{range_id}"
            )));
        }
        let key = (target_node_id.to_owned(), collection.to_owned(), range_id);
        if !self.active_backfills.lock().insert(key.clone()) {
            return Err(RedDBError::InvalidOperation(format!(
                "backfill already active for {collection}/{range_id} on {target_node_id}"
            )));
        }
        let _guard = Backfill {
            active: &self.active_backfills,
            key,
        };
        drop(placement);
        let req = ClusterBackfillRangeRequest {
            collection: collection.to_string(),
            range_id,
            target_node_id: target_node_id.to_string(),
            target_grpc_addr: if fill_version.is_some() {
                String::new()
            } else {
                target_peer.grpc_addr
            },
            expected_catalog_version: fill_version.unwrap_or_default(),
            ..Default::default()
        };
        if source_node_id == self.config.node_id {
            if fill_version.is_some() {
                return self.replace_hot_mirror(&req).await;
            }
            if handoff_revision.is_some() {
                return self
                    .stream_snapshot(
                        expected,
                        target_node_id,
                        &req.target_grpc_addr,
                        false,
                        handoff_revision,
                    )
                    .await;
            }
            return self
                .stream_range_snapshot_to_peer(
                    collection,
                    range_id,
                    target_node_id,
                    &req.target_grpc_addr,
                )
                .await;
        }
        let source_peer = self.peer_info(&source_node_id).ok_or_else(|| {
            RedDBError::InvalidOperation(format!("unknown backfill source `{source_node_id}`"))
        })?;
        let reply = self
            .supervisor
            .send_backfill_range_rpc(
                &source_peer.grpc_addr,
                req,
                if self.paged_proof(collection) {
                    BACKFILL_TIMEOUT * 3
                } else {
                    BACKFILL_TIMEOUT
                },
            )
            .await
            .map_err(|err| {
                RedDBError::Internal(format!(
                    "remote BackfillRange {collection}/{range_id} from {source_node_id} -> {target_node_id}: {err}"
                ))
            })?;
        if !reply.ok || (fill_version.is_some() && !reply.mirror_replaced) {
            return Err(RedDBError::Internal(format!(
                "remote BackfillRange {collection}/{range_id} failed: {}",
                reply.error
            )));
        }
        Ok((reply.records_sent, reply.snapshot_lsn))
    }
    fn restart_probe_ready(&self, range: &RangeOwnership, replica: &str) -> bool {
        let collection = range.collection().as_str();
        let id = range.range_id().value();
        if replica != self.config.node_id || !self.range_install_incomplete(collection, id) {
            return false;
        }
        let key = (collection.to_owned(), id);
        let Some(mirror) = self.range_mirrors.lock().get(&key).cloned() else {
            return false;
        };
        let Some(state) = mirror.state.try_lock() else {
            return false;
        };
        state.resume_epoch == Some(range.epoch().value())
            && state.pending.is_empty()
            && matches!(state.snapshot, SnapshotInstall::Idle)
    }
    pub async fn reconcile_cluster_health(self: &Arc<Self>) {
        if !self.supervisor.is_control_leader() || self.supervisor.is_stopped() {
            return;
        }
        let min_boot_ms = self.config.repair_after_ms().max(250);
        let elapsed_ms = self.booted_at.elapsed().as_millis() as u64;
        if elapsed_ms < min_boot_ms {
            return;
        }
        if self
            .reconcile_in_progress
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return;
        }
        struct ResetFlag<'a>(&'a AtomicBool);
        impl Drop for ResetFlag<'_> {
            fn drop(&mut self) {
                self.0.store(false, Ordering::Release);
            }
        }
        let _guard = ResetFlag(&self.reconcile_in_progress);
        self.sync_from_supervisor_log();
        self.check_regional_strict_write_capacity();
        self.refresh_peer_observations_if_due(Duration::from_secs(2));
        let live_remote = self
            .supervisor
            .recently_seen_peers(Duration::from_millis(self.config.failover_unreachable_ms));
        let draining = self.draining_peers.read().clone();
        let disk_pressured = self.disk_pressured_peers();
        let all_data_peers: Vec<ClusterPeerInfo> = self
            .peers
            .read()
            .values()
            .filter(|p| !p.is_witness)
            .cloned()
            .collect();
        let live_data_ids: Vec<String> = all_data_peers
            .iter()
            .filter(|p| p.node_id == self.config.node_id || live_remote.contains(&p.node_id))
            .map(|p| p.node_id.clone())
            .collect();
        let live_set: BTreeSet<String> = live_data_ids.iter().cloned().collect();
        let all_present = live_data_ids.len() == all_data_peers.len();
        if !all_present {
            self.managed.reset_stability();
        }
        if !self.repair_slots.start_pass(elapsed_ms, &live_set) || live_data_ids.len() < 2 {
            return;
        }
        if !disk_pressured.is_empty() && self.shed_disk_pressured_owners(&live_set).await > 0 {
            self.managed.reset_stability();
            return;
        }
        let peer_wms = self.supervisor.peer_range_watermarks();
        let local_wms = self.range_watermarks.read().clone();
        let ranges: Vec<RangeOwnership> = self.catalog.read().entries().cloned().collect();
        if ranges.is_empty() {
            if self.supervisor.inventory_id().is_some() {
                self.reconcile_membership(&live_set).await;
            }
            return;
        }
        let mut replica_load: BTreeMap<String, usize> = BTreeMap::new();
        for id in &live_data_ids {
            replica_load.insert(id.clone(), 0);
        }
        for r in &ranges {
            let owner_id = node_id_from_identity(r.owner());
            if let Some(c) = replica_load.get_mut(&owner_id) {
                *c += 1;
            }
            for rep in r.hot_mirror_replicas() {
                let rep_id = node_id_from_identity(rep);
                if let Some(c) = replica_load.get_mut(&rep_id) {
                    *c += 1;
                }
            }
        }
        #[derive(Clone)]
        enum Repair {
            Add(Vec<NodeIdentity>),
            CatchUp {
                owner_lsn: u64,
                reported: Option<u64>,
                not_before: Instant,
            },
        }
        const MAX_REPAIRS_PER_PASS: usize = 16;
        let cursor = self.repair_cursor.swap(0, Ordering::Relaxed) as usize;
        let mut repairs = Vec::new();
        let mut observed = 0;
        let term = self.supervisor.current_term();
        for (index, range) in repair_order(ranges, &live_set, cursor) {
            let full = repairs.len() >= MAX_REPAIRS_PER_PASS;
            if full {
                if observed == 0 {
                    self.repair_cursor.store(index as u64, Ordering::Relaxed);
                }
                if observed == MAX_REPAIRS_PER_PASS {
                    break;
                }
                observed += 1;
            }
            if !self.supervisor.is_control_leader() {
                break;
            }
            let coll_name = range.collection().as_str().to_string();
            let rid = range.range_id().value();
            let owner_id = node_id_from_identity(range.owner());
            if !live_set.contains(&owner_id) {
                continue;
            }
            let owner_lsn = if owner_id == self.config.node_id {
                local_wms
                    .get(&(coll_name.clone(), rid))
                    .map(|&(_, lsn, _)| lsn)
                    .unwrap_or(0)
            } else {
                peer_wms
                    .get(&(owner_id.clone(), coll_name.clone(), rid))
                    .map(|&(_, lsn)| lsn)
                    .unwrap_or(0)
            };
            let target_rf = range
                .placement()
                .replication_factor()
                .max(1)
                .min(live_data_ids.len());
            let desired_mirrors = target_rf.saturating_sub(1);
            let live_mirrors: Vec<NodeIdentity> = range
                .hot_mirror_replicas()
                .iter()
                .filter(|rep| live_set.contains(&node_id_from_identity(rep)))
                .cloned()
                .collect();
            if live_mirrors.len() < desired_mirrors {
                if full {
                    continue;
                }
                let mut current_holders: BTreeSet<String> = BTreeSet::new();
                current_holders.insert(owner_id.clone());
                for rep in &live_mirrors {
                    current_holders.insert(node_id_from_identity(rep));
                }
                let spread_key = self
                    .config
                    .spread_key
                    .as_ref()
                    .map(crate::cluster::failure_domain::SpreadLevel::as_key);
                let domains = self.failure_domains.read();
                let candidate = live_data_ids
                    .iter()
                    .filter(|id| {
                        !draining.contains(*id)
                            && !disk_pressured.contains(*id)
                            && !current_holders.contains(*id)
                    })
                    .filter(|id| match spread_key {
                        Some(key) => {
                            domains.domain_value(id, key).is_some()
                                && !current_holders
                                    .iter()
                                    .any(|holder| domains.shares_spread_domain(holder, id, key))
                        }
                        None => true,
                    })
                    .min_by_key(|id| {
                        (
                            domains.occupied(id, current_holders.iter().map(String::as_str)),
                            replica_load.get(*id).copied().unwrap_or(0),
                            id.as_str(),
                        )
                    })
                    .cloned();
                if let Some(candidate) = candidate {
                    *replica_load.entry(candidate.clone()).or_insert(0) += 1;
                    repairs.push((
                        (candidate, coll_name, rid),
                        range,
                        Repair::Add(live_mirrors),
                    ));
                    continue;
                }
            }
            if owner_lsn == 0 && self.promotion_watermark(&range, &owner_id).is_none() {
                continue;
            }
            let now = Instant::now();
            for rep in &live_mirrors {
                let rep_id = node_id_from_identity(rep);
                if disk_pressured.contains(&rep_id) {
                    continue;
                }
                let reported = if rep_id == self.config.node_id {
                    self.promotion_watermark(&range, &rep_id)
                        .map(|(_, lsn)| lsn)
                } else {
                    peer_wms
                        .get(&(rep_id.clone(), coll_name.clone(), rid))
                        .map(|&(_, lsn)| lsn)
                };
                let rep_lsn = reported.unwrap_or(0);
                let lag_key = (rep_id.clone(), coll_name.clone(), rid);
                if reported.is_some_and(|lsn| lsn >= owner_lsn) {
                    self.lag_first_seen.lock().remove(&lag_key);
                    continue;
                }
                let grace = if reported.is_none() && self.restart_probe_ready(&range, &rep_id) {
                    Duration::ZERO
                } else {
                    active_mirror_stall_grace(rep_lsn, self.config.repair_after_ms())
                };
                let not_before = {
                    let mut lag = self.lag_first_seen.lock();
                    let (since, last) = lag.entry(lag_key.clone()).or_insert((now, rep_lsn));
                    if rep_lsn > *last {
                        *since = now;
                        *last = rep_lsn;
                    }
                    let Some(deadline) = since.checked_add(grace) else {
                        continue;
                    };
                    deadline
                };
                if !full && (reported.is_none() || now >= not_before) {
                    repairs.push((
                        lag_key,
                        range,
                        Repair::CatchUp {
                            owner_lsn,
                            reported,
                            not_before,
                        },
                    ));
                    break;
                }
            }
        }
        let repairs_this_pass = repairs.len();
        let replacement_members = if !all_present && self.supervisor.inventory_id().is_none() {
            all_data_peers.len()
        } else {
            0
        };
        let catalog_writer = tokio::sync::Mutex::new(());
        let transfer = |(key, range, repair): ((String, String, u64), RangeOwnership, Repair)| {
            let writer = &catalog_writer;
            async move {
                let (replica, collection, rid) = &key;
                let valid = || {
                    self.supervisor.is_control_leader()
                        && self.supervisor.current_term() == term
                        && !self.supervisor.is_stopped()
                        && self
                            .catalog
                            .read()
                            .range(range.collection(), range.range_id())
                            == Some(&range)
                };
                if let Repair::CatchUp {
                    reported,
                    not_before,
                    ..
                } = &repair
                {
                    if let Some(delay) = not_before.checked_duration_since(Instant::now()) {
                        tokio::time::sleep(delay).await;
                    }
                    let current = self
                        .promotion_watermark(&range, replica)
                        .map(|(_, lsn)| lsn);
                    if current != *reported {
                        self.lag_first_seen.lock().remove(&key);
                        return;
                    }
                }
                if !valid() || self.active_backfills.lock().contains(&key) {
                    return;
                }
                let owner = node_id_from_identity(range.owner());
                let start = Instant::now();
                let fill_version = (matches!(&repair, Repair::Add(_))
                    && range.compressed_archive_replicas().is_empty()
                    && range.hot_mirror_replicas().len() + 1
                        < range.placement().replication_factor())
                .then(|| range.version().value());
                let result = self
                    .backfill_range_from_source(&range, replica, fill_version, None)
                    .await;
                self.lag_first_seen.lock().remove(&key);
                if let Err(error) = result {
                    tracing::warn!(
                        target: "reddb::cluster", %collection, range_id = *rid, %owner,
                        %replica, %error, "self-healing backfill failed"
                    );
                    return;
                }
                let copy_ms = start.elapsed().as_millis() as u64;
                match repair {
                    Repair::Add(_) if fill_version.is_some() => {
                        self.sync_from_supervisor_log();
                        tracing::info!(
                            target: "reddb::cluster", %collection, range_id = *rid, %owner,
                            added_replica = %replica, copy_ms, "self-healing restored hot-mirror replica"
                        );
                    }
                    Repair::Add(mut mirrors) => {
                        let _guard = writer.lock().await;
                        if !valid() {
                            return;
                        }
                        mirrors.push(node_identity_for_id(replica));
                        let event = ClusterCatalogEvent::UpdateRange {
                            range: WireRangeOwnership::from_range(&range.update_replicas(mirrors)),
                        };
                        let Ok(payload) = serde_json::to_vec(&event) else {
                            return;
                        };
                        let reply = self
                            .supervisor
                            .propose_to_leader(
                                DurableControlPlaneKind::OwnershipTransition,
                                payload,
                            )
                            .await;
                        if !matches!(reply, Ok(ref r) if r.committed) {
                            tracing::warn!(
                                target: "reddb::cluster", %collection, range_id = *rid,
                                added_replica = %replica, ?reply, "self-healing UpdateRange proposal failed"
                            );
                            return;
                        }
                        self.sync_from_supervisor_log();
                        if replacement_members > range.placement().replication_factor() {
                            self.managed.note_displacement(collection);
                        }
                        tracing::info!(
                            target: "reddb::cluster", %collection, range_id = *rid, %owner,
                            added_replica = %replica, copy_ms, "self-healing restored hot-mirror replica"
                        );
                    }
                    Repair::CatchUp {
                        owner_lsn,
                        reported,
                        ..
                    } => {
                        tracing::info!(
                            target: "reddb::cluster", %collection, range_id = *rid, %owner,
                            %replica, owner_lsn, replica_lsn = reported.unwrap_or(0), copy_ms,
                            "self-healing caught up lagging hot-mirror replica"
                        );
                    }
                }
                self.healed_ranges_total.fetch_add(1, Ordering::Relaxed);
            }
        };
        self.repair_slots
            .run(
                repairs,
                all_present && live_data_ids.len() >= 3,
                |(key, range, _)| self.blocks_live_wal(key) || self.blocks_batch(range),
                transfer,
            )
            .await;
        if repairs_this_pass == 0 && self.supervisor.is_control_leader() {
            if self.supervisor.inventory_id().is_some() {
                self.reconcile_membership(&live_set).await;
            } else if all_present && self.supervisor.current_term() == term {
                self.reconcile_return(&live_data_ids, term).await;
            }
            self.reconcile_tiering_and_auto_split(&live_set, &local_wms, &peer_wms)
                .await;
        }
    }
    fn local_range_live_row_count(
        &self,
        collection: &str,
        slot_start: u16,
        slot_end: u16,
    ) -> Option<u64> {
        let rt = self.runtime_ref().ok()?;
        let db = rt.db();
        let store = db.store();
        let coll = store.get_collection(collection)?;
        let shard_col = self.shard_column_for(collection);
        let time_bucket = self.time_bucket_ns_for(collection);
        let mut count = 0u64;
        coll.try_scan_for_each(None, usize::MAX, |entity| {
            if entity.xmax == 0 {
                if let Some(ent_key) =
                    extract_entity_shard_key_for_collection(entity, &shard_col, time_bucket)
                {
                    let slot = hash_shard_key_to_slot(&ent_key).value();
                    if slot >= slot_start && slot < slot_end {
                        count += 1;
                    }
                }
            }
            true
        })
        .ok()?;
        Some(count)
    }
    async fn reconcile_tiering_and_auto_split(
        self: &Arc<Self>,
        live_set: &BTreeSet<String>,
        local_wms: &HashMap<(String, u64), (u64, u64, u64)>,
        peer_wms: &HashMap<(String, String, u64), (u64, u64)>,
    ) {
        let policies: Vec<WireTieringPolicy> = self
            .tiering_policies
            .read()
            .values()
            .filter(|p| p.enabled)
            .cloned()
            .collect();
        if policies.is_empty() {
            return;
        }
        'split_policies: for policy in &policies {
            if policy.auto_split_rows == 0 {
                continue;
            }
            let Ok(coll_id) = CollectionId::new(&policy.collection) else {
                continue;
            };
            let mut candidates: Vec<RangeOwnership> =
                self.catalog.read().ranges_for(&coll_id).cloned().collect();
            candidates.sort_unstable_by_key(|r| r.range_id().value());
            for range in candidates {
                if !self.supervisor.is_control_leader() {
                    break 'split_policies;
                }
                let owner_id = node_id_from_identity(range.owner());
                if !live_set.contains(&owner_id) {
                    continue;
                }
                let wire = WireRangeOwnership::from_range(&range);
                if wire.slot_end.saturating_sub(wire.slot_start) < 2 {
                    continue;
                }
                let rid = wire.range_id;
                let owner_lsn = if owner_id == self.config.node_id {
                    local_wms
                        .get(&(policy.collection.clone(), rid))
                        .map(|&(_, lsn, _)| lsn)
                        .unwrap_or(0)
                } else {
                    peer_wms
                        .get(&(owner_id.clone(), policy.collection.clone(), rid))
                        .map(|&(_, lsn)| lsn)
                        .unwrap_or(0)
                };
                let row_count = if range.role_of(&self.local_identity) != RangeRole::NoCopy {
                    self.local_range_live_row_count(
                        &policy.collection,
                        wire.slot_start,
                        wire.slot_end,
                    )
                    .unwrap_or(0)
                } else if owner_lsn >= policy.auto_split_rows {
                    self.fetch_authoritative_range_archive(&policy.collection, rid)
                        .await
                        .map(|e| e.records_count)
                        .unwrap_or(0)
                } else {
                    0
                };
                if row_count < policy.auto_split_rows {
                    continue;
                }
                match self.split_range_online(&policy.collection, rid, None).await {
                    Ok((_retained, moved)) => {
                        self.auto_splits_total.fetch_add(1, Ordering::Relaxed);
                        tracing::info!(
                            target: "reddb::cluster",
                            collection = %policy.collection,
                            parent_range_id = rid,
                            new_range_id = moved.range_id,
                            row_count,
                            threshold = policy.auto_split_rows,
                            owner = %owner_id,
                            "tiering policy auto-split hot range"
                        );
                        break 'split_policies;
                    }
                    Err(err) => {
                        tracing::warn!(
                            target: "reddb::cluster",
                            collection = %policy.collection,
                            range_id = rid,
                            error = %err,
                            "tiering policy auto-split failed"
                        );
                    }
                }
            }
        }
        let now_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64;
        'seal_policies: for policy in &policies {
            if policy.seal_interval_ms == 0 {
                continue;
            }
            let needed_nodes = usize::from(policy.data_shards) + usize::from(policy.parity_shards);
            if needed_nodes == 0 || live_set.len() < needed_nodes {
                continue;
            }
            let Ok(coll_id) = CollectionId::new(&policy.collection) else {
                continue;
            };
            let existing_archives: Vec<WireRangeArchiveManifest> = self
                .range_archives
                .read()
                .values()
                .filter(|a| a.collection == policy.collection)
                .cloned()
                .collect();
            let mut latest_by_range: HashMap<u64, WireRangeArchiveManifest> = HashMap::new();
            for arch in existing_archives {
                latest_by_range
                    .entry(arch.range_id)
                    .and_modify(|cur| {
                        if (arch.created_at_ms, arch.watermark_lsn)
                            > (cur.created_at_ms, cur.watermark_lsn)
                        {
                            *cur = arch.clone();
                        }
                    })
                    .or_insert(arch);
            }
            let mut ranges: Vec<RangeOwnership> =
                self.catalog.read().ranges_for(&coll_id).cloned().collect();
            ranges.sort_by_key(|r| {
                let rid = r.range_id().value();
                (
                    latest_by_range
                        .get(&rid)
                        .map(|a| a.created_at_ms)
                        .unwrap_or(0),
                    rid,
                )
            });
            for range in ranges {
                if !self.supervisor.is_control_leader() {
                    break 'seal_policies;
                }
                let owner_id = node_id_from_identity(range.owner());
                if !live_set.contains(&owner_id) {
                    continue;
                }
                let wire = WireRangeOwnership::from_range(&range);
                let rid = wire.range_id;
                let owner_lsn = if owner_id == self.config.node_id {
                    local_wms
                        .get(&(policy.collection.clone(), rid))
                        .map(|&(_, lsn, _)| lsn)
                        .unwrap_or(0)
                } else {
                    peer_wms
                        .get(&(owner_id.clone(), policy.collection.clone(), rid))
                        .map(|&(_, lsn)| lsn)
                        .unwrap_or(0)
                };
                let local_rows = if range.role_of(&self.local_identity) != RangeRole::NoCopy {
                    self.local_range_live_row_count(
                        &policy.collection,
                        wire.slot_start,
                        wire.slot_end,
                    )
                } else {
                    None
                };
                if let Some(latest) = latest_by_range.get(&rid) {
                    if now_ms.saturating_sub(latest.created_at_ms) < policy.seal_interval_ms {
                        continue;
                    }
                    let changed = owner_lsn > latest.watermark_lsn
                        || local_rows.is_some_and(|cnt| cnt != latest.records_count)
                        || (range.epoch().value() > latest.ownership_epoch && owner_lsn > 0);
                    if !changed {
                        continue;
                    }
                }
                let estimated_rows = local_rows.unwrap_or(owner_lsn);
                if estimated_rows < policy.min_rows {
                    continue;
                }
                let seq = self.auto_seal_seq.fetch_add(1, Ordering::Relaxed) + 1;
                let safe_coll: String = policy
                    .collection
                    .chars()
                    .map(|c| {
                        if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
                            c
                        } else {
                            '_'
                        }
                    })
                    .collect();
                let archive_id = format!("auto-{safe_coll}-r{rid}-{now_ms}-{seq}");
                match self
                    .seal_range_to_erasure_archive(
                        &policy.collection,
                        rid,
                        policy.data_shards,
                        policy.parity_shards,
                        Some(archive_id),
                    )
                    .await
                {
                    Ok(manifest) => {
                        self.auto_sealed_archives_total
                            .fetch_add(1, Ordering::Relaxed);
                        if policy.retain_archives_max > 0 {
                            let mut same_range: Vec<WireRangeArchiveManifest> = self
                                .range_archives
                                .read()
                                .values()
                                .filter(|a| a.collection == policy.collection && a.range_id == rid)
                                .cloned()
                                .collect();
                            same_range.sort_unstable_by(|a, b| {
                                (a.created_at_ms, a.watermark_lsn, a.archive_id.as_str()).cmp(&(
                                    b.created_at_ms,
                                    b.watermark_lsn,
                                    b.archive_id.as_str(),
                                ))
                            });
                            let excess = same_range
                                .len()
                                .saturating_sub(policy.retain_archives_max as usize);
                            for old in same_range.into_iter().take(excess) {
                                let _ = self.delete_erasure_archive(&old.archive_id).await;
                            }
                        }
                        tracing::info!(
                            target: "reddb::cluster",
                            collection = %policy.collection,
                            range_id = rid,
                            archive_id = %manifest.archive_id,
                            records = manifest.records_count,
                            erasure_bytes = manifest.total_erasure_bytes,
                            "tiering policy auto-sealed cold-tier erasure archive"
                        );
                        break 'seal_policies;
                    }
                    Err(err) => {
                        tracing::warn!(
                            target: "reddb::cluster",
                            collection = %policy.collection,
                            range_id = rid,
                            error = %err,
                            "tiering policy auto-seal failed"
                        );
                    }
                }
            }
        }
    }
    pub fn join_member_blocking(
        self: &Arc<Self>,
        peer: ClusterPeerInfo,
    ) -> RedDBResult<ClusterTopologyReply> {
        self.block_on_cluster(self.join_member(peer))?
    }
    pub fn join_member_with_options_blocking(
        self: &Arc<Self>,
        peer: ClusterPeerInfo,
        auto_rebalance: bool,
    ) -> RedDBResult<ClusterTopologyReply> {
        self.block_on_cluster(self.join_member_with_options(peer, auto_rebalance))?
    }
    fn notify_install_progress(&self) {
        let (lock, cv) = &*self.install_progress;
        if let Ok(mut seq) = lock.lock() {
            *seq = seq.wrapping_add(1);
            cv.notify_all();
        }
    }
    fn finish_snapshot_install(
        &self,
        path: Option<&std::path::Path>,
        collection: &str,
        range_id: u64,
        slot_end: u16,
    ) -> Result<(), String> {
        self.snapshot_installs
            .finish(path, collection, range_id, slot_end)?;
        self.invalidate_bloom_range(collection, range_id);
        self.notify_install_progress();
        Ok(())
    }
    fn owned_range_cuts_now(&self, coll_id: &CollectionId) -> Vec<LegRangeCut> {
        let mut cuts: Vec<LegRangeCut> = self
            .catalog
            .read()
            .ranges_for(coll_id)
            .filter(|r| r.owner() == &self.local_identity)
            .map(LegRangeCut::from_range)
            .collect();
        cuts.sort_unstable();
        cuts
    }
    fn local_install_pending_error(&self, collection: &str, waited: Duration) -> RedDBError {
        let generation = self.collection_read_generation(collection);
        let pending_ranges: Vec<(u64, &'static str)> = CollectionId::new(collection)
            .ok()
            .map(|coll_id| {
                let catalog = self.catalog.read();
                let mut items: Vec<(u64, &'static str)> = catalog
                    .ranges_for(&coll_id)
                    .filter(|r| self.range_install_incomplete(collection, r.range_id().value()))
                    .map(|r| {
                        let role = match r.role_of(&self.local_identity) {
                            RangeRole::Owner => "owner",
                            RangeRole::Replica => "mirror",
                            RangeRole::ArchiveReplica => "archive_replica",
                            RangeRole::NoCopy => "no_copy",
                        };
                        (r.range_id().value(), role)
                    })
                    .collect();
                items.sort_unstable_by_key(|(rid, _)| *rid);
                items
            })
            .unwrap_or_default();
        let waited_ms = waited.as_millis() as u64;
        tracing::warn!(
            target: "reddb::cluster",
            code = LOCAL_INSTALL_PENDING,
            collection = %collection,
            ?pending_ranges,
            generation_pending = generation.pending,
            generation_completed = generation.completed,
            waited_ms,
            "local collection operation fenced while range snapshot install is pending"
        );
        let summary = if pending_ranges.is_empty() {
            "[]".to_string()
        } else {
            let parts: Vec<String> = pending_ranges
                .iter()
                .map(|(rid, role)| format!("{rid}:{role}"))
                .collect();
            format!("[{}]", parts.join(","))
        };
        RedDBError::Query(format!(
            "{LOCAL_INSTALL_PENDING}: local snapshot install pending for collection '{collection}' (pending_ranges={summary}, generation={}, waited_ms={waited_ms})",
            generation.completed
        ))
    }
    fn require_complete_range(&self, collection: &str, range_id: RangeId) -> RedDBResult<()> {
        if self.range_install_incomplete(collection, range_id.value()) {
            return Err(RedDBError::Query(OWNER_UNAVAILABLE.into()));
        }
        Ok(())
    }
    fn require_complete_local_collection(&self, collection: &str) -> RedDBResult<()> {
        if self.collection_install_incomplete(collection) {
            return Err(self.local_install_pending_error(collection, Duration::ZERO));
        }
        Ok(())
    }
    fn wait_for_complete_local_collection(
        &self,
        collection: &str,
        max_wait: Duration,
    ) -> RedDBResult<snapshot_installs::ReadGeneration> {
        if !self.collection_install_incomplete(collection) {
            return Ok(self.collection_read_generation(collection));
        }
        let started = Instant::now();
        let deadline = started + max_wait;
        while Instant::now() < deadline && !self.supervisor.is_stopped() {
            self.sync_from_supervisor_log();
            if !self.collection_install_incomplete(collection) {
                return Ok(self.collection_read_generation(collection));
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                break;
            }
            let (lock, cv) = &*self.install_progress;
            if let Ok(guard) = lock.lock() {
                if !self.collection_install_incomplete(collection) {
                    return Ok(self.collection_read_generation(collection));
                }
                let _ = cv.wait_timeout(guard, remaining.min(Duration::from_millis(25)));
            }
        }
        self.sync_from_supervisor_log();
        if !self.collection_install_incomplete(collection) {
            return Ok(self.collection_read_generation(collection));
        }
        Err(self.local_install_pending_error(collection, started.elapsed()))
    }
    fn check_read_generation(
        &self,
        name: &str,
        before: snapshot_installs::ReadGeneration,
    ) -> RedDBResult<()> {
        if before.completed != self.collection_read_generation(name).completed {
            return Err(RedDBError::Query(SCATTER_UNAVAILABLE.into()));
        }
        Ok(())
    }
    pub fn intercept_query(
        self: &Arc<Self>,
        sql: &str,
        params: &[Value],
        requested_commit_policy: Option<CommitPolicy>,
        incoming_hops: u8,
        local_only: bool,
    ) -> RedDBResult<Option<RuntimeQueryResult>> {
        self.intercept_query_with_expr(
            sql,
            params,
            None,
            requested_commit_policy,
            incoming_hops,
            local_only,
        )
    }
    pub fn intercept_query_with_expr(
        self: &Arc<Self>,
        sql: &str,
        params: &[Value],
        preparsed_expr: Option<&QueryExpr>,
        requested_commit_policy: Option<CommitPolicy>,
        incoming_hops: u8,
        local_only: bool,
    ) -> RedDBResult<Option<RuntimeQueryResult>> {
        use crate::runtime::within_clause::try_strip_within_prefix;
        if !in_cluster_local_exec() && !matches!(try_strip_within_prefix(sql), Ok(None)) {
            return self.runtime_ref()?.in_statement_scope(sql, |statement| {
                self.intercept_scoped_query(
                    statement,
                    params,
                    requested_commit_policy,
                    incoming_hops,
                    local_only,
                )
            });
        }
        let result = self.route_query_with_expr(
            sql,
            params,
            preparsed_expr,
            requested_commit_policy,
            incoming_hops,
            local_only,
        )?;
        if result.is_none() && !in_cluster_local_exec() {
            let runtime = self.runtime_ref()?;
            self.check_every_row_is_here(&runtime.tables_of_statement(sql, preparsed_expr)?)?;
        }
        Ok(result)
    }
    fn intercept_scoped_query(
        self: &Arc<Self>,
        statement: &str,
        params: &[Value],
        requested_commit_policy: Option<CommitPolicy>,
        incoming_hops: u8,
        local_only: bool,
    ) -> RedDBResult<Option<RuntimeQueryResult>> {
        use crate::runtime::execution_context::{
            current_scope_override, current_tenant, SessionTenantGuard,
        };
        if current_scope_override()
            .is_some_and(|scope| scope.user.is_active() || scope.role.is_active())
        {
            return Err(RedDBError::InvalidOperation(
                "unsupported in a cluster: WITHIN can name a tenant, but no USER and no ROLE, because the other servers don't learn them".to_string(),
            ));
        }
        let _tenant = SessionTenantGuard::install(current_tenant());
        self.intercept_query_with_expr(
            statement,
            params,
            None,
            requested_commit_policy,
            incoming_hops,
            local_only,
        )
    }
    fn check_every_row_is_here(&self, tables: &[String]) -> RedDBResult<()> {
        let catalog = self.catalog.read();
        for table in tables {
            let Ok(id) = CollectionId::new(table) else {
                continue;
            };
            if catalog
                .ranges_for(&id)
                .any(|range| !is_copy(range.role_of(&self.local_identity)))
            {
                return Err(RedDBError::InvalidOperation(format!(
                    "unsupported in a cluster: this statement needs every row of `{table}` on one server, and the table has fewer copies than the cluster has servers. Read each table with its own SELECT and combine the rows in your application"
                )));
            }
        }
        Ok(())
    }
    fn check_rows_of_subqueries_are_here(
        &self,
        collection: &CollectionId,
        expr: Option<&QueryExpr>,
        answers: impl Fn(RangeRole) -> bool,
    ) -> RedDBResult<()> {
        let Some(expr) = expr else {
            return Ok(());
        };
        let runtime = self.runtime_ref()?;
        let tables = runtime.tables_of_subqueries(expr)?;
        if tables.is_empty() {
            return Ok(());
        }
        let refused = self.check_every_row_is_here(&tables);
        if refused.is_ok() {
            return refused;
        }
        let rest =
            crate::runtime::statement_tables::without_conditions_on_the_same_key(expr, &|table| {
                self.key_placed_with(runtime, collection, table, &answers)
            });
        self.check_every_row_is_here(&runtime.tables_of_subqueries(&rest)?)
    }
    fn key_placed_with(
        &self,
        runtime: &RedDBRuntime,
        collection: &CollectionId,
        table: &str,
        answers: &impl Fn(RangeRole) -> bool,
    ) -> Option<crate::runtime::statement_tables::PlacingKey> {
        let id = CollectionId::new(table).ok()?;
        let contract = runtime.db().collection_contract_arc(table)?;
        let column = self.shard_column_for(table);
        let declared = contract
            .declared_columns
            .iter()
            .find(|declared| declared.name == column)?;
        if self.time_bucket_ns_for(table).is_some() {
            return None;
        }
        let catalog = self.catalog.read();
        let role = |range: &RangeOwnership| range.role_of(&self.local_identity);
        let same_servers = catalog
            .ranges_for(collection)
            .filter(|range| answers(role(range)))
            .all(|own| {
                let mut others = catalog.ranges_for(&id).peekable();
                others.peek().is_some()
                    && others.all(|other| {
                        other.shard_key_mode() == own.shard_key_mode()
                            && (is_copy(role(other)) || !other.bounds().overlaps(own.bounds()))
                    })
            });
        same_servers.then(|| crate::runtime::statement_tables::PlacingKey {
            column,
            data_type: declared.data_type.clone(),
            primary: declared.primary_key,
        })
    }
    fn refused_upsert(&self, expr: Option<&QueryExpr>) -> Option<String> {
        let Some(QueryExpr::Insert(insert)) = expr else {
            return None;
        };
        let clause = insert.on_conflict.as_ref()?;
        if !matches!(
            clause.action,
            reddb_rql::ast::OnConflictAction::DoUpdate { .. }
        ) || is_system_collection(&insert.table)
        {
            return None;
        }
        let members = self.peers.read().values().filter(|p| !p.is_witness).count();
        if members < 2 {
            return None;
        }
        let placing = match self.shard_column_for(&insert.table) {
            column if column == DOCUMENT_SHARD_COLUMN => "id".to_string(),
            column => column,
        };
        if clause.target.iter().flatten().any(|column| {
            let column = column.strip_prefix("body.").unwrap_or(column);
            column.eq_ignore_ascii_case(&placing)
        }) {
            return None;
        }
        Some(format!(
            "unsupported in a cluster: ON CONFLICT ... DO UPDATE on `{}` must name the column `{placing}`, because its value decides which server keeps a row. The row to update can be on another server. Read the row first, then UPDATE it by `{placing}`",
            insert.table
        ))
    }
    fn route_query_with_expr(
        self: &Arc<Self>,
        sql: &str,
        params: &[Value],
        preparsed_expr: Option<&QueryExpr>,
        requested_commit_policy: Option<CommitPolicy>,
        incoming_hops: u8,
        local_only: bool,
    ) -> RedDBResult<Option<RuntimeQueryResult>> {
        if in_cluster_local_exec() {
            return Ok(None);
        }
        self.sync_from_supervisor_log();
        let runtime = self.runtime_ref()?;
        let connection_id = crate::runtime::execution_context::current_connection_id();
        let in_transaction = runtime.current_xid().is_some();
        if !in_transaction {
            self.clear_local_txn_tracking(connection_id);
        }
        let (classified, parsed_expr) = classify_cluster_query_with_expr(
            runtime,
            sql,
            params,
            preparsed_expr,
            |coll| self.shard_column_for(coll),
            |coll| self.time_bucket_ns_for(coll),
        );
        let (classified, parsed_expr) = if parsed_expr.is_none() {
            if let ClusterStatement::SingleKeyOp { ref collection, .. } = classified {
                if self.collection_uses_ordered_partition_routing(collection) {
                    if let Ok((expr, vectors)) = reddb_rql::modes::parse_multi_for_binding(sql) {
                        let bound = if !vectors.searches().is_empty() {
                            crate::storage::query::user_params::bind_with_vectors(
                                &expr, &vectors, params,
                            )
                            .ok()
                        } else if params.is_empty() {
                            Some(expr)
                        } else {
                            Some(
                                crate::storage::query::user_params::bind(&expr, params)
                                    .unwrap_or(expr),
                            )
                        };
                        if let Some(bound_expr) = bound {
                            classify_cluster_query_with_expr(
                                runtime,
                                sql,
                                params,
                                Some(&bound_expr),
                                |coll| self.shard_column_for(coll),
                                |coll| self.time_bucket_ns_for(coll),
                            )
                        } else {
                            (classified, parsed_expr)
                        }
                    } else {
                        (classified, parsed_expr)
                    }
                } else {
                    (classified, parsed_expr)
                }
            } else {
                (classified, parsed_expr)
            }
        } else {
            (classified, parsed_expr)
        };
        let classified =
            self.refine_statement_for_partition_catalog(classified, parsed_expr.as_ref());
        let classified = match self.refused_upsert(parsed_expr.as_ref()) {
            Some(reason) => ClusterStatement::Unsupported(reason),
            None => classified,
        };
        if in_transaction
            && !matches!(classified, ClusterStatement::TxnEnd { is_commit: false })
            && self.txn_aborted.lock().contains(&connection_id)
        {
            return Err(RedDBError::InvalidOperation(
                "current cluster transaction is aborted, commands ignored until end of transaction block — issue ROLLBACK"
                    .to_string(),
            ));
        }
        if crate::runtime::execution_context::current_auth_identity().is_some() {
            let authenticated_expr = if parsed_expr.is_none() {
                let (parsed, vectors) = reddb_rql::modes::parse_multi_for_binding(sql)
                    .map_err(|error| RedDBError::Query(error.to_string()))?;
                Some(if params.is_empty() && vectors.searches().is_empty() {
                    parsed
                } else {
                    crate::storage::query::user_params::bind_with_vectors(&parsed, &vectors, params)
                        .map_err(|error| RedDBError::Query(error.to_string()))?
                })
            } else {
                None
            };
            let expr = parsed_expr
                .as_ref()
                .or(authenticated_expr.as_ref())
                .expect("authenticated cluster query has a parsed expression");
            runtime
                .check_query_privilege(expr)
                .map_err(RedDBError::Query)?;
            if !local_only && !self.can_forward_client_identity() {
                let mut tables = runtime.tables_of_statement(sql, Some(expr))?;
                tables.extend(classified.rows_of().map(str::to_string));
                self.check_no_column_is_denied_elsewhere(&tables)?;
            }
        }
        let read_pref = current_cluster_read_preference();
        let read_only_session = current_cluster_read_only() || read_pref.uses_mirrors();
        if read_only_session {
            let is_write_stmt = matches!(
                classified,
                ClusterStatement::SingleKeyOp { is_write: true, .. }
                    | ClusterStatement::MultiRowInsert { .. }
                    | ClusterStatement::Ddl { .. }
                    | ClusterStatement::ScatterWrite { .. }
            );
            if is_write_stmt {
                return Err(RedDBError::ReadOnly(
                    "read-only cluster session cannot execute write statements".to_string(),
                ));
            }
        }
        let deadline = (!local_only
            && incoming_hops == 0
            && !in_transaction
            && self.supervisor.inventory_id().is_some()
            && matches!(
                classified,
                ClusterStatement::SingleKeyOp { .. } | ClusterStatement::MultiRowInsert { .. }
            ))
        .then(|| Instant::now() + Duration::from_millis(CLUSTER_RPC_TIMEOUT_MS));
        if !local_only {
            self.wait_for_admission_bounded(deadline)?;
        }
        match classified {
            ClusterStatement::LocalOnly => {
                if let Some(QueryExpr::TransactionControl(ctrl)) = parsed_expr.as_ref() {
                    match ctrl {
                        reddb_rql::ast::TxnControl::Begin(_)
                        | reddb_rql::ast::TxnControl::BeginReadOnly(_) => {
                            if !in_transaction {
                                self.clear_local_txn_tracking(connection_id);
                                self.txn_begin_sqls
                                    .lock()
                                    .insert(connection_id, sql.to_string());
                            }
                            return Ok(None);
                        }
                        reddb_rql::ast::TxnControl::Savepoint(_)
                        | reddb_rql::ast::TxnControl::ReleaseSavepoint(_)
                        | reddb_rql::ast::TxnControl::RollbackToSavepoint(_) => {
                            if in_transaction {
                                if let Some(session) =
                                    self.remote_txn_sessions.lock().get(&connection_id).cloned()
                                {
                                    let res = self.forward_remote_txn_statement(
                                        &session.owner_id,
                                        session.remote_conn_id,
                                        sql,
                                        params,
                                        "",
                                        0,
                                        0,
                                        requested_commit_policy,
                                        incoming_hops,
                                    )?;
                                    return Ok(Some(res));
                                }
                            }
                            return Ok(None);
                        }
                        _ => {}
                    }
                }
                if let Some(expr) = parsed_expr.as_ref() {
                    let refs = crate::runtime::impl_core::collect_table_refs(expr);
                    if !refs.is_empty() && is_pure_local_read(Some(expr)) {
                        self.check_every_row_is_here(
                            &runtime.tables_of_statement(sql, Some(expr))?,
                        )?;
                        let max_wait = if local_only || in_transaction {
                            Duration::ZERO
                        } else {
                            Duration::from_millis(
                                self.config.failover_unreachable_ms.clamp(250, 2_500),
                            )
                        };
                        let wait_deadline = Instant::now() + max_wait;
                        for attempt in 0..3usize {
                            let remaining = wait_deadline.saturating_duration_since(Instant::now());
                            let mut gens = Vec::with_capacity(refs.len());
                            for name in &refs {
                                let g = self.wait_for_complete_local_collection(name, remaining)?;
                                gens.push((name.as_str(), g));
                            }
                            let res = {
                                let _guard = LocalExecGuard::enter();
                                runtime.execute_query_with_params(sql, params)?
                            };
                            let mut shifted: Option<&str> = None;
                            for &(name, before_gen) in &gens {
                                if self.collection_install_incomplete(name)
                                    || self.collection_read_generation(name) != before_gen
                                {
                                    shifted = Some(name);
                                    break;
                                }
                            }
                            let Some(shifted_name) = shifted else {
                                return Ok(Some(res));
                            };
                            if attempt == 2 || Instant::now() >= wait_deadline {
                                return Err(self.local_install_pending_error(
                                    shifted_name,
                                    max_wait.saturating_sub(
                                        wait_deadline.saturating_duration_since(Instant::now()),
                                    ),
                                ));
                            }
                        }
                    } else {
                        for name in refs {
                            self.require_complete_local_collection(&name)?;
                        }
                    }
                }
                Ok(None)
            }
            ClusterStatement::TxnEnd { is_commit } => {
                if !is_commit {
                    if self.dist_txn_coordinator.has_active_txn(connection_id) {
                        let _ = self.block_on_cluster(self.dist_txn_coordinator.abort_active_txn(
                            self,
                            connection_id,
                            "client_rollback",
                        ));
                    }
                    let remote_session = self.remote_txn_sessions.lock().remove(&connection_id);
                    if let Some(session) = remote_session {
                        if let Err(err) = self.forward_remote_txn_statement(
                            &session.owner_id,
                            session.remote_conn_id,
                            "ROLLBACK",
                            &[],
                            "",
                            0,
                            0,
                            None,
                            incoming_hops,
                        ) {
                            tracing::warn!(
                                target: "reddb::cluster",
                                owner = %session.owner_id,
                                remote_conn_id = session.remote_conn_id,
                                %err,
                                "forwarded transaction rollback to bound owner failed"
                            );
                        }
                    }
                    self.clear_local_txn_tracking(connection_id);
                    return Ok(None);
                }
                if self.txn_aborted.lock().contains(&connection_id) {
                    return Err(RedDBError::InvalidOperation(
                        "current cluster transaction is aborted, commands ignored until end of transaction block — issue ROLLBACK"
                            .to_string(),
                    ));
                }
                if self.config.enable_distributed_txn {
                    if let Some(active_txn) =
                        self.dist_txn_coordinator.take_active_txn(connection_id)
                    {
                        self.rollback_local_runtime_txn(runtime);
                        let outcome = self.block_on_cluster(
                            dist_txn_coordinator::execute_2pc_commit(self, active_txn),
                        )?;
                        self.clear_local_txn_tracking(connection_id);
                        return match outcome {
                            Ok(committed) => {
                                let mut res = RuntimeQueryResult::ok_message(
                                    sql.to_string(),
                                    &format!(
                                        "COMMIT (2PC txn={} commit_hlc={})",
                                        committed.txn_id, committed.commit_hlc
                                    ),
                                    "commit",
                                );
                                res.bookmark = committed
                                    .bookmark
                                    .as_ref()
                                    .map(RangeCausalBookmark::encode_token);
                                Ok(Some(res))
                            }
                            Err(err) => Err(RedDBError::InvalidOperation(err)),
                        };
                    }
                }
                self.commit_cluster_single_range_txn(
                    connection_id,
                    sql,
                    params,
                    requested_commit_policy,
                    incoming_hops,
                )
            }
            ClusterStatement::ClusterBroadcastSelect => {
                let res = {
                    let _guard = LocalExecGuard::enter();
                    runtime.execute_query_with_params(sql, params)?
                };
                if !local_only {
                    self.block_on_cluster(self.broadcast_local_select_to_peers(sql, params))??;
                }
                Ok(Some(res))
            }
            ClusterStatement::Unsupported(reason) => {
                if in_transaction {
                    self.txn_aborted.lock().insert(connection_id);
                }
                Err(RedDBError::InvalidOperation(reason))
            }
            ClusterStatement::DistributedJoin { tables } => {
                if let Some(QueryExpr::Join(jq)) = parsed_expr.as_ref() {
                    return distributed_join_host::execute_cluster_distributed_join(
                        self, sql, jq, &tables,
                    );
                }
                Ok(None)
            }
            ClusterStatement::Explain { analyze, inner_sql } => {
                if let Some(QueryExpr::Explain(explain)) = parsed_expr.as_ref() {
                    if let Some(res) = distributed_explain::try_explain_cluster_query(
                        self,
                        sql,
                        &inner_sql,
                        explain.inner.as_ref(),
                        params,
                        analyze,
                    )? {
                        return Ok(Some(res));
                    }
                }
                Ok(None)
            }
            ClusterStatement::Ddl {
                collection,
                shard_column,
                time_bucket_ns,
                is_create,
                strict_peers,
            } => {
                if in_transaction {
                    return Err(self.reject_cluster_txn_write(connection_id, "DDL", &collection));
                }
                if !local_only && !is_create {
                    if let Some(online_res) = self.try_execute_sql_online_schema_change(
                        sql,
                        &collection,
                        parsed_expr.as_ref(),
                        incoming_hops,
                    )? {
                        return Ok(Some(online_res));
                    }
                }
                let res = {
                    let _guard = LocalExecGuard::enter();
                    runtime.execute_query_with_params(sql, params)?
                };
                if let Some(QueryExpr::AlterTable(alter)) = parsed_expr.as_ref() {
                    e2e_wiring::apply_alter_table_placement_ddl(self, alter)?;
                }
                if !local_only {
                    if is_create {
                        let sql = with_its_tenant(sql);
                        let (create_partition_by, create_placement) = match parsed_expr.as_ref() {
                            Some(QueryExpr::CreateTable(ct)) => {
                                (ct.partition_by.clone(), ct.placement.clone())
                            }
                            _ => (None, None),
                        };
                        self.block_on_cluster(self.broadcast_ddl_and_place(
                            &collection,
                            &sql,
                            &shard_column,
                            time_bucket_ns,
                            create_partition_by.as_ref(),
                            create_placement.as_ref(),
                        ))??;
                    } else {
                        let broadcast_sql = if !params.is_empty() {
                            if let Some(QueryExpr::SetConfig { key, value }) = parsed_expr.as_ref()
                            {
                                let rendered_val = match value {
                                    Value::Text(s) => format!("'{}'", s.replace('\'', "''")),
                                    Value::Integer(n) => n.to_string(),
                                    Value::BigInt(n) => n.to_string(),
                                    Value::UnsignedInteger(n) => n.to_string(),
                                    Value::Float(f) => f.to_string(),
                                    Value::Boolean(b) => b.to_string(),
                                    other => {
                                        format!("'{}'", other.to_string().replace('\'', "''"))
                                    }
                                };
                                std::borrow::Cow::Owned(format!(
                                    "SET CONFIG {key} = {rendered_val}"
                                ))
                            } else {
                                std::borrow::Cow::Borrowed(sql)
                            }
                        } else {
                            std::borrow::Cow::Borrowed(sql)
                        };
                        self.block_on_cluster(self.broadcast_ddl_only(
                            &collection,
                            &broadcast_sql,
                            strict_peers,
                        ))??;
                    }
                }
                Ok(Some(res))
            }
            ClusterStatement::SingleKeyOp {
                collection,
                shard_key,
                is_write,
            } => {
                let coll_id = CollectionId::new(&collection)
                    .map_err(|e| RedDBError::InvalidOperation(e.to_string()))?;
                if self.catalog.read().ranges_for(&coll_id).next().is_none() {
                    self.require_complete_local_collection(&collection)?;
                    let auto_place_keyed_write = is_write
                        && matches!(
                            parsed_expr,
                            Some(
                                QueryExpr::ConfigCommand(_)
                                    | QueryExpr::KvCommand(_)
                                    | QueryExpr::ProbabilisticCommand(_)
                            )
                        );
                    if !local_only
                        && (runtime.db().store().get_collection(&collection).is_some()
                            || auto_place_keyed_write)
                    {
                        let col = if auto_place_keyed_write {
                            "key".to_string()
                        } else {
                            self.shard_column_for(&collection)
                        };
                        self.block_on_cluster(self.ensure_collection_placed(&collection, &col))??;
                    } else {
                        return Ok(None);
                    }
                }
                if in_transaction && is_write {
                    return self.execute_txn_single_range_write(
                        connection_id,
                        &coll_id,
                        &shard_key,
                        sql,
                        params,
                        parsed_expr,
                        requested_commit_policy,
                        incoming_hops,
                        local_only,
                    );
                }
                if in_transaction && !is_write {
                    if let Some(session) =
                        self.remote_txn_sessions.lock().get(&connection_id).cloned()
                    {
                        let range_opt = self
                            .catalog
                            .read()
                            .route_shard_key(&coll_id, &shard_key)
                            .cloned();
                        if let Some(range) = range_opt {
                            let target_owner = node_id_from_identity(range.owner());
                            let decision = {
                                let policy_store = self.placement_policies.read();
                                self.single_range_txns.admit_target(
                                    connection_id,
                                    &target_owner,
                                    &collection,
                                    &range,
                                    Some(&*policy_store),
                                )
                            };
                            if target_owner == session.owner_id && decision.is_allowed() {
                                let res = self.forward_remote_txn_statement(
                                    &session.owner_id,
                                    session.remote_conn_id,
                                    sql,
                                    params,
                                    &collection,
                                    range.range_id().value(),
                                    range.epoch().value(),
                                    requested_commit_policy,
                                    incoming_hops,
                                )?;
                                return Ok(Some(res));
                            }
                            if self.active_cluster_snapshot_isolation(runtime).is_some() {
                                self.txn_aborted.lock().insert(connection_id);
                                return Err(RedDBError::InvalidOperation(decision.to_string()));
                            }
                        }
                    }
                }
                let causal_req = if !is_write {
                    parse_causal_read_requirement()?
                } else {
                    None
                };
                let system_time_expr = (!is_write)
                    .then(|| {
                        parsed_expr
                            .as_ref()
                            .and_then(crate::cluster::follower_read::extract_system_time_clause)
                            .copied()
                    })
                    .flatten();
                let mut reroute_to_owner = false;
                if !is_write && (read_pref.uses_mirrors() || system_time_expr.is_some()) {
                    if !local_only && read_pref.uses_mirrors() {
                        if let Some(isolation) = self.active_cluster_snapshot_isolation(runtime) {
                            return Err(self.reject_cluster_snapshot_read(
                                connection_id,
                                isolation,
                                &collection,
                            ));
                        }
                    }
                    let range_opt = self
                        .catalog
                        .read()
                        .route_shard_key(&coll_id, &shard_key)
                        .cloned();
                    let Some(range) = range_opt else {
                        self.require_complete_local_collection(&collection)?;
                        return Ok(None);
                    };
                    let owner_id = node_id_from_identity(range.owner());
                    let peers_map = self.peers.read().clone();
                    let reachable_peers = self.supervisor.recently_seen_peers(
                        Duration::from_millis(self.config.failover_unreachable_ms),
                    );
                    let owner_applied_lsn = self
                        .promotion_watermark(&range, &owner_id)
                        .map(|(_, lsn)| lsn)
                        .unwrap_or(0);
                    if let Some(ref st_expr) = system_time_expr {
                        if range.role_of(&self.local_identity) == RangeRole::Owner {
                            e2e_wiring::validate_follower_read_system_time(self, st_expr)?;
                            reroute_to_owner = true;
                        } else if range.role_of(&self.local_identity) == RangeRole::Replica {
                            let local_state = self.mirror_readiness_for_range(
                                &range,
                                &self.config.node_id,
                                owner_applied_lsn,
                                &reachable_peers,
                                &peers_map,
                            );
                            match e2e_wiring::evaluate_local_mirror_follower_read(
                                self,
                                &coll_id,
                                &range,
                                &local_state,
                                st_expr,
                            )? {
                                e2e_wiring::LocalMirrorFollowerDecision::ServeLocalMirror => {
                                    let effective_pref = if read_pref.uses_mirrors() {
                                        read_pref
                                    } else {
                                        ClusterReadPreference::MirrorOnly
                                    };
                                    let res = self.execute_local_single_key_mirror(
                                        &coll_id,
                                        &shard_key,
                                        range.range_id(),
                                        range.epoch(),
                                        effective_pref,
                                        sql,
                                        params,
                                        parsed_expr,
                                    )?;
                                    self.follower_read_metrics.record_local_mirror_read();
                                    if !local_only {
                                        self.emit_single_range_trace(
                                            &coll_id,
                                            range.range_id().value(),
                                            self.config.node_id.clone(),
                                            range.epoch().value(),
                                            crate::cluster::range_trace::RangeTouchKind::PointRead,
                                        );
                                    }
                                    if incoming_hops == 0 && !local_only {
                                        self.local_handled_requests_total
                                            .fetch_add(1, Ordering::Relaxed);
                                    }
                                    return Ok(Some(res));
                                }
                                e2e_wiring::LocalMirrorFollowerDecision::FallbackToOwner => {
                                    self.follower_read_metrics.record_owner_fallback_read();
                                    if local_only {
                                        return Err(RedDBError::Query(SCATTER_UNAVAILABLE.into()));
                                    }
                                    reroute_to_owner = true;
                                }
                            }
                        } else {
                            e2e_wiring::validate_follower_read_system_time(self, st_expr)?;
                            if !read_pref.uses_mirrors() {
                                reroute_to_owner = true;
                            }
                        }
                    } else if range.role_of(&self.local_identity) == RangeRole::Replica {
                        let local_state = self.mirror_readiness_for_range(
                            &range,
                            &self.config.node_id,
                            owner_applied_lsn,
                            &reachable_peers,
                            &peers_map,
                        );
                        if Self::mirror_eligible_for_preference(&local_state, read_pref) {
                            match self.gate_local_causal_read(
                                coll_id.as_str(),
                                &[range.range_id().value()],
                                false,
                                Some(&owner_id),
                            )? {
                                LocalCausalGateOutcome::ProceedFresh => {
                                    let res = self.execute_local_single_key_mirror(
                                        &coll_id,
                                        &shard_key,
                                        range.range_id(),
                                        range.epoch(),
                                        read_pref,
                                        sql,
                                        params,
                                        parsed_expr,
                                    )?;
                                    if !local_only {
                                        self.emit_single_range_trace(
                                            &coll_id,
                                            range.range_id().value(),
                                            self.config.node_id.clone(),
                                            range.epoch().value(),
                                            crate::cluster::range_trace::RangeTouchKind::PointRead,
                                        );
                                    }
                                    if incoming_hops == 0 && !local_only {
                                        self.local_handled_requests_total
                                            .fetch_add(1, Ordering::Relaxed);
                                    }
                                    return Ok(Some(res));
                                }
                                LocalCausalGateOutcome::ProceedStale { observed } => {
                                    self.record_stale_read_freshness(
                                        &self.config.node_id,
                                        observed.applied_lsn,
                                        local_state.lag_ms,
                                    );
                                    let res = self.execute_local_single_key_mirror(
                                        &coll_id,
                                        &shard_key,
                                        range.range_id(),
                                        range.epoch(),
                                        read_pref,
                                        sql,
                                        params,
                                        parsed_expr,
                                    )?;
                                    if !local_only {
                                        self.emit_single_range_trace(
                                            &coll_id,
                                            range.range_id().value(),
                                            self.config.node_id.clone(),
                                            range.epoch().value(),
                                            crate::cluster::range_trace::RangeTouchKind::PointRead,
                                        );
                                    }
                                    if incoming_hops == 0 && !local_only {
                                        self.local_handled_requests_total
                                            .fetch_add(1, Ordering::Relaxed);
                                    }
                                    return Ok(Some(res));
                                }
                                LocalCausalGateOutcome::RouteToOwner => {
                                    if local_only {
                                        return Err(RedDBError::Query(format!(
                                            "{CAUSAL_BOOKMARK_TIMEOUT}: mirror range {}/{} behind requested causal bookmark",
                                            coll_id.as_str(),
                                            range.range_id().value()
                                        )));
                                    }
                                    reroute_to_owner = true;
                                }
                            }
                        }
                    }
                    if !reroute_to_owner {
                        if local_only {
                            return Err(RedDBError::Query(SCATTER_UNAVAILABLE.into()));
                        }
                        if crate::runtime::execution_context::current_auth_identity().is_some()
                            && Self::collection_requires_client_identity(runtime, &collection)
                            && !self.can_forward_client_identity()
                        {
                            return Err(RedDBError::Query(format!(
                                "authenticated query on protected collection '{collection}' must target a locally owned range"
                            )));
                        }
                        let mut eligible_mirrors: Vec<ClusterTopologyMirror> = range
                            .hot_mirror_replicas()
                            .iter()
                            .map(node_id_from_identity)
                            .filter(|mid| mid != &owner_id && mid != &self.config.node_id)
                            .map(|mid| {
                                self.mirror_readiness_for_range(
                                    &range,
                                    &mid,
                                    owner_applied_lsn,
                                    &reachable_peers,
                                    &peers_map,
                                )
                            })
                            .filter(|state| Self::mirror_eligible_for_preference(state, read_pref))
                            .collect();
                        eligible_mirrors.sort_unstable_by(cmp_mirror_by_lag_and_node_id);
                        let Some(target_mirror) = eligible_mirrors.first() else {
                            return Err(RedDBError::Query(format!(
                                "no healthy hot-mirror replica within read preference budget for {}/{}",
                                coll_id,
                                range.range_id().value()
                            )));
                        };
                        match self.forward_single_key_to_mirror(
                            &coll_id,
                            range.range_id(),
                            range.epoch(),
                            &target_mirror.node_id,
                            sql,
                            params,
                            incoming_hops,
                            read_pref,
                        ) {
                            Ok(res) => {
                                if !local_only {
                                    self.emit_single_range_trace(
                                        &coll_id,
                                        range.range_id().value(),
                                        target_mirror.node_id.clone(),
                                        range.epoch().value(),
                                        crate::cluster::range_trace::RangeTouchKind::PointRead,
                                    );
                                }
                                return Ok(Some(res));
                            }
                            Err(err)
                                if is_causal_timeout_error(&err)
                                    && causal_req.as_ref().is_some_and(|req| {
                                        req.fallback == CausalFallbackMode::RouteOwner
                                    }) =>
                            {
                                reroute_to_owner = true;
                            }
                            Err(err) => return Err(err),
                        }
                    }
                }
                let _owner_fallback_guard = reroute_to_owner.then(|| {
                    ClusterReadContextGuard::enter(ClusterReadPreference::OwnerStrong, true)
                });
                let snapshot_read = (!is_write)
                    .then(|| self.active_cluster_snapshot_isolation(runtime))
                    .flatten();
                let operation = if in_transaction && (is_write || snapshot_read.is_some()) {
                    RequestOperation::Transaction
                } else {
                    RequestOperation::SafePointOp
                };
                let routed = RoutedRequest::new(coll_id.clone(), shard_key.clone(), operation)
                    .with_payload_len(sql.len());
                let policy = if local_only {
                    RoutingPolicy::redirect_only()
                } else {
                    self.routing_policy()
                };
                let can_retry_transition = !in_transaction
                    && !local_only
                    && incoming_hops == 0
                    && policy.forwarding_enabled();
                let is_coalesceable_read_kind = parsed_expr.is_none()
                    || matches!(
                        parsed_expr,
                        Some(
                            QueryExpr::Table(_)
                                | QueryExpr::KvCommand(_)
                                | QueryExpr::ConfigCommand(_)
                                | QueryExpr::QueueCommand(_)
                                | QueryExpr::QueueSelect(_)
                                | QueryExpr::ProbabilisticCommand(_)
                        )
                    );
                let read_until = (can_retry_transition && !is_write && is_coalesceable_read_kind)
                    .then(|| self.read_reassignment_deadline());
                let is_eligible_single_key_read = !is_write
                    && !in_transaction
                    && causal_req.is_none()
                    && system_time_expr.is_none()
                    && is_coalesceable_read_kind
                    && !reddb_rql::known_functions::may_answer_anew(sql);
                let build_sf_key = |range_id: u64, epoch: u64| {
                    let params_json = encode_values_json(params).ok()?;
                    let auth_identity = crate::runtime::execution_context::current_auth_identity()
                        .map(|(user, role)| (user, format!("{role:?}")));
                    let auth_principal =
                        crate::runtime::execution_context::current_auth_principal()
                            .map(|u| u.to_string());
                    let tenant = crate::runtime::execution_context::current_tenant();
                    Some(read_coalescer::SingleFlightKey {
                        collection: collection.clone(),
                        range_id,
                        epoch,
                        sql: sql.to_string(),
                        params_json,
                        auth_identity,
                        auth_principal,
                        tenant,
                    })
                };
                let mut attempt = 0;
                let mut skip_retry_sleep = false;
                loop {
                    if attempt > 0 {
                        if !skip_retry_sleep {
                            std::thread::sleep(Duration::from_millis(50));
                        }
                        skip_retry_sleep = false;
                        self.sync_from_supervisor_log();
                        self.wait_for_admission_bounded(deadline)?;
                    }
                    attempt += 1;
                    let decision = {
                        let catalog = self.catalog.read();
                        catalog.plan_route(&self.local_identity, &routed, &policy)
                    };
                    let elsewhere = matches!(
                        decision,
                        RouteDecision::Forward { .. } | RouteDecision::Redirect { .. }
                    );
                    if let Some(isolation) = snapshot_read.filter(|_| elsewhere && !local_only) {
                        return Err(self.reject_cluster_snapshot_read(
                            connection_id,
                            isolation,
                            &collection,
                        ));
                    }
                    let step = match decision {
                        RouteDecision::Local { range_id, epoch } => {
                            let res = if is_eligible_single_key_read {
                                if !self.read_coalescer.local_coalescing_enabled() {
                                    let started = Instant::now();
                                    let result = self.execute_local_single_key(
                                        &coll_id,
                                        &shard_key,
                                        range_id,
                                        epoch,
                                        sql,
                                        params,
                                        parsed_expr.clone(),
                                        false,
                                        requested_commit_policy,
                                    );
                                    self.read_coalescer.record_local_direct(started.elapsed());
                                    result.map(Some)
                                } else if let Some(sf_key) =
                                    build_sf_key(range_id.value(), epoch.value())
                                {
                                    self.read_coalescer.execute_path(
                                        read_coalescer::ReadPath::Local,
                                        sf_key,
                                        || {
                                            self.execute_local_single_key(
                                                &coll_id,
                                                &shard_key,
                                                range_id,
                                                epoch,
                                                sql,
                                                params,
                                                parsed_expr.clone(),
                                                false,
                                                requested_commit_policy,
                                            )
                                            .map(Some)
                                        },
                                    )
                                } else {
                                    let started = Instant::now();
                                    let result = self.execute_local_single_key(
                                        &coll_id,
                                        &shard_key,
                                        range_id,
                                        epoch,
                                        sql,
                                        params,
                                        parsed_expr.clone(),
                                        false,
                                        requested_commit_policy,
                                    );
                                    self.read_coalescer.record_local_direct(started.elapsed());
                                    result.map(Some)
                                }
                            } else {
                                self.execute_local_single_key(
                                    &coll_id,
                                    &shard_key,
                                    range_id,
                                    epoch,
                                    sql,
                                    params,
                                    parsed_expr.clone(),
                                    is_write,
                                    requested_commit_policy,
                                )
                                .map(Some)
                            };
                            if res.is_ok() {
                                if !is_write {
                                    let origin_region = self.effective_origin_region();
                                    self.placement_telemetry.record_range_fresh_read(
                                        coll_id.as_str(),
                                        range_id.value(),
                                        &origin_region,
                                        1,
                                        now_epoch_ms(),
                                    );
                                }
                                if !local_only {
                                    self.emit_single_range_trace(
                                        &coll_id,
                                        range_id.value(),
                                        self.config.node_id.clone(),
                                        epoch.value(),
                                        if is_write {
                                            crate::cluster::range_trace::RangeTouchKind::PointWrite
                                        } else {
                                            crate::cluster::range_trace::RangeTouchKind::PointRead
                                        },
                                    );
                                }
                                if incoming_hops == 0 && !local_only {
                                    self.local_handled_requests_total
                                        .fetch_add(1, Ordering::Relaxed);
                                }
                            }
                            res
                        }
                        RouteDecision::Forward { ref hint } => {
                            let forwarded = if is_eligible_single_key_read {
                                if let Some(sf_key) =
                                    build_sf_key(hint.range_id().value(), hint.epoch().value())
                                {
                                    self.read_coalescer.execute_path(
                                        read_coalescer::ReadPath::Forward,
                                        sf_key,
                                        || {
                                            self.forward_single_key_to_owner(
                                                &decision,
                                                &routed,
                                                hint,
                                                &shard_key,
                                                sql,
                                                params,
                                                requested_commit_policy,
                                                incoming_hops,
                                                read_until,
                                            )
                                        },
                                    )
                                } else {
                                    let started = Instant::now();
                                    let res = self.forward_single_key_to_owner(
                                        &decision,
                                        &routed,
                                        hint,
                                        &shard_key,
                                        sql,
                                        params,
                                        requested_commit_policy,
                                        incoming_hops,
                                        read_until,
                                    );
                                    self.read_coalescer.record_forward_direct(started.elapsed());
                                    res
                                }
                            } else {
                                let started = (!is_write).then(Instant::now);
                                let res = self.forward_single_key_to_owner(
                                    &decision,
                                    &routed,
                                    hint,
                                    &shard_key,
                                    sql,
                                    params,
                                    requested_commit_policy,
                                    incoming_hops,
                                    read_until,
                                );
                                if let Some(started) = started {
                                    self.read_coalescer.record_forward_direct(started.elapsed());
                                }
                                res
                            };
                            match forwarded {
                                Ok(None)
                                    if can_retry_transition
                                        && deadline
                                            .or(read_until)
                                            .is_some_and(|t| Instant::now() < t) =>
                                {
                                    if read_until.is_some() {
                                        skip_retry_sleep = true;
                                    }
                                    continue;
                                }
                                Ok(None) => {
                                    return Err(RedDBError::Query(OWNER_UNAVAILABLE.into()))
                                }
                                Ok(Some(res)) => {
                                    if !local_only {
                                        self.emit_single_range_trace(
                                            &coll_id,
                                            hint.range_id().value(),
                                            node_id_from_identity(hint.owner()),
                                            hint.epoch().value(),
                                            if is_write {
                                                crate::cluster::range_trace::RangeTouchKind::PointWrite
                                            } else {
                                                crate::cluster::range_trace::RangeTouchKind::PointRead
                                            },
                                        );
                                    }
                                    if let Some(QueryExpr::QueueCommand(cmd)) = parsed_expr.as_ref()
                                    {
                                        let notify_target = match cmd {
                                            reddb_rql::ast::QueueCommand::Nack {
                                                queue, ..
                                            } => Some((queue.as_str(), true)),
                                            reddb_rql::ast::QueueCommand::Push {
                                                queue, ..
                                            }
                                            | reddb_rql::ast::QueueCommand::PushBatch {
                                                queue,
                                                ..
                                            }
                                            | reddb_rql::ast::QueueCommand::GroupSeek {
                                                queue,
                                                ..
                                            } => Some((queue.as_str(), false)),
                                            reddb_rql::ast::QueueCommand::Move {
                                                destination,
                                                ..
                                            } => Some((destination.as_str(), false)),
                                            _ => None,
                                        };
                                        if let Some((queue, always_notify)) = notify_target {
                                            let is_local_mirror = !always_notify
                                                && self
                                                    .catalog
                                                    .read()
                                                    .range(&coll_id, hint.range_id())
                                                    .is_some_and(|r| {
                                                        r.role_of(&self.local_identity)
                                                            != RangeRole::NoCopy
                                                    });
                                            if always_notify || !is_local_mirror {
                                                runtime
                                                    .queue_wait_registry()
                                                    .notify_queue_all_scopes(queue);
                                            }
                                        }
                                    }
                                    Ok(Some(res))
                                }
                                Err(err) => Err(err),
                            }
                        }
                        RouteDecision::Redirect { hint, reason } => Err(RedDBError::MovedRedirect(
                            self.build_moved_redirect(&hint, &shard_key, reason),
                        )),
                        RouteDecision::Unroutable { .. } if attempt > 1 => {
                            Err(RedDBError::Query(OWNER_UNAVAILABLE.into()))
                        }
                        RouteDecision::Unroutable { .. } => {
                            self.require_complete_local_collection(&collection)?;
                            Ok(None)
                        }
                    };
                    match step {
                        Ok(res) => return Ok(res),
                        Err(err)
                            if can_retry_transition
                                && attempt < 8
                                && is_transient_epoch_transition_error(&err) =>
                        {
                            continue;
                        }
                        Err(err) => return Err(err),
                    }
                }
            }
            ClusterStatement::MultiRowInsert {
                collection,
                entity_type,
                rows,
                columns,
                shard_keys,
            } => {
                let coll_id = CollectionId::new(&collection)
                    .map_err(|e| RedDBError::InvalidOperation(e.to_string()))?;
                if self.catalog.read().ranges_for(&coll_id).next().is_none() {
                    self.require_complete_local_collection(&collection)?;
                    if runtime.db().store().get_collection(&collection).is_some() && !local_only {
                        let col = self.shard_column_for(&collection);
                        self.block_on_cluster(self.ensure_collection_placed(&collection, &col))??;
                    } else {
                        return Ok(None);
                    }
                }
                if in_transaction {
                    let grouped = self.group_insert(&coll_id, &shard_keys, 0..shard_keys.len())?;
                    if self.config.enable_distributed_txn
                        && !local_only
                        && (grouped.len() != 1
                            || self.dist_txn_coordinator.has_active_txn(connection_id))
                    {
                        if !self.dist_txn_coordinator.has_active_txn(connection_id) {
                            self.upgrade_txn_to_distributed_2pc(
                                connection_id,
                                runtime,
                                incoming_hops,
                            )?;
                        }
                        let conflict = batch_insert::retry_key(
                            parsed_expr.as_ref(),
                            &self.shard_column_for(&collection),
                            &rows,
                        )?;
                        for ((owner, range_id, epoch), indices) in grouped {
                            let mut sub_sql = build_sub_insert_sql(
                                &collection,
                                entity_type,
                                &columns,
                                &rows,
                                &indices,
                            );
                            if let Some(key) = conflict {
                                sub_sql.push_str(" ON CONFLICT (\"");
                                sub_sql.push_str(&key.replace('"', "\"\""));
                                sub_sql.push_str("\") DO NOTHING");
                            }
                            let leg = dist_txn_coordinator::BufferedDistWriteLeg::sql(
                                collection.clone(),
                                range_id.value(),
                                epoch.value(),
                                node_id_from_identity(&owner),
                                shard_keys[indices[0]].clone(),
                                crate::cluster::dist_txn::IntentOpKind::Put,
                                sub_sql,
                                Vec::new(),
                            );
                            if let Err(err) = self
                                .dist_txn_coordinator
                                .stage_write_leg(connection_id, leg)
                            {
                                self.txn_aborted.lock().insert(connection_id);
                                return Err(RedDBError::InvalidOperation(err));
                            }
                        }
                        let affected = u64::try_from(rows.len()).unwrap_or(u64::MAX);
                        return Ok(Some(RuntimeQueryResult::dml_result(
                            sql.to_string(),
                            affected,
                            "insert",
                            "cluster-2pc",
                        )));
                    }
                    if grouped.len() != 1 {
                        self.txn_aborted.lock().insert(connection_id);
                        return Err(RedDBError::InvalidOperation(format!(
                            "cross-range transaction rejected: multi-row INSERT on `{collection}` spans {} ranges",
                            grouped.len()
                        )));
                    }
                    let Some(first_key) = shard_keys.first() else {
                        return Ok(None);
                    };
                    return self.execute_txn_single_range_write(
                        connection_id,
                        &coll_id,
                        first_key,
                        sql,
                        params,
                        parsed_expr,
                        requested_commit_policy,
                        incoming_hops,
                        local_only,
                    );
                }
                let grouped = self.group_insert(&coll_id, &shard_keys, 0..shard_keys.len())?;
                if crate::runtime::execution_context::current_auth_identity().is_some()
                    && Self::collection_requires_client_identity(runtime, &collection)
                    && !self.can_forward_client_identity()
                    && grouped
                        .keys()
                        .any(|(owner, _, _)| owner != &self.local_identity)
                {
                    return Err(RedDBError::Query(format!(
                        "authenticated query on protected collection '{collection}' must target locally owned ranges"
                    )));
                }
                if grouped.len() == 1 {
                    let ((owner, range_id, epoch), _) = grouped.into_iter().next().unwrap();
                    if owner == self.local_identity {
                        let res = self.execute_local_single_key(
                            &coll_id,
                            &shard_keys[0],
                            range_id,
                            epoch,
                            sql,
                            params,
                            parsed_expr,
                            true,
                            requested_commit_policy,
                        )?;
                        if !local_only {
                            self.emit_single_range_trace(
                                &coll_id,
                                range_id.value(),
                                self.config.node_id.clone(),
                                epoch.value(),
                                crate::cluster::range_trace::RangeTouchKind::BatchInsert,
                            );
                        }
                        if incoming_hops == 0 && !local_only {
                            self.local_handled_requests_total
                                .fetch_add(1, Ordering::Relaxed);
                        }
                        return Ok(Some(res));
                    }
                    let routed = RoutedRequest::new(
                        coll_id.clone(),
                        shard_keys[0].clone(),
                        RequestOperation::SafePointOp,
                    )
                    .with_payload_len(sql.len());
                    let decision = self.catalog.read().plan_route(
                        &self.local_identity,
                        &routed,
                        &self.routing_policy(),
                    );
                    return match decision {
                        RouteDecision::Forward { ref hint } => {
                            let res = self
                                .forward_single_key_to_owner(
                                    &decision,
                                    &routed,
                                    hint,
                                    &shard_keys[0],
                                    sql,
                                    params,
                                    requested_commit_policy,
                                    incoming_hops,
                                    None,
                                )?
                                .ok_or_else(|| RedDBError::Query(OWNER_UNAVAILABLE.into()))?;
                            if !local_only {
                                self.emit_single_range_trace(
                                    &coll_id,
                                    hint.range_id().value(),
                                    node_id_from_identity(hint.owner()),
                                    hint.epoch().value(),
                                    crate::cluster::range_trace::RangeTouchKind::BatchInsert,
                                );
                            }
                            Ok(Some(res))
                        }
                        RouteDecision::Redirect { hint, reason } => Err(RedDBError::MovedRedirect(
                            self.build_moved_redirect(&hint, &shard_keys[0], reason),
                        )),
                        _ => {
                            self.require_complete_local_collection(&collection)?;
                            Ok(None)
                        }
                    };
                }
                let batch_trace_entries: Vec<(u64, String, u64)> =
                    if !local_only && Self::range_trace_enabled() {
                        grouped
                            .keys()
                            .map(|(owner, rid, epoch)| {
                                (rid.value(), node_id_from_identity(owner), epoch.value())
                            })
                            .collect()
                    } else {
                        Vec::new()
                    };
                let conflict = batch_insert::retry_key(
                    parsed_expr.as_ref(),
                    &self.shard_column_for(&collection),
                    &rows,
                )?;
                let target_ranges: Vec<(NodeIdentity, RangeId, OwnershipEpoch)> =
                    grouped.keys().cloned().collect();
                let total_affected = self.insert_groups(
                    &coll_id,
                    &shard_keys,
                    entity_type,
                    &columns,
                    &rows,
                    grouped,
                    conflict,
                    requested_commit_policy,
                    incoming_hops,
                    deadline,
                )?;
                if !local_only && Self::range_trace_enabled() {
                    self.emit_multi_range_trace(
                        &coll_id,
                        &batch_trace_entries,
                        crate::cluster::range_trace::RangeTouchKind::BatchInsert,
                    );
                }
                let mut res = RuntimeQueryResult::dml_result(
                    sql.to_string(),
                    total_affected,
                    "insert",
                    "cluster",
                );
                if total_affected > 0 {
                    let catalog_version = self.catalog.read().topology_snapshot().version().value();
                    let mut entries: Vec<RangeBookmarkEntry> = Vec::new();
                    for (owner, rid, epoch) in target_ranges {
                        let lsn = if owner == self.local_identity {
                            self.local_range_applied_lsn(&collection, rid.value())
                        } else {
                            let owner_id = node_id_from_identity(&owner);
                            self.catalog
                                .read()
                                .range(&coll_id, rid)
                                .and_then(|r| self.promotion_watermark(r, &owner_id))
                                .map(|(_, l)| l)
                                .unwrap_or(0)
                        };
                        if lsn > 0 && epoch.value() > 0 {
                            entries.push(RangeBookmarkEntry::for_collection(
                                &collection,
                                rid.value(),
                                epoch.value(),
                                lsn,
                            ));
                        }
                    }
                    entries.sort_unstable();
                    entries.dedup_by_key(|e| e.key());
                    if let Ok(bm) = RangeCausalBookmark::new(catalog_version, entries) {
                        res.bookmark = Some(bm.encode_token());
                    }
                }
                Ok(Some(res))
            }
            ClusterStatement::ScatterRead {
                collection,
                is_count_star,
                has_filter,
                limit,
            } => {
                let coll_id = CollectionId::new(&collection)
                    .map_err(|e| RedDBError::InvalidOperation(e.to_string()))?;
                if read_pref.uses_mirrors() {
                    if self.catalog.read().ranges_for(&coll_id).next().is_none() {
                        self.require_complete_local_collection(&collection)?;
                        return Ok(None);
                    }
                    let has_system_time = parsed_expr
                        .as_ref()
                        .and_then(crate::cluster::follower_read::extract_system_time_clause)
                        .is_some();
                    match self.execute_mirror_scatter_read(
                        &coll_id,
                        sql,
                        params,
                        parsed_expr.clone(),
                        is_count_star,
                        has_filter,
                        limit,
                        local_only,
                        read_pref,
                    ) {
                        Ok(res) => return Ok(Some(res)),
                        Err(err)
                            if has_system_time
                                && !local_only
                                && e2e_wiring::is_follower_read_fallback_error(&err) =>
                        {
                            self.follower_read_metrics.record_owner_fallback_read();
                            let _owner_guard = ClusterReadContextGuard::enter(
                                ClusterReadPreference::OwnerStrong,
                                true,
                            );
                            let res = self.execute_scatter_read(
                                &coll_id,
                                sql,
                                params,
                                parsed_expr,
                                is_count_star,
                                has_filter,
                                limit,
                                local_only,
                            )?;
                            return Ok(Some(res));
                        }
                        Err(err) => return Err(err),
                    }
                }
                if !local_only
                    && crate::runtime::execution_context::current_auth_identity().is_some()
                    && Self::collection_requires_client_identity(runtime, &collection)
                    && !self.can_forward_client_identity()
                    && self
                        .catalog
                        .read()
                        .ranges_for(&coll_id)
                        .any(|range| range.owner() != &self.local_identity)
                {
                    return Err(RedDBError::Query(format!(
                        "authenticated query on protected collection '{collection}' must target locally owned ranges"
                    )));
                }
                if self.catalog.read().ranges_for(&coll_id).next().is_none() {
                    self.require_complete_local_collection(&collection)?;
                    return Ok(None);
                }
                if !local_only {
                    if let Some(isolation) = self.active_cluster_snapshot_isolation(runtime) {
                        let has_remote_owner = self
                            .catalog
                            .read()
                            .ranges_for(&coll_id)
                            .any(|range| range.owner() != &self.local_identity);
                        if has_remote_owner {
                            return Err(self.reject_cluster_snapshot_read(
                                connection_id,
                                isolation,
                                &collection,
                            ));
                        }
                    }
                }
                let res = self.execute_scatter_read(
                    &coll_id,
                    sql,
                    params,
                    parsed_expr,
                    is_count_star,
                    has_filter,
                    limit,
                    local_only,
                )?;
                Ok(Some(res))
            }
            ClusterStatement::ScatterWrite {
                collection,
                is_delete,
            } => {
                if in_transaction {
                    self.txn_aborted.lock().insert(connection_id);
                    return Err(RedDBError::InvalidOperation(
                        "unsupported in cluster transaction: secondary-key UPDATE/DELETE across sharded ranges requires shard-key equality"
                            .to_string(),
                    ));
                }
                let coll_id = CollectionId::new(&collection)
                    .map_err(|e| RedDBError::InvalidOperation(e.to_string()))?;
                if !local_only
                    && crate::runtime::execution_context::current_auth_identity().is_some()
                    && Self::collection_requires_client_identity(runtime, &collection)
                    && !self.can_forward_client_identity()
                    && self
                        .catalog
                        .read()
                        .ranges_for(&coll_id)
                        .any(|range| range.owner() != &self.local_identity)
                {
                    return Err(RedDBError::Query(format!(
                        "authenticated query on protected collection '{collection}' must target locally owned ranges"
                    )));
                }
                if self.catalog.read().ranges_for(&coll_id).next().is_none() {
                    self.require_complete_local_collection(&collection)?;
                    if !local_only && runtime.db().store().get_collection(&collection).is_some() {
                        let col = self.shard_column_for(&collection);
                        self.block_on_cluster(self.ensure_collection_placed(&collection, &col))??;
                    } else if runtime.db().store().get_collection(&collection).is_none() {
                        return Ok(None);
                    } else {
                        return Err(RedDBError::Query(SCATTER_UNAVAILABLE.into()));
                    }
                }
                let res = self.execute_scatter_write(
                    &coll_id,
                    sql,
                    params,
                    parsed_expr,
                    is_delete,
                    requested_commit_policy,
                    incoming_hops,
                    local_only,
                )?;
                Ok(Some(res))
            }
            ClusterStatement::VectorSearch {
                collection,
                k,
                is_hybrid,
            } => {
                let coll_id = CollectionId::new(&collection)
                    .map_err(|e| RedDBError::InvalidOperation(e.to_string()))?;
                if self.catalog.read().ranges_for(&coll_id).next().is_none() {
                    self.require_complete_local_collection(&collection)?;
                    return Ok(None);
                }
                if !local_only
                    && !read_pref.uses_mirrors()
                    && crate::runtime::execution_context::current_auth_identity().is_some()
                    && Self::collection_requires_client_identity(runtime, &collection)
                    && !self.can_forward_client_identity()
                    && self
                        .catalog
                        .read()
                        .ranges_for(&coll_id)
                        .any(|range| range.owner() != &self.local_identity)
                {
                    return Err(RedDBError::Query(format!(
                        "authenticated query on protected collection '{collection}' must target locally owned ranges"
                    )));
                }
                if !local_only {
                    if let Some(isolation) = self.active_cluster_snapshot_isolation(runtime) {
                        let has_remote = self.catalog.read().ranges_for(&coll_id).any(|range| {
                            if read_pref.uses_mirrors() {
                                range.role_of(&self.local_identity) != RangeRole::Replica
                            } else {
                                range.owner() != &self.local_identity
                            }
                        });
                        if has_remote {
                            return Err(self.reject_cluster_snapshot_read(
                                connection_id,
                                isolation,
                                &collection,
                            ));
                        }
                    }
                }
                let res = self.execute_vector_search(
                    &coll_id,
                    sql,
                    params,
                    parsed_expr,
                    k,
                    is_hybrid,
                    local_only,
                    read_pref,
                )?;
                Ok(Some(res))
            }
        }
    }
    fn active_cluster_snapshot_isolation(
        &self,
        runtime: &RedDBRuntime,
    ) -> Option<crate::storage::transaction::IsolationLevel> {
        if self.config.enable_distributed_txn {
            return None;
        }
        use crate::storage::transaction::IsolationLevel;
        match runtime.transaction_characteristics() {
            Some((iso @ (IsolationLevel::SnapshotIsolation | IsolationLevel::Serializable), _)) => {
                Some(iso)
            }
            _ => None,
        }
    }
    pub(crate) fn in_usable_transaction(&self, runtime: &RedDBRuntime) -> bool {
        runtime.transaction_characteristics().is_some()
            && !self
                .txn_aborted
                .lock()
                .contains(&crate::runtime::execution_context::current_connection_id())
    }
    pub(crate) fn has_copy_of_every_range(&self, collection: &str) -> bool {
        let Ok(id) = CollectionId::new(collection) else {
            return false;
        };
        let catalog = self.catalog.read();
        let mut ranges = catalog.ranges_for(&id).peekable();
        ranges.peek().is_some()
            && ranges.all(|range| {
                matches!(
                    range.role_of(&self.local_identity),
                    RangeRole::Owner | RangeRole::Replica
                )
            })
            && !self.collection_install_incomplete(collection)
    }
    fn reject_cluster_snapshot_read(
        &self,
        connection_id: u64,
        isolation: crate::storage::transaction::IsolationLevel,
        collection: &str,
    ) -> RedDBError {
        let label = match isolation {
            crate::storage::transaction::IsolationLevel::Serializable => "SERIALIZABLE",
            _ => "REPEATABLE READ",
        };
        self.txn_aborted.lock().insert(connection_id);
        RedDBError::InvalidOperation(format!(
            "unsupported in a cluster: a {label} transaction can't read `{collection}` here, because the rows are on more than one server. Read it outside a transaction, or start the transaction with BEGIN ISOLATION LEVEL READ COMMITTED (a plain BEGIN uses REPEATABLE READ)"
        ))
    }
    #[allow(clippy::too_many_arguments)]
    fn execute_local_single_key(
        self: &Arc<Self>,
        coll_id: &CollectionId,
        shard_key: &[u8],
        range_id: RangeId,
        epoch: OwnershipEpoch,
        sql: &str,
        params: &[Value],
        parsed_expr: Option<QueryExpr>,
        is_write: bool,
        requested_commit_policy: Option<CommitPolicy>,
    ) -> RedDBResult<RuntimeQueryResult> {
        let runtime = self.runtime_ref()?;
        self.check_rows_of_subqueries_are_here(coll_id, parsed_expr.as_ref(), |role| {
            role == RangeRole::Owner
        })?;
        if !is_write {
            let generation = self.collection_read_generation(coll_id.as_str());
            let check_owner = || {
                let catalog = self.catalog.read();
                if !catalog
                    .route_shard_key(coll_id, shard_key)
                    .is_some_and(|r| {
                        r.range_id() == range_id
                            && r.epoch() == epoch
                            && r.owner() == &self.local_identity
                    })
                {
                    return Err(RedDBError::Query(SCATTER_UNAVAILABLE.into()));
                }
                self.require_complete_range(coll_id.as_str(), range_id)
            };
            check_owner()?;
            match self.gate_local_causal_read(
                coll_id.as_str(),
                &[range_id.value()],
                false,
                Some(&self.config.node_id),
            )? {
                LocalCausalGateOutcome::ProceedFresh => {}
                LocalCausalGateOutcome::ProceedStale { observed } => {
                    self.record_stale_read_freshness(&self.config.node_id, observed.applied_lsn, 0);
                }
                LocalCausalGateOutcome::RouteToOwner => {
                    check_owner()?;
                    return Err(RedDBError::Query(format!(
                        "{CAUSAL_BOOKMARK_TIMEOUT}: owner range {}/{} behind requested causal bookmark",
                        coll_id.as_str(),
                        range_id.value()
                    )));
                }
            }
            let _guard = LocalExecGuard::enter();
            let result = match parsed_expr {
                Some(expr) => runtime.execute_prepared_query(sql, expr),
                None => runtime.execute_query_with_params(sql, params),
            }?;
            check_owner()?;
            self.check_read_generation(coll_id.as_str(), generation)?;
            return Ok(result);
        }
        let fanout_group_op: Option<(String, String, Option<String>, bool)> = match parsed_expr
            .as_ref()
        {
            Some(QueryExpr::QueueCommand(reddb_rql::ast::QueueCommand::GroupSeek {
                queue,
                group,
                ..
            })) => Some((queue.clone(), group.clone(), None, true)),
            Some(QueryExpr::QueueCommand(reddb_rql::ast::QueueCommand::Ack {
                queue,
                group,
                delivery_id,
                ..
            })) if crate::runtime::primary_queue_store::PrimaryQueueStore::new(runtime.clone())
                .is_fanout_queue(queue) =>
            {
                Some((queue.clone(), group.clone(), delivery_id.clone(), false))
            }
            Some(QueryExpr::QueueCommand(reddb_rql::ast::QueueCommand::AckBatch {
                queue,
                group,
                ..
            })) if crate::runtime::primary_queue_store::PrimaryQueueStore::new(runtime.clone())
                .is_fanout_queue(queue) =>
            {
                Some((queue.clone(), group.clone(), None, false))
            }
            _ => None,
        };
        if let Some((queue_name, group_hint, delivery_hint, allow_regression)) = fanout_group_op {
            let effective_policy =
                requested_commit_policy.unwrap_or(self.config.default_commit_policy);
            if self.supervisor.inventory_id().is_some() {
                let peers = self.degraded_write_peers(coll_id, range_id, epoch, effective_policy);
                if !peers.is_empty()
                    && !self.peers_reachable(
                        peers,
                        Instant::now() + Duration::from_millis(CLUSTER_RPC_TIMEOUT_MS),
                    )?
                {
                    return Err(RedDBError::Query(MIRROR_QUORUM_UNAVAILABLE.into()));
                }
            }
            let _write = self.track_write();
            let range_lock = self.range_write_lock(coll_id.as_str(), range_id.value());
            let mut write_state = range_lock.lock();
            self.require_complete_range(coll_id.as_str(), range_id)?;
            let (replica_addrs, needed_remote_acks) = {
                let catalog = self.catalog.read();
                let range = catalog
                    .admit_public_write(&self.local_identity, coll_id, shard_key, epoch)
                    .map_err(|reject| match reject {
                        crate::cluster::RangeWriteReject::NotOwner {
                            collection,
                            range_id,
                            owner,
                            ..
                        } => {
                            let slot = Some(u64::from(hash_shard_key_to_slot(shard_key).value()));
                            let owner_id = node_id_from_identity(&owner);
                            let owner_addr = self
                                .peer_info(&owner_id)
                                .map(|p| p.preferred_client_addr())
                                .unwrap_or(owner_id);
                            RedDBError::MovedRedirect(MovedRedirect {
                                slot,
                                collection: collection.as_str().to_string(),
                                range_id: range_id.value(),
                                owner_addr,
                                ownership_epoch: epoch.value(),
                                catalog_version: catalog.topology_snapshot().version().value(),
                                reason: "not_owner".to_string(),
                            })
                        }
                        other => RedDBError::ReadOnly(other.to_string()),
                    })?;
                write_state.targets(self, range, effective_policy)?
            };
            if !self.supervisor.has_valid_cluster_lease() {
                return Err(RedDBError::ReadOnly(format!(
                    "cluster owner lease expired for {}/{} — self-fenced until quorum is restored",
                    coll_id, range_id
                )));
            }
            let pqs = crate::runtime::primary_queue_store::PrimaryQueueStore::new(runtime.clone());
            let resolved_group =
                pqs.resolve_fanout_ack_group(&queue_name, &group_hint, delivery_hint.as_deref());
            let result = {
                let _guard = LocalExecGuard::enter();
                match parsed_expr {
                    Some(expr) => runtime.execute_prepared_query(sql, expr),
                    None => runtime.execute_query_with_params(sql, params),
                }?
            };
            let resolved_group = resolved_group.unwrap_or(group_hint);
            let state = pqs.snapshot_fanout_group_durable_state(&queue_name, &resolved_group);
            let sync_seq = self.next_fanout_sync_seq(&queue_name, &resolved_group);
            let payload = ReplicatedFanoutGroupSync {
                queue: queue_name.clone(),
                group: resolved_group.clone(),
                range_id: range_id.value(),
                ownership_epoch: epoch.value(),
                sync_seq,
                allow_regression,
                state,
            };
            let encoded_sql = format!(
                "{INTERNAL_FANOUT_GROUP_SYNC_PREFIX}{}",
                serde_json::to_string(&payload).map_err(|e| RedDBError::Internal(e.to_string()))?
            );
            drop(write_state);
            self.block_on_cluster(self.broadcast_fanout_group_sync(
                &queue_name,
                &resolved_group,
                range_id.value(),
                &encoded_sql,
                replica_addrs,
                needed_remote_acks,
            ))??;
            let origin_region = self.effective_origin_region();
            self.placement_telemetry.record_range_write(
                coll_id.as_str(),
                range_id.value(),
                &origin_region,
                1,
                now_epoch_ms(),
            );
            return Ok(result);
        }
        if self.supervisor.inventory_id().is_some() {
            let policy = requested_commit_policy.unwrap_or(self.config.default_commit_policy);
            let peers = self.degraded_write_peers(coll_id, range_id, epoch, policy);
            if !peers.is_empty()
                && !self.peers_reachable(
                    peers,
                    Instant::now() + Duration::from_millis(CLUSTER_RPC_TIMEOUT_MS),
                )?
            {
                return Err(RedDBError::Query(MIRROR_QUORUM_UNAVAILABLE.into()));
            }
        }
        let stmt_type = classify_write_statement_type(sql, parsed_expr.as_ref());
        let op_dedup_payload = if crate::server::query_envelope::current_query_request_options()
            .and_then(|opts| opts.operation_id)
            .is_some()
        {
            Some(canonical_op_dedup_payload(sql, params)?)
        } else {
            None
        };
        let (mut result, bookmark) = self.execute_local_range_write_with_dedup_and_bookmark(
            coll_id,
            shard_key,
            range_id,
            epoch,
            requested_commit_policy,
            batch_insert::owner_ack_budget(self.supervisor.inventory_id().is_some(), sql.len()),
            op_dedup_payload.as_deref(),
            |committed_lsn, summary| {
                let mut res = RuntimeQueryResult::dml_result(
                    sql.to_string(),
                    summary.affected_rows,
                    stmt_type,
                    "cluster-op-dedup-replay",
                );
                res.bookmark = Some(format!(
                    "{}:{}:{}",
                    summary.ownership_epoch,
                    range_id.value(),
                    committed_lsn
                ));
                Ok(res)
            },
            || {
                let before = runtime.cdc_current_lsn();
                let is_kv_write = matches!(
                    parsed_expr,
                    Some(QueryExpr::KvCommand(
                        KvCommand::Put {
                            model: crate::catalog::CollectionModel::KV,
                            ..
                        } | KvCommand::Incr {
                            model: crate::catalog::CollectionModel::KV,
                            ..
                        } | KvCommand::Cas {
                            model: crate::catalog::CollectionModel::KV,
                            ..
                        }
                    ))
                ) || (parsed_expr.is_none()
                    && runtime
                        .db()
                        .collection_contract_arc(coll_id.as_str())
                        .is_some_and(|contract| {
                            contract.declared_model == crate::catalog::CollectionModel::KV
                        }));
                let is_config_write = matches!(parsed_expr, Some(QueryExpr::ConfigCommand(_)))
                    || (parsed_expr.is_none()
                        && runtime
                            .db()
                            .collection_contract_arc(coll_id.as_str())
                            .is_some_and(|contract| {
                                contract.declared_model == crate::catalog::CollectionModel::CONFIG
                            }));
                let prior_kv_id = if is_kv_write {
                    std::str::from_utf8(shard_key)
                        .ok()
                        .and_then(|key| runtime.get_kv(coll_id.as_str(), key).ok().flatten())
                        .map(|(_, id)| id)
                } else {
                    None
                };
                let capture = runtime.current_xid().is_none()
                    && match &parsed_expr {
                        Some(QueryExpr::Insert(query)) => query.on_conflict.is_some(),
                        None => true,
                        _ => false,
                    };
                let write = || match parsed_expr {
                    Some(expr) => runtime.execute_prepared_query(sql, expr),
                    None => runtime.execute_query_with_params(sql, params),
                };
                let (result, captured) = if capture {
                    batch_insert::capture_insert(
                        coll_id.as_str(),
                        &self.shard_column_for(coll_id.as_str()),
                        write,
                    )?
                } else {
                    (write()?, None)
                };
                let cdc = if let Some(batch) = &captured {
                    if result.affected_rows != batch.inserted.len() as u64 {
                        return Err(RedDBError::Query(FORWARD_UNCERTAIN.into()));
                    }
                    Vec::new()
                } else {
                    runtime.cdc_poll(before, 4096)
                };
                let replaced_kv_delete = if result.affected_rows > 0 {
                    if let Some(old_id) = prior_kv_id {
                        let has_insert = cdc.iter().any(|event| {
                            event.collection == coll_id.as_str()
                                && event.operation == ChangeOperation::Insert
                        });
                        let already_deleted = cdc.iter().any(|event| {
                            event.collection == coll_id.as_str()
                                && event.operation == ChangeOperation::Delete
                                && event.entity_id == old_id.raw()
                        });
                        let removed = has_insert
                            && !already_deleted
                            && runtime
                                .db()
                                .store()
                                .try_get(coll_id.as_str(), old_id, usize::MAX)
                                .map_err(RedDBError::from)?
                                .is_none();
                        removed.then(|| (ChangeOperation::Delete, old_id.raw(), "kv".to_string()))
                    } else {
                        None
                    }
                } else {
                    None
                };
                let batch = captured.unwrap_or_default();
                let changes = replaced_kv_delete
                    .into_iter()
                    .chain(
                        cdc.into_iter()
                            .filter(move |event| {
                                event.collection == coll_id.as_str()
                                    && !(is_config_write
                                        && (event.kv.is_some() || event.entity_kind == "kv"))
                                    && (!is_kv_write
                                        || event.operation != ChangeOperation::Delete
                                        || prior_kv_id
                                            .is_some_and(|id| id.raw() == event.entity_id))
                            })
                            .map(|event| (event.operation, event.entity_id, event.entity_kind)),
                    )
                    .chain(
                        batch
                            .inserted
                            .into_iter()
                            .map(|id| (ChangeOperation::Insert, id, "row".into())),
                    )
                    .chain(
                        batch
                            .skipped
                            .into_iter()
                            .map(|id| (ChangeOperation::Update, id, "row".into())),
                    );
                let affected = result.affected_rows;
                Ok((result, affected, changes))
            },
        )?;
        if let Some(bm) = bookmark {
            result.bookmark = Some(bm.encode_token());
        }
        Ok(result)
    }
    #[allow(clippy::too_many_arguments)]
    fn execute_local_range_write<R, I>(
        self: &Arc<Self>,
        coll_id: &CollectionId,
        shard_key: &[u8],
        range_id: RangeId,
        epoch: OwnershipEpoch,
        requested_commit_policy: Option<CommitPolicy>,
        ack_timeout: Duration,
        write: impl FnOnce() -> RedDBResult<(R, u64, I)>,
    ) -> RedDBResult<R>
    where
        I: Iterator<Item = (ChangeOperation, u64, String)>,
    {
        self.execute_local_range_write_inner_with_bookmark(
            coll_id,
            Some(shard_key),
            range_id,
            epoch,
            requested_commit_policy,
            ack_timeout,
            None,
            |_, _| Err(RedDBError::Internal("unexpected op_dedup replay".into())),
            write,
        )
        .map(|(result, _)| result)
    }
    #[allow(clippy::too_many_arguments)]
    fn execute_local_range_write_with_dedup_and_bookmark<R, I>(
        self: &Arc<Self>,
        coll_id: &CollectionId,
        shard_key: &[u8],
        range_id: RangeId,
        epoch: OwnershipEpoch,
        requested_commit_policy: Option<CommitPolicy>,
        ack_timeout: Duration,
        op_dedup_payload: Option<&[u8]>,
        on_op_duplicate: impl FnOnce(u64, crate::cluster::op_dedup::OpOutcomeSummary) -> RedDBResult<R>,
        write: impl FnOnce() -> RedDBResult<(R, u64, I)>,
    ) -> RedDBResult<(R, Option<RangeCausalBookmark>)>
    where
        I: Iterator<Item = (ChangeOperation, u64, String)>,
    {
        self.execute_local_range_write_inner_with_bookmark(
            coll_id,
            Some(shard_key),
            range_id,
            epoch,
            requested_commit_policy,
            ack_timeout,
            op_dedup_payload,
            on_op_duplicate,
            write,
        )
    }
    #[allow(clippy::too_many_arguments)]
    fn execute_local_range_write_for_range_with_bookmark<R, I>(
        self: &Arc<Self>,
        coll_id: &CollectionId,
        range_id: RangeId,
        epoch: OwnershipEpoch,
        requested_commit_policy: Option<CommitPolicy>,
        ack_timeout: Duration,
        write: impl FnOnce() -> RedDBResult<(R, u64, I)>,
    ) -> RedDBResult<(R, Option<RangeCausalBookmark>)>
    where
        I: Iterator<Item = (ChangeOperation, u64, String)>,
    {
        self.execute_local_range_write_inner_with_bookmark(
            coll_id,
            None,
            range_id,
            epoch,
            requested_commit_policy,
            ack_timeout,
            None,
            |_, _| Err(RedDBError::Internal("unexpected op_dedup replay".into())),
            write,
        )
    }
    #[allow(clippy::too_many_arguments)]
    fn execute_local_range_write_inner_with_bookmark<R, I>(
        self: &Arc<Self>,
        coll_id: &CollectionId,
        shard_key: Option<&[u8]>,
        range_id: RangeId,
        epoch: OwnershipEpoch,
        requested_commit_policy: Option<CommitPolicy>,
        ack_timeout: Duration,
        op_dedup_payload: Option<&[u8]>,
        on_op_duplicate: impl FnOnce(u64, crate::cluster::op_dedup::OpOutcomeSummary) -> RedDBResult<R>,
        write: impl FnOnce() -> RedDBResult<(R, u64, I)>,
    ) -> RedDBResult<(R, Option<RangeCausalBookmark>)>
    where
        I: Iterator<Item = (ChangeOperation, u64, String)>,
    {
        let runtime = self.runtime_ref()?;
        if runtime.current_xid().is_some() {
            let connection_id = crate::runtime::execution_context::current_connection_id();
            return Err(self.reject_cluster_txn_write(
                connection_id,
                "range write",
                coll_id.as_str(),
            ));
        }
        let _write = self.track_write();
        let range_lock = self.range_write_lock(coll_id.as_str(), range_id.value());
        let mut write_state = range_lock.lock();
        self.require_complete_range(coll_id.as_str(), range_id)?;
        self.strict_writes
            .check_write_admitted(coll_id.as_str(), range_id.value())?;
        let strict_cfg = self
            .strict_writes
            .range_config(coll_id.as_str(), range_id.value());
        let effective_policy = requested_commit_policy.unwrap_or(self.config.default_commit_policy);
        let (
            mut replica_addrs,
            needed_remote_acks,
            range_slot_start,
            range_slot_end,
            range_ordered_bounds,
            catalog_version,
        ) = {
            let catalog = self.catalog.read();
            let catalog_version = catalog.topology_snapshot().version().value();
            let range = if let Some(key) = shard_key {
                catalog
                    .admit_public_write(&self.local_identity, coll_id, key, epoch)
                    .map_err(|reject| match reject {
                        crate::cluster::RangeWriteReject::NotOwner {
                            collection,
                            range_id,
                            owner,
                            ..
                        } => {
                            let slot = Some(u64::from(hash_shard_key_to_slot(key).value()));
                            let owner_id = node_id_from_identity(&owner);
                            let owner_addr = self
                                .peer_info(&owner_id)
                                .map(|p| p.preferred_client_addr())
                                .unwrap_or(owner_id);
                            RedDBError::MovedRedirect(MovedRedirect {
                                slot,
                                collection: collection.as_str().to_string(),
                                range_id: range_id.value(),
                                owner_addr,
                                ownership_epoch: epoch.value(),
                                catalog_version: catalog.topology_snapshot().version().value(),
                                reason: "not_owner".to_string(),
                            })
                        }
                        other => RedDBError::ReadOnly(other.to_string()),
                    })?
            } else {
                let range = catalog
                    .range(coll_id, range_id)
                    .ok_or_else(|| RedDBError::Query(SCATTER_UNAVAILABLE.into()))?;
                let role = range.role_of(&self.local_identity);
                if !role.may_write_public() {
                    let owner_id = node_id_from_identity(range.owner());
                    let owner_addr = self
                        .peer_info(&owner_id)
                        .map(|p| p.preferred_client_addr())
                        .unwrap_or(owner_id);
                    return Err(RedDBError::MovedRedirect(MovedRedirect {
                        slot: None,
                        collection: coll_id.as_str().to_string(),
                        range_id: range_id.value(),
                        owner_addr,
                        ownership_epoch: range.epoch().value(),
                        catalog_version: catalog.topology_snapshot().version().value(),
                        reason: "not_owner".to_string(),
                    }));
                }
                if range.epoch() != epoch {
                    return Err(RedDBError::ReadOnly(format!(
                        "stale ownership epoch for {}/{}: expected {}, current {}",
                        coll_id,
                        range_id.value(),
                        epoch.value(),
                        range.epoch().value()
                    )));
                }
                range
            };
            let ordered_bounds =
                (range.shard_key_mode() == ShardKeyMode::Ordered).then(|| range.bounds().clone());
            let (slot_start, slot_end) = if ordered_bounds.is_some() {
                (0, PRODUCTION_HASH_SLOT_COUNT)
            } else {
                let start = match range.bounds().lower() {
                    RangeBound::Min => 0,
                    RangeBound::Key(bytes) if bytes.len() >= 2 => {
                        u16::from_be_bytes([bytes[0], bytes[1]])
                    }
                    _ => 0,
                };
                let end = match range.bounds().upper() {
                    RangeBound::Max => PRODUCTION_HASH_SLOT_COUNT,
                    RangeBound::Key(bytes) if bytes.len() >= 2 => {
                        u16::from_be_bytes([bytes[0], bytes[1]])
                    }
                    _ => PRODUCTION_HASH_SLOT_COUNT,
                };
                (start, end)
            };
            if let Some(reason) = self.regional_halt_reason(coll_id.as_str(), range_id.value()) {
                return Err(RedDBError::ReadOnly(format!(
                    "regional strict writes halted for `{}`/{}: {reason}",
                    coll_id.as_str(),
                    range_id.value()
                )));
            }
            let (addrs, needed) = write_state.targets(self, range, effective_policy)?;
            (
                addrs,
                needed,
                slot_start,
                slot_end,
                ordered_bounds,
                catalog_version,
            )
        };
        if let Some(ref cfg) = strict_cfg {
            self.extend_strict_replica_addrs(cfg, &mut replica_addrs);
        }
        if !self.supervisor.has_valid_cluster_lease() {
            return Err(RedDBError::ReadOnly(format!(
                "cluster owner lease expired for {}/{} — self-fenced until quorum is restored",
                coll_id, range_id
            )));
        }
        let coll_name = coll_id.as_str().to_string();
        let shard_col = self.shard_column_for(&coll_name);
        let time_bucket_ns = self.time_bucket_ns_for(&coll_name);
        let ordered_spec = self.ordered_partition_spec_for(&coll_name);
        let db_for_fsync = runtime.db();
        let store_for_fsync = db_for_fsync.store();
        let op_dedup_req: Option<(String, u64, [u8; 32])> =
            if let Some(payload_bytes) = op_dedup_payload {
                crate::server::query_envelope::current_query_request_options()
                    .and_then(|opts| {
                        opts.operation_id
                            .map(|id| (id, opts.operation_created_at_ms))
                    })
                    .map(|(op_id, created_at_opt)| {
                        let created_at_ms = created_at_opt
                            .filter(|&ts| ts > 0)
                            .unwrap_or_else(|| now_epoch_ms().max(1));
                        let payload_hash = crate::cluster::op_dedup::compute_request_fingerprint(
                            &coll_name,
                            range_id.value(),
                            payload_bytes,
                        );
                        (op_id, created_at_ms, payload_hash)
                    })
            } else {
                None
            };
        if let Some((ref op_id, created_at_ms, payload_hash)) = op_dedup_req {
            match self.op_dedup.precheck_operation(
                &store_for_fsync,
                &coll_name,
                range_id.value(),
                op_id,
                payload_hash,
                created_at_ms,
            )? {
                strict_write::OpDedupPrecheck::New => {}
                strict_write::OpDedupPrecheck::DuplicateReplay {
                    committed_lsn,
                    result_summary,
                } => {
                    drop(write_state);
                    let replay_bookmark = if committed_lsn > 0 && result_summary.ownership_epoch > 0
                    {
                        RangeCausalBookmark::single(
                            catalog_version,
                            RangeBookmarkEntry::for_collection(
                                &coll_name,
                                range_id.value(),
                                result_summary.ownership_epoch,
                                committed_lsn,
                            ),
                        )
                        .ok()
                    } else {
                        None
                    };
                    let res = on_op_duplicate(committed_lsn, result_summary)?;
                    return Ok((res, replay_bookmark));
                }
                strict_write::OpDedupPrecheck::ConflictPayloadMismatch => {
                    return Err(RedDBError::InvalidOperation(format!(
                        "operation_id {op_id:?} already committed for {coll_name}/{} with a conflicting payload",
                        range_id.value()
                    )));
                }
                strict_write::OpDedupPrecheck::RejectedExpired => {
                    return Err(RedDBError::InvalidOperation(format!(
                        "operation_id {op_id:?} timestamp {created_at_ms} is below dedup retention floor for {coll_name}/{}",
                        range_id.value()
                    )));
                }
            }
        }
        let (
            result,
            ack_waiters,
            highest_range_lsn,
            inserted_entity_ids,
            expected,
            captured_data_records,
            staged_op_dedup,
            pending_local_fsyncs,
        ) = {
            let term = self.supervisor.current_term().max(1);
            let fsync_scope = store_for_fsync.begin_deferred_fsync_scope();
            let (result, expected, changes) = {
                let _guard = LocalExecGuard::enter();
                write()?
            };
            self.invalidate_bloom_range(&coll_name, range_id.value());
            let db_snap = runtime.db();
            let store = db_snap.store();
            let format_version = store.format_version();
            let timestamp = now_epoch_ms();
            let mut data_records = Vec::new();
            let mut inserted_ids = Vec::new();
            let mut highest_lsn = 0u64;
            let mut series_tags_cache: Option<HashMap<u64, HashMap<String, String>>> = None;
            let has_op_dedup = op_dedup_req.is_some();
            for (operation, entity_id, entity_kind) in changes {
                let entity_opt = mirror_change_entity_cached(
                    &store,
                    &coll_name,
                    operation,
                    entity_id,
                    &entity_kind,
                    &mut series_tags_cache,
                )?;
                if operation != ChangeOperation::Delete && entity_opt.is_none() {
                    continue;
                }
                let entity_id = entity_opt.as_ref().map_or(entity_id, |e| e.id.raw());
                if let Some(ref entity) = entity_opt {
                    if let (Some(ref pspec), Some(ref obounds)) =
                        (&ordered_spec, &range_ordered_bounds)
                    {
                        if let Some(ent_key) =
                            Self::encode_entity_partition_routing_key(pspec, entity)
                        {
                            if !obounds.contains(&ent_key) {
                                continue;
                            }
                        }
                    } else if let Some(ent_key) =
                        extract_entity_shard_key_for_collection(entity, &shard_col, time_bucket_ns)
                    {
                        let slot = hash_shard_key_to_slot(&ent_key).value();
                        if slot < range_slot_start || slot >= range_slot_end {
                            continue;
                        }
                    }
                }
                if operation == ChangeOperation::Insert {
                    inserted_ids.push(EntityId::new(entity_id));
                }
                let range_lsn = if has_op_dedup {
                    0
                } else {
                    let lsn = self.next_range_lsn(&coll_name, range_id.value());
                    highest_lsn = highest_lsn.max(lsn);
                    lsn
                };
                let version = if entity_kind == RANGE_METRICS_KIND {
                    RANGE_METRICS_FORMAT
                } else {
                    format_version
                };
                let entity_bytes = entity_opt
                    .as_ref()
                    .map(|e| UnifiedStore::serialize_entity(e, version));
                let metadata = if entity_opt.is_some() {
                    store
                        .try_get_metadata(&coll_name, EntityId::new(entity_id), usize::MAX)?
                        .map(|m| {
                            crate::replication::cdc::server_json_to_wire_json(
                                crate::application::entity::metadata_to_json(&m),
                            )
                        })
                } else {
                    None
                };
                let record = ChangeRecord {
                    term,
                    lsn: range_lsn,
                    timestamp,
                    operation,
                    collection: coll_name.clone(),
                    entity_id,
                    entity_kind,
                    entity_bytes,
                    metadata,
                    range_id: Some(range_id.value()),
                    ownership_epoch: Some(epoch.value()),
                    ..Default::default()
                };
                data_records.push(record);
            }
            let captured_data_records = data_records.len();
            let mut staged_op_dedup = None;
            let mut records = if let Some((ref op_id, created_at_ms, payload_hash)) = op_dedup_req {
                let tx_lsn = self.next_range_lsn(&coll_name, range_id.value());
                highest_lsn = tx_lsn;
                for rec in &mut data_records {
                    rec.lsn = tx_lsn;
                }
                let outcome_digest = compute_op_dedup_outcome_digest(
                    &coll_name,
                    range_id.value(),
                    epoch.value(),
                    tx_lsn,
                    expected,
                    payload_hash,
                );
                let (op_record, dedup_change_record) =
                    if UnifiedStore::deferred_store_wal_capture_active() {
                        self.op_dedup.stage_and_build_change_record_with_outcome(
                            &store,
                            &coll_name,
                            range_id.value(),
                            epoch.value(),
                            term,
                            tx_lsn,
                            op_id,
                            payload_hash,
                            created_at_ms,
                            expected,
                            outcome_digest,
                        )?
                    } else {
                        let capture =
                            crate::storage::unified::store::StoreWalCaptureGuard::begin(None);
                        let pair = self.op_dedup.stage_and_build_change_record_with_outcome(
                            &store,
                            &coll_name,
                            range_id.value(),
                            epoch.value(),
                            term,
                            tx_lsn,
                            op_id,
                            payload_hash,
                            created_at_ms,
                            expected,
                            outcome_digest,
                        )?;
                        let op_wal_actions = capture.finish();
                        store
                            .append_deferred_store_wal_actions(op_wal_actions)
                            .map_err(|err| {
                                RedDBError::Internal(format!("persist op_dedup wal actions: {err}"))
                            })?;
                        pair
                    };
                staged_op_dedup = Some(op_record);
                let mut members = data_records;
                members.push(dedup_change_record);
                let mut tx_env = ChangeRecord::for_transaction(tx_lsn, timestamp, members)
                    .with_range_authority(range_id.value(), epoch.value())
                    .with_term(term);
                tx_env.collection = coll_name.clone();
                vec![tx_env]
            } else {
                data_records
            };
            let batch_new_records = records.len();
            if highest_lsn > 0 {
                self.record_owner_commit(
                    &coll_name,
                    range_id.value(),
                    term,
                    highest_lsn,
                    epoch.value(),
                    &mut records,
                );
                let tail_hash = records
                    .last()
                    .map(crate::replication::logical::range_position_hash);
                persist_owner_range_cursor(
                    &store,
                    &coll_name,
                    range_id.value(),
                    epoch.value(),
                    term,
                    highest_lsn,
                    tail_hash,
                )?;
            }
            let mut waiters = Vec::new();
            let need_wait = needed_remote_acks > 0 || strict_cfg.is_some();
            if !records.is_empty() {
                let encoded_fragments = self.encode_for_mirrors(&records, batch_new_records);
                if !replica_addrs.is_empty() {
                    let record_count = u32::try_from(records.len()).map_err(|_| {
                        RedDBError::Internal("mirror batch record count overflow".into())
                    })?;
                    let expected_peers =
                        u8::try_from(replica_addrs.len().min(usize::from(u8::MAX)))
                            .unwrap_or(u8::MAX);
                    for addr in &replica_addrs {
                        if let Some(rx) = self.enqueue_mirror_batch_with_receipt(
                            &coll_name,
                            range_id.value(),
                            addr,
                            term,
                            epoch.value(),
                            record_count,
                            Arc::clone(&encoded_fragments),
                            expected_peers,
                            need_wait,
                        ) {
                            waiters.push(rx);
                        }
                    }
                }
            }
            let pending_local_fsyncs = fsync_scope.finish();
            (
                result,
                waiters,
                highest_lsn,
                inserted_ids,
                expected,
                captured_data_records,
                staged_op_dedup,
                pending_local_fsyncs,
            )
        };
        let waiting = (needed_remote_acks > 0 || strict_cfg.is_some()) && highest_range_lsn > 0;
        let _pending = waiting.then(|| write_state.await_ack());
        drop(write_state);
        store_for_fsync
            .complete_deferred_fsyncs(pending_local_fsyncs)
            .map_err(|err| RedDBError::Internal(err.to_string()))?;
        if waiting {
            let strict_ctx = strict_cfg.as_ref().map(|cfg| StrictAckContext {
                collection: &coll_name,
                range_id: range_id.value(),
                owner_replica: ReplicaDescriptor::new(
                    self.config.node_id.clone(),
                    self.replica_region_for(&self.config.node_id, cfg),
                    self.local_durability_class(),
                ),
                config: cfg.clone(),
                target_lsn: highest_range_lsn,
            });
            let (acks, fenced_err, strict_verdict) =
                self.block_on_cluster(self.wait_for_mirror_acks_detailed(
                    ack_waiters,
                    needed_remote_acks,
                    ack_timeout,
                    strict_ctx,
                    |error| {
                        tracing::warn!(
                            collection = %coll_name,
                            range_id = range_id.value(),
                            %error,
                            "range write was not acknowledged by a mirror"
                        );
                    },
                ))?;
            if let Some(msg) = fenced_err {
                if acks == 0 {
                    if !inserted_entity_ids.is_empty() {
                        let mut state = range_lock.lock();
                        state.note_rollback();
                        self.recovery_wal
                            .lock()
                            .forget_range(&coll_name, range_id.value());
                        let _guard = LocalExecGuard::enter();
                        let db = runtime.db();
                        let store = db.store();
                        store
                            .stage_range_cursor(&coll_name, range_id.value(), None)
                            .map_err(|error| RedDBError::CommitUncertain {
                                lsn: highest_range_lsn,
                                detail: format!("invalidate rollback cursor: {error}"),
                            })?;
                        let removed = store
                            .delete_batch(&coll_name, &inserted_entity_ids)
                            .map_err(|error| RedDBError::CommitUncertain {
                                lsn: highest_range_lsn,
                                detail: format!("rollback fenced inserts: {error}"),
                            })?;
                        tracing::warn!(target: "reddb::cluster", collection = %coll_name,
                            range_id = range_id.value(), epoch = epoch.value(), lsn = highest_range_lsn,
                            removed = removed.len(), "rolled back fenced range inserts");
                    }
                    self.sync_from_supervisor_log();
                    return Err(RedDBError::ReadOnly(format!(
                        "range {coll_name}/{} fenced by hot-mirror replica: {msg}",
                        range_id.value()
                    )));
                }
                self.sync_from_supervisor_log();
                return Err(RedDBError::CommitUncertain {
                    lsn: highest_range_lsn,
                    detail: format!(
                        "range {coll_name}/{} partially acknowledged before epoch fence (acks={acks}): {msg}",
                        range_id.value()
                    ),
                });
            }
            if let Some(verdict_res) = strict_verdict {
                match verdict_res? {
                    strict_write::StrictAckVerdict::Satisfied { .. }
                    | strict_write::StrictAckVerdict::NotConfigured => {}
                    strict_write::StrictAckVerdict::Unsatisfied { reason, .. } => {
                        return Err(RedDBError::CommitUncertain {
                            lsn: highest_range_lsn,
                            detail: reason,
                        });
                    }
                }
            }
            if acks < needed_remote_acks {
                return Err(RedDBError::CommitUncertain {
                    lsn: highest_range_lsn,
                    detail: format!(
                        "cluster hot-mirror quorum not met for {coll_name}/{} (acks={acks} needed={needed_remote_acks})",
                        range_id.value()
                    ),
                });
            }
        }
        check_replication_coverage(
            needed_remote_acks,
            expected,
            captured_data_records,
            highest_range_lsn,
        )?;
        if highest_range_lsn > 0 {
            persist_range_committed_lsn(
                &store_for_fsync,
                &coll_name,
                range_id.value(),
                highest_range_lsn,
            )?;
            self.record_local_range_committed_lsn(&coll_name, range_id.value(), highest_range_lsn);
        }
        if let Some(op_record) = staged_op_dedup {
            self.op_dedup
                .record_committed(&coll_name, range_id.value(), op_record);
        }
        let origin_region = self.effective_origin_region();
        self.placement_telemetry.record_range_write(
            &coll_name,
            range_id.value(),
            &origin_region,
            1,
            now_epoch_ms(),
        );
        let bookmark = if highest_range_lsn > 0 && epoch.value() > 0 {
            RangeCausalBookmark::single(
                catalog_version,
                RangeBookmarkEntry::for_collection(
                    &coll_name,
                    range_id.value(),
                    epoch.value(),
                    highest_range_lsn,
                ),
            )
            .ok()
        } else {
            None
        };
        Ok((result, bookmark))
    }
    fn clear_local_txn_tracking(&self, connection_id: u64) {
        self.txn_aborted.lock().remove(&connection_id);
        self.txn_bound_ranges.lock().remove(&connection_id);
        self.txn_begin_sqls.lock().remove(&connection_id);
        self.remote_txn_sessions.lock().remove(&connection_id);
        self.single_range_txns.commit_or_rollback(connection_id);
        let _ = self.dist_txn_coordinator.take_active_txn(connection_id);
    }
    fn upgrade_txn_to_distributed_2pc(
        &self,
        connection_id: u64,
        runtime: &RedDBRuntime,
        incoming_hops: u8,
    ) -> RedDBResult<crate::cluster::dist_txn::DistTxnId> {
        if let Some(session) = self.remote_txn_sessions.lock().remove(&connection_id) {
            let _ = self.forward_remote_txn_statement(
                &session.owner_id,
                session.remote_conn_id,
                "ROLLBACK",
                &[],
                "",
                0,
                0,
                None,
                incoming_hops,
            );
        }
        let begin_sql = self
            .txn_begin_sqls
            .lock()
            .get(&connection_id)
            .cloned()
            .unwrap_or_else(|| "BEGIN".to_owned());
        self.rollback_local_runtime_txn(runtime);
        {
            let _guard = LocalExecGuard::enter();
            runtime.execute_query_with_params(&begin_sql, &[])?;
        }
        self.single_range_txns.commit_or_rollback(connection_id);
        self.txn_bound_ranges.lock().remove(&connection_id);
        let start_hlc = self
            .hlc
            .now()
            .map_err(|err| RedDBError::Internal(format!("dist txn HLC error: {err}")))?;
        Ok(self
            .dist_txn_coordinator
            .begin_or_upgrade_txn(connection_id, start_hlc))
    }
    #[allow(clippy::too_many_arguments)]
    fn forward_remote_txn_statement(
        &self,
        owner_id: &str,
        remote_conn_id: u64,
        sql: &str,
        params: &[Value],
        collection: &str,
        expected_range_id: u64,
        expected_epoch: u64,
        requested_commit_policy: Option<CommitPolicy>,
        incoming_hops: u8,
    ) -> RedDBResult<RuntimeQueryResult> {
        let owner_peer = self.peer_info(owner_id).ok_or_else(|| {
            RedDBError::Query(format!(
                "{OWNER_UNAVAILABLE}: unknown range owner peer `{owner_id}`"
            ))
        })?;
        let params_json = encode_values_json(params)?;
        let raw_policy = requested_commit_policy
            .map(CommitPolicy::detail_label)
            .unwrap_or_default();
        let mut req = ClusterForwardRequest {
            sql: sql.to_string(),
            params_json,
            commit_policy: encode_remote_txn_v1(&raw_policy, remote_conn_id),
            hop: u32::from(incoming_hops.saturating_add(1)),
            collection: collection.to_string(),
            expected_range_id,
            expected_epoch,
            local_only: false,
            ..Default::default()
        };
        let fwd_snap = self.capture_forwarded_identity_snapshot();
        fwd_snap.apply_to(&mut req);
        self.forwarded_requests_total
            .fetch_add(1, Ordering::Relaxed);
        let reply = self
            .block_on_cluster(self.supervisor.send_forward_query_rpc(
                &owner_peer.grpc_addr,
                req,
                Duration::from_millis(CLUSTER_RPC_TIMEOUT_MS),
            ))?
            .map_err(|err| RedDBError::Internal(format!("forward txn RPC to {owner_id}: {err}")))?;
        if !reply.moved_json.is_empty() {
            if let Ok(moved) = reddb_wire::decode_moved_redirect(&reply.moved_json) {
                return Err(RedDBError::MovedRedirect(moved));
            }
        }
        if !reply.ok {
            if reply.error.contains("strict writes halted")
                || reply.error.contains("lease expired")
                || reply.error.contains("fenced")
            {
                return Err(RedDBError::ReadOnly(reply.error));
            }
            return Err(RedDBError::InvalidOperation(reply.error));
        }
        decode_forward_reply_to_runtime_result(sql, reply)
    }
    #[allow(clippy::too_many_arguments)]
    fn execute_txn_single_range_write(
        self: &Arc<Self>,
        connection_id: u64,
        coll_id: &CollectionId,
        shard_key: &[u8],
        sql: &str,
        params: &[Value],
        parsed_expr: Option<QueryExpr>,
        requested_commit_policy: Option<CommitPolicy>,
        incoming_hops: u8,
        local_only: bool,
    ) -> RedDBResult<Option<RuntimeQueryResult>> {
        let runtime = self.runtime_ref()?;
        let collection = coll_id.as_str();
        let allowed_model_for_txn = match parsed_expr.as_ref() {
            Some(QueryExpr::Insert(_) | QueryExpr::Update(_) | QueryExpr::Delete(_)) => true,
            Some(_) => false,
            None => runtime
                .db()
                .collection_contract_arc(collection)
                .is_none_or(|contract| {
                    contract.declared_model.is_table()
                        || contract.declared_model == crate::catalog::CollectionModel::Document
                }),
        };
        if !allowed_model_for_txn {
            return Err(self.reject_cluster_txn_write(connection_id, "write", collection));
        }
        let range_opt = self
            .catalog
            .read()
            .route_shard_key(coll_id, shard_key)
            .cloned();
        let Some(range) = range_opt else {
            self.require_complete_local_collection(collection)?;
            return Ok(None);
        };
        let owner_id = node_id_from_identity(range.owner());
        let range_id_val = range.range_id().value();
        let range_epoch_val = range.epoch().value();
        let stmt_type = classify_write_statement_type(sql, parsed_expr.as_ref());
        let op_kind = if stmt_type == "delete" {
            crate::cluster::dist_txn::IntentOpKind::Delete
        } else {
            crate::cluster::dist_txn::IntentOpKind::Put
        };
        let build_leg = |owner: &str| {
            dist_txn_coordinator::BufferedDistWriteLeg::sql(
                collection,
                range_id_val,
                range_epoch_val,
                owner,
                shard_key.to_vec(),
                op_kind,
                sql,
                params.to_vec(),
            )
        };
        if self.config.enable_distributed_txn
            && !local_only
            && self.dist_txn_coordinator.has_active_txn(connection_id)
        {
            if let Err(err) = self
                .dist_txn_coordinator
                .stage_write_leg(connection_id, build_leg(&owner_id))
            {
                self.txn_aborted.lock().insert(connection_id);
                return Err(RedDBError::InvalidOperation(err));
            }
            return Ok(Some(RuntimeQueryResult::dml_result(
                sql.to_string(),
                1,
                stmt_type,
                "cluster-2pc",
            )));
        }
        let decision = {
            let policy_store = self.placement_policies.read();
            self.single_range_txns.admit_target(
                connection_id,
                &owner_id,
                collection,
                &range,
                Some(&*policy_store),
            )
        };
        if !decision.is_allowed() {
            let can_upgrade = self.config.enable_distributed_txn
                && !local_only
                && matches!(
                    decision,
                    single_range_txn::SingleRangeTxnDecision::RejectCrossRange { .. }
                        | single_range_txn::SingleRangeTxnDecision::RejectNotOwner { .. }
                        | single_range_txn::SingleRangeTxnDecision::RejectNotColocated { .. }
                );
            if can_upgrade {
                self.upgrade_txn_to_distributed_2pc(connection_id, runtime, incoming_hops)?;
                if let Err(err) = self
                    .dist_txn_coordinator
                    .stage_write_leg(connection_id, build_leg(&owner_id))
                {
                    self.txn_aborted.lock().insert(connection_id);
                    return Err(RedDBError::InvalidOperation(err));
                }
                return Ok(Some(RuntimeQueryResult::dml_result(
                    sql.to_string(),
                    1,
                    stmt_type,
                    "cluster-2pc",
                )));
            }
            self.txn_aborted.lock().insert(connection_id);
            return Err(RedDBError::InvalidOperation(decision.to_string()));
        }
        self.txn_bound_ranges
            .lock()
            .entry(connection_id)
            .or_default()
            .insert(collection.to_owned(), (range.range_id(), range.epoch()));
        if owner_id == self.config.node_id {
            if self.remote_txn_sessions.lock().contains_key(&connection_id) {
                self.txn_aborted.lock().insert(connection_id);
                return Err(RedDBError::InvalidOperation(format!(
                    "cross-owner transaction rejected: `{collection}`/{} is owned locally but transaction is bound to a remote owner",
                    range.range_id().value()
                )));
            }
            if let Err(err) = self
                .strict_writes
                .check_write_admitted(collection, range.range_id().value())
            {
                self.txn_aborted.lock().insert(connection_id);
                return Err(err);
            }
            if let Some(reason) = self.regional_halt_reason(collection, range.range_id().value()) {
                self.txn_aborted.lock().insert(connection_id);
                return Err(RedDBError::ReadOnly(format!(
                    "regional strict writes halted for `{collection}`/{}: {reason}",
                    range.range_id().value()
                )));
            }
            self.require_complete_range(collection, range.range_id())?;
            if !self.supervisor.has_valid_cluster_lease() {
                self.txn_aborted.lock().insert(connection_id);
                return Err(RedDBError::ReadOnly(format!(
                    "cluster owner lease expired for {}/{} — self-fenced until quorum is restored",
                    coll_id,
                    range.range_id()
                )));
            }
            let range_lock = self.range_write_lock(collection, range.range_id().value());
            let res = {
                let mut write_state = range_lock.lock();
                if let Err(err) = write_state.check_transfer_fence(self, &range) {
                    drop(write_state);
                    self.txn_aborted.lock().insert(connection_id);
                    return Err(err);
                }
                let _guard = LocalExecGuard::enter();
                match parsed_expr {
                    Some(expr) => runtime.execute_prepared_query(sql, expr),
                    None => runtime.execute_query_with_params(sql, params),
                }
            };
            match res {
                Ok(result) => {
                    if self.config.enable_distributed_txn && !local_only {
                        self.dist_txn_coordinator
                            .record_single_range_shadow_leg(connection_id, build_leg(&owner_id));
                    }
                    if incoming_hops == 0 && !local_only {
                        self.local_handled_requests_total
                            .fetch_add(1, Ordering::Relaxed);
                    }
                    Ok(Some(result))
                }
                Err(err) => {
                    self.txn_aborted.lock().insert(connection_id);
                    Err(err)
                }
            }
        } else {
            if local_only {
                let owner_addr = self
                    .peer_info(&owner_id)
                    .map(|p| p.preferred_client_addr())
                    .unwrap_or(owner_id);
                return Err(RedDBError::MovedRedirect(MovedRedirect {
                    slot: Some(u64::from(hash_shard_key_to_slot(shard_key).value())),
                    collection: collection.to_owned(),
                    range_id: range.range_id().value(),
                    owner_addr,
                    ownership_epoch: range.epoch().value(),
                    catalog_version: self.catalog.read().topology_snapshot().version().value(),
                    reason: "not_owner".to_string(),
                }));
            }
            if crate::runtime::execution_context::current_auth_identity().is_some()
                && Self::collection_requires_client_identity(runtime, collection)
                && !self.can_forward_client_identity()
            {
                self.txn_aborted.lock().insert(connection_id);
                return Err(RedDBError::Query(format!(
                    "authenticated query on protected collection '{collection}' must target a locally owned range"
                )));
            }
            let remote_conn_id = {
                let existing = self.remote_txn_sessions.lock().get(&connection_id).cloned();
                match existing {
                    Some(session) if session.owner_id == owner_id => session.remote_conn_id,
                    Some(session) => {
                        self.txn_aborted.lock().insert(connection_id);
                        return Err(RedDBError::InvalidOperation(format!(
                            "cross-owner transaction rejected: transaction bound to `{}`, cannot touch `{collection}`/{} on `{owner_id}`",
                            session.owner_id,
                            range.range_id().value()
                        )));
                    }
                    None => {
                        let new_conn_id = self.allocate_remote_txn_conn_id();
                        let begin_sql = self
                            .txn_begin_sqls
                            .lock()
                            .get(&connection_id)
                            .cloned()
                            .unwrap_or_else(|| "BEGIN".to_owned());
                        if let Err(err) = self.forward_remote_txn_statement(
                            &owner_id,
                            new_conn_id,
                            &begin_sql,
                            &[],
                            "",
                            0,
                            0,
                            None,
                            incoming_hops,
                        ) {
                            self.txn_aborted.lock().insert(connection_id);
                            return Err(err);
                        }
                        self.remote_txn_sessions.lock().insert(
                            connection_id,
                            RemoteTxnSession {
                                owner_id: owner_id.clone(),
                                remote_conn_id: new_conn_id,
                            },
                        );
                        new_conn_id
                    }
                }
            };
            let res = self.forward_remote_txn_statement(
                &owner_id,
                remote_conn_id,
                sql,
                params,
                collection,
                range.range_id().value(),
                range.epoch().value(),
                requested_commit_policy,
                incoming_hops,
            );
            if res.is_ok() && self.config.enable_distributed_txn {
                self.dist_txn_coordinator
                    .record_single_range_shadow_leg(connection_id, build_leg(&owner_id));
            } else if res.is_err() {
                self.txn_aborted.lock().insert(connection_id);
            }
            res.map(Some)
        }
    }
    fn rollback_local_runtime_txn(&self, runtime: &RedDBRuntime) {
        if runtime.current_xid().is_some() {
            let _guard = LocalExecGuard::enter();
            let _ = runtime.execute_query_with_params("ROLLBACK", &[]);
        }
    }
    #[allow(clippy::too_many_arguments)]
    fn commit_cluster_single_range_txn(
        self: &Arc<Self>,
        connection_id: u64,
        sql: &str,
        params: &[Value],
        requested_commit_policy: Option<CommitPolicy>,
        incoming_hops: u8,
    ) -> RedDBResult<Option<RuntimeQueryResult>> {
        let runtime = self.runtime_ref()?;
        if let Some(session) = self.remote_txn_sessions.lock().remove(&connection_id) {
            let epoch_check = {
                let catalog = self.catalog.read();
                self.single_range_txns
                    .verify_commit_epochs(connection_id, &catalog)
            };
            if let Err(reason) = epoch_check {
                let _ = self.forward_remote_txn_statement(
                    &session.owner_id,
                    session.remote_conn_id,
                    "ROLLBACK",
                    &[],
                    "",
                    0,
                    0,
                    None,
                    incoming_hops,
                );
                self.rollback_local_runtime_txn(runtime);
                self.clear_local_txn_tracking(connection_id);
                return Err(RedDBError::InvalidOperation(reason));
            }
            let remote_res = self.forward_remote_txn_statement(
                &session.owner_id,
                session.remote_conn_id,
                sql,
                params,
                "",
                0,
                0,
                requested_commit_policy,
                incoming_hops,
            );
            self.rollback_local_runtime_txn(runtime);
            self.clear_local_txn_tracking(connection_id);
            return remote_res.map(Some);
        }
        let bound_ranges = self
            .txn_bound_ranges
            .lock()
            .get(&connection_id)
            .cloned()
            .unwrap_or_default();
        if bound_ranges.is_empty() {
            let epoch_check = {
                let catalog = self.catalog.read();
                self.single_range_txns
                    .verify_commit_epochs(connection_id, &catalog)
            };
            if let Err(reason) = epoch_check {
                self.rollback_local_runtime_txn(runtime);
                self.clear_local_txn_tracking(connection_id);
                return Err(RedDBError::InvalidOperation(reason));
            }
            self.clear_local_txn_tracking(connection_id);
            return Ok(None);
        }
        let _write = self.track_write();
        let effective_policy = requested_commit_policy.unwrap_or(self.config.default_commit_policy);
        let bound_list: Vec<(String, RangeId, OwnershipEpoch)> = bound_ranges
            .into_iter()
            .map(|(coll, (rid, epoch))| (coll, rid, epoch))
            .collect();
        let lock_arcs: Vec<_> = bound_list
            .iter()
            .map(|(coll, rid, _)| self.range_write_lock(coll, rid.value()))
            .collect();
        let mut guards: Vec<_> = lock_arcs.iter().map(|m| m.lock()).collect();
        struct AdmittedTxnRange {
            collection: String,
            range_id: RangeId,
            epoch: OwnershipEpoch,
            slot_start: u16,
            slot_end: u16,
            replica_addrs: Vec<String>,
            needed_remote_acks: usize,
            strict_cfg: Option<strict_write::StrictRangeWriteConfig>,
        }
        let admission: RedDBResult<Vec<AdmittedTxnRange>> = (|| {
            {
                let catalog = self.catalog.read();
                self.single_range_txns
                    .verify_commit_epochs(connection_id, &catalog)
                    .map_err(RedDBError::InvalidOperation)?;
            }
            if !self.supervisor.has_valid_cluster_lease() {
                return Err(RedDBError::ReadOnly(
                    "cluster owner lease expired before transaction commit — self-fenced until quorum is restored"
                        .to_string(),
                ));
            }
            let mut admitted = Vec::with_capacity(bound_list.len());
            let catalog = self.catalog.read();
            for ((coll_name, range_id, epoch), state) in bound_list.iter().zip(&mut guards) {
                let coll_id = CollectionId::new(coll_name)
                    .map_err(|err| RedDBError::InvalidOperation(err.to_string()))?;
                self.require_complete_range(coll_name, *range_id)?;
                self.strict_writes
                    .check_write_admitted(coll_name, range_id.value())?;
                if let Some(reason) = self.regional_halt_reason(coll_name, range_id.value()) {
                    return Err(RedDBError::ReadOnly(format!(
                        "regional strict writes halted for `{coll_name}`/{}: {reason}",
                        range_id.value()
                    )));
                }
                let strict_cfg = self.strict_writes.range_config(coll_name, range_id.value());
                let range = catalog.range(&coll_id, *range_id).ok_or_else(|| {
                    RedDBError::InvalidOperation(format!(
                        "bound range {coll_name}/{} missing from catalog before commit",
                        range_id.value()
                    ))
                })?;
                if range.owner() != &self.local_identity || range.epoch() != *epoch {
                    return Err(RedDBError::InvalidOperation(format!(
                        "bound range {coll_name}/{} ownership/epoch changed before commit",
                        range_id.value()
                    )));
                }
                let slot_start = match range.bounds().lower() {
                    RangeBound::Min => 0,
                    RangeBound::Key(bytes) if bytes.len() >= 2 => {
                        u16::from_be_bytes([bytes[0], bytes[1]])
                    }
                    _ => 0,
                };
                let slot_end = match range.bounds().upper() {
                    RangeBound::Max => PRODUCTION_HASH_SLOT_COUNT,
                    RangeBound::Key(bytes) if bytes.len() >= 2 => {
                        u16::from_be_bytes([bytes[0], bytes[1]])
                    }
                    _ => PRODUCTION_HASH_SLOT_COUNT,
                };
                let (mut replica_addrs, needed_remote_acks) =
                    state.targets(self, range, effective_policy)?;
                if let Some(ref cfg) = strict_cfg {
                    self.extend_strict_replica_addrs(cfg, &mut replica_addrs);
                }
                admitted.push(AdmittedTxnRange {
                    collection: coll_name.clone(),
                    range_id: *range_id,
                    epoch: *epoch,
                    slot_start,
                    slot_end,
                    replica_addrs,
                    needed_remote_acks,
                    strict_cfg,
                });
            }
            Ok(admitted)
        })();
        let admitted = match admission {
            Ok(admitted) => admitted,
            Err(err) => {
                drop(guards);
                self.rollback_local_runtime_txn(runtime);
                self.clear_local_txn_tracking(connection_id);
                return Err(err);
            }
        };
        let db_for_fsync = runtime.db();
        let store_for_fsync = db_for_fsync.store();
        let anchor_coll = admitted[0].collection.clone();
        let anchor_rid = admitted[0].range_id.value();
        let op_dedup_req: Option<(String, u64, [u8; 32])> =
            crate::server::query_envelope::current_query_request_options()
                .and_then(|opts| {
                    opts.operation_id
                        .map(|id| (id, opts.operation_created_at_ms))
                })
                .map(
                    |(op_id, created_at_opt)| -> RedDBResult<(String, u64, [u8; 32])> {
                        let created_at_ms = created_at_opt
                            .filter(|&ts| ts > 0)
                            .unwrap_or_else(|| now_epoch_ms().max(1));
                        let payload_bytes = canonical_op_dedup_payload(sql, params)?;
                        let payload_hash = crate::cluster::op_dedup::compute_request_fingerprint(
                            &anchor_coll,
                            anchor_rid,
                            &payload_bytes,
                        );
                        Ok((op_id, created_at_ms, payload_hash))
                    },
                )
                .transpose()?;
        if let Some((ref op_id, created_at_ms, payload_hash)) = op_dedup_req {
            match self.op_dedup.precheck_operation(
                &store_for_fsync,
                &anchor_coll,
                anchor_rid,
                op_id,
                payload_hash,
                created_at_ms,
            ) {
                Ok(strict_write::OpDedupPrecheck::New) => {}
                Ok(strict_write::OpDedupPrecheck::DuplicateReplay {
                    committed_lsn,
                    result_summary,
                }) => {
                    drop(guards);
                    self.rollback_local_runtime_txn(runtime);
                    self.clear_local_txn_tracking(connection_id);
                    let mut res = RuntimeQueryResult::ok_message(
                        sql.to_string(),
                        "COMMIT (idempotent replay)",
                        "commit",
                    );
                    res.bookmark = Some(format!(
                        "{}:{}:{}",
                        result_summary.ownership_epoch, anchor_rid, committed_lsn
                    ));
                    return Ok(Some(res));
                }
                Ok(strict_write::OpDedupPrecheck::ConflictPayloadMismatch) => {
                    drop(guards);
                    self.rollback_local_runtime_txn(runtime);
                    self.clear_local_txn_tracking(connection_id);
                    return Err(RedDBError::InvalidOperation(format!(
                        "operation_id {op_id:?} already committed for {anchor_coll}/{anchor_rid} with a conflicting payload"
                    )));
                }
                Ok(strict_write::OpDedupPrecheck::RejectedExpired) => {
                    drop(guards);
                    self.rollback_local_runtime_txn(runtime);
                    self.clear_local_txn_tracking(connection_id);
                    return Err(RedDBError::InvalidOperation(format!(
                        "operation_id {op_id:?} timestamp {created_at_ms} is below dedup retention floor for {anchor_coll}/{anchor_rid}"
                    )));
                }
                Err(err) => {
                    drop(guards);
                    self.rollback_local_runtime_txn(runtime);
                    self.clear_local_txn_tracking(connection_id);
                    return Err(err);
                }
            }
        }
        let mut pending_quorum: Vec<(
            String,
            RangeId,
            usize,
            u64,
            Option<strict_write::StrictRangeWriteConfig>,
            Vec<tokio::sync::oneshot::Receiver<MirrorAckOutcome>>,
            mirror_rebalance::PendingRangeAck,
        )> = Vec::new();
        let mut committed_ranges: Vec<(String, u64, u64)> = Vec::new();
        let mut staged_op_dedup: Option<(String, u64, crate::cluster::op_dedup::OpDedupRecord)> =
            None;
        let commit_and_stage = {
            let term = self.supervisor.current_term().max(1);
            let fsync_scope = store_for_fsync.begin_deferred_fsync_scope();
            let before_cdc = runtime.cdc_current_lsn();
            let commit_res = {
                let _guard = LocalExecGuard::enter();
                runtime.execute_query_with_params(sql, params)
            };
            let commit_res = match commit_res {
                Ok(res) => res,
                Err(err) => {
                    let _ = fsync_scope.finish();
                    drop(guards);
                    if runtime.current_xid().is_none() {
                        self.clear_local_txn_tracking(connection_id);
                    }
                    return Err(err);
                }
            };
            let cdc_events = runtime.cdc_poll(before_cdc, 65_536);
            let db_snap = runtime.db();
            let store = db_snap.store();
            let format_version = store.format_version();
            let timestamp = now_epoch_ms();
            for (idx, rinfo) in admitted.iter().enumerate() {
                self.invalidate_bloom_range(&rinfo.collection, rinfo.range_id.value());
                let shard_col = self.shard_column_for(&rinfo.collection);
                let time_bucket_ns = self.time_bucket_ns_for(&rinfo.collection);
                let is_config_coll = runtime
                    .db()
                    .collection_contract_arc(&rinfo.collection)
                    .is_some_and(|c| c.declared_model == crate::catalog::CollectionModel::CONFIG);
                let mut members = Vec::new();
                let mut series_tags_cache: Option<HashMap<u64, HashMap<String, String>>> = None;
                for event in cdc_events.iter().filter(|e| {
                    e.collection == rinfo.collection
                        && !(is_config_coll && (e.kv.is_some() || e.entity_kind == "kv"))
                }) {
                    let entity_opt = mirror_change_entity_cached(
                        &store,
                        &rinfo.collection,
                        event.operation,
                        event.entity_id,
                        &event.entity_kind,
                        &mut series_tags_cache,
                    )?;
                    if event.operation != ChangeOperation::Delete && entity_opt.is_none() {
                        continue;
                    }
                    let entity_id = entity_opt.as_ref().map_or(event.entity_id, |e| e.id.raw());
                    if let Some(ref entity) = entity_opt {
                        if let Some(ent_key) = extract_entity_shard_key_for_collection(
                            entity,
                            &shard_col,
                            time_bucket_ns,
                        ) {
                            let slot = hash_shard_key_to_slot(&ent_key).value();
                            if slot < rinfo.slot_start || slot >= rinfo.slot_end {
                                continue;
                            }
                        }
                    }
                    let version = if event.entity_kind == RANGE_METRICS_KIND {
                        RANGE_METRICS_FORMAT
                    } else {
                        format_version
                    };
                    let entity_bytes = entity_opt
                        .as_ref()
                        .map(|e| UnifiedStore::serialize_entity(e, version));
                    let metadata = if entity_opt.is_some() {
                        store
                            .try_get_metadata(
                                &rinfo.collection,
                                EntityId::new(entity_id),
                                usize::MAX,
                            )?
                            .map(|m| {
                                crate::replication::cdc::server_json_to_wire_json(
                                    crate::application::entity::metadata_to_json(&m),
                                )
                            })
                    } else {
                        None
                    };
                    members.push(ChangeRecord {
                        term,
                        lsn: 0,
                        timestamp,
                        operation: event.operation,
                        collection: rinfo.collection.clone(),
                        entity_id,
                        entity_kind: event.entity_kind.clone(),
                        entity_bytes,
                        metadata,
                        range_id: Some(rinfo.range_id.value()),
                        ownership_epoch: Some(rinfo.epoch.value()),
                        ..Default::default()
                    });
                }
                let include_anchor_dedup = idx == 0 && op_dedup_req.is_some();
                if members.is_empty() && !include_anchor_dedup {
                    continue;
                }
                let tx_lsn = self.next_range_lsn(&rinfo.collection, rinfo.range_id.value());
                for member in &mut members {
                    member.lsn = tx_lsn;
                }
                if include_anchor_dedup {
                    if let Some((ref op_id, created_at_ms, payload_hash)) = op_dedup_req {
                        let affected = u64::try_from(members.len()).unwrap_or(u64::MAX);
                        let outcome_digest = compute_op_dedup_outcome_digest(
                            &rinfo.collection,
                            rinfo.range_id.value(),
                            rinfo.epoch.value(),
                            tx_lsn,
                            affected,
                            payload_hash,
                        );
                        let (op_record, dedup_change_record) =
                            if UnifiedStore::deferred_store_wal_capture_active() {
                                self.op_dedup.stage_and_build_change_record_with_outcome(
                                    &store,
                                    &rinfo.collection,
                                    rinfo.range_id.value(),
                                    rinfo.epoch.value(),
                                    term,
                                    tx_lsn,
                                    op_id,
                                    payload_hash,
                                    created_at_ms,
                                    affected,
                                    outcome_digest,
                                )?
                            } else {
                                let capture =
                                    crate::storage::unified::store::StoreWalCaptureGuard::begin(
                                        None,
                                    );
                                let pair =
                                    self.op_dedup.stage_and_build_change_record_with_outcome(
                                        &store,
                                        &rinfo.collection,
                                        rinfo.range_id.value(),
                                        rinfo.epoch.value(),
                                        term,
                                        tx_lsn,
                                        op_id,
                                        payload_hash,
                                        created_at_ms,
                                        affected,
                                        outcome_digest,
                                    )?;
                                let op_wal_actions = capture.finish();
                                store
                                    .append_deferred_store_wal_actions(op_wal_actions)
                                    .map_err(|err| {
                                        RedDBError::Internal(format!(
                                            "persist txn op_dedup wal actions: {err}"
                                        ))
                                    })?;
                                pair
                            };
                        staged_op_dedup =
                            Some((rinfo.collection.clone(), rinfo.range_id.value(), op_record));
                        members.push(dedup_change_record);
                    }
                }
                let mut tx_env = ChangeRecord::for_transaction(tx_lsn, timestamp, members)
                    .with_range_authority(rinfo.range_id.value(), rinfo.epoch.value())
                    .with_term(term);
                tx_env.collection = rinfo.collection.clone();
                let mut records = vec![tx_env];
                self.record_owner_commit(
                    &rinfo.collection,
                    rinfo.range_id.value(),
                    term,
                    tx_lsn,
                    rinfo.epoch.value(),
                    &mut records,
                );
                let tail_hash = records
                    .last()
                    .map(crate::replication::logical::range_position_hash);
                persist_owner_range_cursor(
                    &store,
                    &rinfo.collection,
                    rinfo.range_id.value(),
                    rinfo.epoch.value(),
                    term,
                    tx_lsn,
                    tail_hash,
                )?;
                committed_ranges.push((rinfo.collection.clone(), rinfo.range_id.value(), tx_lsn));
                let need_wait = rinfo.needed_remote_acks > 0 || rinfo.strict_cfg.is_some();
                let mut waiters = Vec::with_capacity(rinfo.replica_addrs.len());
                let encoded_fragments = self.encode_for_mirrors(&records, 1);
                if !rinfo.replica_addrs.is_empty() {
                    let record_count = u32::try_from(records.len()).map_err(|_| {
                        RedDBError::Internal("txn mirror batch record count overflow".into())
                    })?;
                    let expected_peers =
                        u8::try_from(rinfo.replica_addrs.len().min(usize::from(u8::MAX)))
                            .unwrap_or(u8::MAX);
                    for addr in &rinfo.replica_addrs {
                        if let Some(rx) = self.enqueue_mirror_batch_with_receipt(
                            &rinfo.collection,
                            rinfo.range_id.value(),
                            addr,
                            term,
                            rinfo.epoch.value(),
                            record_count,
                            Arc::clone(&encoded_fragments),
                            expected_peers,
                            need_wait,
                        ) {
                            waiters.push(rx);
                        }
                    }
                }
                if need_wait {
                    pending_quorum.push((
                        rinfo.collection.clone(),
                        rinfo.range_id,
                        rinfo.needed_remote_acks,
                        tx_lsn,
                        rinfo.strict_cfg.clone(),
                        waiters,
                        guards[idx].await_ack(),
                    ));
                }
            }
            let pending_local_fsyncs = fsync_scope.finish();
            (commit_res, pending_local_fsyncs)
        };
        drop(guards);
        self.clear_local_txn_tracking(connection_id);
        let (commit_res, pending_local_fsyncs) = commit_and_stage;
        store_for_fsync
            .complete_deferred_fsyncs(pending_local_fsyncs)
            .map_err(|err| RedDBError::Internal(err.to_string()))?;
        if !pending_quorum.is_empty() {
            let timeout = Duration::from_millis(CLUSTER_RPC_TIMEOUT_MS);
            self.block_on_cluster(async {
                let mut outer = JoinSet::new();
                for (coll, range_id, needed, highest_lsn, strict_cfg, waiters, pending) in
                    pending_quorum
                {
                    let coord = Arc::clone(self);
                    outer.spawn(async move {
                        let _pending = pending;
                        let strict_ctx = strict_cfg.as_ref().map(|cfg| StrictAckContext {
                            collection: &coll,
                            range_id: range_id.value(),
                            owner_replica: ReplicaDescriptor::new(
                                coord.config.node_id.clone(),
                                coord.replica_region_for(&coord.config.node_id, cfg),
                                coord.local_durability_class(),
                            ),
                            config: cfg.clone(),
                            target_lsn: highest_lsn,
                        });
                        let (acks, fenced_msg, strict_verdict) = coord
                            .wait_for_mirror_acks_detailed(
                                waiters,
                                needed,
                                timeout,
                                strict_ctx,
                                |_| {},
                            )
                            .await;
                        if let Some(msg) = fenced_msg {
                            return Err(RedDBError::ReadOnly(format!(
                                "range {coll}/{} fenced by hot-mirror replica: {msg}",
                                range_id.value()
                            )));
                        }
                        if let Some(verdict_res) = strict_verdict {
                            match verdict_res? {
                                strict_write::StrictAckVerdict::Satisfied { .. }
                                | strict_write::StrictAckVerdict::NotConfigured => {}
                                strict_write::StrictAckVerdict::Unsatisfied { reason, .. } => {
                                    return Err(RedDBError::CommitUncertain {
                                        lsn: highest_lsn,
                                        detail: reason,
                                    });
                                }
                            }
                        }
                        if acks < needed {
                            return Err(RedDBError::CommitUncertain {
                                lsn: highest_lsn,
                                detail: format!(
                                    "cluster hot-mirror quorum not met for {coll}/{} (acks={acks} needed={needed})",
                                    range_id.value()
                                ),
                            });
                        }
                        Ok::<(), RedDBError>(())
                    });
                }
                while let Some(joined) = outer.join_next().await {
                    joined.map_err(|e| RedDBError::Internal(e.to_string()))??;
                }
                Ok::<(), RedDBError>(())
            })??;
        }
        for (coll, rid, lsn) in &committed_ranges {
            persist_range_committed_lsn(&store_for_fsync, coll, *rid, *lsn)?;
            self.record_local_range_committed_lsn(coll, *rid, *lsn);
        }
        if let Some((coll, rid, op_record)) = staged_op_dedup {
            self.op_dedup.record_committed(&coll, rid, op_record);
        }
        if !committed_ranges.is_empty() {
            let origin_region = self.effective_origin_region();
            let now_ms = now_epoch_ms();
            for (coll, rid, _) in committed_ranges {
                self.placement_telemetry
                    .record_range_write(&coll, rid, &origin_region, 1, now_ms);
            }
        }
        Ok(Some(commit_res))
    }
    fn read_reassignment_deadline(&self) -> Instant {
        let ms = self.config.failover_unreachable_ms.saturating_mul(2);
        Instant::now() + Duration::from_millis(ms.clamp(CLUSTER_RPC_TIMEOUT_MS, 25_000))
    }
    async fn wait_for_read_reassignment(
        &self,
        collection: &CollectionId,
        ranges: &[u64],
        owner: &NodeIdentity,
        until: Instant,
    ) -> bool {
        while Instant::now() < until {
            let applied = self.catalog_applied.notified();
            if self.supervisor.is_stopped() {
                break;
            }
            let changed = {
                let catalog = self.catalog.read();
                ranges.iter().any(|&id| {
                    catalog
                        .range(collection, RangeId::new(id))
                        .is_some_and(|r| r.owner() != owner)
                })
            };
            if changed {
                return true;
            }
            if tokio::time::timeout_at(until.into(), applied)
                .await
                .is_err()
            {
                break;
            }
        }
        false
    }
    fn collection_requires_client_identity(runtime: &RedDBRuntime, collection: &str) -> bool {
        runtime.tenant_column(collection).is_some()
            || crate::runtime::rls_injection::rls_is_enabled(runtime, collection)
            || runtime.is_rls_enabled(collection)
            || runtime
                .db()
                .collection_contract_arc(collection)
                .is_some_and(|contract| {
                    contract
                        .declared_columns
                        .iter()
                        .any(|column| column.masking.is_some())
                })
    }
    fn can_forward_client_identity(&self) -> bool {
        self.supervisor.config().shared_secret.is_some()
    }
    fn check_no_column_is_denied_elsewhere(&self, tables: &[String]) -> RedDBResult<()> {
        let runtime = self.runtime_ref()?;
        let has_other_owner = |table: &str| {
            CollectionId::new(table).is_ok_and(|id| {
                let catalog = self.catalog.read();
                let mut ranges = catalog.ranges_for(&id);
                ranges.any(|range| range.owner() != &self.local_identity)
            })
        };
        for table in tables {
            if has_other_owner(table) && runtime.caller_has_denied_columns(table) {
                return Err(RedDBError::Query(format!(
                    "authenticated query on protected collection '{table}' must target locally owned ranges"
                )));
            }
        }
        Ok(())
    }
    fn capture_forwarded_identity_snapshot(&self) -> ForwardedIdentitySnapshot {
        let pref = current_cluster_read_preference();
        let (pref_str, max_lag_ms) = pref.as_proto();
        let read_only = current_cluster_read_only() || pref.uses_mirrors();
        let anonymous_request = crate::runtime::execution_context::anonymous_request_active();
        let mut snap = ForwardedIdentitySnapshot {
            read_only,
            anonymous_request,
            read_preference: pref_str.to_string(),
            max_lag_ms,
            origin_region: self.effective_origin_region(),
            ..Default::default()
        };
        if let Some(opts) = crate::server::query_envelope::current_query_request_options() {
            snap.allow_partial_regions = opts.allow_partial_regions;
            if let Some(min_bm) = opts.min_bookmark {
                snap.min_bookmark = min_bm;
                snap.bookmark_wait_timeout_ms = opts
                    .bookmark_wait_timeout_ms
                    .unwrap_or(DEFAULT_BOOKMARK_WAIT_TIMEOUT_MS)
                    .min(crate::runtime::MAX_BOOKMARK_WAIT_TIMEOUT_MS);
            } else if let Some(timeout_ms) = opts.bookmark_wait_timeout_ms {
                snap.bookmark_wait_timeout_ms =
                    timeout_ms.min(crate::runtime::MAX_BOOKMARK_WAIT_TIMEOUT_MS);
            }
            if let Some(fallback) = opts.causal_fallback {
                snap.causal_fallback = fallback;
            }
            if let Some(op_id) = opts.operation_id {
                snap.operation_id = op_id;
            }
            if let Some(created_ms) = opts.operation_created_at_ms {
                snap.operation_created_at_ms = created_ms;
            }
        }
        if self.can_forward_client_identity() {
            if let Some((proj_user, role)) =
                crate::runtime::execution_context::current_auth_identity()
            {
                snap.role = role.as_str().to_string();
                if let Some(uid) = crate::runtime::execution_context::current_auth_principal() {
                    snap.principal = uid.username;
                    snap.principal_tenant = uid.tenant.unwrap_or_default();
                } else {
                    snap.principal = proj_user;
                }
                if let Some(peer) = crate::runtime::execution_context::current_peer_ip() {
                    snap.client_ip = peer.to_string();
                }
            }
            if let Some(tenant) = crate::runtime::execution_context::current_tenant() {
                snap.tenant = tenant;
            }
        }
        snap
    }
    #[allow(clippy::too_many_arguments)]
    fn execute_local_single_key_mirror(
        self: &Arc<Self>,
        coll_id: &CollectionId,
        shard_key: &[u8],
        range_id: RangeId,
        epoch: OwnershipEpoch,
        read_pref: ClusterReadPreference,
        sql: &str,
        params: &[Value],
        parsed_expr: Option<QueryExpr>,
    ) -> RedDBResult<RuntimeQueryResult> {
        let runtime = self.runtime_ref()?;
        let generation = self.collection_read_generation(coll_id.as_str());
        let check_mirror = || -> RedDBResult<()> {
            let range = {
                let catalog = self.catalog.read();
                let Some(range) = catalog.route_shard_key(coll_id, shard_key).cloned() else {
                    return Err(RedDBError::Query(SCATTER_UNAVAILABLE.into()));
                };
                if range.range_id() != range_id
                    || range.epoch() != epoch
                    || range.role_of(&self.local_identity) != RangeRole::Replica
                {
                    return Err(RedDBError::Query(SCATTER_UNAVAILABLE.into()));
                }
                range
            };
            self.require_complete_range(coll_id.as_str(), range_id)?;
            let owner_id = node_id_from_identity(range.owner());
            let peers_map = self.peers.read().clone();
            let reachable_peers = self
                .supervisor
                .recently_seen_peers(Duration::from_millis(self.config.failover_unreachable_ms));
            let owner_applied_lsn = self
                .promotion_watermark(&range, &owner_id)
                .map(|(_, lsn)| lsn)
                .unwrap_or(0);
            let state = self.mirror_readiness_for_range(
                &range,
                &self.config.node_id,
                owner_applied_lsn,
                &reachable_peers,
                &peers_map,
            );
            if !Self::mirror_eligible_for_preference(&state, read_pref) {
                return Err(RedDBError::Query(format!(
                    "local hot-mirror replica for {}/{} no longer within read preference budget",
                    coll_id,
                    range_id.value()
                )));
            }
            Ok(())
        };
        check_mirror()?;
        self.check_rows_of_subqueries_are_here(coll_id, parsed_expr.as_ref(), is_copy)?;
        let _guard = LocalExecGuard::enter();
        let result = match parsed_expr {
            Some(expr) => runtime.execute_prepared_query(sql, expr),
            None => runtime.execute_query_with_params(sql, params),
        }?;
        check_mirror()?;
        self.check_read_generation(coll_id.as_str(), generation)?;
        Ok(result)
    }
    #[allow(clippy::too_many_arguments)]
    fn forward_single_key_to_mirror(
        self: &Arc<Self>,
        coll_id: &CollectionId,
        range_id: RangeId,
        epoch: OwnershipEpoch,
        mirror_id: &str,
        sql: &str,
        params: &[Value],
        incoming_hops: u8,
        read_pref: ClusterReadPreference,
    ) -> RedDBResult<RuntimeQueryResult> {
        let params_json = encode_values_json(params)?;
        let mirror_peer = self.peer_info(mirror_id).ok_or_else(|| {
            RedDBError::Internal(format!("unknown hot-mirror peer `{mirror_id}`"))
        })?;
        let mut snap = self.capture_forwarded_identity_snapshot();
        let (pref_str, max_lag_ms) = read_pref.as_proto();
        snap.read_only = true;
        snap.read_preference = pref_str.to_string();
        snap.max_lag_ms = max_lag_ms;
        let mut req = ClusterForwardRequest {
            sql: sql.to_string(),
            params_json,
            commit_policy: String::new(),
            hop: u32::from(incoming_hops.saturating_add(1)),
            collection: coll_id.as_str().to_string(),
            expected_range_id: range_id.value(),
            expected_epoch: epoch.value(),
            local_only: false,
            ..Default::default()
        };
        snap.apply_to(&mut req);
        self.forwarded_requests_total
            .fetch_add(1, Ordering::Relaxed);
        let reply = self
            .block_on_cluster(self.supervisor.send_forward_query_rpc(
                &mirror_peer.grpc_addr,
                req,
                Duration::from_millis(CLUSTER_RPC_TIMEOUT_MS),
            ))?
            .map_err(|err| {
                RedDBError::Query(format!(
                    "hot-mirror read leg on `{mirror_id}` failed: {err}"
                ))
            })?;
        if !reply.ok {
            return Err(RedDBError::Query(reply.error));
        }
        decode_forward_reply_to_runtime_result(sql, reply)
    }
    #[allow(clippy::too_many_arguments)]
    fn forward_single_key_to_owner(
        self: &Arc<Self>,
        decision: &RouteDecision,
        routed: &RoutedRequest,
        hint: &crate::cluster::routing::RoutingHint,
        shard_key: &[u8],
        sql: &str,
        params: &[Value],
        requested_commit_policy: Option<CommitPolicy>,
        incoming_hops: u8,
        read_until: Option<Instant>,
    ) -> RedDBResult<Option<RuntimeQueryResult>> {
        let runtime = self.runtime_ref()?;
        if crate::runtime::execution_context::current_auth_identity().is_some()
            && Self::collection_requires_client_identity(runtime, hint.collection().as_str())
            && !self.can_forward_client_identity()
        {
            return Err(RedDBError::Query(format!(
                "authenticated query on protected collection '{}' must target a locally owned range",
                hint.collection().as_str()
            )));
        }
        let params_json = encode_values_json(params)?;
        let commit_policy_str = requested_commit_policy
            .map(CommitPolicy::detail_label)
            .unwrap_or_default();
        let owner_id = node_id_from_identity(hint.owner());
        let owner_peer = self.peer_info(&owner_id).ok_or_else(|| {
            RedDBError::Internal(format!("unknown range owner peer `{owner_id}`"))
        })?;
        let fwd_snap = self.capture_forwarded_identity_snapshot();
        let forward_result = self.forward_coordinator.execute(
            decision,
            routed,
            incoming_hops,
            CLUSTER_RPC_TIMEOUT_MS,
            |ctx| {
                let mut req = ClusterForwardRequest {
                    sql: sql.to_string(),
                    params_json,
                    commit_policy: commit_policy_str,
                    hop: u32::from(ctx.hop()),
                    collection: hint.collection().as_str().to_string(),
                    expected_range_id: ctx.range_id().value(),
                    expected_epoch: hint.epoch().value(),
                    local_only: false,
                    ..Default::default()
                };
                fwd_snap.apply_to(&mut req);
                self.forwarded_requests_total
                    .fetch_add(1, Ordering::Relaxed);
                self.block_on_cluster(async {
                    let rpc = self.supervisor.forward_query_with_stage(
                        &owner_peer.grpc_addr,
                        req,
                        Duration::from_millis(CLUSTER_RPC_TIMEOUT_MS),
                    );
                    if let Some(until) = read_until {
                        let range_ids = [hint.range_id().value()];
                        tokio::select! {
                            res = rpc => res,
                            changed = self.wait_for_read_reassignment(
                                hint.collection(),
                                &range_ids,
                                hint.owner(),
                                until,
                            ) => {
                                if changed {
                                    Err(ForwardQueryError::Connect(
                                        "range owner reassigned during in-flight read".to_string(),
                                    ))
                                } else {
                                    Err(ForwardQueryError::Connect(OWNER_UNAVAILABLE.to_string()))
                                }
                            }
                        }
                    } else {
                        rpc.await
                    }
                })
            },
        );
        let reply = match forward_result {
            Ok(outcome) => match outcome.into_response()? {
                Ok(reply) => reply,
                Err(ForwardQueryError::TooLarge { message, sent })
                    if !sent || read_until.is_some() =>
                {
                    return Err(RedDBError::Query(message));
                }
                Err(ForwardQueryError::TooLarge { .. }) => {
                    return Err(RedDBError::Query(FORWARD_UNCERTAIN.into()));
                }
                Err(ForwardQueryError::Connect(_))
                    if self.supervisor.inventory_id().is_some() && read_until.is_none() =>
                {
                    return Ok(None);
                }
                Err(ForwardQueryError::Dispatched(_))
                    if self.supervisor.inventory_id().is_some() && read_until.is_none() =>
                {
                    return Err(RedDBError::Query(FORWARD_UNCERTAIN.into()));
                }
                Err(ForwardQueryError::Connect(err) | ForwardQueryError::Dispatched(err)) => {
                    if let Some(until) = read_until {
                        if self.block_on_cluster(self.wait_for_read_reassignment(
                            hint.collection(),
                            &[hint.range_id().value()],
                            hint.owner(),
                            until,
                        ))? {
                            return Ok(None);
                        }
                        return Err(RedDBError::Query(OWNER_UNAVAILABLE.into()));
                    }
                    return Err(RedDBError::Internal(format!(
                        "forward RPC to {owner_id}: {err}"
                    )));
                }
            },
            Err(crate::cluster::routing::ForwardError::HopLimitExceeded { .. }) => {
                return Err(RedDBError::MovedRedirect(self.build_moved_redirect(
                    hint,
                    shard_key,
                    RedirectReason::ForwardingDisabled,
                )));
            }
            Err(err) => return Err(RedDBError::Internal(err.to_string())),
        };
        if !reply.moved_json.is_empty() {
            if let Ok(moved) = reddb_wire::decode_moved_redirect(&reply.moved_json) {
                return Err(RedDBError::MovedRedirect(moved));
            }
        }
        if !reply.ok {
            return Err(RedDBError::Query(reply.error));
        }
        decode_forward_reply_to_runtime_result(sql, reply).map(Some)
    }
    pub fn handle_replicate_range_batch(
        &self,
        req: ClusterRangeBatchRequest,
    ) -> ClusterRangeBatchReply {
        if let Some(error) = self.no_room_for_copy() {
            return ClusterRangeBatchReply {
                accepted: false,
                range_applied_lsn: self.local_range_applied_lsn(&req.collection, req.range_id),
                fenced: false,
                error,
                ..Default::default()
            };
        }
        let _write = self.track_write();
        self.sync_from_supervisor_log();
        let runtime = match self.runtime_ref() {
            Ok(rt) => rt,
            Err(err) => {
                return ClusterRangeBatchReply {
                    accepted: false,
                    range_applied_lsn: 0,
                    fenced: false,
                    error: err.to_string(),
                    ..Default::default()
                };
            }
        };
        let (min_epoch, min_term, range_slots) = {
            let catalog = self.catalog.read();
            let current_term = self.supervisor.current_term();
            if let Ok(coll_id) = CollectionId::new(&req.collection) {
                if let Some(range) = catalog.range(&coll_id, RangeId::new(req.range_id)) {
                    let catalog_epoch = range.epoch().value();
                    if req.ownership_epoch < catalog_epoch {
                        return ClusterRangeBatchReply {
                            accepted: false,
                            range_applied_lsn: self
                                .local_range_applied_lsn(&req.collection, req.range_id),
                            fenced: true,
                            error: format!(
                                "stale ownership epoch {} < catalog epoch {} for {}/{}",
                                req.ownership_epoch, catalog_epoch, req.collection, req.range_id
                            ),
                            ..Default::default()
                        };
                    }
                    let wire = WireRangeOwnership::from_range(range);
                    (
                        catalog_epoch,
                        current_term.min(req.term.max(1)),
                        Some((wire.slot_start, wire.slot_end)),
                    )
                } else {
                    (1, 1, None)
                }
            } else {
                (1, 1, None)
            }
        };
        if req.is_range_snapshot {
            let batch_bytes = snapshot_batch_payload_bytes(&req);
            if batch_bytes > 0 {
                self.snapshot_recv_limiter
                    .acquire_blocking(batch_bytes, || self.supervisor.is_stopped());
                if self.supervisor.is_stopped() {
                    return Self::stopped_batch_reply();
                }
            }
        }
        let _snapshot_apply_permit = if req.is_range_snapshot
            && (!req.change_records_binary.is_empty() || !req.change_records_json.is_empty())
        {
            let stopped = || self.supervisor.is_stopped();
            match self
                .snapshot_apply_gate
                .acquire(SNAPSHOT_CHUNK_TIMEOUT, stopped)
            {
                Some(guard) => Some(guard),
                None if stopped() => return Self::stopped_batch_reply(),
                None => {
                    return ClusterRangeBatchReply {
                        accepted: false,
                        range_applied_lsn: self
                            .local_range_applied_lsn(&req.collection, req.range_id),
                        fenced: false,
                        error: format!(
                            "inbound snapshot concurrency limit reached for {}/{}",
                            req.collection, req.range_id
                        ),
                        ..Default::default()
                    };
                }
            }
        } else {
            None
        };
        let mut decoded = Vec::with_capacity(req.change_records_json.len());
        if !req.change_records_binary.is_empty() {
            match decode_change_batch_binary(&req.change_records_binary) {
                Ok(recs) => decoded.extend(recs),
                Err(err) => {
                    return ClusterRangeBatchReply {
                        accepted: false,
                        range_applied_lsn: self
                            .local_range_applied_lsn(&req.collection, req.range_id),
                        fenced: false,
                        error: format!("decode binary ChangeRecord batch: {err}"),
                        ..Default::default()
                    };
                }
            }
        }
        for raw in &req.change_records_json {
            match ChangeRecord::decode(raw) {
                Ok(rec) => decoded.push(rec),
                Err(err) => {
                    return ClusterRangeBatchReply {
                        accepted: false,
                        range_applied_lsn: self
                            .local_range_applied_lsn(&req.collection, req.range_id),
                        fenced: false,
                        error: format!("decode ChangeRecord: {err}"),
                        ..Default::default()
                    };
                }
            }
        }
        let receipt = (req.is_range_snapshot && !req.snapshot_final && !decoded.is_empty())
            .then(|| snapshot_batches::receipt(&mut decoded));
        let snapshot_lock = req
            .is_range_snapshot
            .then(|| self.range_write_lock(&req.collection, req.range_id));
        let _snapshot = snapshot_lock.as_ref().map(|lock| lock.lock());
        let mirror = self.range_mirror_state(&req.collection, req.range_id);
        let mut state = mirror.state.lock();
        if matches!(state.snapshot, SnapshotInstall::Idle)
            && self.range_install_incomplete(&req.collection, req.range_id)
        {
            state.snapshot = SnapshotInstall::NeedsReset;
        }
        let start = EpochStart {
            epoch: req.ownership_epoch,
            first_lsn: req.epoch_first_lsn,
            previous: req.previous_epoch,
        };
        if !req.is_range_snapshot
            && matches!(state.snapshot, SnapshotInstall::Idle)
            && !state.agrees_with(start)
        {
            if let Err(error) = self.leave_former_owner(&req, range_slots, &mut state) {
                return ClusterRangeBatchReply {
                    error,
                    ..Default::default()
                };
            }
        }
        let wait_ms = if state.applier.last_applied_lsn() == 0
            || !matches!(state.snapshot, SnapshotInstall::Idle)
        {
            CLUSTER_RPC_TIMEOUT_MS
        } else {
            500
        };
        #[cfg(test)]
        let wait_ms = if self.sim_hook.lock().is_some() {
            wait_ms.min(20)
        } else {
            wait_ms
        };
        let wait_deadline = Instant::now() + Duration::from_millis(wait_ms);
        let still_current = |state: &RangeMirrorState| {
            let Ok(id) = CollectionId::new(&req.collection) else {
                return false;
            };
            let catalog = self.catalog.read();
            let Some(range) = catalog.range(&id, RangeId::new(req.range_id)) else {
                return false;
            };
            let wire = WireRangeOwnership::from_range(range);
            req.ownership_epoch == state.last_epoch
                && req.term == state.last_term
                && wire.ownership_epoch == req.ownership_epoch
                && wire.owner_id == req.owner_id
                && Some((wire.slot_start, wire.slot_end)) == range_slots
                && range.hot_mirror_replicas().contains(&self.local_identity)
                && self
                    .range_mirrors
                    .lock()
                    .get(&(req.collection.clone(), req.range_id))
                    .is_some_and(|current| Arc::ptr_eq(current, &mirror))
        };
        while !req.is_range_snapshot && !matches!(state.snapshot, SnapshotInstall::Idle) {
            mirror.waiting_for_base.fetch_add(1, Ordering::Relaxed);
            self.blocked_mirror_writes.fetch_add(1, Ordering::Release);
            let wait = self.wait_for_mirror(&mirror, &mut state, wait_deadline);
            self.blocked_mirror_writes.fetch_sub(1, Ordering::Release);
            mirror.waiting_for_base.fetch_sub(1, Ordering::Relaxed);
            if matches!(wait, MirrorWait::Stopped) {
                return Self::stopped_batch_reply();
            }
            if matches!(wait, MirrorWait::TimedOut) || !still_current(&state) {
                return ClusterRangeBatchReply {
                    error: "waiting for range snapshot to finish".into(),
                    ..Default::default()
                };
            }
        }
        let effective_min_epoch = min_epoch.max(state.last_epoch);
        let effective_min_term = min_term.max(state.last_term);
        let mut authority = RangeAuthority {
            range_id: req.range_id,
            min_term: effective_min_term,
            min_ownership_epoch: effective_min_epoch,
        };
        let mut target_lsn = 0u64;
        let db = runtime.db();
        let _guard = LocalExecGuard::enter();
        if req.is_range_snapshot {
            if req.ownership_epoch < effective_min_epoch || req.term < effective_min_term {
                return ClusterRangeBatchReply {
                    accepted: false,
                    range_applied_lsn: state.applier.last_applied_lsn(),
                    fenced: true,
                    error: format!(
                        "stale range snapshot (term={}, epoch={}) fenced by ({}, {})",
                        req.term, req.ownership_epoch, effective_min_term, effective_min_epoch
                    ),
                    ..Default::default()
                };
            }
            authority = RangeAuthority {
                range_id: req.range_id,
                min_term: req.term,
                min_ownership_epoch: req.ownership_epoch,
            };
            if decoded.iter().any(|rec| {
                rec.range_id != Some(req.range_id)
                    || rec.ownership_epoch != Some(req.ownership_epoch)
                    || rec.term != req.term
            }) {
                return ClusterRangeBatchReply {
                    range_applied_lsn: state.applier.last_applied_lsn(),
                    fenced: true,
                    error: "snapshot authority does not match request".into(),
                    ..Default::default()
                };
            }
            let applied = state.applier.last_applied_lsn();
            let watermark = req.snapshot_watermark_lsn;
            let mut replay = None;
            if let SnapshotInstall::Receiving {
                watermark: lsn,
                owner,
                bounds,
                receipts,
                next,
                ..
            } = &state.snapshot
            {
                if *lsn == watermark
                    && owner == &req.owner_id
                    && req.term == state.last_term
                    && req.ownership_epoch == state.last_epoch
                    && Some(*bounds) == range_slots
                    && self.range_install_incomplete(&req.collection, req.range_id)
                {
                    let index = if req.reset_range_before_apply {
                        0
                    } else {
                        *next
                    };
                    if let Some(hash) = receipts.get(index) {
                        if Some(*hash) == receipt {
                            replay = Some(index);
                        } else if !req.reset_range_before_apply {
                            state.snapshot = SnapshotInstall::NeedsReset;
                            return ClusterRangeBatchReply {
                                error: "snapshot prefix changed during retry".into(),
                                ..Default::default()
                            };
                        }
                    }
                }
            }
            let offset = if req.reset_range_before_apply {
                if req.ownership_epoch == state.last_epoch && watermark < applied {
                    return ClusterRangeBatchReply {
                        range_applied_lsn: applied,
                        error: format!("snapshot LSN {watermark} precedes applied LSN {applied}"),
                        ..Default::default()
                    };
                }
                0
            } else {
                match &state.snapshot {
                    SnapshotInstall::Receiving {
                        watermark: lsn,
                        rows,
                        owner,
                        bounds,
                        ..
                    } if *lsn == watermark
                        && owner == &req.owner_id
                        && Some(*bounds) == range_slots
                        && req.term == state.last_term
                        && req.ownership_epoch == state.last_epoch =>
                    {
                        *rows
                    }
                    _ => {
                        return ClusterRangeBatchReply {
                            error: "snapshot continuation without matching reset".into(),
                            ..Default::default()
                        }
                    }
                }
            };
            if replay.is_none()
                && ((decoded.is_empty() && !(req.reset_range_before_apply && req.snapshot_final))
                    || decoded.iter().enumerate().any(|(i, rec)| {
                        rec.lsn != offset + i as u64 + 1 || rec.collection != req.collection
                    }))
            {
                return ClusterRangeBatchReply {
                    error: "non-contiguous or mismatched range snapshot".into(),
                    ..Default::default()
                };
            }
            let catalog = self.catalog.read();
            let current = CollectionId::new(&req.collection).ok().and_then(|id| {
                let range = catalog.range(&id, RangeId::new(req.range_id))?;
                let wire = WireRangeOwnership::from_range(range);
                Some((range.epoch().value(), (wire.slot_start, wire.slot_end)))
            });
            if current.is_none() || current != range_slots.map(|slots| (min_epoch, slots)) {
                return ClusterRangeBatchReply {
                    error: "range placement unavailable or changed during snapshot".into(),
                    ..Default::default()
                };
            }
            if let (Some(index), SnapshotInstall::Receiving { next, .. }) =
                (replay, &mut state.snapshot)
            {
                *next = index + 1;
                return ClusterRangeBatchReply {
                    accepted: true,
                    ..Default::default()
                };
            }
            let mut receipts =
                match std::mem::replace(&mut state.snapshot, SnapshotInstall::NeedsReset) {
                    SnapshotInstall::Receiving { receipts, .. }
                        if !req.reset_range_before_apply =>
                    {
                        receipts
                    }
                    _ => Vec::new(),
                };
            let (_, slot_end) = range_slots.expect("validated range bounds");
            if req.reset_range_before_apply {
                state.resume_epoch = None;
                if let Err(error) = self.snapshot_installs.begin(
                    db.options().data_path.as_deref(),
                    &req.collection,
                    req.range_id,
                    slot_end,
                ) {
                    return ClusterRangeBatchReply {
                        error: format!("persist snapshot fence: {error}"),
                        ..Default::default()
                    };
                }
            }
            drop(catalog);
            if req.reset_range_before_apply {
                self.range_watermarks
                    .write()
                    .remove(&(req.collection.clone(), req.range_id));
                state.applied_tail.clear();
                if req.ownership_epoch > state.last_epoch && state.last_epoch > 0 {
                    state.pending.clear();
                }
                state.pending.retain(|&lsn, _| lsn > watermark);
                state.last_epoch = req.ownership_epoch;
                state.last_term = req.term;
                if let Some((slot_start, slot_end)) = range_slots {
                    match self.evict_range_slot_rows(
                        &req.collection,
                        req.range_id,
                        slot_start,
                        slot_end,
                    ) {
                        Ok(removed) => tracing::info!(target: "reddb::cluster",
                            collection = %req.collection, range_id = req.range_id, term = req.term,
                            epoch = req.ownership_epoch, owner = %req.owner_id, watermark,
                            rows = removed, incoming = decoded.len(), "reset range rows for snapshot"),
                        Err(err) => {
                            return ClusterRangeBatchReply {
                                error: err.to_string(),
                                ..Default::default()
                            };
                        }
                    }
                }
            }
            if !decoded.is_empty() {
                let snap_applier = LogicalChangeApplier::new(0);
                if let Err(err) = snap_applier.apply_fenced_batch(
                    &db,
                    &decoded,
                    ApplyMode::Replica,
                    Some(&authority),
                ) {
                    let fenced = matches!(
                        err,
                        LogicalApplyError::RangeFenced { .. }
                            | LogicalApplyError::StaleTermFenced { .. }
                    );
                    return ClusterRangeBatchReply {
                        accepted: false,
                        range_applied_lsn: state.applier.last_applied_lsn(),
                        fenced,
                        error: format!("apply snapshot batch failed: {err}"),
                        ..Default::default()
                    };
                }
                for rec in &decoded {
                    if needs_replicated_aux_sync(&rec.entity_kind) {
                        runtime.sync_replicated_aux_state(
                            &rec.collection,
                            rec.entity_id,
                            &rec.entity_kind,
                            rec.operation,
                        );
                    }
                }
            }
            if !req.snapshot_final {
                if receipts.len() < 256 && (req.reset_range_before_apply || !receipts.is_empty()) {
                    receipts.push(receipt.expect("non-final chunks are nonempty"));
                } else {
                    receipts.clear();
                }
                state.snapshot = SnapshotInstall::Receiving {
                    watermark,
                    rows: offset + decoded.len() as u64,
                    owner: req.owner_id.clone(),
                    bounds: range_slots.expect("validated range bounds"),
                    next: receipts.len(),
                    receipts,
                };
                return ClusterRangeBatchReply {
                    accepted: true,
                    ..Default::default()
                };
            }
            let store = db.store();
            let certified = RangeCursor {
                epoch: req.ownership_epoch,
                term: req.term,
                lsn: watermark,
                tail: None,
            };
            let finish = store
                .stage_range_cursor(&req.collection, req.range_id, Some(certified))
                .and_then(|()| store.sync_control_metadata())
                .map_err(|err| err.to_string())
                .and_then(|()| {
                    self.finish_snapshot_install(
                        db.options().data_path.as_deref(),
                        &req.collection,
                        req.range_id,
                        slot_end,
                    )
                });
            if let Err(error) = finish {
                return ClusterRangeBatchReply {
                    error: format!("complete snapshot install: {error}"),
                    ..Default::default()
                };
            }
            state.snapshot = SnapshotInstall::Idle;
            state
                .applier
                .set_snapshot_watermark(state.last_term, watermark);
            mirror.applied_cv.notify_all();
        } else {
            if req.ownership_epoch > state.last_epoch && state.last_epoch > 0 {
                state.pending.clear();
            }
            for rec in decoded {
                if let Err(reason) = authority.admit(&rec) {
                    return ClusterRangeBatchReply {
                        accepted: false,
                        range_applied_lsn: state.applier.last_applied_lsn(),
                        fenced: true,
                        error: format!("range authority fence rejected record: {reason:?}"),
                        ..Default::default()
                    };
                }
                target_lsn = target_lsn.max(rec.lsn);
                if rec.lsn > state.applier.last_applied_lsn() {
                    state.pending.insert(rec.lsn, rec);
                }
            }
        }
        let mut woke_queue_waiters = false;
        let mut has_op_dedup = false;
        loop {
            let mut ready_batch: Vec<ChangeRecord> = Vec::new();
            let mut cursor_lsn = state.applier.last_applied_lsn();
            while let Some((&next_lsn, _)) = state.pending.iter().next() {
                if next_lsn > cursor_lsn.saturating_add(1) {
                    break;
                }
                let rec = state.pending.remove(&next_lsn).expect("checked");
                cursor_lsn = cursor_lsn.max(rec.lsn);
                ready_batch.push(rec);
            }
            let progressed = if !ready_batch.is_empty() {
                let max_rec_term = ready_batch.iter().map(|r| r.term).max().unwrap_or(0);
                match self.apply_range_batch_with_dist_txn(
                    &mut state,
                    &db,
                    &ready_batch,
                    &authority,
                ) {
                    Ok(_) => {
                        for rec in &ready_batch {
                            if rec.is_op_dedup() || rec.operation == ChangeOperation::Transaction {
                                has_op_dedup = true;
                            }
                            if needs_replicated_aux_sync(&rec.entity_kind)
                                && runtime.sync_replicated_aux_state(
                                    &rec.collection,
                                    rec.entity_id,
                                    &rec.entity_kind,
                                    rec.operation,
                                )
                            {
                                woke_queue_waiters = true;
                            }
                        }
                        if req.ownership_epoch > state.last_epoch {
                            state.applied_tail.clear();
                        }
                        self.retain_applied_wal(&ready_batch);
                        e2e_wiring::advance_range_hlc_from_records(
                            self,
                            &req.collection,
                            req.range_id,
                            &ready_batch,
                        );
                        state.remember_applied(ready_batch, &req);
                        state.last_epoch = state.last_epoch.max(req.ownership_epoch);
                        state.last_term = state.last_term.max(max_rec_term);
                        true
                    }
                    Err(err) => {
                        let applied = state.applier.last_applied_lsn();
                        state.pending.extend(
                            ready_batch
                                .into_iter()
                                .filter(|r| r.lsn > applied)
                                .map(|r| (r.lsn, r)),
                        );
                        let fenced = matches!(
                            err,
                            LogicalApplyError::RangeFenced { .. }
                                | LogicalApplyError::StaleTermFenced { .. }
                        );
                        return ClusterRangeBatchReply {
                            accepted: false,
                            range_applied_lsn: applied,
                            fenced,
                            error: err.to_string(),
                            ..Default::default()
                        };
                    }
                }
            } else {
                false
            };
            if progressed {
                mirror.applied_cv.notify_all();
            }
            if target_lsn == 0 || state.applier.last_applied_lsn() >= target_lsn {
                break;
            }
            match self.wait_for_mirror(&mirror, &mut state, wait_deadline) {
                MirrorWait::Woken => {}
                MirrorWait::Stopped => return Self::stopped_batch_reply(),
                MirrorWait::TimedOut => {
                    return ClusterRangeBatchReply {
                        accepted: false,
                        range_applied_lsn: state.applier.last_applied_lsn(),
                        fenced: false,
                        error: format!(
                            "timed out waiting for preceding range LSN before {target_lsn} (applied={})",
                            state.applier.last_applied_lsn()
                        ),
                        ..Default::default()
                    };
                }
            }
            if !still_current(&state) || !matches!(state.snapshot, SnapshotInstall::Idle) {
                return ClusterRangeBatchReply {
                    error: "range changed while waiting for preceding LSN".into(),
                    ..Default::default()
                };
            }
        }
        let applied = state.applier.last_applied_lsn();
        let term_seen = state.last_term.max(req.term);
        let epoch_seen = state.last_epoch.max(req.ownership_epoch);
        let gap_free = !self.range_install_incomplete(&req.collection, req.range_id)
            && state.pending.is_empty()
            && matches!(state.snapshot, SnapshotInstall::Idle);
        self.record_local_range_watermark(
            &req.collection,
            req.range_id,
            term_seen,
            applied,
            epoch_seen,
        );
        drop(state);
        if req.known_committed_lsn > 0 {
            let _ = persist_range_committed_lsn(
                &db.store(),
                &req.collection,
                req.range_id,
                req.known_committed_lsn,
            );
            self.record_local_range_committed_lsn(
                &req.collection,
                req.range_id,
                req.known_committed_lsn,
            );
        }
        if has_op_dedup {
            self.op_dedup
                .invalidate_range(&req.collection, req.range_id);
        }
        if woke_queue_waiters {
            runtime
                .queue_wait_registry()
                .notify_queue_all_scopes(&req.collection);
        }
        if req.is_range_snapshot {
            let mut counters = self.range_lsn_counters.lock();
            let entry = counters
                .entry(req.collection)
                .or_default()
                .entry(req.range_id)
                .or_insert(0);
            *entry = (*entry).max(applied);
        }
        ClusterRangeBatchReply {
            accepted: true,
            range_applied_lsn: applied,
            fenced: false,
            error: String::new(),
            durability_class: durability_class_to_wire(self.local_durability_class()),
            gap_free,
        }
    }
    pub(crate) fn handle_replicate_range_stream_batch(
        &self,
        frames: Vec<ClusterRangeStreamFrame>,
    ) -> Vec<ClusterRangeStreamAck> {
        if frames.is_empty() {
            return Vec::new();
        }
        if let Some(error) = self.no_room_for_copy() {
            let refuse = |frame: ClusterRangeStreamFrame| ClusterRangeStreamAck {
                seq: frame.seq,
                accepted: false,
                range_applied_lsn: self.local_range_applied_lsn(&frame.collection, frame.range_id),
                fenced: false,
                error: error.clone(),
                ..Default::default()
            };
            return frames.into_iter().map(refuse).collect();
        }
        let _write = self.track_write();
        self.sync_from_supervisor_log();
        let runtime = match self.runtime_ref() {
            Ok(rt) => rt,
            Err(err) => {
                let msg = err.to_string();
                return frames
                    .into_iter()
                    .map(|f| ClusterRangeStreamAck {
                        seq: f.seq,
                        accepted: false,
                        range_applied_lsn: 0,
                        fenced: false,
                        error: msg.clone(),
                        ..Default::default()
                    })
                    .collect();
            }
        };
        let local_durability_wire = durability_class_to_wire(self.local_durability_class());
        let mut acks: Vec<Option<ClusterRangeStreamAck>> = vec![None; frames.len()];
        let mut fallback_frames: Vec<(usize, ClusterRangeStreamFrame)> = Vec::new();
        struct DecodedStreamGroup {
            collection: String,
            range_id: u64,
            term: u64,
            ownership_epoch: u64,
            epoch_start: EpochStart,
            known_committed_lsn: u64,
            min_term: u64,
            min_epoch: u64,
            member_seqs: Vec<(usize, u64)>,
            records: Vec<ChangeRecord>,
            raw_frames: Vec<(usize, ClusterRangeStreamFrame)>,
        }
        let mut groups: Vec<DecodedStreamGroup> = Vec::new();
        {
            let catalog = self.catalog.read();
            let current_term = self.supervisor.current_term();
            for (idx, frame) in frames.into_iter().enumerate() {
                let (min_epoch, min_term) =
                    if let Ok(coll_id) = CollectionId::new(&frame.collection) {
                        if let Some(range) = catalog.range(&coll_id, RangeId::new(frame.range_id)) {
                            let catalog_epoch = range.epoch().value();
                            if frame.ownership_epoch < catalog_epoch {
                                acks[idx] = Some(ClusterRangeStreamAck {
                                    seq: frame.seq,
                                    accepted: false,
                                    range_applied_lsn: self
                                        .local_range_applied_lsn(&frame.collection, frame.range_id),
                                    fenced: true,
                                    error: format!(
                                        "stale ownership epoch {} < catalog epoch {} for {}/{}",
                                        frame.ownership_epoch,
                                        catalog_epoch,
                                        frame.collection,
                                        frame.range_id
                                    ),
                                    ..Default::default()
                                });
                                continue;
                            }
                            (catalog_epoch, current_term.min(frame.term.max(1)))
                        } else {
                            (1, 1)
                        }
                    } else {
                        (1, 1)
                    };
                let decoded = if frame.change_records_binary.is_empty() {
                    Vec::new()
                } else {
                    match decode_change_batch_binary(&frame.change_records_binary) {
                        Ok(recs) => recs,
                        Err(err) => {
                            acks[idx] = Some(ClusterRangeStreamAck {
                                seq: frame.seq,
                                accepted: false,
                                range_applied_lsn: self
                                    .local_range_applied_lsn(&frame.collection, frame.range_id),
                                fenced: false,
                                error: format!("decode binary ChangeRecord batch: {err}"),
                                ..Default::default()
                            });
                            continue;
                        }
                    }
                };
                if let Some(existing) = groups
                    .iter_mut()
                    .rev()
                    .find(|g| g.collection == frame.collection && g.range_id == frame.range_id)
                {
                    if existing.term == frame.term
                        && existing.ownership_epoch == frame.ownership_epoch
                    {
                        existing.min_epoch = existing.min_epoch.max(min_epoch);
                        existing.min_term = existing.min_term.max(min_term);
                        existing.known_committed_lsn =
                            existing.known_committed_lsn.max(frame.known_committed_lsn);
                        existing.member_seqs.push((idx, frame.seq));
                        existing.records.extend(decoded);
                        existing.raw_frames.push((idx, frame));
                    } else {
                        fallback_frames.push((idx, frame));
                    }
                } else {
                    let seq = frame.seq;
                    groups.push(DecodedStreamGroup {
                        collection: frame.collection.clone(),
                        range_id: frame.range_id,
                        term: frame.term,
                        ownership_epoch: frame.ownership_epoch,
                        epoch_start: EpochStart {
                            epoch: frame.ownership_epoch,
                            first_lsn: frame.epoch_first_lsn,
                            previous: frame.previous_epoch,
                        },
                        known_committed_lsn: frame.known_committed_lsn,
                        min_term,
                        min_epoch,
                        member_seqs: vec![(idx, seq)],
                        records: decoded,
                        raw_frames: vec![(idx, frame)],
                    });
                }
            }
        }
        groups.sort_unstable_by(|a, b| {
            a.collection
                .cmp(&b.collection)
                .then_with(|| a.range_id.cmp(&b.range_id))
        });
        let mirrors: Vec<Arc<RangeMirror>> = groups
            .iter()
            .map(|g| self.range_mirror_state(&g.collection, g.range_id))
            .collect();
        struct StagedMirrorGroup<'a> {
            mirror: &'a Arc<RangeMirror>,
            state: parking_lot::MutexGuard<'a, RangeMirrorState>,
            collection: String,
            range_id: u64,
            term: u64,
            ownership_epoch: u64,
            known_committed_lsn: u64,
            max_rec_term: u64,
            member_seqs: Vec<(usize, u64)>,
            ready_batch: Vec<ChangeRecord>,
            pending_publish: Option<PendingRangeAppliedPublish>,
            wake_queue: bool,
            has_op_dedup: bool,
        }
        let db = runtime.db();
        let store = db.store();
        let _local_exec = LocalExecGuard::enter();
        {
            let mut staged_groups: Vec<StagedMirrorGroup<'_>> = Vec::with_capacity(groups.len());
            #[cfg(test)]
            let mut sim_staged_abort: Option<String> = None;
            let pending_fsyncs = {
                let fsync_scope = store.begin_deferred_fsync_scope();
                for (group, mirror) in groups.into_iter().zip(mirrors.iter()) {
                    let mut state = mirror.state.lock();
                    if matches!(state.snapshot, SnapshotInstall::Idle)
                        && self.range_install_incomplete(&group.collection, group.range_id)
                    {
                        state.snapshot = SnapshotInstall::NeedsReset;
                    }
                    if !matches!(state.snapshot, SnapshotInstall::Idle)
                        || !state.agrees_with(group.epoch_start)
                    {
                        drop(state);
                        fallback_frames.extend(group.raw_frames);
                        continue;
                    }
                    let effective_min_epoch = group.min_epoch.max(state.last_epoch);
                    let effective_min_term = group.min_term.max(state.last_term);
                    if group.ownership_epoch < effective_min_epoch
                        || group.term < effective_min_term
                    {
                        let applied = state.applier.last_applied_lsn();
                        drop(state);
                        let err = format!(
                            "stale stream batch (term={}, epoch={}) fenced by ({}, {}) for {}/{}",
                            group.term,
                            group.ownership_epoch,
                            effective_min_term,
                            effective_min_epoch,
                            group.collection,
                            group.range_id
                        );
                        for (idx, seq) in group.member_seqs {
                            acks[idx] = Some(ClusterRangeStreamAck {
                                seq,
                                accepted: false,
                                range_applied_lsn: applied,
                                fenced: true,
                                error: err.clone(),
                                ..Default::default()
                            });
                        }
                        continue;
                    }
                    let authority = RangeAuthority {
                        range_id: group.range_id,
                        min_term: effective_min_term,
                        min_ownership_epoch: effective_min_epoch,
                    };
                    if group.ownership_epoch > state.last_epoch && state.last_epoch > 0 {
                        state.pending.clear();
                    }
                    let mut target_lsn = 0u64;
                    let mut fenced_err: Option<String> = None;
                    let applied_before = state.applier.last_applied_lsn();
                    let mut admitted_lsns: Vec<u64> = Vec::with_capacity(group.records.len());
                    for rec in group.records {
                        if let Err(reason) = authority.admit(&rec) {
                            fenced_err =
                                Some(format!("range authority fence rejected record: {reason:?}"));
                            break;
                        }
                        target_lsn = target_lsn.max(rec.lsn);
                        if rec.lsn > applied_before {
                            admitted_lsns.push(rec.lsn);
                            state.pending.insert(rec.lsn, rec);
                        }
                    }
                    if let Some(err) = fenced_err {
                        for lsn in admitted_lsns {
                            state.pending.remove(&lsn);
                        }
                        let applied = state.applier.last_applied_lsn();
                        drop(state);
                        for (idx, seq) in group.member_seqs {
                            acks[idx] = Some(ClusterRangeStreamAck {
                                seq,
                                accepted: false,
                                range_applied_lsn: applied,
                                fenced: true,
                                error: err.clone(),
                                ..Default::default()
                            });
                        }
                        continue;
                    }
                    #[cfg(test)]
                    {
                        let _ = self.sim_arrive(deterministic_sim::Point::MirrorAdmitted);
                    }
                    let mut ready_batch: Vec<ChangeRecord> = Vec::new();
                    let mut cursor_lsn = applied_before;
                    while let Some((&next_lsn, _)) = state.pending.iter().next() {
                        if next_lsn > cursor_lsn.saturating_add(1) {
                            break;
                        }
                        let rec = state.pending.remove(&next_lsn).expect("checked");
                        cursor_lsn = cursor_lsn.max(rec.lsn);
                        ready_batch.push(rec);
                    }
                    if target_lsn > 0 && cursor_lsn < target_lsn {
                        for rec in ready_batch {
                            state.pending.insert(rec.lsn, rec);
                        }
                        for lsn in admitted_lsns {
                            state.pending.remove(&lsn);
                        }
                        drop(state);
                        fallback_frames.extend(group.raw_frames);
                        continue;
                    }
                    if ready_batch.is_empty() {
                        let applied = state.applier.last_applied_lsn();
                        let term_seen = state.last_term.max(group.term);
                        let epoch_seen = state.last_epoch.max(group.ownership_epoch);
                        let gap_free = !self
                            .range_install_incomplete(&group.collection, group.range_id)
                            && state.pending.is_empty()
                            && matches!(state.snapshot, SnapshotInstall::Idle);
                        self.record_local_range_watermark(
                            &group.collection,
                            group.range_id,
                            term_seen,
                            applied,
                            epoch_seen,
                        );
                        drop(state);
                        if group.known_committed_lsn > 0 {
                            let _ = persist_range_committed_lsn(
                                &store,
                                &group.collection,
                                group.range_id,
                                group.known_committed_lsn,
                            );
                            self.record_local_range_committed_lsn(
                                &group.collection,
                                group.range_id,
                                group.known_committed_lsn,
                            );
                        }
                        for (idx, seq) in group.member_seqs {
                            acks[idx] = Some(ClusterRangeStreamAck {
                                seq,
                                accepted: true,
                                range_applied_lsn: applied,
                                fenced: false,
                                error: String::new(),
                                durability_class: local_durability_wire,
                                gap_free,
                            });
                        }
                        continue;
                    }
                    let max_rec_term = ready_batch.iter().map(|r| r.term).max().unwrap_or(0);
                    match self.apply_range_batch_staged_with_dist_txn(
                        &mut state,
                        &db,
                        &ready_batch,
                        &authority,
                    ) {
                        Ok(pending_publish) => {
                            let mut wake_queue = false;
                            let mut has_op_dedup = false;
                            for rec in &ready_batch {
                                if rec.is_op_dedup()
                                    || rec.operation == ChangeOperation::Transaction
                                {
                                    has_op_dedup = true;
                                }
                                if needs_replicated_aux_sync(&rec.entity_kind)
                                    && runtime.sync_replicated_aux_state(
                                        &rec.collection,
                                        rec.entity_id,
                                        &rec.entity_kind,
                                        rec.operation,
                                    )
                                {
                                    wake_queue = true;
                                }
                            }
                            staged_groups.push(StagedMirrorGroup {
                                mirror,
                                state,
                                collection: group.collection,
                                range_id: group.range_id,
                                term: group.term,
                                ownership_epoch: group.ownership_epoch,
                                known_committed_lsn: group.known_committed_lsn,
                                max_rec_term,
                                member_seqs: group.member_seqs,
                                ready_batch,
                                pending_publish,
                                wake_queue,
                                has_op_dedup,
                            });
                            #[cfg(test)]
                            match self.sim_arrive(deterministic_sim::Point::MirrorStaged) {
                                deterministic_sim::Decision::Continue => {}
                                deterministic_sim::Decision::FailIo => {
                                    sim_staged_abort
                                        .get_or_insert_with(|| "sim: MirrorStaged FailIo".into());
                                }
                                deterministic_sim::Decision::StopBeforeNextStage => {
                                    sim_staged_abort.get_or_insert_with(|| {
                                        "sim: stopped after MirrorStaged before sync".into()
                                    });
                                }
                            }
                        }
                        Err(err) => {
                            let applied = state.applier.last_applied_lsn();
                            state.pending.extend(
                                ready_batch
                                    .into_iter()
                                    .filter(|r| r.lsn > applied)
                                    .map(|r| (r.lsn, r)),
                            );
                            drop(state);
                            let fenced = matches!(
                                err,
                                LogicalApplyError::RangeFenced { .. }
                                    | LogicalApplyError::StaleTermFenced { .. }
                            );
                            let msg = err.to_string();
                            for (idx, seq) in group.member_seqs {
                                acks[idx] = Some(ClusterRangeStreamAck {
                                    seq,
                                    accepted: false,
                                    range_applied_lsn: applied,
                                    fenced,
                                    error: msg.clone(),
                                    ..Default::default()
                                });
                            }
                        }
                    }
                }
                fsync_scope.finish()
            };
            let fsync_result: Result<(), String> = {
                #[cfg(test)]
                {
                    let sim_err = if let Some(msg) = sim_staged_abort {
                        Some(msg)
                    } else if !staged_groups.is_empty() {
                        match self.sim_arrive(deterministic_sim::Point::BeforeSync) {
                            deterministic_sim::Decision::Continue => None,
                            deterministic_sim::Decision::FailIo => {
                                Some("sim: injected deferred flush FailIo".to_string())
                            }
                            deterministic_sim::Decision::StopBeforeNextStage => {
                                Some("sim: stopped at BeforeSync".to_string())
                            }
                        }
                    } else {
                        None
                    };
                    if let Some(msg) = sim_err {
                        drop(pending_fsyncs);
                        Err(msg)
                    } else {
                        store
                            .complete_deferred_fsyncs(pending_fsyncs)
                            .map_err(|err| err.to_string())
                    }
                }
                #[cfg(not(test))]
                {
                    store
                        .complete_deferred_fsyncs(pending_fsyncs)
                        .map_err(|err| err.to_string())
                }
            };
            match fsync_result {
                Ok(()) => {
                    #[cfg(test)]
                    let stop_before_publish = !staged_groups.is_empty()
                        && !matches!(
                            self.sim_arrive(deterministic_sim::Point::SyncedBeforePublish),
                            deterministic_sim::Decision::Continue
                        );
                    #[cfg(not(test))]
                    let stop_before_publish = false;
                    if stop_before_publish {
                        for mut group in staged_groups {
                            let applied = group.state.applier.last_applied_lsn();
                            group.state.pending.extend(
                                group
                                    .ready_batch
                                    .into_iter()
                                    .filter(|r| r.lsn > applied)
                                    .map(|r| (r.lsn, r)),
                            );
                            drop(group.state);
                            for (idx, seq) in group.member_seqs {
                                acks[idx] = Some(ClusterRangeStreamAck {
                                    seq,
                                    accepted: false,
                                    range_applied_lsn: applied,
                                    fenced: false,
                                    error: "sim: stopped at SyncedBeforePublish".to_string(),
                                    ..Default::default()
                                });
                            }
                        }
                    } else {
                        for mut group in staged_groups {
                            if let Some(pending_publish) = group.pending_publish.take() {
                                group.state.applier.commit_pending_applied(pending_publish);
                            }
                            if group.ownership_epoch > group.state.last_epoch {
                                group.state.applied_tail.clear();
                            }
                            self.retain_applied_wal(&group.ready_batch);
                            e2e_wiring::advance_range_hlc_from_records(
                                self,
                                &group.collection,
                                group.range_id,
                                &group.ready_batch,
                            );
                            group.state.remember_applied_for(
                                group.ready_batch,
                                &group.collection,
                                group.range_id,
                                group.ownership_epoch,
                            );
                            group.state.last_epoch =
                                group.state.last_epoch.max(group.ownership_epoch);
                            group.state.last_term = group.state.last_term.max(group.max_rec_term);
                            group.mirror.applied_cv.notify_all();
                            let applied = group.state.applier.last_applied_lsn();
                            let term_seen = group.state.last_term.max(group.term);
                            let epoch_seen = group.state.last_epoch.max(group.ownership_epoch);
                            let gap_free = !self
                                .range_install_incomplete(&group.collection, group.range_id)
                                && group.state.pending.is_empty()
                                && matches!(group.state.snapshot, SnapshotInstall::Idle);
                            self.record_local_range_watermark(
                                &group.collection,
                                group.range_id,
                                term_seen,
                                applied,
                                epoch_seen,
                            );
                            drop(group.state);
                            if group.known_committed_lsn > 0 {
                                let _ = persist_range_committed_lsn(
                                    &store,
                                    &group.collection,
                                    group.range_id,
                                    group.known_committed_lsn,
                                );
                                self.record_local_range_committed_lsn(
                                    &group.collection,
                                    group.range_id,
                                    group.known_committed_lsn,
                                );
                            }
                            if group.has_op_dedup {
                                self.op_dedup
                                    .invalidate_range(&group.collection, group.range_id);
                            }
                            if group.wake_queue {
                                runtime
                                    .queue_wait_registry()
                                    .notify_queue_all_scopes(&group.collection);
                            }
                            for (idx, seq) in group.member_seqs {
                                acks[idx] = Some(ClusterRangeStreamAck {
                                    seq,
                                    accepted: true,
                                    range_applied_lsn: applied,
                                    fenced: false,
                                    error: String::new(),
                                    durability_class: local_durability_wire,
                                    gap_free,
                                });
                            }
                        }
                    }
                }
                Err(msg) => {
                    for mut group in staged_groups {
                        let applied = group.state.applier.last_applied_lsn();
                        group.state.pending.extend(
                            group
                                .ready_batch
                                .into_iter()
                                .filter(|r| r.lsn > applied)
                                .map(|r| (r.lsn, r)),
                        );
                        drop(group.state);
                        for (idx, seq) in group.member_seqs {
                            acks[idx] = Some(ClusterRangeStreamAck {
                                seq,
                                accepted: false,
                                range_applied_lsn: applied,
                                fenced: false,
                                error: msg.clone(),
                                ..Default::default()
                            });
                        }
                    }
                }
            }
        }
        for (idx, frame) in fallback_frames {
            let seq = frame.seq;
            let reply = self.handle_replicate_range_batch(ClusterRangeBatchRequest {
                collection: frame.collection,
                range_id: frame.range_id,
                term: frame.term,
                ownership_epoch: frame.ownership_epoch,
                owner_id: frame.owner_id,
                change_records_json: Vec::new(),
                change_records_binary: frame.change_records_binary,
                is_range_snapshot: false,
                reset_range_before_apply: false,
                snapshot_final: false,
                snapshot_watermark_lsn: 0,
                epoch_first_lsn: frame.epoch_first_lsn,
                previous_epoch: frame.previous_epoch,
                known_committed_lsn: frame.known_committed_lsn,
                ..Default::default()
            });
            acks[idx] = Some(ClusterRangeStreamAck {
                seq,
                accepted: reply.accepted,
                range_applied_lsn: reply.range_applied_lsn,
                fenced: reply.fenced,
                error: reply.error,
                durability_class: reply.durability_class,
                gap_free: reply.gap_free,
            });
        }
        acks.into_iter().flatten().collect()
    }
    pub(crate) fn handle_probe_range_cursor(
        &self,
        req: ClusterRangeCursorProbeRequest,
    ) -> ClusterRangeCursorProbeReply {
        let region = self
            .failure_domains
            .read()
            .domain_value(&self.config.node_id, "region")
            .unwrap_or_default()
            .to_string();
        if req.collection.trim().is_empty() {
            return ClusterRangeCursorProbeReply {
                ok: false,
                node_id: self.config.node_id.clone(),
                region,
                error: "collection must not be empty".to_string(),
                ..Default::default()
            };
        }
        if req.range_id == 0 {
            return ClusterRangeCursorProbeReply {
                ok: false,
                node_id: self.config.node_id.clone(),
                region,
                error: "range_id must be > 0".to_string(),
                ..Default::default()
            };
        }
        self.sync_from_supervisor_log();
        let runtime = match self.runtime_ref() {
            Ok(rt) => rt,
            Err(err) => {
                return ClusterRangeCursorProbeReply {
                    ok: false,
                    node_id: self.config.node_id.clone(),
                    region,
                    error: err.to_string(),
                    ..Default::default()
                };
            }
        };
        let db = runtime.db();
        let store = db.store();
        let persisted = match store.range_cursor_with_committed_lsn(&req.collection, req.range_id) {
            Ok(pair) => pair,
            Err(err) => {
                return ClusterRangeCursorProbeReply {
                    ok: false,
                    node_id: self.config.node_id.clone(),
                    region,
                    error: format!("read range cursor failed: {err}"),
                    ..Default::default()
                };
            }
        };
        let (cursor, known_committed_lsn) = match persisted {
            Some((cursor, committed_lsn)) => (Some(cursor), committed_lsn),
            None => (None, 0),
        };
        let catalog_epoch = CollectionId::new(&req.collection).ok().and_then(|coll_id| {
            self.catalog
                .read()
                .range(&coll_id, RangeId::new(req.range_id))
                .map(|range| range.epoch().value())
        });
        let watermark = self
            .range_watermarks
            .read()
            .get(&(req.collection.clone(), req.range_id))
            .copied();
        let mirror_gap_free = {
            let mirror = self
                .range_mirrors
                .lock()
                .get(&(req.collection.clone(), req.range_id))
                .cloned();
            match mirror {
                Some(m) => {
                    let state = m.state.lock();
                    state.pending.is_empty() && matches!(state.snapshot, SnapshotInstall::Idle)
                }
                None => true,
            }
        };
        let durable_lsn = cursor.map_or(0, |c| c.lsn);
        let wm_term = watermark.map(|(t, _, _)| t).filter(|&t| t > 0);
        let wm_applied_lsn = watermark.map_or(0, |(_, lsn, _)| lsn);
        let wm_epoch = watermark.map(|(_, _, e)| e).filter(|&e| e > 0);
        let epoch = cursor
            .map(|c| c.epoch)
            .filter(|&e| e > 0)
            .or(catalog_epoch.filter(|&e| e > 0))
            .or(wm_epoch)
            .unwrap_or(0);
        let term = cursor
            .map(|c| c.term)
            .filter(|&t| t > 0)
            .or(wm_term)
            .unwrap_or(0);
        let applied_lsn = durable_lsn.max(wm_applied_lsn);
        let tail_hash_blake3 = cursor
            .and_then(|c| c.tail)
            .map(|hash| hash.to_vec())
            .unwrap_or_default();
        let gap_free =
            !self.range_install_incomplete(&req.collection, req.range_id) && mirror_gap_free;
        let durability_class = self.local_durability_class().as_str().to_string();
        let _ = req.expected_epoch;
        ClusterRangeCursorProbeReply {
            ok: true,
            node_id: self.config.node_id.clone(),
            region,
            durability_class,
            epoch,
            term,
            durable_lsn,
            applied_lsn,
            known_committed_lsn,
            tail_hash_blake3,
            gap_free,
            error: String::new(),
        }
    }
    pub(crate) fn handle_fetch_range_wal_tail(
        &self,
        req: ClusterFetchRangeWalTailRequest,
    ) -> ClusterFetchRangeWalTailReply {
        if req.collection.trim().is_empty() {
            return ClusterFetchRangeWalTailReply {
                ok: false,
                error: "collection must not be empty".to_string(),
                ..Default::default()
            };
        }
        if req.range_id == 0 {
            return ClusterFetchRangeWalTailReply {
                ok: false,
                error: "range_id must be > 0".to_string(),
                ..Default::default()
            };
        }
        if req.ownership_epoch == 0 {
            return ClusterFetchRangeWalTailReply {
                ok: false,
                error: "ownership_epoch must be > 0".to_string(),
                ..Default::default()
            };
        }
        if req.through_lsn < req.after_lsn {
            return ClusterFetchRangeWalTailReply {
                ok: false,
                error: format!(
                    "through_lsn ({}) must be >= after_lsn ({})",
                    req.through_lsn, req.after_lsn
                ),
                ..Default::default()
            };
        }
        let expected_tail_hash_blake3 = if req.expected_tail_hash.is_empty() {
            None
        } else if let Ok(hash) = <[u8; 32]>::try_from(req.expected_tail_hash.as_slice()) {
            Some(hash)
        } else {
            return ClusterFetchRangeWalTailReply {
                ok: false,
                error: "expected_tail_hash must be 0 or 32 bytes".to_string(),
                ..Default::default()
            };
        };
        if req.through_lsn == req.after_lsn {
            return ClusterFetchRangeWalTailReply {
                ok: true,
                first_lsn: req.after_lsn,
                last_lsn: req.after_lsn,
                tail_hash_blake3: Vec::new(),
                wal: Vec::new(),
                needs_snapshot: false,
                error: String::new(),
            };
        }
        let cursor_term = self
            .runtime_ref()
            .ok()
            .and_then(|rt| {
                rt.db()
                    .store()
                    .range_cursor_with_committed_lsn(&req.collection, req.range_id)
                    .ok()
                    .flatten()
            })
            .map(|(cursor, _)| cursor.term)
            .filter(|&t| t > 0);
        let watermark_term = self
            .range_watermarks
            .read()
            .get(&(req.collection.clone(), req.range_id))
            .map(|&(term, _, _)| term)
            .filter(|&t| t > 0);
        let initial_donor_term = cursor_term
            .or(watermark_term)
            .or_else(|| {
                let t = self.supervisor.current_term();
                (t > 0).then_some(t)
            })
            .unwrap_or(1);
        let build_plan = |donor_term: u64| wal_recovery::SiblingTailFetchPlan::FetchRequired {
            collection: req.collection.clone(),
            range_id: req.range_id,
            candidate_node_id: "sibling-tail-requester".to_string(),
            donor_node_id: self.config.node_id.clone(),
            ownership_epoch: req.ownership_epoch,
            candidate_term: 1,
            donor_term,
            from_lsn: req.after_lsn,
            through_lsn: req.through_lsn,
            expected_tail_hash_blake3,
        };
        let delta_result = {
            let wal = self.recovery_wal.lock();
            match wal.frame_sibling_tail_delta(&build_plan(initial_donor_term)) {
                Err(wal_recovery::SiblingTailFetchError::TermRegression {
                    donor_term: observed_tip_term,
                    ..
                }) if observed_tip_term > 0 && observed_tip_term != initial_donor_term => {
                    wal.frame_sibling_tail_delta(&build_plan(observed_tip_term))
                }
                other => other,
            }
        };
        match delta_result {
            Ok(Some(delta)) => ClusterFetchRangeWalTailReply {
                ok: true,
                first_lsn: delta.from_lsn.saturating_add(1),
                last_lsn: delta.through_lsn,
                tail_hash_blake3: delta.tail_hash_blake3.to_vec(),
                wal: delta.framed_wal,
                needs_snapshot: false,
                error: String::new(),
            },
            Ok(None) => ClusterFetchRangeWalTailReply {
                ok: false,
                needs_snapshot: true,
                error: format!(
                    "sibling WAL delta unavailable for {}/{} ({}..={}]",
                    req.collection, req.range_id, req.after_lsn, req.through_lsn
                ),
                ..Default::default()
            },
            Err(
                err @ (wal_recovery::SiblingTailFetchError::DonorDeltaUnavailable { .. }
                | wal_recovery::SiblingTailFetchError::TailDeltaExceedsLimit { .. }),
            ) => ClusterFetchRangeWalTailReply {
                ok: false,
                needs_snapshot: true,
                error: err.to_string(),
                ..Default::default()
            },
            Err(err) => ClusterFetchRangeWalTailReply {
                ok: false,
                needs_snapshot: false,
                error: err.to_string(),
                ..Default::default()
            },
        }
    }
    pub fn handle_replicate_range_ddl(&self, req: ClusterDdlSyncRequest) -> ClusterDdlSyncReply {
        if let Some(reply) =
            online_schema_host::handle_inbound_schema_phase_sync_ddl(self, &req.sql)
        {
            return reply;
        }
        if let Some(json_payload) = req.sql.strip_prefix(INTERNAL_FANOUT_GROUP_SYNC_PREFIX) {
            let payload: ReplicatedFanoutGroupSync = match serde_json::from_str(json_payload) {
                Ok(p) => p,
                Err(err) => {
                    return ClusterDdlSyncReply {
                        ok: false,
                        error: format!("invalid fanout group sync payload: {err}"),
                    };
                }
            };
            if let Ok(coll_id) = CollectionId::new(&payload.queue) {
                let catalog = self.catalog.read();
                if let Some(range) = catalog.range(&coll_id, RangeId::new(payload.range_id)) {
                    if range.epoch().value() > payload.ownership_epoch {
                        return ClusterDdlSyncReply {
                            ok: false,
                            error: format!(
                                "stale fanout group sync epoch for {}/{}: got {}, current {}",
                                payload.queue,
                                payload.range_id,
                                payload.ownership_epoch,
                                range.epoch().value()
                            ),
                        };
                    }
                }
            }
            let fence_key = (payload.queue.clone(), payload.group.clone());
            let incoming_fence = (payload.ownership_epoch, payload.sync_seq);
            {
                let fences = self.fanout_sync_fences.lock();
                if fences
                    .get(&fence_key)
                    .is_some_and(|&prev| incoming_fence <= prev)
                {
                    return ClusterDdlSyncReply {
                        ok: true,
                        error: String::new(),
                    };
                }
            }
            let runtime = match self.runtime_ref() {
                Ok(rt) => rt,
                Err(err) => {
                    return ClusterDdlSyncReply {
                        ok: false,
                        error: err.to_string(),
                    };
                }
            };
            let _guard = LocalExecGuard::enter();
            let pqs = crate::runtime::primary_queue_store::PrimaryQueueStore::new(runtime.clone());
            if let Err(err) = pqs.apply_replicated_fanout_group_state(
                &payload.queue,
                &payload.group,
                &payload.state,
                payload.allow_regression,
            ) {
                return ClusterDdlSyncReply {
                    ok: false,
                    error: format!("fanout group state apply failed: {err}"),
                };
            }
            {
                let mut fences = self.fanout_sync_fences.lock();
                let entry = fences.entry(fence_key).or_insert((0, 0));
                if incoming_fence > *entry {
                    *entry = incoming_fence;
                }
            }
            if payload.allow_regression {
                runtime
                    .queue_wait_registry()
                    .notify_queue_all_scopes(&payload.queue);
            }
            return ClusterDdlSyncReply {
                ok: true,
                error: String::new(),
            };
        }
        let statement = parsed_definition(&req.sql);
        if !req.collection.is_empty() && !req.shard_column.is_empty() {
            self.shard_columns
                .write()
                .insert(req.collection.clone(), req.shard_column.clone());
            self.known_ddl_sqls.write().insert(
                req.collection.clone(),
                (req.sql.clone(), req.shard_column.clone()),
            );
        } else if !req.collection.is_empty() && statement.as_ref().is_some_and(drops_a_collection) {
            self.known_ddl_sqls.write().remove(&req.collection);
        }
        let runtime = match self.runtime_ref() {
            Ok(rt) => rt,
            Err(err) => {
                return ClusterDdlSyncReply {
                    ok: false,
                    error: err.to_string(),
                };
            }
        };
        let _guard = LocalExecGuard::enter();
        match runtime.execute_query_with_params(&req.sql, &[]) {
            Ok(_) => {
                if let Some(QueryExpr::AlterTable(ref alter)) = statement {
                    if let Err(err) = e2e_wiring::apply_alter_table_placement_ddl(self, alter) {
                        return ClusterDdlSyncReply {
                            ok: false,
                            error: err.to_string(),
                        };
                    }
                } else if let Some(QueryExpr::CreateTable(ref ct)) = statement {
                    let target_coll = if req.collection.is_empty() {
                        ct.name.as_str()
                    } else {
                        req.collection.as_str()
                    };
                    if let Err(err) = e2e_wiring::apply_replicated_create_table_placement_ddl(
                        self,
                        target_coll,
                        ct.partition_by.as_ref(),
                        ct.placement.as_ref(),
                    ) {
                        return ClusterDdlSyncReply {
                            ok: false,
                            error: err.to_string(),
                        };
                    }
                }
                if !req.collection.is_empty()
                    && matches!(
                        statement,
                        Some(QueryExpr::QueueCommand(
                            reddb_rql::ast::QueueCommand::GroupSeek { .. }
                        ))
                    )
                {
                    runtime
                        .queue_wait_registry()
                        .notify_queue_all_scopes(&req.collection);
                }
                ClusterDdlSyncReply {
                    ok: true,
                    error: String::new(),
                }
            }
            Err(err) => {
                let msg = err.to_string();
                let lower = msg.to_ascii_lowercase();
                let is_drop = statement.as_ref().is_some_and(|expr| {
                    drops_a_collection(expr)
                        || matches!(
                            expr,
                            QueryExpr::DropIndex(_)
                                | QueryExpr::DropPolicy(_)
                                | QueryExpr::DropSchema(_)
                                | QueryExpr::DropView(_)
                        )
                });
                if lower.contains("already exists")
                    || (is_drop
                        && (lower.contains("does not exist") || lower.contains("not found")))
                {
                    ClusterDdlSyncReply {
                        ok: true,
                        error: String::new(),
                    }
                } else {
                    ClusterDdlSyncReply {
                        ok: false,
                        error: msg,
                    }
                }
            }
        }
    }
    fn build_moved_redirect(
        &self,
        hint: &crate::cluster::routing::RoutingHint,
        shard_key: &[u8],
        reason: RedirectReason,
    ) -> MovedRedirect {
        let slot = Some(u64::from(hash_shard_key_to_slot(shard_key).value()));
        let owner_id = node_id_from_identity(hint.owner());
        let owner_addr = if let Some(peer) = self.peer_info(&owner_id) {
            peer.preferred_client_addr()
        } else {
            owner_id
        };
        MovedRedirect {
            slot,
            collection: hint.collection().as_str().to_string(),
            range_id: hint.range_id().value(),
            owner_addr,
            ownership_epoch: hint.epoch().value(),
            catalog_version: hint.version().value(),
            reason: reason.code().to_string(),
        }
    }
    fn range_write_lock(&self, collection: &str, range_id: u64) -> Arc<Mutex<RangeWriteState>> {
        if let Some(lock) = self
            .range_write_locks
            .read()
            .get(collection)
            .and_then(|ranges| ranges.get(&range_id))
        {
            return Arc::clone(lock);
        }
        let mut map = self.range_write_locks.write();
        Arc::clone(
            map.entry(collection.to_string())
                .or_default()
                .entry(range_id)
                .or_default(),
        )
    }
    fn next_range_lsn(&self, collection: &str, range_id: u64) -> u64 {
        let mut map = self.range_lsn_counters.lock();
        let existing_wm = self.local_range_applied_lsn(collection, range_id);
        if let Some(entry) = map
            .get_mut(collection)
            .and_then(|ranges| ranges.get_mut(&range_id))
        {
            if *entry < existing_wm {
                *entry = existing_wm;
            }
            *entry += 1;
            return *entry;
        }
        let persisted_cursor = self
            .runtime
            .get()
            .and_then(|rt| rt.db().store().range_cursor(collection, range_id).ok())
            .flatten();
        let persisted_lsn = persisted_cursor.map_or(0, |c| c.lsn);
        let peer_lsn = self.max_peer_range_lsn(collection, range_id);
        let floor = existing_wm.max(persisted_lsn).max(peer_lsn);
        if let Some(cursor) = persisted_cursor.filter(|c| c.lsn > existing_wm) {
            self.restore_owner_range_cursor_state(collection, range_id, cursor);
        } else if floor > existing_wm {
            self.record_local_range_watermark(collection, range_id, 0, floor, 0);
        }
        let entry = map
            .entry(collection.to_string())
            .or_default()
            .entry(range_id)
            .or_insert(0);
        if *entry < floor {
            *entry = floor;
        }
        *entry += 1;
        *entry
    }
    fn max_peer_range_lsn(&self, collection: &str, range_id: u64) -> u64 {
        let mut max_lsn = 0u64;
        for ((peer_id, c, rid), (_term, lsn)) in self.supervisor.peer_range_watermarks() {
            if peer_id != self.config.node_id && c == collection && rid == range_id {
                max_lsn = max_lsn.max(lsn);
            }
        }
        max_lsn
    }
    fn restore_owner_range_cursor_state(
        &self,
        collection: &str,
        range_id: u64,
        cursor: RangeCursor,
    ) {
        if cursor.lsn == 0 {
            return;
        }
        self.record_local_range_watermark(
            collection,
            range_id,
            cursor.term,
            cursor.lsn,
            cursor.epoch,
        );
        {
            let mut issued = self.owner_issued_lsns.write();
            let entry = issued
                .entry((collection.to_string(), range_id))
                .or_insert(0);
            *entry = (*entry).max(cursor.lsn);
        }
        let mirror = self.range_mirror_state(collection, range_id);
        let mut state = mirror.state.lock();
        if cursor.lsn > state.applier.last_applied_lsn()
            && cursor.epoch >= state.last_epoch
            && cursor.term >= state.last_term
        {
            state
                .applier
                .set_snapshot_watermark(cursor.term, cursor.lsn);
            state.last_epoch = state.last_epoch.max(cursor.epoch);
            state.last_term = state.last_term.max(cursor.term);
        }
    }
    fn recover_persisted_owner_cursors(&self, runtime: &RedDBRuntime) {
        let owned: Vec<_> = self
            .catalog
            .read()
            .entries()
            .filter(|range| range.role_of(&self.local_identity) == RangeRole::Owner)
            .map(WireRangeOwnership::from_range)
            .collect();
        if owned.is_empty() {
            return;
        }
        let store = runtime.db().store();
        for wire in owned {
            if self.range_install_incomplete(&wire.collection, wire.range_id) {
                continue;
            }
            if self.local_range_applied_lsn(&wire.collection, wire.range_id) > 0 {
                continue;
            }
            if let Ok(Some(cursor)) = store.range_cursor(&wire.collection, wire.range_id) {
                if cursor.lsn > 0 {
                    self.restore_owner_range_cursor_state(&wire.collection, wire.range_id, cursor);
                    let mut counters = self.range_lsn_counters.lock();
                    let entry = counters
                        .entry(wire.collection.clone())
                        .or_default()
                        .entry(wire.range_id)
                        .or_insert(0);
                    *entry = (*entry).max(cursor.lsn);
                    tracing::info!(
                        target: "reddb::cluster",
                        collection = %wire.collection,
                        range_id = wire.range_id,
                        epoch = wire.ownership_epoch,
                        cursor_epoch = cursor.epoch,
                        cursor_term = cursor.term,
                        cursor_lsn = cursor.lsn,
                        "owner range position recovered"
                    );
                }
            }
        }
    }
    pub(crate) async fn yield_background_repair(&self, collection: &str, range: u64) {
        if self.blocked_mirror_writes.load(Ordering::Acquire) == 0
            || !self.reconcile_in_progress.load(Ordering::Acquire)
        {
            return;
        }
        let key = (self.config.node_id.clone(), collection.to_owned(), range);
        if self.active_backfills.lock().contains(&key) && !self.blocks_live_wal(&key) {
            self.repair_slots.yield_block().await;
        }
    }
    fn blocks_live_wal(&self, (peer, collection, range): &(String, String, u64)) -> bool {
        peer == &self.config.node_id
            && self
                .range_mirrors
                .lock()
                .get(&(collection.clone(), *range))
                .is_some_and(|m| m.waiting_for_base.load(Ordering::Relaxed) != 0)
    }
    fn range_mirror_state(&self, collection: &str, range_id: u64) -> Arc<RangeMirror> {
        let mut map = self.range_mirrors.lock();
        Arc::clone(
            map.entry((collection.to_string(), range_id))
                .or_insert_with(|| Arc::new(RangeMirror::new())),
        )
    }
    #[allow(clippy::too_many_arguments)]
    fn enqueue_mirror_batch(
        &self,
        collection: &str,
        range_id: u64,
        peer_addr: &str,
        term: u64,
        ownership_epoch: u64,
        record_count: u32,
        encoded_fragments: Arc<Vec<u8>>,
        await_ack: bool,
    ) -> Option<tokio::sync::oneshot::Receiver<MirrorShipOutcome>> {
        self.enqueue_mirror_batch_for_peers(
            collection,
            range_id,
            peer_addr,
            term,
            ownership_epoch,
            record_count,
            encoded_fragments,
            1,
            await_ack,
        )
    }
    #[allow(clippy::too_many_arguments)]
    fn enqueue_mirror_batch_for_peers(
        &self,
        collection: &str,
        range_id: u64,
        peer_addr: &str,
        term: u64,
        ownership_epoch: u64,
        record_count: u32,
        encoded_fragments: Arc<Vec<u8>>,
        expected_peers: u8,
        await_ack: bool,
    ) -> Option<tokio::sync::oneshot::Receiver<MirrorShipOutcome>> {
        let (ack_tx, ack_rx) = if await_ack {
            let (tx, rx) = tokio::sync::oneshot::channel();
            (Some(MirrorAckSender::Simple(tx)), Some(rx))
        } else {
            (None, None)
        };
        if self.enqueue_mirror_batch_inner(
            collection,
            range_id,
            peer_addr,
            term,
            ownership_epoch,
            record_count,
            encoded_fragments,
            expected_peers,
            ack_tx,
        ) {
            ack_rx
        } else {
            None
        }
    }
    #[allow(clippy::too_many_arguments)]
    fn enqueue_mirror_batch_with_receipt(
        &self,
        collection: &str,
        range_id: u64,
        peer_addr: &str,
        term: u64,
        ownership_epoch: u64,
        record_count: u32,
        encoded_fragments: Arc<Vec<u8>>,
        expected_peers: u8,
        await_ack: bool,
    ) -> Option<tokio::sync::oneshot::Receiver<MirrorAckOutcome>> {
        let (ack_tx, ack_rx) = if await_ack {
            let (tx, rx) = tokio::sync::oneshot::channel();
            (Some(MirrorAckSender::Detailed(tx)), Some(rx))
        } else {
            (None, None)
        };
        if self.enqueue_mirror_batch_inner(
            collection,
            range_id,
            peer_addr,
            term,
            ownership_epoch,
            record_count,
            encoded_fragments,
            expected_peers,
            ack_tx,
        ) {
            ack_rx
        } else {
            None
        }
    }
    #[allow(clippy::too_many_arguments)]
    fn enqueue_mirror_batch_inner(
        &self,
        collection: &str,
        range_id: u64,
        peer_addr: &str,
        term: u64,
        ownership_epoch: u64,
        record_count: u32,
        encoded_fragments: Arc<Vec<u8>>,
        expected_peers: u8,
        ack_tx: Option<MirrorAckSender>,
    ) -> bool {
        let item = MirrorShipItem {
            collection: collection.to_string(),
            range_id,
            term,
            ownership_epoch,
            epoch_start: self.epoch_start(collection, range_id, ownership_epoch),
            known_committed_lsn: self.local_range_committed_lsn(collection, range_id),
            record_count,
            encoded_fragments,
            expected_peers,
            ack_tx,
        };
        self.enqueue_mirror_batch_bounded(peer_addr, item)
    }
    #[allow(clippy::too_many_arguments)]
    fn spawn_peer_mirror_stream_task(
        handle: &tokio::runtime::Handle,
        sup: Arc<SupervisorNode>,
        share_cache: Arc<MirrorFrameShareCache>,
        range_watermarks: Arc<RwLock<HashMap<(String, u64), (u64, u64, u64)>>>,
        range_lsn_counters: Arc<Mutex<HashMap<String, HashMap<u64, u64>>>>,
        owner_issued_lsns: Arc<RwLock<HashMap<(String, u64), u64>>>,
        addr: String,
        peer_node_id: String,
        owner_id: String,
        mut rx: tokio::sync::mpsc::Receiver<admission_and_shipper::BoundedMirrorShipItem>,
    ) {
        const MAX_INFLIGHT_STREAM_FRAMES: usize = 64;
        struct InflightBatch {
            collection: String,
            range_id: u64,
            term: u64,
            ownership_epoch: u64,
            waiters: Vec<MirrorAckSender>,
            _permits: Vec<crate::replication::mirror_shipper::InflightPermit>,
        }
        struct ActivePeerStream {
            out_tx: tokio::sync::mpsc::Sender<ClusterRangeStreamFrame>,
            inflight: Arc<Mutex<HashMap<u64, InflightBatch>>>,
            permits: Arc<tokio::sync::Semaphore>,
            dead_rx: tokio::sync::oneshot::Receiver<String>,
            reader_task: tokio::task::JoinHandle<()>,
        }
        fn fail_inflight(inflight: &Mutex<HashMap<u64, InflightBatch>>, reason: &str) {
            let drained: Vec<_> = inflight.lock().drain().collect();
            for (_, entry) in drained {
                for tx in entry.waiters {
                    tx.send_outcome(MirrorAckOutcome::Failed(reason.to_string()));
                }
            }
        }
        #[allow(clippy::too_many_arguments)]
        fn evaluate_mirror_ack(
            range_watermarks: &RwLock<HashMap<(String, u64), (u64, u64, u64)>>,
            range_lsn_counters: &Mutex<HashMap<String, HashMap<u64, u64>>>,
            owner_issued_lsns: &RwLock<HashMap<(String, u64), u64>>,
            addr: &str,
            peer_node_id: &str,
            collection: &str,
            range_id: u64,
            term: u64,
            ownership_epoch: u64,
            accepted: bool,
            fenced: bool,
            mirror_applied_lsn: u64,
            durability_class_wire: u32,
            gap_free: bool,
            error: String,
        ) -> MirrorAckOutcome {
            if accepted {
                let owner_issued_lsn = owner_issued_lsns
                    .read()
                    .get(&(collection.to_string(), range_id))
                    .copied()
                    .unwrap_or(0);
                if mirror_applied_lsn > owner_issued_lsn {
                    advance_owner_range_lsn_floor(
                        range_watermarks,
                        range_lsn_counters,
                        collection,
                        range_id,
                        term,
                        mirror_applied_lsn,
                        ownership_epoch,
                    );
                    tracing::warn!(
                        target: "reddb::cluster",
                        peer = %addr,
                        %collection,
                        range_id,
                        owner_issued_lsn,
                        mirror_applied_lsn,
                        "mirror applied_lsn exceeded owner issued_lsn; advanced owner LSN floor and failed closed"
                    );
                    MirrorAckOutcome::Failed(format!(
                        "mirror {addr} applied_lsn {mirror_applied_lsn} exceeded owner issued_lsn {owner_issued_lsn} for {collection}/{range_id}; advanced owner LSN floor"
                    ))
                } else {
                    MirrorAckOutcome::Accepted(MirrorAckReceipt {
                        node_id: peer_node_id.to_owned(),
                        durability_class: durability_class_from_wire(durability_class_wire),
                        gap_free,
                        replicated_lsn: mirror_applied_lsn,
                    })
                }
            } else if fenced {
                MirrorAckOutcome::Fenced(error)
            } else {
                MirrorAckOutcome::Failed(error)
            }
        }
        fn drain_and_merge(
            first: admission_and_shipper::BoundedMirrorShipItem,
            rx: &mut tokio::sync::mpsc::Receiver<admission_and_shipper::BoundedMirrorShipItem>,
        ) -> Vec<admission_and_shipper::BoundedMergedFrame> {
            admission_and_shipper::drain_and_merge_bounded_mirror_items(first, rx)
        }
        async fn frame_merged(
            batch: &MergedFrame,
            encoder: &mut MirrorFrameEncoder,
            share_cache: &MirrorFrameShareCache,
            peer_hash: u64,
        ) -> Vec<u8> {
            let key = MirrorFrameShareKey {
                collection: &batch.collection,
                range_id: batch.range_id,
                term: batch.term,
                ownership_epoch: batch.ownership_epoch,
                total_records: batch.total_records,
                fragments: &batch.fragments,
            };
            frame_mirror_batch_parts_async(
                &key,
                batch.expected_peers,
                encoder,
                share_cache,
                peer_hash,
            )
            .await
        }
        #[allow(clippy::too_many_arguments)]
        async fn flush_unary(
            sup: &Arc<SupervisorNode>,
            range_watermarks: &Arc<RwLock<HashMap<(String, u64), (u64, u64, u64)>>>,
            range_lsn_counters: &Arc<Mutex<HashMap<String, HashMap<u64, u64>>>>,
            owner_issued_lsns: &Arc<RwLock<HashMap<(String, u64), u64>>>,
            addr: &str,
            peer_node_id: &str,
            owner_id: &str,
            batch: MergedFrame,
            encoder: &mut MirrorFrameEncoder,
            share_cache: &MirrorFrameShareCache,
            peer_hash: u64,
        ) {
            let binary = frame_merged(&batch, encoder, share_cache, peer_hash).await;
            let collection = batch.collection;
            let range_id = batch.range_id;
            let term = batch.term;
            let ownership_epoch = batch.ownership_epoch;
            let req = ClusterRangeBatchRequest {
                collection: collection.clone(),
                range_id,
                term,
                ownership_epoch,
                owner_id: owner_id.to_string(),
                change_records_json: Vec::new(),
                change_records_binary: binary,
                is_range_snapshot: false,
                reset_range_before_apply: false,
                snapshot_final: false,
                snapshot_watermark_lsn: 0,
                epoch_first_lsn: batch.epoch_start.first_lsn,
                previous_epoch: batch.epoch_start.previous,
                known_committed_lsn: batch.known_committed_lsn,
                ..Default::default()
            };
            let outcome = match sup
                .send_replicate_range_batch_rpc(addr, req, MIRROR_DELIVERY_TIMEOUT)
                .await
            {
                Ok(reply) => evaluate_mirror_ack(
                    range_watermarks,
                    range_lsn_counters,
                    owner_issued_lsns,
                    addr,
                    peer_node_id,
                    &collection,
                    range_id,
                    term,
                    ownership_epoch,
                    reply.accepted,
                    reply.fenced,
                    reply.range_applied_lsn,
                    reply.durability_class,
                    reply.gap_free,
                    reply.error,
                ),
                Err(err) => MirrorAckOutcome::Failed(err),
            };
            for tx in batch.waiters {
                tx.send_outcome(outcome.clone());
            }
        }
        handle.spawn(async move {
            let mut next_seq: u64 = 1;
            let mut active: Option<ActivePeerStream> = None;
            let mut use_unary_fallback = false;
            let mut encoder = MirrorFrameEncoder::default();
            let peer_hash = mirror_fnv1a_str(&addr);
            loop {
                let first = match (active.as_mut(), encoder.has_retained_state()) {
                    (Some(stream), true) => {
                        tokio::select! {
                            biased;
                            dead = &mut stream.dead_rx => {
                                let reason = dead.unwrap_or_else(|_| "mirror stream closed".to_string());
                                let old = active.take().expect("active");
                                old.reader_task.abort();
                                fail_inflight(&old.inflight, &reason);
                                continue;
                            }
                            item = rx.recv() => match item {
                                Some(it) => it,
                                None => break,
                            },
                            _ = tokio::time::sleep(MIRROR_ENCODER_IDLE_RELEASE) => {
                                encoder.release_idle_buffers();
                                continue;
                            }
                        }
                    }
                    (Some(stream), false) => {
                        tokio::select! {
                            biased;
                            dead = &mut stream.dead_rx => {
                                let reason = dead.unwrap_or_else(|_| "mirror stream closed".to_string());
                                let old = active.take().expect("active");
                                old.reader_task.abort();
                                fail_inflight(&old.inflight, &reason);
                                continue;
                            }
                            item = rx.recv() => match item {
                                Some(it) => it,
                                None => break,
                            }
                        }
                    }
                    (None, true) => {
                        tokio::select! {
                            biased;
                            item = rx.recv() => match item {
                                Some(it) => it,
                                None => break,
                            },
                            _ = tokio::time::sleep(MIRROR_ENCODER_IDLE_RELEASE) => {
                                encoder.release_idle_buffers();
                                continue;
                            }
                        }
                    }
                    (None, false) => match rx.recv().await {
                        Some(it) => it,
                        None => break,
                    },
                };
                if sup.is_stopped() {
                    if let Some(tx) = first.item.ack_tx {
                        tx.send_outcome(MirrorAckOutcome::Failed("node stopped".into()));
                    }
                    break;
                }
                let batches = drain_and_merge(first, &mut rx);
                if use_unary_fallback {
                    for batch in batches {
                        let permits = batch.permits;
                        flush_unary(
                            &sup,
                            &range_watermarks,
                            &range_lsn_counters,
                            &owner_issued_lsns,
                            &addr,
                            &peer_node_id,
                            &owner_id,
                            batch.frame,
                            &mut encoder,
                            &share_cache,
                            peer_hash,
                        )
                        .await;
                        drop(permits);
                    }
                    continue;
                }
                if active.is_none() {
                    let (out_tx, out_rx) =
                        tokio::sync::mpsc::channel::<ClusterRangeStreamFrame>(128);
                    match sup
                        .open_replicate_range_stream(
                            &addr,
                            tokio_stream::wrappers::ReceiverStream::new(out_rx),
                            MIRROR_DELIVERY_TIMEOUT,
                        )
                        .await
                    {
                        Ok(mut ack_stream) => {
                            let inflight: Arc<Mutex<HashMap<u64, InflightBatch>>> =
                                Arc::new(Mutex::new(HashMap::new()));
                            let permits =
                                Arc::new(tokio::sync::Semaphore::new(MAX_INFLIGHT_STREAM_FRAMES));
                            let (dead_tx, dead_rx) = tokio::sync::oneshot::channel::<String>();
                            let inflight_r = Arc::clone(&inflight);
                            let permits_r = Arc::clone(&permits);
                            let sup_r = Arc::clone(&sup);
                            let wms_r = Arc::clone(&range_watermarks);
                            let counters_r = Arc::clone(&range_lsn_counters);
                            let issued_r = Arc::clone(&owner_issued_lsns);
                            let addr_r = addr.clone();
                            let peer_node_id_r = peer_node_id.clone();
                            let reader_task = tokio::spawn(async move {
                                let reason = loop {
                                    match ack_stream.message().await {
                                        Ok(Some(ack)) => {
                                            permits_r.add_permits(1);
                                            if let Some(entry) = inflight_r.lock().remove(&ack.seq)
                                            {
                                                let outcome = evaluate_mirror_ack(
                                                    &wms_r,
                                                    &counters_r,
                                                    &issued_r,
                                                    &addr_r,
                                                    &peer_node_id_r,
                                                    &entry.collection,
                                                    entry.range_id,
                                                    entry.term,
                                                    entry.ownership_epoch,
                                                    ack.accepted,
                                                    ack.fenced,
                                                    ack.range_applied_lsn,
                                                    ack.durability_class,
                                                    ack.gap_free,
                                                    ack.error,
                                                );
                                                for tx in entry.waiters {
                                                    tx.send_outcome(outcome.clone());
                                                }
                                            }
                                        }
                                        Ok(None) => break "mirror stream EOF".to_string(),
                                        Err(status) => {
                                            sup_r.evict_peer_channel(&addr_r);
                                            break status.to_string();
                                        }
                                    }
                                };
                                fail_inflight(&inflight_r, &reason);
                                let _ = dead_tx.send(reason);
                            });
                            active = Some(ActivePeerStream {
                                out_tx,
                                inflight,
                                permits,
                                dead_rx,
                                reader_task,
                            });
                        }
                        Err(status) if status.code() == tonic::Code::Unimplemented => {
                            use_unary_fallback = true;
                            for batch in batches {
                                let permits = batch.permits;
                                flush_unary(
                                    &sup,
                                    &range_watermarks,
                                    &range_lsn_counters,
                                    &owner_issued_lsns,
                                    &addr,
                                    &peer_node_id,
                                    &owner_id,
                                    batch.frame,
                                    &mut encoder,
                                    &share_cache,
                                    peer_hash,
                                )
                                .await;
                                drop(permits);
                            }
                            continue;
                        }
                        Err(status) => {
                            let err = status.to_string();
                            for batch in batches {
                                for tx in batch.frame.waiters {
                                    tx.send_outcome(MirrorAckOutcome::Failed(err.clone()));
                                }
                            }
                            continue;
                        }
                    }
                }
                let mut stream_broken = false;
                let mut broken_reason = String::new();
                for batch in batches {
                    let permits = batch.permits;
                    let batch = batch.frame;
                    if stream_broken {
                        for tx in batch.waiters {
                            tx.send_outcome(MirrorAckOutcome::Failed(broken_reason.clone()));
                        }
                        continue;
                    }
                    let Some(stream) = active.as_mut() else {
                        for tx in batch.waiters {
                            tx.send_outcome(MirrorAckOutcome::Failed(
                                "mirror stream unavailable".into(),
                            ));
                        }
                        continue;
                    };
                    let permit_ok = tokio::select! {
                        biased;
                        dead = &mut stream.dead_rx => {
                            broken_reason = dead.unwrap_or_else(|_| "mirror stream closed".to_string());
                            false
                        }
                        res = tokio::time::timeout(
                            MIRROR_DELIVERY_TIMEOUT,
                            stream.permits.acquire(),
                        ) => match res {
                            Ok(Ok(permit)) => {
                                permit.forget();
                                true
                            }
                            Ok(Err(_)) => {
                                broken_reason = "mirror stream permit closed".to_string();
                                false
                            }
                            Err(_) => {
                                broken_reason = "mirror stream backpressure timeout".to_string();
                                sup.evict_peer_channel(&addr);
                                false
                            }
                        }
                    };
                    if !permit_ok {
                        stream_broken = true;
                        for tx in batch.waiters {
                            tx.send_outcome(MirrorAckOutcome::Failed(broken_reason.clone()));
                        }
                        continue;
                    }
                    let seq = next_seq;
                    next_seq = next_seq.wrapping_add(1).max(1);
                    let binary = frame_merged(&batch, &mut encoder, &share_cache, peer_hash).await;
                    let collection = batch.collection;
                    let range_id = batch.range_id;
                    let term = batch.term;
                    let ownership_epoch = batch.ownership_epoch;
                    let frame = ClusterRangeStreamFrame {
                        seq,
                        collection: collection.clone(),
                        range_id,
                        term,
                        ownership_epoch,
                        owner_id: owner_id.clone(),
                        change_records_binary: binary,
                        epoch_first_lsn: batch.epoch_start.first_lsn,
                        previous_epoch: batch.epoch_start.previous,
                        known_committed_lsn: batch.known_committed_lsn,
                    };
                    stream.inflight.lock().insert(
                        seq,
                        InflightBatch {
                            collection,
                            range_id,
                            term,
                            ownership_epoch,
                            waiters: batch.waiters,
                            _permits: permits,
                        },
                    );
                    if stream.out_tx.send(frame).await.is_err() {
                        stream_broken = true;
                        broken_reason = "mirror stream send closed".to_string();
                    }
                }
                if stream_broken {
                    if let Some(old) = active.take() {
                        old.reader_task.abort();
                        fail_inflight(&old.inflight, &broken_reason);
                    }
                }
            }
            if let Some(old) = active.take() {
                old.reader_task.abort();
                fail_inflight(&old.inflight, "mirror shipper stopped");
            }
        });
    }
    fn record_owner_commit(
        &self,
        collection: &str,
        range_id: u64,
        term: u64,
        lsn: u64,
        epoch: u64,
        records: &mut Vec<ChangeRecord>,
    ) {
        let mirror = self.range_mirror_state(collection, range_id);
        let tail = mirror
            .state
            .lock()
            .record_owner_batch(term, epoch, lsn, records.len());
        if !tail.is_empty() {
            records.splice(
                0..0,
                tail.into_iter().map(|mut r| {
                    r.term = term;
                    r.ownership_epoch = Some(epoch);
                    r
                }),
            );
        }
        self.record_local_range_watermark(collection, range_id, term, lsn, epoch);
        let mut issued = self.owner_issued_lsns.write();
        let entry = issued
            .entry((collection.to_string(), range_id))
            .or_insert(0);
        *entry = (*entry).max(lsn);
    }
    fn epoch_start(&self, collection: &str, range_id: u64, epoch: u64) -> EpochStart {
        let mirror = self.range_mirror_state(collection, range_id);
        let start = mirror.state.lock().epoch_start;
        start
            .filter(|start| start.epoch == epoch)
            .unwrap_or_default()
    }
    fn leave_former_owner(
        &self,
        req: &ClusterRangeBatchRequest,
        range_slots: Option<(u16, u16)>,
        state: &mut RangeMirrorState,
    ) -> Result<(), String> {
        let (_, slot_end) = range_slots.ok_or("range placement unavailable")?;
        let runtime = self.runtime_ref().map_err(|error| error.to_string())?;
        self.snapshot_installs
            .begin(
                runtime.db().options().data_path.as_deref(),
                &req.collection,
                req.range_id,
                slot_end,
            )
            .map_err(|error| format!("persist snapshot fence: {error}"))?;
        tracing::warn!(
            target: "reddb::cluster",
            collection = %req.collection,
            range_id = req.range_id,
            owner = %req.owner_id,
            epoch = req.ownership_epoch,
            epoch_first_lsn = req.epoch_first_lsn,
            held_epoch = state.last_epoch,
            held_lsn = state.applier.last_applied_lsn(),
            "this copy went on differently than its new owner; waiting for a full copy"
        );
        self.range_watermarks
            .write()
            .remove(&(req.collection.clone(), req.range_id));
        state.pending.clear();
        state.applied_tail.clear();
        state.resume_epoch = None;
        state.snapshot = SnapshotInstall::NeedsReset;
        Ok(())
    }
    fn record_local_range_watermark(
        &self,
        collection: &str,
        range_id: u64,
        term: u64,
        lsn: u64,
        epoch: u64,
    ) {
        let effective_epoch = {
            let mut map = self.range_watermarks.write();
            let entry = map
                .entry((collection.to_string(), range_id))
                .or_insert((0, 0, 0));
            if (term, lsn) >= (entry.0, entry.1) {
                let advanced = lsn > entry.1;
                *entry = (term, lsn, epoch.max(entry.2));
                if advanced {
                    self.range_last_write_ms
                        .write()
                        .insert((collection.to_string(), range_id), now_epoch_ms());
                }
            }
            entry.2.max(epoch).max(u64::from(lsn > 0))
        };
        if lsn > 0 {
            self.causal_range_watermarks.record_applied_watermark(
                collection,
                range_id,
                effective_epoch,
                lsn,
            );
            let indexed_lsn = if let Some(runtime) = self.runtime.get() {
                let store_indexed = runtime.index_store_ref().collection_indexed_lsn(collection);
                if let Some(turbo) = runtime.db().turbo_state(collection) {
                    self.causal_range_watermarks
                        .attach_turbo_state(collection, Arc::clone(&turbo));
                    if turbo.is_ready() {
                        turbo.advance_indexed_lsn(lsn);
                        lsn.max(store_indexed)
                    } else {
                        turbo.indexed_lsn()
                    }
                } else if runtime
                    .index_store_ref()
                    .collection_indexes_queryable(collection)
                {
                    lsn.max(store_indexed)
                } else {
                    store_indexed
                }
            } else {
                lsn
            };
            if indexed_lsn > 0 {
                self.causal_range_watermarks
                    .record_indexed_lsn(collection, range_id, indexed_lsn);
            }
        }
    }
    pub fn local_range_applied_lsn(&self, collection: &str, range_id: u64) -> u64 {
        self.range_watermarks
            .read()
            .get(&(collection.to_string(), range_id))
            .map(|&(_, lsn, _)| lsn)
            .unwrap_or(0)
    }
}

fn advance_owner_range_lsn_floor(
    range_watermarks: &RwLock<HashMap<(String, u64), (u64, u64, u64)>>,
    range_lsn_counters: &Mutex<HashMap<String, HashMap<u64, u64>>>,
    collection: &str,
    range_id: u64,
    term: u64,
    floor_lsn: u64,
    epoch: u64,
) {
    {
        let mut map = range_watermarks.write();
        let entry = map
            .entry((collection.to_string(), range_id))
            .or_insert((0, 0, 0));
        if (term, floor_lsn) >= (entry.0, entry.1) {
            *entry = (
                term.max(entry.0),
                floor_lsn.max(entry.1),
                epoch.max(entry.2),
            );
        } else if floor_lsn > entry.1 {
            entry.1 = floor_lsn;
            entry.2 = epoch.max(entry.2);
        }
    }
    let mut counters = range_lsn_counters.lock();
    let entry = counters
        .entry(collection.to_string())
        .or_default()
        .entry(range_id)
        .or_insert(0);
    if *entry < floor_lsn {
        *entry = floor_lsn;
    }
}

fn persist_owner_range_cursor(
    store: &UnifiedStore,
    collection: &str,
    range_id: u64,
    epoch: u64,
    term: u64,
    lsn: u64,
    tail: Option<[u8; 32]>,
) -> RedDBResult<()> {
    if lsn == 0 {
        return Ok(());
    }
    let cursor = RangeCursor {
        epoch,
        term,
        lsn,
        tail,
    };
    if UnifiedStore::deferred_store_wal_capture_active() {
        store
            .stage_range_cursor(collection, range_id, Some(cursor))
            .map_err(|err| RedDBError::Internal(format!("stage owner range cursor: {err}")))?;
        return Ok(());
    }
    let capture = crate::storage::unified::store::StoreWalCaptureGuard::begin(None);
    store
        .stage_range_cursor(collection, range_id, Some(cursor))
        .map_err(|err| RedDBError::Internal(format!("stage owner range cursor: {err}")))?;
    let wal_actions = capture.finish();
    if let Some((mut pending, actions)) = store
        .enqueue_deferred_store_wal_actions_for_collection(wal_actions, collection)
        .map_err(|err| RedDBError::Internal(format!("enqueue owner range cursor wal: {err}")))?
    {
        store
            .complete_grouped_actions(&mut pending, &actions)
            .map_err(|err| {
                RedDBError::Internal(format!("complete owner range cursor wal: {err}"))
            })?;
    }
    Ok(())
}

fn persist_range_committed_lsn(
    store: &UnifiedStore,
    collection: &str,
    range_id: u64,
    committed_lsn: u64,
) -> RedDBResult<u64> {
    if committed_lsn == 0 {
        return Ok(0);
    }
    if UnifiedStore::deferred_store_wal_capture_active() {
        return store
            .stage_range_committed_lsn(collection, range_id, committed_lsn)
            .map_err(|err| RedDBError::Internal(format!("stage range committed lsn: {err}")));
    }
    let capture = crate::storage::unified::store::StoreWalCaptureGuard::begin(None);
    let effective = store
        .stage_range_committed_lsn(collection, range_id, committed_lsn)
        .map_err(|err| RedDBError::Internal(format!("stage range committed lsn: {err}")))?;
    let wal_actions = capture.finish();
    if !wal_actions.is_empty() {
        if let Some((mut pending, actions)) = store
            .enqueue_deferred_store_wal_actions_for_collection(wal_actions, collection)
            .map_err(|err| {
                RedDBError::Internal(format!("enqueue range committed lsn wal: {err}"))
            })?
        {
            store
                .complete_grouped_actions(&mut pending, &actions)
                .map_err(|err| {
                    RedDBError::Internal(format!("complete range committed lsn wal: {err}"))
                })?;
        }
    }
    Ok(effective)
}

fn check_replication_coverage(
    required_acks: usize,
    affected: u64,
    captured: usize,
    lsn: u64,
) -> RedDBResult<()> {
    if required_acks > 0 && (captured as u64) < affected {
        return Err(RedDBError::CommitUncertain {
            lsn,
            detail: format!("range WAL captured {captured} of {affected} affected rows"),
        });
    }
    Ok(())
}

fn needs_replicated_aux_sync(entity_kind: &str) -> bool {
    !matches!(
        entity_kind,
        "timeseries" | "vector" | "node" | "edge" | RANGE_METRICS_KIND
    )
}

#[cfg(test)]
fn mirror_change_entity(
    store: &UnifiedStore,
    collection: &str,
    operation: ChangeOperation,
    entity_id: u64,
    kind: &str,
) -> RedDBResult<Option<crate::storage::UnifiedEntity>> {
    let mut cache = None;
    mirror_change_entity_cached(store, collection, operation, entity_id, kind, &mut cache)
}

fn mirror_change_entity_cached(
    store: &UnifiedStore,
    collection: &str,
    operation: ChangeOperation,
    entity_id: u64,
    kind: &str,
    series_tags_cache: &mut Option<HashMap<u64, HashMap<String, String>>>,
) -> RedDBResult<Option<crate::storage::UnifiedEntity>> {
    let id = EntityId::new(entity_id);
    match operation {
        ChangeOperation::Delete => Ok(None),
        ChangeOperation::Update if matches!(kind, "row" | "table" | "document") => {
            if let Some(live) = store
                .try_get_table_row_by_logical_id(collection, id)?
                .filter(|row| row.xmax == 0)
            {
                return Ok(Some(live));
            }
            if kind == "document" {
                return Ok(store
                    .try_get(collection, id, usize::MAX)?
                    .filter(|entity| entity.xmax == 0));
            }
            Ok(None)
        }
        _ => {
            let mut entity = store.try_get(collection, id, usize::MAX)?;
            if let Some(entity) = &mut entity {
                inline_mirror_series_tags_cached(store, entity, series_tags_cache)?;
            }
            Ok(entity)
        }
    }
}

fn inline_mirror_series_tags_cached(
    store: &UnifiedStore,
    entity: &mut crate::storage::UnifiedEntity,
    series_tags_cache: &mut Option<HashMap<u64, HashMap<String, String>>>,
) -> RedDBResult<()> {
    if let crate::storage::EntityData::TimeSeries(point) = &mut entity.data {
        if let Some(id) = point.series_id.take() {
            if point.tags.is_empty() {
                let collection = entity.kind.collection();
                let map = match series_tags_cache {
                    Some(map) => map,
                    None => {
                        let loaded =
                            crate::runtime::load_timeseries_series_tags_map(store, collection)?;
                        series_tags_cache.insert(loaded)
                    }
                };
                point.tags = map
                    .get(&id)
                    .cloned()
                    .or_else(|| {
                        crate::runtime::resolve_timeseries_series_tags(store, collection, id)
                    })
                    .ok_or_else(|| {
                        RedDBError::Internal(format!("missing series {id} for {collection}"))
                    })?;
            }
        }
    }
    Ok(())
}

fn snapshot_entity(
    entity: &crate::storage::UnifiedEntity,
    format_version: u32,
) -> (String, Vec<u8>) {
    let (kind, version) = match &entity.data {
        crate::storage::EntityData::TimeSeries(point)
            if point.tags.contains_key("__reddb_kind") =>
        {
            (RANGE_METRICS_KIND, RANGE_METRICS_FORMAT)
        }
        crate::storage::EntityData::TimeSeries(_) => ("timeseries", format_version),
        crate::storage::EntityData::QueueMessage(_) => ("queue_message", format_version),
        _ => ("row", format_version),
    };
    (
        kind.to_string(),
        UnifiedStore::serialize_entity(entity, version),
    )
}

fn evict_range_if_unowned_impl(
    runtime: &RedDBRuntime,
    catalog: &RwLock<ShardOwnershipCatalog>,
    local_identity: &NodeIdentity,
    wire: &WireRangeOwnership,
    shard_col: &str,
    time_bucket: Option<u64>,
    ordered_spec: Option<&crate::cluster::partitioning::PartitionSpec>,
    counter: &AtomicU64,
) -> usize {
    let collection = wire.collection.as_str();
    let Ok(coll_id) = CollectionId::new(collection) else {
        return 0;
    };
    let db = runtime.db();
    let store = db.store();
    let Some(coll) = store.get_collection(collection) else {
        return 0;
    };
    let cat = catalog.read();
    let Some(range) = cat.range(&coll_id, RangeId::new(wire.range_id)) else {
        return 0;
    };
    if range.role_of(local_identity) != RangeRole::NoCopy
        || WireRangeOwnership::from_range(range) != *wire
    {
        return 0;
    }
    if range.hot_mirror_replicas().len() + 1 < range.placement().replication_factor() {
        match store.range_cursor(collection, wire.range_id) {
            Ok(Some(cursor)) if cursor.epoch >= wire.ownership_epoch => {
                tracing::info!(target: "reddb::cluster", %collection, range_id = wire.range_id,
                    ?cursor, "skipped eviction of a staged mirror before admission");
                return 0;
            }
            Err(error) => {
                tracing::warn!(target: "reddb::cluster", %collection, range_id = wire.range_id,
                    %error, "cannot verify mirror position before eviction");
                return 0;
            }
            _ => {}
        }
    }
    let to_delete: Vec<EntityId> = {
        let mut ids = Vec::new();
        let scan = coll.try_scan_for_each(None, usize::MAX, |entity| {
            if let Some(pspec) =
                ordered_spec.filter(|_| range.shard_key_mode() == ShardKeyMode::Ordered)
            {
                if let Some(ent_key) =
                    LiveClusterCoordinator::encode_entity_partition_routing_key(pspec, entity)
                {
                    if range.bounds().contains(&ent_key) {
                        let is_no_copy = cat
                            .route_shard_key(&coll_id, &ent_key)
                            .is_some_and(|r| r.role_of(local_identity) == RangeRole::NoCopy);
                        if is_no_copy {
                            ids.push(entity.id);
                        }
                    }
                }
            } else if let Some(ent_key) =
                extract_entity_shard_key_for_collection(entity, shard_col, time_bucket)
            {
                let slot = hash_shard_key_to_slot(&ent_key).value();
                if (wire.slot_start..wire.slot_end).contains(&slot) {
                    let is_no_copy = cat
                        .route_shard_key(&coll_id, &ent_key)
                        .is_some_and(|r| r.role_of(local_identity) == RangeRole::NoCopy);
                    if is_no_copy {
                        ids.push(entity.id);
                    }
                }
            }
            true
        });
        if let Err(error) = scan {
            tracing::warn!(%collection, %error, "failed to scan unowned range");
            return 0;
        }
        ids
    };

    if to_delete.is_empty() {
        return 0;
    }
    let _guard = LocalExecGuard::enter();
    if store
        .stage_range_cursor(collection, wire.range_id, None)
        .is_err()
    {
        return 0;
    }
    match store.delete_batch(collection, &to_delete) {
        Ok(deleted) => {
            let n = deleted.len();
            counter.fetch_add(n as u64, Ordering::Relaxed);
            tracing::info!(target: "reddb::cluster", %collection, range_id = wire.range_id,
                epoch = wire.ownership_epoch, version = wire.catalog_version,
                owner = %wire.owner_id, rows = n, "evicted unowned range rows");
            n
        }
        Err(error) => {
            tracing::warn!(target: "reddb::cluster", %collection, range_id = wire.range_id,
                %error, "failed to evict unowned range rows");
            0
        }
    }
}

fn repair_order(
    mut ranges: Vec<RangeOwnership>,
    live: &BTreeSet<String>,
    cursor: usize,
) -> impl Iterator<Item = (usize, RangeOwnership)> {
    ranges.sort_by_cached_key(|range| repair_priority(range, live));
    let start = cursor.min(ranges.len());
    ranges.rotate_left(start);
    (start..ranges.len()).chain(0..start).zip(ranges)
}

fn repair_priority(range: &RangeOwnership, live: &BTreeSet<String>) -> (bool, bool) {
    let mirrors = range
        .hot_mirror_replicas()
        .iter()
        .filter(|id| live.contains(&node_id_from_identity(id)))
        .count();
    let rf = range.placement().replication_factor();
    (mirrors >= rf / 2, mirrors + 1 >= rf.min(live.len()))
}

fn active_mirror_stall_grace(rep_lsn: u64, repair_after_ms: u64) -> Duration {
    if rep_lsn == 0 {
        Duration::from_millis(250)
    } else {
        Duration::from_millis(repair_after_ms.saturating_mul(3).max(5_000))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    pub(super) fn test_cluster_rt(threads: usize) -> tokio::runtime::Runtime {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(threads)
            .enable_all()
            .build()
            .expect("build cluster tokio runtime")
    }

    pub(super) fn wait_coords_lsn(
        coords: &[Arc<LiveClusterCoordinator>],
        coll: &str,
        range_id: u64,
        min_lsn: u64,
    ) {
        let deadline = Instant::now() + Duration::from_secs(15);
        while Instant::now() < deadline {
            if coords
                .iter()
                .all(|c| c.local_range_applied_lsn(coll, range_id) >= min_lsn)
            {
                return;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        let lsns: Vec<u64> = coords
            .iter()
            .map(|c| c.local_range_applied_lsn(coll, range_id))
            .collect();
        panic!("timeout waiting for {coll}/r{range_id} LSN >= {min_lsn}, got {lsns:?}");
    }

    pub(super) fn wait_mirrors_for_ranges(
        coords: &[Arc<LiveClusterCoordinator>],
        coll: &str,
        n_ranges: u64,
    ) {
        for rid in 1..=n_ranges {
            let max_lsn = coords
                .iter()
                .map(|c| c.local_range_applied_lsn(coll, rid))
                .max()
                .unwrap_or(0);
            wait_coords_lsn(coords, coll, rid, max_lsn);
        }
    }

    pub(super) struct TestGrpcCluster {
        pub(super) rts: Vec<RedDBRuntime>,
        pub(super) coords: Vec<Arc<LiveClusterCoordinator>>,
        pub(super) sups: Vec<Arc<SupervisorNode>>,
        pub(super) servers: Vec<tokio::task::JoinHandle<()>>,
        pub(super) node_ids: Vec<String>,
        pub(super) addrs: Vec<String>,
        pub(super) urls: Vec<String>,
    }

    impl TestGrpcCluster {
        pub(super) fn start(
            cluster_name: &str,
            node_ids: &[&str],
            profile: crate::replication::FailoverProfile,
            failover_unreachable_ms: Option<u64>,
            disable_cache: bool,
            attach_coord: bool,
            open_rt: impl FnMut(usize) -> RedDBRuntime,
        ) -> Self {
            Self::start_with_cfg(
                cluster_name,
                node_ids,
                profile,
                disable_cache,
                attach_coord,
                open_rt,
                |cfg| {
                    if let Some(ms) = failover_unreachable_ms {
                        cfg.failover_unreachable_ms = ms;
                    }
                },
            )
        }
        pub(super) fn start_with_cfg(
            cluster_name: &str,
            node_ids: &[&str],
            profile: crate::replication::FailoverProfile,
            disable_cache: bool,
            attach_coord: bool,
            mut open_rt: impl FnMut(usize) -> RedDBRuntime,
            mut customize_cfg: impl FnMut(&mut ClusterConfig),
        ) -> Self {
            use crate::auth::{AuthConfig, AuthStore};
            use crate::grpc::{GrpcServerOptions, RedDBGrpcServer};
            use crate::replication::supervisor::{
                SupervisorConfig, SupervisorMode, SupervisorPeer,
            };
            let n = node_ids.len();
            let listeners: Vec<std::net::TcpListener> = (0..n)
                .map(|_| std::net::TcpListener::bind("127.0.0.1:0").expect("bind"))
                .collect();
            let addrs: Vec<String> = listeners
                .iter()
                .map(|l| l.local_addr().expect("addr").to_string())
                .collect();
            let urls: Vec<String> = addrs.iter().map(|a| format!("http://{a}")).collect();
            let sup_peers: Vec<SupervisorPeer> = (0..n)
                .map(|i| SupervisorPeer::data(node_ids[i], &urls[i]))
                .collect();
            let cluster_peers: Vec<ClusterPeerInfo> = (0..n)
                .map(|i| ClusterPeerInfo::data(node_ids[i], &urls[i], "", ""))
                .collect();
            let mut rts = Vec::with_capacity(n);
            let mut coords = Vec::with_capacity(n);
            let mut sups = Vec::with_capacity(n);
            let mut servers = Vec::with_capacity(n);
            for (i, listener) in listeners.into_iter().enumerate() {
                let rt = open_rt(i);
                if disable_cache {
                    rt.exec("SET CONFIG runtime.result_cache.enabled = false");
                }
                let sup = SupervisorNode::new_data(
                    rt.clone(),
                    SupervisorConfig::from_failover_profile(
                        node_ids[i],
                        &urls[i],
                        sup_peers.clone(),
                        profile,
                    )
                    .with_mode(SupervisorMode::ShardedCluster),
                );
                let mut cfg = ClusterConfig::new(
                    cluster_name,
                    node_ids[i],
                    &urls[i],
                    "",
                    "",
                    cluster_peers.clone(),
                );
                customize_cfg(&mut cfg);
                let coord = LiveClusterCoordinator::new(cfg, Arc::clone(&sup));
                coord
                    .attach_runtime(rt.clone(), tokio::runtime::Handle::current())
                    .expect("attach runtime");
                if attach_coord {
                    rt.attach_cluster_coordinator(Arc::clone(&coord));
                }
                let server = RedDBGrpcServer::with_options(
                    rt.clone(),
                    GrpcServerOptions {
                        bind_addr: addrs[i].clone(),
                        tls: None,
                    },
                    Arc::new(AuthStore::new(AuthConfig {
                        require_auth: false,
                        ..AuthConfig::default()
                    })),
                )
                .with_supervisor(Arc::clone(&sup));
                servers.push(tokio::spawn(async move {
                    let _ = server.serve_on(listener).await;
                }));
                rts.push(rt);
                coords.push(coord);
                sups.push(sup);
            }
            Self {
                rts,
                coords,
                sups,
                servers,
                node_ids: node_ids.iter().map(|s| (*s).to_string()).collect(),
                addrs,
                urls,
            }
        }
        pub(super) fn start_3n_persistent(
            cluster_name: &str,
            paths: &[std::path::PathBuf],
            paged: bool,
        ) -> Self {
            Self::start(
                cluster_name,
                &["n1", "n2", "n3"],
                crate::replication::FailoverProfile::AGGRESSIVE,
                None,
                true,
                true,
                |i| {
                    let mut opts = crate::api::RedDBOptions::persistent(&paths[i]);
                    if paged {
                        opts = opts.with_bounded_disk_residency(true);
                    }
                    RedDBRuntime::with_options(opts).expect("open persistent rt")
                },
            )
        }
        pub(super) fn build_hash_ranges(
            &self,
            coll: &str,
            n_ranges: u16,
            rf: usize,
        ) -> Vec<WireRangeOwnership> {
            let n = self.node_ids.len();
            let coll_id = CollectionId::new(coll).unwrap();
            let stride = PRODUCTION_HASH_SLOT_COUNT / n_ranges;
            (0..usize::from(n_ranges))
                .map(|idx| {
                    let lo = if idx == 0 {
                        RangeBound::Min
                    } else {
                        RangeBound::Key((stride * idx as u16).to_be_bytes().to_vec())
                    };
                    let hi = if idx + 1 == usize::from(n_ranges) {
                        RangeBound::Max
                    } else {
                        RangeBound::Key((stride * (idx as u16 + 1)).to_be_bytes().to_vec())
                    };
                    let owner = idx % n;
                    let mirrors: Vec<NodeIdentity> = (1..rf)
                        .map(|off| node_identity_for_id(&self.node_ids[(owner + off) % n]))
                        .collect();
                    let range = RangeOwnership::establish(
                        coll_id.clone(),
                        RangeId::new((idx + 1) as u64),
                        ShardKeyMode::Hash,
                        RangeBounds::new(lo, hi).expect("bounds"),
                        node_identity_for_id(&self.node_ids[owner]),
                        mirrors,
                        PlacementMetadata::with_replication_factor(rf),
                    );
                    WireRangeOwnership::from_range(&range)
                })
                .collect()
        }
        pub(super) fn establish_collection(
            &self,
            coll: &str,
            shard_col: &str,
            create_sql: Option<&str>,
            n_ranges: u16,
            rf: usize,
            record_ddl: bool,
        ) {
            if let Some(sql) = create_sql {
                for rt in &self.rts {
                    let _guard = LocalExecGuard::enter();
                    rt.exec(sql);
                }
            }
            let ev = ClusterCatalogEvent::EstablishCollection {
                collection: coll.into(),
                shard_column: shard_col.into(),
                shard_key_mode: "hash".into(),
                ranges: self.build_hash_ranges(coll, n_ranges, rf),
                time_bucket_ns: None,
            };
            for c in &self.coords {
                c.apply_catalog_event(ev.clone());
                if record_ddl {
                    if let Some(sql) = create_sql {
                        c.known_ddl_sqls
                            .write()
                            .insert(coll.into(), (sql.into(), shard_col.into()));
                    }
                }
            }
        }
        pub(super) async fn shutdown(self, checkpoint: bool) {
            for i in 0..self.rts.len() {
                self.coords[i].clear_mirror_shippers();
                self.sups[i].stop();
                self.servers[i].abort();
                self.rts[i].detach_cluster_coordinator();
            }
            for s in self.servers {
                let _ = s.await;
            }
            for rt in &self.rts {
                rt.graceful_shutdown(checkpoint).expect("graceful shutdown");
            }
        }
    }

    pub(super) fn two_mirrored_ranges(
        runtime: RedDBRuntime,
    ) -> (Arc<LiveClusterCoordinator>, RangeOwnership, RangeOwnership) {
        mirrored_ranges_with_inventory(runtime, None, None)
    }

    pub(super) fn mirrored_ranges_with_inventory(
        runtime: RedDBRuntime,
        inventory: Option<String>,
        standby: Option<ClusterPeerInfo>,
    ) -> (Arc<LiveClusterCoordinator>, RangeOwnership, RangeOwnership) {
        let mut peers = vec![
            ClusterPeerInfo::data("node-1", "127.0.0.1:5001", "127.0.0.1:8001", ""),
            ClusterPeerInfo::data("node-2", "127.0.0.1:5002", "127.0.0.1:8002", ""),
            ClusterPeerInfo::data("node-3", "127.0.0.1:5003", "127.0.0.1:8003", ""),
        ];
        let sup_peers: Vec<_> = peers
            .iter()
            .map(ClusterPeerInfo::to_supervisor_peer)
            .collect();
        let sup = SupervisorNode::new_data_with_inventory(
            runtime,
            crate::replication::supervisor::SupervisorConfig::from_failover_profile(
                "node-1",
                "127.0.0.1:5001",
                sup_peers,
                crate::replication::FailoverProfile::AGGRESSIVE,
            ),
            inventory,
        );
        peers.extend(standby);
        let cfg = ClusterConfig::new(
            "test-cluster",
            "node-1",
            "127.0.0.1:5001",
            "http://127.0.0.1:8001",
            "",
            peers,
        );
        let coord = LiveClusterCoordinator::new(cfg, sup);
        let coll = CollectionId::new("kv").unwrap();
        let r0 = RangeOwnership::establish(
            coll.clone(),
            RangeId::new(0),
            ShardKeyMode::Hash,
            RangeBounds::new(
                RangeBound::key(0u16.to_be_bytes()),
                RangeBound::key(8192u16.to_be_bytes()),
            )
            .unwrap(),
            node_identity_for_id("node-2"),
            [
                node_identity_for_id("node-1"),
                node_identity_for_id("node-3"),
            ],
            PlacementMetadata::with_replication_factor(3),
        );
        let r1 = RangeOwnership::establish(
            coll.clone(),
            RangeId::new(1),
            ShardKeyMode::Hash,
            RangeBounds::new(
                RangeBound::key(8192u16.to_be_bytes()),
                RangeBound::key(16384u16.to_be_bytes()),
            )
            .unwrap(),
            node_identity_for_id("node-2"),
            [
                node_identity_for_id("node-3"),
                node_identity_for_id("node-1"),
            ],
            PlacementMetadata::with_replication_factor(3),
        );
        coord.apply_catalog_event(ClusterCatalogEvent::EstablishCollection {
            collection: "kv".into(),
            shard_column: "id".into(),
            shard_key_mode: "hash".into(),
            ranges: vec![
                WireRangeOwnership::from_range(&r0),
                WireRangeOwnership::from_range(&r1),
            ],
            time_bucket_ns: None,
        });
        (coord, r0, r1)
    }

    pub(super) fn mirror_replica() -> Arc<LiveClusterCoordinator> {
        mirror_replica_of(RedDBRuntime::in_memory().unwrap())
    }

    pub(super) fn mirror_replica_of(rt: RedDBRuntime) -> Arc<LiveClusterCoordinator> {
        rt.exec(r#"CREATE TABLE "kv" (id INT PRIMARY KEY)"#);
        let (coord, _, _) = two_mirrored_ranges(rt.clone());
        assert!(coord.runtime.set(rt).is_ok());
        coord
    }

    pub(super) fn mirror_row(lsn: u64, epoch: u64) -> ChangeRecord {
        use crate::replication::cdc::change_record_from_entity;
        use crate::storage::{EntityData, EntityKind, RowData, UnifiedEntity};
        let mut entity = UnifiedEntity::new(
            EntityId::new(lsn),
            EntityKind::TableRow {
                table: Arc::from("kv"),
                row_id: lsn,
            },
            EntityData::Row(RowData::with_names(
                vec![Value::Integer(lsn as i64)],
                vec!["id".into()],
            )),
        );
        entity.created_at = 1;
        entity.updated_at = 1;
        change_record_from_entity(
            lsn,
            lsn,
            ChangeOperation::Insert,
            "kv",
            "row",
            &entity,
            crate::api::REDDB_FORMAT_VERSION,
            None,
        )
        .with_term(epoch)
        .with_range_authority(0, epoch)
    }

    pub(super) fn mirror_batch(records: &[ChangeRecord], epoch: u64) -> ClusterRangeBatchRequest {
        ClusterRangeBatchRequest {
            collection: "kv".into(),
            range_id: 0,
            term: epoch,
            ownership_epoch: epoch,
            owner_id: if epoch == 1 { "node-2" } else { "node-1" }.into(),
            change_records_binary: encode_change_batch_binary(records),
            epoch_first_lsn: u64::MAX,
            previous_epoch: epoch.saturating_sub(1),
            ..Default::default()
        }
    }

    pub(super) fn owner_batch(
        owner: &LiveClusterCoordinator,
        records: &[ChangeRecord],
        epoch: u64,
    ) -> ClusterRangeBatchRequest {
        let start = owner.epoch_start("kv", 0, epoch);
        ClusterRangeBatchRequest {
            epoch_first_lsn: start.first_lsn,
            previous_epoch: start.previous,
            ..mirror_batch(records, epoch)
        }
    }

    pub(super) fn wait_for_missing_predecessor(
        peer: &Arc<LiveClusterCoordinator>,
    ) -> std::thread::JoinHandle<ClusterRangeBatchReply> {
        let waiter = Arc::clone(peer);
        let ack = std::thread::spawn(move || {
            waiter.handle_replicate_range_batch(mirror_batch(&[mirror_row(2, 1)], 1))
        });
        let mirror = peer.range_mirror_state("kv", 0);
        let deadline = Instant::now() + Duration::from_secs(5);
        while !mirror.state.lock().pending.contains_key(&2) {
            assert!(Instant::now() < deadline);
            std::thread::sleep(Duration::from_millis(1));
        }
        ack
    }

    pub(super) fn reply_after_stop(
        peer: &Arc<LiveClusterCoordinator>,
        ack: std::thread::JoinHandle<ClusterRangeBatchReply>,
    ) -> ClusterRangeBatchReply {
        peer.supervisor.attach_cluster_coordinator(peer);
        let stopped = Instant::now();
        peer.supervisor.stop();
        let ack = ack.join().unwrap();
        let waited = stopped.elapsed();
        assert!(
            waited < Duration::from_millis(2_500),
            "waited {waited:?} after the stop"
        );
        assert!(
            !ack.accepted && !ack.fenced,
            "expected uncertain outcome, got {ack:?}"
        );
        assert!(peer.waiting_mirrors.lock().is_empty());
        ack
    }

    pub(super) fn make_b32_record(
        fmt: u32,
        coll: &str,
        range_id: u64,
        term: u64,
        epoch: u64,
        lsn: u64,
        eid: u64,
    ) -> ChangeRecord {
        let entity = crate::storage::unified::entity::UnifiedEntity::new(
            crate::storage::unified::entity::EntityId::new(eid),
            crate::storage::unified::entity::EntityKind::TableRow {
                table: Arc::from(coll),
                row_id: eid,
            },
            crate::storage::unified::entity::EntityData::Row(
                crate::storage::unified::entity::RowData {
                    named: Some(Box::new(
                        [
                            ("id".to_string(), Value::Integer(eid as i64)),
                            ("v".to_string(), Value::text(format!("val-{eid}"))),
                        ]
                        .into_iter()
                        .collect(),
                    )),
                    ..Default::default()
                },
            ),
        );
        ChangeRecord {
            term,
            lsn,
            timestamp: 1_700_000_000 + lsn,
            operation: ChangeOperation::Insert,
            collection: coll.to_string(),
            entity_id: eid,
            entity_kind: "table_row".to_string(),
            entity_bytes: Some(crate::storage::unified::UnifiedStore::serialize_entity(
                &entity, fmt,
            )),
            range_id: Some(range_id),
            ownership_epoch: Some(epoch),
            ..Default::default()
        }
    }
}
