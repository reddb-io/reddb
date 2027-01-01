#![deny(
    clippy::unwrap_used,
    clippy::too_many_lines,
    clippy::cast_possible_truncation
)]

use std::collections::{BTreeMap, HashMap};
use std::time::Duration;

use reddb_engine::hlc::HlcTimestamp;
use reddb_rql::ast::{
    AlterOperation, AlterTableQuery, PartitionKind, PartitionSpec as AstPartitionSpec,
    PlacementOptionsSpec, SystemTimeExpr,
};
use reddb_wire::replication::change_record::ChangeRecord;
use reddb_wire::replication::range_bookmark::{
    collection_bookmark_hash, BookmarkHlc, RangeBookmarkEntry, RangeCausalBookmark,
    RANGE_BOOKMARK_ENTRIES_MAX,
};

use super::{LiveClusterCoordinator, MergedFrame, MirrorShipItem};
use crate::api::{RedDBError, RedDBResult};
use crate::cluster::follower_read::{
    evaluate_mirror_follower_read, resolve_system_time_hlc, FollowerReadEligibility,
    DEFAULT_FOLLOWER_READ_RETENTION_MS,
};
use crate::cluster::gossip_loop::{
    GossipAdvisoryState, GossipHost, GossipPeerTarget, LocalGossipSnapshot,
};
use crate::cluster::ownership::{CollectionId, RangeOwnership, RangeRole};
use crate::cluster::partitioning::CompositePartitionScheme;
use crate::cluster::placement_ddl::{
    apply_set_placement_to_store, compile_partition_definitions,
    compile_partition_definitions_with_defaults, compile_table_placement_policy,
    CompiledTablePartitioning,
};
use crate::cluster::placement_policy::PlacementPolicyStore;
use crate::cluster::slot::PRODUCTION_HASH_SLOT_COUNT;
use crate::replication::mirror_shipper::MirrorShipperConfig;
use crate::replication::signal_plane::{LoadBucket, TopologyHint};
use crate::replication::supervisor::SupervisorNode;

const DEFAULT_POLICY_DATABASE: &str = "default";
const DRAIN_PASS_RECORD_BUDGET_MULTIPLIER: u32 = 4;
pub(super) const FOLLOWER_READ_SAFE_TIME_WAIT_MS: u64 = 250;
pub(super) const FOLLOWER_READ_CLOSED_TIMESTAMP_SLACK_MS: u64 = 50;
pub(super) const FOLLOWER_READ_FALLBACK_PREFIX: &str = "FOLLOWER_READ_OWNER_FALLBACK";

const _: () = assert!(RANGE_BOOKMARK_ENTRIES_MAX == 64);
const _: () = assert!(DRAIN_PASS_RECORD_BUDGET_MULTIPLIER >= 1);
const _: () = assert!(FOLLOWER_READ_SAFE_TIME_WAIT_MS > 0);
const _: () = assert!(FOLLOWER_READ_CLOSED_TIMESTAMP_SLACK_MS > 0);

/// Snapshot captured before applying `CREATE TABLE` declarative DDL so a subsequent
/// placement failure against live cluster topology rolls back without partial state.
pub(super) struct CreateTableDdlRollback {
    previous_policies: Option<PlacementPolicyStore>,
    previous_scheme: Option<Option<CompositePartitionScheme>>,
}

fn default_hash_partition_buckets(coord: &LiveClusterCoordinator) -> u16 {
    let data_peer_count = {
        let draining = coord.draining_peers.read();
        coord
            .peers
            .read()
            .values()
            .filter(|peer| !peer.is_witness && !draining.contains(&peer.node_id))
            .count()
    };
    let default_buckets = if coord.config.ranges_per_collection > 0 {
        coord.config.ranges_per_collection
    } else {
        data_peer_count.max(1)
    }
    .clamp(1, usize::from(PRODUCTION_HASH_SLOT_COUNT));
    u16::try_from(default_buckets).unwrap_or(1)
}

fn compile_partition_spec_for_cluster(
    coord: &LiveClusterCoordinator,
    ast_spec: &AstPartitionSpec,
) -> RedDBResult<CompiledTablePartitioning> {
    let compiled = if ast_spec.kind == PartitionKind::Hash && ast_spec.hash_partitions.is_none() {
        let default_buckets = default_hash_partition_buckets(coord);
        compile_partition_definitions_with_defaults(ast_spec, default_buckets)
    } else {
        compile_partition_definitions(ast_spec)
    };
    compiled.map_err(|err| RedDBError::InvalidOperation(err.to_string()))
}

fn reject_self_colocation(collection: &str, spec: &PlacementOptionsSpec) -> RedDBResult<()> {
    if spec
        .colocate_with
        .as_deref()
        .is_some_and(|target| target.trim().eq_ignore_ascii_case(collection))
    {
        return Err(RedDBError::InvalidOperation(format!(
            "table '{collection}' cannot specify COLOCATE_WITH itself"
        )));
    }
    Ok(())
}

fn stage_create_table_policies(
    current: &PlacementPolicyStore,
    collection: &str,
    partition_by: Option<&AstPartitionSpec>,
    placement: Option<&PlacementOptionsSpec>,
) -> RedDBResult<(Option<PlacementPolicyStore>, Vec<String>)> {
    let has_table_placement = placement.is_some();
    let has_partition_placements = partition_by.is_some_and(|spec| {
        spec.list_partitions
            .iter()
            .any(|def| def.placement.is_some())
    });
    if !has_table_placement && !has_partition_placements {
        return Ok((None, Vec::new()));
    }
    let mut candidate = current.clone();
    if let Some(table_spec) = placement {
        reject_self_colocation(collection, table_spec)?;
        let _ = compile_table_placement_policy(table_spec)
            .map_err(|err| RedDBError::InvalidOperation(err.to_string()))?;
        let _ = apply_set_placement_to_store(
            &mut candidate,
            DEFAULT_POLICY_DATABASE,
            collection,
            None,
            table_spec,
        )
        .map_err(|err| RedDBError::InvalidOperation(err.to_string()))?;
    }
    let mut partition_names = Vec::new();
    if let Some(ast_spec) = partition_by {
        for def in &ast_spec.list_partitions {
            if let Some(part_spec) = def.placement.as_ref() {
                let part_name = def.name.trim();
                let _ = compile_table_placement_policy(part_spec)
                    .map_err(|err| RedDBError::InvalidOperation(err.to_string()))?;
                let _ = apply_set_placement_to_store(
                    &mut candidate,
                    DEFAULT_POLICY_DATABASE,
                    collection,
                    Some(part_name),
                    part_spec,
                )
                .map_err(|err| RedDBError::InvalidOperation(err.to_string()))?;
                partition_names.push(part_name.to_owned());
            }
        }
    }
    candidate
        .validate_all()
        .map_err(|err| RedDBError::InvalidOperation(err.to_string()))?;
    Ok((Some(candidate), partition_names))
}

fn commit_staged_collection_policies(
    coord: &LiveClusterCoordinator,
    collection: &str,
    candidate: &PlacementPolicyStore,
    partition_names: &[String],
) -> RedDBResult<()> {
    if let Some(layer) = candidate
        .collection_policy(DEFAULT_POLICY_DATABASE, collection)
        .cloned()
    {
        coord.configure_collection_placement_policy(DEFAULT_POLICY_DATABASE, collection, layer)?;
    }
    if let Some(target) = candidate.colocate_with(DEFAULT_POLICY_DATABASE, collection) {
        coord.configure_collection_colocation(DEFAULT_POLICY_DATABASE, collection, target)?;
    }
    for part_name in partition_names {
        if let Some(part_layer) = candidate
            .partition_policy(DEFAULT_POLICY_DATABASE, collection, part_name)
            .cloned()
        {
            coord.configure_partition_placement_policy(
                DEFAULT_POLICY_DATABASE,
                collection,
                part_name,
                part_layer,
            )?;
        }
    }
    Ok(())
}

/// Validates and registers declarative `CREATE TABLE` geo-partitioning and placement rules
/// into `PlacementPolicyStore` and `collection_partition_schemes` before collection placement.
///
/// Fails closed without mutating any policy or partition state when any clause is invalid.
pub(super) fn apply_create_table_declarative_ddl(
    coord: &LiveClusterCoordinator,
    collection: &str,
    partition_by: Option<&AstPartitionSpec>,
    placement: Option<&PlacementOptionsSpec>,
) -> RedDBResult<CreateTableDdlRollback> {
    if partition_by.is_none() && placement.is_none() {
        return Ok(CreateTableDdlRollback {
            previous_policies: None,
            previous_scheme: None,
        });
    }
    let trimmed = collection.trim();
    if trimmed.is_empty() {
        return Err(RedDBError::InvalidOperation(
            "declarative placement DDL collection name must not be empty".to_owned(),
        ));
    }
    let compiled_partition = partition_by
        .map(|ast_spec| compile_partition_spec_for_cluster(coord, ast_spec))
        .transpose()?;
    let previous_store = coord.placement_policies().read().clone();
    let (staged_store, partition_names) =
        stage_create_table_policies(&previous_store, trimmed, partition_by, placement)?;

    let previous_policies = if let Some(candidate) = staged_store {
        if let Err(err) =
            commit_staged_collection_policies(coord, trimmed, &candidate, &partition_names)
        {
            *coord.placement_policies().write() = previous_store;
            return Err(err);
        }
        Some(previous_store)
    } else {
        None
    };

    let previous_scheme = if let Some(compiled) = compiled_partition {
        let already_registered = coord
            .collection_partition_schemes
            .read()
            .contains_key(trimmed)
            || coord
                .partition_catalog
                .read()
                .collection_spec(trimmed)
                .is_some();
        if !already_registered {
            let prior = coord
                .collection_partition_schemes
                .read()
                .get(trimmed)
                .cloned();
            if let Err(err) = coord.register_collection_partition_scheme(trimmed, compiled.scheme) {
                if let Some(prev_policies) = previous_policies {
                    *coord.placement_policies().write() = prev_policies;
                }
                return Err(err);
            }
            Some(prior)
        } else {
            None
        }
    } else {
        None
    };

    Ok(CreateTableDdlRollback {
        previous_policies,
        previous_scheme,
    })
}

pub(super) fn rollback_create_table_declarative_ddl(
    coord: &LiveClusterCoordinator,
    collection: &str,
    rollback: CreateTableDdlRollback,
) {
    if let Some(previous_policies) = rollback.previous_policies {
        *coord.placement_policies().write() = previous_policies;
    }
    if let Some(previous_scheme) = rollback.previous_scheme {
        let trimmed = collection.trim();
        let mut schemes = coord.collection_partition_schemes.write();
        match previous_scheme {
            Some(prior) => {
                schemes.insert(trimmed.to_owned(), prior);
            }
            None => {
                schemes.remove(trimmed);
            }
        }
    }
}

/// Applies declarative placement rules from a replicated `CREATE TABLE` DDL on a peer without
/// clobbering newer placement policies already updated via `ALTER TABLE` or admin API.
pub(super) fn apply_replicated_create_table_placement_ddl(
    coord: &LiveClusterCoordinator,
    collection: &str,
    partition_by: Option<&AstPartitionSpec>,
    placement: Option<&PlacementOptionsSpec>,
) -> RedDBResult<()> {
    if partition_by.is_none() && placement.is_none() {
        return Ok(());
    }
    let trimmed = collection.trim();
    if trimmed.is_empty() {
        return Ok(());
    }
    let has_existing_policy = {
        let store = coord.placement_policies().read();
        store
            .collection_policy(DEFAULT_POLICY_DATABASE, trimmed)
            .is_some()
            || store
                .colocate_with(DEFAULT_POLICY_DATABASE, trimmed)
                .is_some()
            || partition_by.is_some_and(|spec| {
                spec.list_partitions.iter().any(|def| {
                    store
                        .partition_policy(DEFAULT_POLICY_DATABASE, trimmed, def.name.trim())
                        .is_some()
                })
            })
    };
    if has_existing_policy {
        if let Some(ast_spec) = partition_by {
            let already_registered = coord
                .collection_partition_schemes
                .read()
                .contains_key(trimmed)
                || coord
                    .partition_catalog
                    .read()
                    .collection_spec(trimmed)
                    .is_some();
            if !already_registered {
                let compiled = compile_partition_spec_for_cluster(coord, ast_spec)?;
                coord.register_collection_partition_scheme(trimmed, compiled.scheme)?;
            }
        }
        return Ok(());
    }
    let _ = apply_create_table_declarative_ddl(coord, trimmed, partition_by, placement)?;
    Ok(())
}

/// Applies `ALTER TABLE <name> [PARTITION <part>] SET PLACEMENT (...)` atomically against
/// the live `PlacementPolicyStore`, failing closed with zero partial state on any error.
pub(super) fn apply_alter_table_placement_ddl(
    coord: &LiveClusterCoordinator,
    alter: &AlterTableQuery,
) -> RedDBResult<bool> {
    let has_set_placement = alter
        .operations
        .iter()
        .any(|op| matches!(op, AlterOperation::SetPlacement { .. }));
    if !has_set_placement {
        return Ok(false);
    }
    let collection = alter.name.trim();
    if collection.is_empty() {
        return Err(RedDBError::InvalidOperation(
            "ALTER TABLE SET PLACEMENT collection name must not be empty".to_owned(),
        ));
    }
    let mut candidate = coord.placement_policies().read().clone();
    for op in &alter.operations {
        let AlterOperation::SetPlacement { partition, options } = op else {
            continue;
        };
        if partition.is_none() {
            reject_self_colocation(collection, options)?;
        }
        let part_ref = partition.as_deref().map(str::trim);
        let _ = apply_set_placement_to_store(
            &mut candidate,
            DEFAULT_POLICY_DATABASE,
            collection,
            part_ref,
            options,
        )
        .map_err(|err| RedDBError::InvalidOperation(err.to_string()))?;
    }
    candidate
        .validate_all()
        .map_err(|err| RedDBError::InvalidOperation(err.to_string()))?;
    *coord.placement_policies().write() = candidate;
    Ok(true)
}

/// Advances per-range HLC safe time for all committed 2PC participants and constructs
/// a monotonic `RangeCausalBookmark` carrying `min_hlc_ts` at `commit_hlc`.
pub(super) fn finalize_2pc_commit_hlc_and_bookmark(
    coord: &LiveClusterCoordinator,
    anchor_collection: &str,
    anchor_range_id: u64,
    all_participants: &[(&str, u64, u64)],
    committed_participants: &[(String, u64)],
    commit_hlc: HlcTimestamp,
) -> Option<RangeCausalBookmark> {
    assert!(
        !commit_hlc.is_zero(),
        "invariant: committed 2PC transaction must carry a non-zero commit_hlc"
    );
    for (collection, range_id) in committed_participants {
        let observed = coord
            .hlc_safe_time()
            .advance_range_hlc(collection, *range_id, commit_hlc);
        assert!(
            observed >= commit_hlc,
            "invariant: HLC safe time must advance monotonically to >= commit_hlc"
        );
    }
    build_2pc_commit_bookmark(
        coord,
        anchor_collection,
        anchor_range_id,
        all_participants,
        commit_hlc,
    )
}

fn build_2pc_commit_bookmark(
    coord: &LiveClusterCoordinator,
    anchor_collection: &str,
    anchor_range_id: u64,
    participants: &[(&str, u64, u64)],
    commit_hlc: HlcTimestamp,
) -> Option<RangeCausalBookmark> {
    if participants.is_empty() {
        return None;
    }
    let catalog_version = coord.catalog.read().topology_snapshot().version().value();
    let mut by_key: BTreeMap<([u8; 8], u64), RangeBookmarkEntry> = BTreeMap::new();
    for &(collection, range_id, expected_epoch) in participants {
        let epoch = expected_epoch.max(1);
        let lsn = coord.local_range_applied_lsn(collection, range_id).max(1);
        let entry = RangeBookmarkEntry::for_collection(collection, range_id, epoch, lsn);
        by_key
            .entry(entry.key())
            .and_modify(|existing| {
                if entry.position() > existing.position() {
                    *existing = entry;
                }
            })
            .or_insert(entry);
    }
    let mut entries: Vec<RangeBookmarkEntry> = by_key.into_values().collect();
    if entries.len() > RANGE_BOOKMARK_ENTRIES_MAX {
        let anchor_key = (collection_bookmark_hash(anchor_collection), anchor_range_id);
        let anchor_entry = entries
            .iter()
            .find(|entry| entry.key() == anchor_key)
            .copied();
        entries.retain(|entry| entry.key() != anchor_key);
        entries.truncate(
            RANGE_BOOKMARK_ENTRIES_MAX.saturating_sub(usize::from(anchor_entry.is_some())),
        );
        if let Some(anchor) = anchor_entry {
            entries.push(anchor);
            entries.sort_unstable_by_key(RangeBookmarkEntry::key);
        }
    }
    let min_hlc = BookmarkHlc::new(commit_hlc.physical_ms, commit_hlc.logical);
    let bookmark = RangeCausalBookmark::new(catalog_version, entries)
        .ok()?
        .with_min_hlc_ts(min_hlc);
    assert_eq!(
        bookmark.min_hlc_ts(),
        Some(min_hlc),
        "invariant: 2PC commit bookmark must carry exact commit_hlc min_hlc_ts"
    );
    Some(bookmark)
}

/// Coalesces non-adjacent `MirrorShipItem`s sharing `(collection, range_id, term, epoch)`
/// in strict per-range FIFO order.
///
/// Performance sketch: draining up to `coalesce_max_items` (64) interleaved updates across
/// R ranges in O(N) hash-indexed buckets cuts R-way interleaved RPC frames from 64 down to R
/// while keeping each frame bounded by `coalesce_max_records` (4096).
pub(super) fn drain_and_merge_mirror_items(
    first: MirrorShipItem,
    rx: &mut tokio::sync::mpsc::UnboundedReceiver<MirrorShipItem>,
) -> Vec<MergedFrame> {
    let config = MirrorShipperConfig::default();
    let max_records_per_frame = u32::try_from(config.coalesce_max_records)
        .unwrap_or(u32::MAX)
        .max(1);
    drain_and_merge_mirror_items_with_limits(
        first,
        rx,
        config.coalesce_max_items.max(1),
        max_records_per_frame,
    )
}

pub(super) fn drain_and_merge_mirror_items_with_limits(
    first: MirrorShipItem,
    rx: &mut tokio::sync::mpsc::UnboundedReceiver<MirrorShipItem>,
    max_items: usize,
    max_records_per_frame: u32,
) -> Vec<MergedFrame> {
    let item_limit = max_items.max(1);
    let record_cap = max_records_per_frame.max(1);
    let pass_record_budget = record_cap.saturating_mul(DRAIN_PASS_RECORD_BUDGET_MULTIPLIER);
    let mut merged: Vec<MergedFrame> = Vec::with_capacity(4);
    let mut active_by_range: HashMap<(String, u64), usize> = HashMap::with_capacity(4);

    let mut push_item = |item: MirrorShipItem| {
        let range_key = (item.collection.clone(), item.range_id);
        if let Some(&idx) = active_by_range.get(&range_key) {
            let batch = &mut merged[idx];
            let same_generation =
                batch.term == item.term && batch.ownership_epoch == item.ownership_epoch;
            if let Some(next_records) = batch
                .total_records
                .checked_add(item.record_count)
                .filter(|&next| same_generation && next <= record_cap)
            {
                batch.total_records = next_records;
                batch.expected_peers = batch.expected_peers.min(item.expected_peers);
                batch.known_committed_lsn = batch.known_committed_lsn.max(item.known_committed_lsn);
                batch.fragments.push(item.encoded_fragments);
                if let Some(tx) = item.ack_tx {
                    batch.waiters.push(tx);
                }
                return;
            }
        }
        let new_idx = merged.len();
        active_by_range.insert(range_key, new_idx);
        let mut waiters = Vec::with_capacity(4);
        if let Some(tx) = item.ack_tx {
            waiters.push(tx);
        }
        merged.push(MergedFrame {
            collection: item.collection,
            range_id: item.range_id,
            term: item.term,
            ownership_epoch: item.ownership_epoch,
            epoch_start: item.epoch_start,
            known_committed_lsn: item.known_committed_lsn,
            total_records: item.record_count,
            expected_peers: item.expected_peers,
            fragments: vec![item.encoded_fragments],
            waiters,
        });
    };

    let mut total_items = 1usize;
    let mut total_records = first.record_count;
    push_item(first);
    while total_items < item_limit && total_records < pass_record_budget {
        match rx.try_recv() {
            Ok(next) => {
                total_items = total_items.saturating_add(1);
                total_records = total_records.saturating_add(next.record_count);
                push_item(next);
            }
            Err(_) => break,
        }
    }

    assert!(
        !merged.is_empty(),
        "invariant: drain_and_merge must emit at least one frame"
    );
    assert_eq!(
        merged
            .iter()
            .map(|frame| frame.fragments.len())
            .sum::<usize>(),
        total_items,
        "invariant: every drained MirrorShipItem must appear in exactly one merged frame"
    );
    merged
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum LocalMirrorFollowerDecision {
    ServeLocalMirror,
    FallbackToOwner,
}

pub(super) fn validate_follower_read_system_time(
    coord: &LiveClusterCoordinator,
    system_time: &SystemTimeExpr,
) -> RedDBResult<HlcTimestamp> {
    let now_ms = super::now_epoch_ms();
    match resolve_system_time_hlc(system_time, now_ms, DEFAULT_FOLLOWER_READ_RETENTION_MS) {
        Ok(hlc) => Ok(hlc),
        Err(err) => {
            coord
                .follower_read_metrics
                .record_rejected_stale_or_future();
            Err(RedDBError::Query(err.to_string()))
        }
    }
}

pub(super) fn effective_mirror_safe_hlc(
    coord: &LiveClusterCoordinator,
    collection: &str,
    range_id: u64,
    local_state: &reddb_grpc_proto::supervisor::ClusterTopologyMirror,
    install_complete: bool,
    now_ms: u64,
) -> Option<HlcTimestamp> {
    let tracked = coord.hlc_safe_time.range_safe_hlc(collection, range_id);
    if local_state.healthy && install_complete && local_state.lag_ms == 0 {
        let closed = HlcTimestamp::new(
            now_ms.saturating_sub(FOLLOWER_READ_CLOSED_TIMESTAMP_SLACK_MS),
            0,
        );
        return Some(tracked.map_or(closed, |t| t.max(closed)));
    }
    tracked
}

pub(super) fn evaluate_local_mirror_follower_read(
    coord: &LiveClusterCoordinator,
    coll_id: &CollectionId,
    range: &RangeOwnership,
    local_state: &reddb_grpc_proto::supervisor::ClusterTopologyMirror,
    system_time: &SystemTimeExpr,
) -> RedDBResult<LocalMirrorFollowerDecision> {
    let target_hlc = validate_follower_read_system_time(coord, system_time)?;
    let now_ms = super::now_epoch_ms();
    let range_id = range.range_id().value();
    let is_replica = range.role_of(&coord.local_identity) == RangeRole::Replica;
    let install_complete = !coord.range_install_incomplete(coll_id.as_str(), range_id);
    let safe_hlc = effective_mirror_safe_hlc(
        coord,
        coll_id.as_str(),
        range_id,
        local_state,
        install_complete,
        now_ms,
    );
    match evaluate_mirror_follower_read(is_replica, install_complete, safe_hlc, target_hlc) {
        FollowerReadEligibility::ServeLocalMirror { .. } => {
            Ok(LocalMirrorFollowerDecision::ServeLocalMirror)
        }
        FollowerReadEligibility::WaitForSafeTime { .. } => {
            coord.follower_read_metrics.record_safe_time_wait();
            let waited = coord.block_on_cluster(coord.hlc_safe_time.wait_for_min_hlc(
                coll_id.as_str(),
                range_id,
                target_hlc,
                Duration::from_millis(FOLLOWER_READ_SAFE_TIME_WAIT_MS),
            ));
            match waited {
                Ok(Ok(_)) => Ok(LocalMirrorFollowerDecision::ServeLocalMirror),
                _ => Ok(LocalMirrorFollowerDecision::FallbackToOwner),
            }
        }
        FollowerReadEligibility::FallbackToOwner { .. } => {
            Ok(LocalMirrorFollowerDecision::FallbackToOwner)
        }
    }
}

pub(super) fn advance_range_hlc_from_records(
    coord: &LiveClusterCoordinator,
    collection: &str,
    range_id: u64,
    records: &[ChangeRecord],
) {
    let max_ms = records.iter().map(|rec| rec.timestamp).max().unwrap_or(0);
    if max_ms == 0 {
        return;
    }
    let rec_hlc = HlcTimestamp::new(max_ms, 0);
    let _ = coord.hlc.observe(rec_hlc);
    coord
        .hlc_safe_time
        .advance_range_hlc(collection, range_id, rec_hlc);
}

pub(super) fn is_follower_read_fallback_error(err: &RedDBError) -> bool {
    matches!(err, RedDBError::Query(msg) if msg.starts_with(FOLLOWER_READ_FALLBACK_PREFIX))
}

impl GossipHost for LiveClusterCoordinator {
    fn supervisor(&self) -> &std::sync::Arc<SupervisorNode> {
        &self.supervisor
    }

    fn gossip_state(&self) -> &std::sync::Arc<GossipAdvisoryState> {
        &self.gossip_state
    }

    fn local_gossip_snapshot(&self) -> LocalGossipSnapshot {
        let catalog_version = self.catalog.read().topology_snapshot().version().value();
        let (local_region, local_failure_domain) = {
            let domains = self.failure_domains.read();
            let region = domains
                .domain_value(&self.config.node_id, "region")
                .unwrap_or_default()
                .to_string();
            let labels = domains.labels_for(&self.config.node_id);
            let formatted = labels
                .into_iter()
                .map(|(k, v)| format!("{k}={v}"))
                .collect::<Vec<_>>()
                .join(":");
            (region, formatted)
        };
        let peers = self
            .peers
            .read()
            .values()
            .map(|peer| GossipPeerTarget {
                node_id: peer.node_id.clone(),
                grpc_addr: peer.grpc_addr.clone(),
                is_witness: peer.is_witness,
            })
            .collect();
        let disk_pressure = if self.disk_pressured_peers().contains(&self.config.node_id) {
            LoadBucket::High
        } else {
            LoadBucket::Low
        };
        let lease_valid = self.supervisor.has_valid_cluster_lease();
        LocalGossipSnapshot {
            local_node_id: self.config.node_id.clone(),
            local_grpc_addr: self.config.grpc_advertise_addr.clone(),
            local_region,
            local_failure_domain,
            catalog_version,
            topology_generation: catalog_version,
            placement_generation: catalog_version,
            disk_pressure,
            read_only: !lease_valid,
            self_fenced: !lease_valid,
            peers,
        }
    }

    fn on_newer_catalog_hint(&self, _hinted_version: u64) {
        self.sync_from_supervisor_log();
        self.publish_topology_snapshot();
    }

    fn on_topology_hint_change(&self, _hint: &TopologyHint) {
        self.publish_topology_snapshot();
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::sync::Arc;

    use reddb_grpc_proto::supervisor::ClusterDdlSyncRequest;
    use reddb_rql::ast::ListPartitionDef;
    use reddb_wire::replication::range_bookmark::RANGE_BOOKMARK_PREFIX;

    use super::*;
    use crate::cluster::dist_txn::IntentOpKind;
    use crate::cluster::failure_domain::FailureDomainMap;
    use crate::cluster::live_coordinator::dist_txn_coordinator::{
        execute_2pc_commit, BufferedDistWriteLeg,
    };
    use crate::cluster::live_coordinator::{
        ClusterConfig, EpochStart, MirrorAckSender, MirrorShipOutcome, WireRangeOwnership,
    };
    use crate::cluster::ownership::CollectionId;
    use crate::cluster::partitioning::PartitionSpec;
    use crate::replication::supervisor::{
        SupervisorConfig, SupervisorMode, SupervisorNode, SupervisorPeer,
    };
    use crate::replication::{CommitPolicy, FailoverProfile};
    use crate::runtime::RedDBRuntime;
    use crate::storage::transaction::IsolationLevel;

    static TEST_NODE_SEQ: AtomicU64 = AtomicU64::new(1);

    fn make_live_single_node(
        label: &str,
        region: Option<&str>,
        enable_distributed_txn: bool,
    ) -> (
        tokio::runtime::Runtime,
        RedDBRuntime,
        Arc<LiveClusterCoordinator>,
    ) {
        let seq = TEST_NODE_SEQ.fetch_add(1, Ordering::Relaxed);
        let node_id = format!("{label}-{seq}");
        let tokio_rt = tokio::runtime::Runtime::new().expect("invariant: test tokio runtime");
        let rt = RedDBRuntime::in_memory().expect("invariant: in-memory runtime");
        let endpoint = format!("http://127.0.0.1:0/{node_id}");
        let mut sup_cfg = SupervisorConfig::from_failover_profile(
            &node_id,
            &endpoint,
            vec![SupervisorPeer::data(&node_id, &endpoint)],
            FailoverProfile::AGGRESSIVE,
        );
        sup_cfg.mode = SupervisorMode::ShardedCluster;
        sup_cfg.self_fence_on_quorum_loss = false;
        let sup = SupervisorNode::new_data(rt.clone(), sup_cfg);
        let mut cfg =
            ClusterConfig::new("e2e-wiring-test", &node_id, &endpoint, "", "", Vec::new())
                .with_replication_factor(1)
                .with_default_commit_policy(CommitPolicy::Local)
                .with_distributed_txn(enable_distributed_txn);
        if let Some(reg) = region {
            let domains =
                FailureDomainMap::parse_cluster_env(&format!("{node_id}=region={reg}:host=h1"))
                    .expect("invariant: test failure domain parses");
            cfg = cfg.with_failure_domains(domains);
        }
        let coord = LiveClusterCoordinator::new(cfg, sup);
        coord
            .attach_runtime(rt.clone(), tokio_rt.handle().clone())
            .expect("invariant: attach runtime");
        let _ = tokio_rt.block_on(coord.supervisor.run_election_round());
        assert!(
            coord.supervisor.is_control_leader(),
            "invariant: single-node supervisor must elect itself leader"
        );
        (tokio_rt, rt, coord)
    }

    fn install_hash_range(
        coord: &LiveClusterCoordinator,
        collection: &str,
        range_id: u64,
        slot_start: u16,
        slot_end: u16,
        epoch: u64,
    ) {
        let range = WireRangeOwnership {
            collection: collection.to_owned(),
            range_id,
            shard_key_mode: "hash".to_owned(),
            slot_start,
            slot_end,
            owner_id: coord.node_id().to_owned(),
            hot_mirror_replicas: Vec::new(),
            replication_factor: 1,
            ownership_epoch: epoch,
            catalog_version: 1,
        }
        .to_range_ownership()
        .expect("invariant: valid test range ownership");
        coord
            .catalog
            .write()
            .apply_update(range)
            .expect("invariant: install range in catalog");
    }

    fn find_two_range_keys(coord: &LiveClusterCoordinator, collection: &str) -> (i64, i64) {
        let coll_id = CollectionId::new(collection).expect("invariant: valid collection id");
        let catalog = coord.catalog.read();
        let mut r1 = None;
        let mut r2 = None;
        for candidate in 1i64..2000 {
            if let Some(range) = catalog.route_shard_key(&coll_id, candidate.to_string().as_bytes())
            {
                match range.range_id().value() {
                    1 if r1.is_none() => r1 = Some(candidate),
                    2 if r2.is_none() => r2 = Some(candidate),
                    _ => {}
                }
            }
            if let (Some(k1), Some(k2)) = (r1, r2) {
                return (k1, k2);
            }
        }
        panic!("invariant: expected keys mapping into range 1 and range 2");
    }

    fn make_ship_item(
        range_id: u64,
        generation: (u64, u64),
        records: u32,
        known_committed_lsn: u64,
        expected_peers: u8,
        payload: &[u8],
    ) -> (
        MirrorShipItem,
        tokio::sync::oneshot::Receiver<MirrorShipOutcome>,
    ) {
        let (term, epoch) = generation;
        let (tx, rx) = tokio::sync::oneshot::channel();
        let item = MirrorShipItem {
            collection: "orders".to_owned(),
            range_id,
            term,
            ownership_epoch: epoch,
            epoch_start: EpochStart {
                epoch,
                first_lsn: 1,
                previous: epoch.saturating_sub(1),
            },
            known_committed_lsn,
            record_count: records,
            encoded_fragments: Arc::new(payload.to_vec()),
            expected_peers,
            ack_tx: Some(MirrorAckSender::Simple(tx)),
        };
        (item, rx)
    }

    #[test]
    fn create_table_declarative_geo_list_partitioning_populates_catalog_and_policies() {
        let (_tokio_rt, rt, coord) = make_live_single_node("e2e-geo-ddl", Some("us-east"), false);
        rt.execute_client_query(
            "CREATE TABLE geo_orders (id INT PRIMARY KEY, region TEXT, amount INT) \
             PARTITION BY LIST (region) ( \
               PARTITION us VALUES ('us-east') WITH (PRIMARY_REGION = 'us-east'), \
               PARTITION eu VALUES ('eu-west') WITH (PRIMARY_REGION = 'eu-west') \
             ) \
             WITH (PRIMARY_REGION = 'us-east')",
        )
        .expect("CREATE TABLE with declarative LIST partitioning and placement succeeds");

        let spec = coord
            .partition_catalog()
            .read()
            .collection_spec("geo_orders")
            .cloned()
            .expect("geo_orders partition spec must be registered");
        match spec {
            PartitionSpec::List {
                column,
                groups,
                allow_default,
                ..
            } => {
                assert_eq!(column, "region");
                assert!(!allow_default);
                assert_eq!(groups.get("us"), Some(&vec!["us-east".to_owned()]));
                assert_eq!(groups.get("eu"), Some(&vec!["eu-west".to_owned()]));
            }
            other => panic!("expected PartitionSpec::List, got {other:?}"),
        }

        let table_policy = coord
            .get_placement_policies_json(Some("default"), Some("geo_orders"), None)
            .expect("table policy json");
        assert_eq!(
            table_policy
                .get("effective")
                .and_then(|e| e.get("preferred_home"))
                .and_then(serde_json::Value::as_str),
            Some("us-east")
        );
        let us_policy = coord
            .get_placement_policies_json(Some("default"), Some("geo_orders"), Some("us"))
            .expect("us partition policy json");
        assert_eq!(
            us_policy
                .get("effective")
                .and_then(|e| e.get("preferred_home"))
                .and_then(serde_json::Value::as_str),
            Some("us-east")
        );
        let eu_policy = coord
            .get_placement_policies_json(Some("default"), Some("geo_orders"), Some("eu"))
            .expect("eu partition policy json");
        assert_eq!(
            eu_policy
                .get("effective")
                .and_then(|e| e.get("preferred_home"))
                .and_then(serde_json::Value::as_str),
            Some("eu-west")
        );

        let coll_id = CollectionId::new("geo_orders").expect("valid coll id");
        assert_eq!(coord.catalog_snapshot().ranges_for(&coll_id).count(), 2);

        // Backward compatibility: PARTITION BY LIST without inline definitions keeps empty default.
        rt.execute_client_query(
            "CREATE TABLE legacy_list (id INT PRIMARY KEY, region TEXT) PARTITION BY LIST (region)",
        )
        .expect("legacy list partitioning without inline definitions stays compatible");
        let legacy_spec = coord
            .partition_catalog()
            .read()
            .collection_spec("legacy_list")
            .cloned()
            .expect("legacy list spec registered");
        assert!(matches!(
            &legacy_spec,
            PartitionSpec::List { groups, allow_default: true, .. } if groups.is_empty()
        ));
    }

    #[test]
    fn alter_table_set_placement_updates_live_policy_store_json() {
        let (_tokio_rt, rt, coord) = make_live_single_node("e2e-alter-ddl", Some("us-east"), false);
        rt.execute_client_query(
            "CREATE TABLE regional_items (id INT PRIMARY KEY, region TEXT) \
             PARTITION BY LIST (region) ( \
               PARTITION us VALUES ('us-east') WITH (PRIMARY_REGION = 'us-east'), \
               PARTITION eu VALUES ('eu-west') WITH (PRIMARY_REGION = 'eu-west') \
             )",
        )
        .expect("create regional_items");

        rt.execute_client_query(
            "ALTER TABLE regional_items SET PLACEMENT (PRIMARY_REGION = 'eu-west', MIN_REPLICAS = 2)",
        )
        .expect("ALTER TABLE SET PLACEMENT succeeds");

        let coll_json = coord
            .get_placement_policies_json(Some("default"), Some("regional_items"), None)
            .expect("collection policy json");
        assert_eq!(
            coll_json.get("ok").and_then(serde_json::Value::as_bool),
            Some(true)
        );
        assert_eq!(
            coll_json
                .get("effective")
                .and_then(|e| e.get("preferred_home"))
                .and_then(serde_json::Value::as_str),
            Some("eu-west")
        );
        assert_eq!(
            coll_json
                .get("effective")
                .and_then(|e| e.get("min_replicas"))
                .and_then(serde_json::Value::as_u64),
            Some(2)
        );

        rt.execute_client_query(
            "ALTER TABLE regional_items PARTITION us SET PLACEMENT (PRIMARY_REGION = 'us-east', MIN_REPLICAS = 3)",
        )
        .expect("partition-level ALTER TABLE SET PLACEMENT succeeds");
        let part_json = coord
            .get_placement_policies_json(Some("default"), Some("regional_items"), Some("us"))
            .expect("partition policy json");
        assert_eq!(
            part_json
                .get("effective")
                .and_then(|e| e.get("min_replicas"))
                .and_then(serde_json::Value::as_u64),
            Some(3)
        );

        // Peer DDL replication must mirror ALTER TABLE SET PLACEMENT on remote nodes as well.
        let (_peer_tokio, peer_rt, peer_coord) =
            make_live_single_node("e2e-alter-peer", Some("eu-west"), false);
        peer_rt
            .execute_client_query("CREATE TABLE regional_items (id INT PRIMARY KEY, region TEXT)")
            .expect("create table on peer");
        let reply = peer_coord.handle_replicate_range_ddl(ClusterDdlSyncRequest {
            collection: "regional_items".to_owned(),
            sql: "ALTER TABLE regional_items SET PLACEMENT (PRIMARY_REGION = 'eu-west', MIN_REPLICAS = 2)"
                .to_owned(),
            shard_column: String::new(),
            origin_node_id: coord.node_id().to_owned(),
        });
        assert!(reply.ok, "peer DDL sync failed: {}", reply.error);
        let peer_json = peer_coord
            .get_placement_policies_json(Some("default"), Some("regional_items"), None)
            .expect("peer policy json");
        assert_eq!(
            peer_json
                .get("effective")
                .and_then(|e| e.get("preferred_home"))
                .and_then(serde_json::Value::as_str),
            Some("eu-west")
        );
        assert_eq!(
            peer_json
                .get("effective")
                .and_then(|e| e.get("min_replicas"))
                .and_then(serde_json::Value::as_u64),
            Some(2)
        );
    }

    #[test]
    fn dist_txn_2pc_commit_advances_hlc_safe_time_and_encodes_min_hlc_bookmark() {
        let (tokio_rt, _rt, coord) = make_live_single_node("e2e-2pc-hlc", Some("us-east"), true);
        install_hash_range(&coord, "accounts", 1, 0, 8192, 2);
        install_hash_range(&coord, "accounts", 2, 8192, PRODUCTION_HASH_SLOT_COUNT, 3);

        let start_hlc = coord.hlc().now().expect("start hlc");
        let _txn_id = coord
            .dist_txn_coordinator()
            .begin_or_upgrade_txn(17, start_hlc);
        coord
            .dist_txn_coordinator()
            .stage_write_leg(
                17,
                BufferedDistWriteLeg::raw_bytes(
                    "accounts",
                    1,
                    2,
                    coord.node_id(),
                    b"acct:a".to_vec(),
                    IntentOpKind::Put,
                    b"-50".to_vec(),
                ),
            )
            .expect("stage range 1");
        coord
            .dist_txn_coordinator()
            .stage_write_leg(
                17,
                BufferedDistWriteLeg::raw_bytes(
                    "accounts",
                    2,
                    3,
                    coord.node_id(),
                    b"acct:b".to_vec(),
                    IntentOpKind::Put,
                    b"+50".to_vec(),
                ),
            )
            .expect("stage range 2");
        let active = coord
            .dist_txn_coordinator()
            .take_active_txn(17)
            .expect("active txn");
        let outcome = tokio_rt
            .block_on(execute_2pc_commit(&coord, active))
            .expect("2PC commit succeeds");

        assert_eq!(
            coord.hlc_safe_time().range_safe_hlc("accounts", 1),
            Some(outcome.commit_hlc)
        );
        assert_eq!(
            coord.hlc_safe_time().range_safe_hlc("accounts", 2),
            Some(outcome.commit_hlc)
        );
        let expected_hlc =
            BookmarkHlc::new(outcome.commit_hlc.physical_ms, outcome.commit_hlc.logical);
        let bookmark = outcome
            .bookmark
            .expect("2PC commit returns causal bookmark");
        assert_eq!(bookmark.min_hlc_ts(), Some(expected_hlc));
        let token = bookmark.encode_token();
        assert!(token.starts_with(RANGE_BOOKMARK_PREFIX));
        let decoded = RangeCausalBookmark::decode_token(&token).expect("decode rbm2 bookmark");
        assert_eq!(decoded.min_hlc_ts(), Some(expected_hlc));
        assert!(decoded.entry_for("accounts", 1).is_some());
        assert!(decoded.entry_for("accounts", 2).is_some());
    }

    #[test]
    fn sql_2pc_commit_returns_rbm2_bookmark_with_min_hlc_and_advances_safe_time() {
        let (_tokio_rt, rt, coord) =
            make_live_single_node("e2e-2pc-sql-hlc", Some("us-east"), true);
        rt.execute_client_query(
            "CREATE TABLE ledger (id BIGINT PRIMARY KEY, delta BIGINT) \
             PARTITION BY HASH (id) PARTITIONS 2",
        )
        .expect("create 2-partition hash ledger");
        let (k1, k2) = find_two_range_keys(&coord, "ledger");

        rt.execute_client_query("BEGIN").expect("BEGIN");
        rt.execute_client_query(&format!(
            "INSERT INTO ledger (id, delta) VALUES ({k1}, 100), ({k2}, -100)"
        ))
        .expect("stage multi-range SQL insert");
        let commit_res = rt
            .execute_client_query("COMMIT")
            .expect("2PC SQL COMMIT succeeds");
        let sql_token = commit_res
            .bookmark
            .as_deref()
            .expect("SQL 2PC COMMIT returns rbm2 bookmark");
        assert!(sql_token.starts_with(RANGE_BOOKMARK_PREFIX));
        let sql_bm = RangeCausalBookmark::decode_token(sql_token).expect("decode SQL bookmark");
        let sql_hlc = sql_bm
            .min_hlc_ts()
            .expect("SQL bookmark carries min_hlc_ts");
        let expected_ts = HlcTimestamp::new(sql_hlc.physical_ms, sql_hlc.logical);
        assert_eq!(
            coord.hlc_safe_time().range_safe_hlc("ledger", 1),
            Some(expected_ts)
        );
        assert_eq!(
            coord.hlc_safe_time().range_safe_hlc("ledger", 2),
            Some(expected_ts)
        );
        assert!(sql_bm.entry_for("ledger", 1).is_some());
        assert!(sql_bm.entry_for("ledger", 2).is_some());
    }

    #[test]
    fn distributed_txn_flag_controls_snapshot_read_rejection_gate() {
        let (_tokio_off, rt_off, coord_off) =
            make_live_single_node("e2e-snap-off", Some("us-east"), false);
        rt_off
            .execute_query_with_params("BEGIN ISOLATION LEVEL REPEATABLE READ", &[])
            .expect("begin RR");
        assert_eq!(
            coord_off.active_cluster_snapshot_isolation(&rt_off),
            Some(IsolationLevel::SnapshotIsolation)
        );
        rt_off
            .execute_query_with_params("ROLLBACK", &[])
            .expect("rollback RR");
        rt_off
            .execute_query_with_params("BEGIN ISOLATION LEVEL SERIALIZABLE", &[])
            .expect("begin SER");
        assert_eq!(
            coord_off.active_cluster_snapshot_isolation(&rt_off),
            Some(IsolationLevel::Serializable)
        );
        rt_off
            .execute_query_with_params("ROLLBACK", &[])
            .expect("rollback SER");

        let (_tokio_on, rt_on, coord_on) =
            make_live_single_node("e2e-snap-on", Some("us-east"), true);
        rt_on
            .execute_query_with_params("BEGIN ISOLATION LEVEL REPEATABLE READ", &[])
            .expect("begin RR enabled");
        assert_eq!(coord_on.active_cluster_snapshot_isolation(&rt_on), None);
        rt_on
            .execute_query_with_params("ROLLBACK", &[])
            .expect("rollback RR enabled");
        rt_on
            .execute_query_with_params("BEGIN ISOLATION LEVEL SERIALIZABLE", &[])
            .expect("begin SER enabled");
        assert_eq!(coord_on.active_cluster_snapshot_isolation(&rt_on), None);
        rt_on
            .execute_query_with_params("ROLLBACK", &[])
            .expect("rollback SER enabled");
    }

    #[test]
    fn drain_and_merge_coalesces_non_adjacent_ranges_and_splits_on_epoch_term_and_cap() {
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let (r1_a, _w1) = make_ship_item(1, (3, 2), 10, 11, 3, b"r1-a");
        let (r2_a, _w2) = make_ship_item(2, (3, 2), 20, 21, 2, b"r2-a");
        let (r1_b, _w3) = make_ship_item(1, (3, 2), 5, 12, 2, b"r1-b");
        let (r2_b, _w4) = make_ship_item(2, (3, 2), 5, 22, 1, b"r2-b");
        for item in [r2_a, r1_b, r2_b] {
            tx.send(item).expect("enqueue interleaved item");
        }
        let frames = drain_and_merge_mirror_items(r1_a, &mut rx);
        assert_eq!(frames.len(), 2);
        assert_eq!((frames[0].range_id, frames[0].total_records), (1, 15));
        assert_eq!(
            (frames[0].known_committed_lsn, frames[0].expected_peers),
            (12, 2)
        );
        assert_eq!(frames[0].waiters.len(), 2);
        assert_eq!(
            (
                frames[0].fragments[0].as_slice(),
                frames[0].fragments[1].as_slice()
            ),
            (b"r1-a".as_slice(), b"r1-b".as_slice())
        );
        assert_eq!((frames[1].range_id, frames[1].total_records), (2, 25));
        assert_eq!(
            (frames[1].known_committed_lsn, frames[1].expected_peers),
            (22, 1)
        );
        assert_eq!(frames[1].waiters.len(), 2);
        assert_eq!(
            (
                frames[1].fragments[0].as_slice(),
                frames[1].fragments[1].as_slice()
            ),
            (b"r2-a".as_slice(), b"r2-b".as_slice())
        );

        let (tx2, mut rx2) = tokio::sync::mpsc::unbounded_channel();
        let (f0, _a0) = make_ship_item(1, (1, 1), 2, 1, 2, b"r1-t1-e1");
        let (f1, _a1) = make_ship_item(2, (1, 1), 2, 1, 2, b"r2-a");
        let (f2, _a2) = make_ship_item(1, (1, 2), 2, 2, 2, b"r1-t1-e2");
        let (f3, _a3) = make_ship_item(1, (2, 2), 2, 3, 2, b"r1-t2-e2");
        let (f4, _a4) = make_ship_item(2, (1, 1), 2, 2, 2, b"r2-b");
        let (f5, _a5) = make_ship_item(1, (1, 1), 2, 4, 2, b"r1-late-e1");
        for item in [f1, f2, f3, f4, f5] {
            tx2.send(item).expect("enqueue split test item");
        }
        let split = drain_and_merge_mirror_items(f0, &mut rx2);
        let keys: Vec<(u64, u64, u64, usize)> = split
            .iter()
            .map(|f| (f.range_id, f.term, f.ownership_epoch, f.fragments.len()))
            .collect();
        assert_eq!(
            keys,
            vec![
                (1, 1, 1, 1),
                (2, 1, 1, 2),
                (1, 1, 2, 1),
                (1, 2, 2, 1),
                (1, 1, 1, 1)
            ]
        );

        let (tx3, mut rx3) = tokio::sync::mpsc::unbounded_channel();
        let (c1, _w5) = make_ship_item(1, (1, 1), 3, 1, 1, b"c1");
        let (c2, _w6) = make_ship_item(1, (1, 1), 2, 2, 1, b"c2");
        let (c3, _w7) = make_ship_item(1, (1, 1), 1, 3, 1, b"c3");
        tx3.send(c2).expect("enqueue c2");
        tx3.send(c3).expect("enqueue c3");
        let capped = drain_and_merge_mirror_items_with_limits(c1, &mut rx3, 64, 4);
        assert_eq!(capped.len(), 2);
        assert_eq!((capped[0].total_records, capped[0].fragments.len()), (3, 1));
        assert_eq!((capped[1].total_records, capped[1].fragments.len()), (3, 2));
        assert_eq!(capped[1].fragments[0].as_slice(), b"c2");
        assert_eq!(capped[1].fragments[1].as_slice(), b"c3");
    }

    #[test]
    fn e2e_wiring_kill_invalid_placement_ddl_fails_closed_without_partial_state() {
        let (_tokio_rt, rt, coord) = make_live_single_node("e2e-kill-ddl", Some("us-east"), false);
        rt.execute_client_query(
            "CREATE TABLE safe_orders (id INT PRIMARY KEY, region TEXT) \
             WITH (REGIONS = ('us-east'), PRIMARY_REGION = 'us-east')",
        )
        .expect("baseline valid collection creates cleanly");
        let baseline_policies = coord.placement_policies().read().clone();

        // 1. CREATE TABLE where partition 1 is valid but partition 2 widens parent REGIONS fails closed.
        let invalid_partition = AstPartitionSpec {
            kind: PartitionKind::List,
            column: "region".to_owned(),
            list_partitions: vec![
                ListPartitionDef {
                    name: "us".to_owned(),
                    values: vec!["us-east".to_owned()],
                    is_default: false,
                    placement: Some(PlacementOptionsSpec {
                        primary_region: Some("us-east".to_owned()),
                        ..PlacementOptionsSpec::default()
                    }),
                },
                ListPartitionDef {
                    name: "eu".to_owned(),
                    values: vec!["eu-west".to_owned()],
                    is_default: false,
                    placement: Some(PlacementOptionsSpec {
                        primary_region: Some("eu-west".to_owned()),
                        ..PlacementOptionsSpec::default()
                    }),
                },
            ],
            hash_partitions: None,
        };
        let parent_us_only = PlacementOptionsSpec {
            regions: Some(vec!["us-east".to_owned()]),
            ..PlacementOptionsSpec::default()
        };
        assert!(apply_create_table_declarative_ddl(
            &coord,
            "broken_orders",
            Some(&invalid_partition),
            Some(&parent_us_only),
        )
        .is_err());
        assert_eq!(*coord.placement_policies().read(), baseline_policies);
        assert!(!coord
            .collection_partition_schemes
            .read()
            .contains_key("broken_orders"));

        // 2. Multi-op ALTER TABLE where op 1 is valid and op 2 widens parent REGIONS leaves zero partial state.
        let invalid_alter = AlterTableQuery {
            name: "safe_orders".to_owned(),
            operations: vec![
                AlterOperation::SetPlacement {
                    partition: None,
                    options: PlacementOptionsSpec {
                        regions: Some(vec!["us-east".to_owned()]),
                        min_replicas: Some(2),
                        ..PlacementOptionsSpec::default()
                    },
                },
                AlterOperation::SetPlacement {
                    partition: Some("eu".to_owned()),
                    options: PlacementOptionsSpec {
                        regions: Some(vec!["eu-west".to_owned()]),
                        ..PlacementOptionsSpec::default()
                    },
                },
            ],
        };
        assert!(apply_alter_table_placement_ddl(&coord, &invalid_alter).is_err());
        assert_eq!(*coord.placement_policies().read(), baseline_policies);

        // 3. Topology-impossible live SQL CREATE TABLE rolls back declarative placement & scheme cleanly.
        assert!(
            rt.execute_client_query(
                "CREATE TABLE impossible_geo (id INT PRIMARY KEY) \
                 WITH (REGIONS = ('us-east', 'eu-west'), SURVIVE = 'region', MIN_REPLICAS = 2)",
            )
            .is_err(),
            "single-node cluster must reject SURVIVE='region' MIN_REPLICAS=2"
        );
        assert_eq!(*coord.placement_policies().read(), baseline_policies);
        assert!(!coord
            .collection_partition_schemes
            .read()
            .contains_key("impossible_geo"));
    }

    struct TwoNodeWaveDCluster {
        node_a: String,
        node_b: String,
        runtimes: Vec<crate::runtime::RedDBRuntime>,
        sups: Vec<std::sync::Arc<SupervisorNode>>,
        coords: Vec<std::sync::Arc<LiveClusterCoordinator>>,
        router: std::sync::Arc<crate::cluster::StatelessRouterNode>,
        watcher: tokio::task::JoinHandle<()>,
        servers: Vec<tokio::task::JoinHandle<()>>,
    }

    fn spawn_wave_d_data_node(
        node_id: &str,
        url: &str,
        addr: String,
        listener: std::net::TcpListener,
        node_a: &str,
        node_b: &str,
        urls: &[String],
        secret: &str,
        domain_spec: &str,
    ) -> (
        crate::runtime::RedDBRuntime,
        std::sync::Arc<SupervisorNode>,
        std::sync::Arc<LiveClusterCoordinator>,
        tokio::task::JoinHandle<()>,
    ) {
        use crate::cluster::failure_domain::FailureDomainMap;
        use crate::cluster::{ClusterConfig, ClusterPeerInfo};
        use crate::grpc::{GrpcServerOptions, RedDBGrpcServer};
        use crate::replication::supervisor::{SupervisorConfig, SupervisorMode, SupervisorPeer};
        use crate::replication::{CommitPolicy, FailoverProfile};
        use crate::runtime::RedDBRuntime;

        let rt = RedDBRuntime::in_memory().expect("in-memory runtime");
        let mut sup_cfg = SupervisorConfig::from_failover_profile(
            node_id,
            url,
            vec![
                SupervisorPeer::data(node_a, &urls[0]),
                SupervisorPeer::data(node_b, &urls[1]),
            ],
            FailoverProfile::AGGRESSIVE,
        )
        .with_mode(SupervisorMode::ShardedCluster)
        .with_shared_secret(secret);
        sup_cfg.lease_window_ms = 30_000;
        sup_cfg.lease_safety_margin_ms = 30_000;
        sup_cfg.heartbeat_interval_ms = 3_600_000;
        sup_cfg.election_timeout_base_ms = 3_600_000;
        let sup = SupervisorNode::new_data(rt.clone(), sup_cfg);
        let domains =
            FailureDomainMap::parse_cluster_env(domain_spec).expect("parse failure domains");
        let peers = vec![
            ClusterPeerInfo::data(node_a, &urls[0], "", ""),
            ClusterPeerInfo::data(node_b, &urls[1], "", ""),
        ];
        let coord = LiveClusterCoordinator::new(
            ClusterConfig::new("wave-d-cluster", node_id, url, "", "", peers)
                .with_failure_domains(domains)
                .with_replication_factor(2)
                .with_default_commit_policy(CommitPolicy::Quorum)
                .with_failover_unreachable_ms(30_000),
            std::sync::Arc::clone(&sup),
        );
        coord
            .attach_runtime(rt.clone(), tokio::runtime::Handle::current())
            .expect("attach test runtime");
        let server = RedDBGrpcServer::with_options(
            rt.clone(),
            GrpcServerOptions {
                bind_addr: addr,
                tls: None,
            },
            std::sync::Arc::new(crate::auth::AuthStore::new(crate::auth::AuthConfig {
                require_auth: false,
                ..crate::auth::AuthConfig::default()
            })),
        )
        .with_supervisor(std::sync::Arc::clone(&sup));
        let handle = tokio::spawn(async move {
            let _ = server.serve_on(listener).await;
        });
        (rt, sup, coord, handle)
    }

    async fn boot_two_node_wave_d_cluster() -> TwoNodeWaveDCluster {
        use crate::cluster::{ClusterPeerInfo, StatelessRouterConfig};

        let secret = "wave-d-e2e-secret";
        let node_a = "waved-a-us".to_string();
        let node_b = "waved-b-eu".to_string();
        let node_ids = [node_a.clone(), node_b.clone()];
        let listeners: Vec<std::net::TcpListener> = (0..2)
            .map(|_| {
                std::net::TcpListener::bind("127.0.0.1:0")
                    .expect("bind ephemeral loopback listener")
            })
            .collect();
        let addrs: Vec<String> = listeners
            .iter()
            .map(|l| l.local_addr().expect("listener local_addr").to_string())
            .collect();
        let urls: Vec<String> = addrs.iter().map(|a| format!("http://{a}")).collect();
        let domain_spec =
            format!("{node_a}=region=us-east:host=h1;{node_b}=region=eu-west:host=h2");

        let mut runtimes = Vec::with_capacity(2);
        let mut sups = Vec::with_capacity(2);
        let mut coords = Vec::with_capacity(2);
        let mut servers = Vec::with_capacity(2);
        for (idx, listener) in listeners.into_iter().enumerate() {
            let (rt, sup, coord, handle) = spawn_wave_d_data_node(
                &node_ids[idx],
                &urls[idx],
                addrs[idx].clone(),
                listener,
                &node_a,
                &node_b,
                &urls,
                secret,
                &domain_spec,
            );
            runtimes.push(rt);
            sups.push(sup);
            coords.push(coord);
            servers.push(handle);
        }

        tokio::task::yield_now().await;
        let _ = sups[0].run_election_round().await;
        assert!(sups[0].is_control_leader());
        for _ in 0..3 {
            sups[0].broadcast_heartbeat_once().await;
        }

        let router = crate::cluster::StatelessRouterNode::new(StatelessRouterConfig {
            node_id: "router-wave-d-us".into(),
            seed_peers: vec![
                ClusterPeerInfo::data(&node_a, &urls[0], "", ""),
                ClusterPeerInfo::data(&node_b, &urls[1], "", ""),
            ],
            shared_secret: Some(secret.to_string()),
            inventory_id: None,
            region: Some("us-east".to_string()),
            http_bind_addr: "127.0.0.1:0".into(),
            wire_bind_addr: "127.0.0.1:0".into(),
            pg_bind_addr: None,
            topology_poll_interval: Duration::from_millis(100),
            rpc_timeout: Duration::from_secs(5),
        })
        .expect("construct router");
        let watcher = router.spawn_topology_watcher();
        tokio::time::timeout(Duration::from_secs(5), async {
            while !router.is_ready()
                || router
                    .topology_snapshot()
                    .is_none_or(|snap| snap.peers.len() < 2)
            {
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
        })
        .await
        .expect("router must learn cluster topology");

        TwoNodeWaveDCluster {
            node_a,
            node_b,
            runtimes,
            sups,
            coords,
            router,
            watcher,
            servers,
        }
    }

    async fn setup_wave_d_orders_table(cluster: &TwoNodeWaveDCluster) -> u64 {
        use crate::cluster::stateless_router::Caller;

        let caller = Caller::default();
        let ddl = cluster
            .router
            .forward_sql_structured(
                &caller,
                "CREATE TABLE wave_d_orders (id INT PRIMARY KEY, region TEXT, amount INT) \
                 PARTITION BY LIST (region) ( \
                   PARTITION us VALUES ('us-east') WITH (PRIMARY_REGION = 'us-east', REGIONS = ('us-east', 'eu-west'), MIN_REPLICAS = 2), \
                   PARTITION eu VALUES ('eu-west') WITH (PRIMARY_REGION = 'eu-west', REGIONS = ('eu-west', 'us-east'), MIN_REPLICAS = 2) \
                 )",
                Vec::new(),
                None,
                false,
            )
            .await
            .expect("CREATE TABLE wave_d_orders must succeed");
        assert_eq!(ddl.statement_type, "create");
        cluster.sups[0].broadcast_heartbeat_once().await;

        let coll_id = CollectionId::new("wave_d_orders").expect("valid collection id");
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                cluster.coords[1].sync_from_supervisor_log();
                let b_synced = cluster.coords[1]
                    .catalog_snapshot()
                    .ranges_for(&coll_id)
                    .count()
                    == 2;
                let eu_range = cluster
                    .router
                    .route_range_for_key("wave_d_orders", b"eu-west");
                if b_synced
                    && cluster
                        .router
                        .resolve_list_partition("wave_d_orders", "eu-west")
                        == Some("eu".to_string())
                    && eu_range
                        .as_ref()
                        .is_some_and(|r| r.owner_id == cluster.node_b)
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
        })
        .await
        .expect("router and peers must sync LIST partitions");

        cluster
            .router
            .route_range_for_key("wave_d_orders", b"eu-west")
            .expect("eu range")
            .range_id
    }

    async fn wait_for_us_mirror_lsn(cluster: &TwoNodeWaveDCluster, eu_range_id: u64, min_lsn: u64) {
        let res = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let applied =
                    cluster.coords[0].local_range_applied_lsn("wave_d_orders", eu_range_id);
                let _ = cluster.router.refresh_topology().await;
                let healthy_mirror = cluster
                    .router
                    .topology_snapshot()
                    .and_then(|snap| {
                        snap.ranges
                            .into_iter()
                            .find(|r| r.collection == "wave_d_orders" && r.range_id == eu_range_id)
                    })
                    .is_some_and(|r| {
                        r.hot_mirror_states
                            .iter()
                            .any(|m| m.node_id == cluster.node_a && m.healthy)
                    });
                if applied >= min_lsn && healthy_mirror {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
        })
        .await;
        if res.is_err() {
            let applied_us =
                cluster.coords[0].local_range_applied_lsn("wave_d_orders", eu_range_id);
            let applied_eu =
                cluster.coords[1].local_range_applied_lsn("wave_d_orders", eu_range_id);
            let snap_range = cluster.router.topology_snapshot().and_then(|snap| {
                snap.ranges
                    .into_iter()
                    .find(|r| r.collection == "wave_d_orders" && r.range_id == eu_range_id)
            });
            panic!(
                "us-east hot mirror did not reach lsn >= {min_lsn} for eu_range_id={eu_range_id}: \
                 applied_us={applied_us}, applied_eu={applied_eu}, snap_range={snap_range:?}"
            );
        }
    }

    async fn verify_wave_d_follower_reads(cluster: &TwoNodeWaveDCluster) {
        use crate::cluster::stateless_router::Caller;

        let caller = Caller::default();
        let eu_range_id = setup_wave_d_orders_table(cluster).await;

        cluster
            .router
            .forward_sql_structured(
                &caller,
                "INSERT INTO wave_d_orders (id, region, amount) VALUES (1, 'eu-west', 100)",
                Vec::new(),
                None,
                false,
            )
            .await
            .expect("insert v1 must succeed");
        wait_for_us_mirror_lsn(cluster, eu_range_id, 1).await;

        tokio::time::sleep(Duration::from_millis(40)).await;
        let t_v1_ms = crate::cluster::live_coordinator::now_epoch_ms();
        tokio::time::sleep(Duration::from_millis(40)).await;

        cluster
            .router
            .forward_sql_structured(
                &caller,
                "UPDATE wave_d_orders SET amount = 250 WHERE region = 'eu-west'",
                Vec::new(),
                None,
                false,
            )
            .await
            .expect("update v2 must succeed");
        wait_for_us_mirror_lsn(cluster, eu_range_id, 2).await;

        let owner_fwd_before = cluster.coords[1].forwarded_requests_total();
        let mirror_reads_before = cluster.coords[0]
            .follower_read_metrics()
            .snapshot()
            .local_mirror_reads_total;

        let hist_sql = format!(
            "SELECT id, amount FROM wave_d_orders WHERE region = 'eu-west' AS OF SYSTEM TIME {t_v1_ms}"
        );
        let hist = cluster
            .router
            .forward_sql_structured(&caller, &hist_sql, Vec::new(), None, false)
            .await
            .expect("AS OF SYSTEM TIME follower read must succeed on local hot mirror");
        assert_eq!(hist.rows.len(), 1, "expected 1 historical row: {hist:?}");
        assert_eq!(hist.rows[0].get("amount"), Some(&serde_json::json!(100)));
        assert!(
            cluster.coords[0]
                .follower_read_metrics()
                .snapshot()
                .local_mirror_reads_total
                > mirror_reads_before,
            "us-east hot mirror must serve AS OF SYSTEM TIME locally"
        );
        assert_eq!(
            cluster.coords[1].forwarded_requests_total(),
            owner_fwd_before,
            "eu-west owner must not forward follower read served by us-east mirror"
        );
        assert!(
            cluster
                .router
                .render_prometheus_metrics()
                .contains("reddb_router_local_region_mirror_reads_total 1\n"),
            "router must record local-region mirror routing for AS OF SYSTEM TIME"
        );

        cluster
            .router
            .forward_sql_structured(
                &caller,
                "DELETE FROM wave_d_orders WHERE region = 'eu-west'",
                Vec::new(),
                None,
                false,
            )
            .await
            .expect("delete must succeed");
        wait_for_us_mirror_lsn(cluster, eu_range_id, 3).await;

        let after_delete_hist = cluster
            .router
            .forward_sql_structured(&caller, &hist_sql, Vec::new(), None, false)
            .await
            .expect("AS OF SYSTEM TIME read after DELETE must still recover v1");
        assert_eq!(after_delete_hist.rows.len(), 1);
        assert_eq!(
            after_delete_hist.rows[0].get("amount"),
            Some(&serde_json::json!(100))
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn wave_d_live_router_follower_read_gossip_and_prometheus_metrics_e2e() {
        use crate::cluster::gossip_loop::{run_gossip_round, GossipRpcClient};

        let cluster = boot_two_node_wave_d_cluster().await;
        verify_wave_d_follower_reads(&cluster).await;

        // Verify live GossipHost over real gRPC ExchangeSignals + gossip_status_json().
        let client_a = GossipRpcClient::from_supervisor(&cluster.sups[0]);
        let client_b = GossipRpcClient::from_supervisor(&cluster.sups[1]);
        let now_ms = crate::cluster::live_coordinator::now_epoch_ms();
        let out_a = run_gossip_round(cluster.coords[0].as_ref(), &client_a, 0, now_ms).await;
        assert_eq!(
            out_a.frames_sent, 1,
            "node_a must send gossip frame to node_b"
        );
        let out_b = run_gossip_round(cluster.coords[1].as_ref(), &client_b, 0, now_ms + 10).await;
        assert!(
            out_b.signals_received >= 1,
            "node_b must receive node_a signals"
        );
        assert_eq!(
            out_b.frames_sent, 1,
            "node_b must send gossip frame to node_a"
        );
        let out_a2 = run_gossip_round(cluster.coords[0].as_ref(), &client_a, 1, now_ms + 20).await;
        assert!(
            out_a2.signals_received >= 1,
            "node_a must receive node_b signals"
        );

        let gossip_json = cluster.coords[0].gossip_status_json();
        assert_eq!(gossip_json["ok"], true);
        assert_eq!(gossip_json["advisory_only"], true);
        assert!(
            gossip_json["telemetry"]["rounds_total"]
                .as_u64()
                .unwrap_or(0)
                >= 2
                && gossip_json["telemetry"]["frames_sent_total"]
                    .as_u64()
                    .unwrap_or(0)
                    >= 2
                && gossip_json["telemetry"]["signals_received_total"]
                    .as_u64()
                    .unwrap_or(0)
                    >= 1,
            "unexpected gossip status JSON: {gossip_json}"
        );

        // Verify all 8 new Prometheus metrics are emitted by RedDBServer::handle_metrics().
        let server = crate::server::RedDBServer::new(cluster.runtimes[0].clone());
        let metrics_body = String::from_utf8(server.handle_metrics().body.to_vec())
            .expect("valid UTF-8 Prometheus metrics body");
        for metric_name in [
            "reddb_cluster_follower_reads_local_total",
            "reddb_cluster_follower_reads_fallback_total",
            "reddb_cluster_gossip_rounds_total",
            "reddb_cluster_gossip_frames_sent_total",
            "reddb_cluster_gossip_signals_received_total",
            "reddb_cluster_gossip_catalog_sync_triggers_total",
            "reddb_cluster_backups_total",
            "reddb_cluster_restores_total",
        ] {
            assert!(
                metrics_body.contains(metric_name),
                "missing expected Prometheus metric {metric_name}"
            );
        }

        cluster.watcher.abort();
        let _ = cluster.watcher.await;
        for srv in cluster.servers {
            srv.abort();
            let _ = srv.await;
        }
    }

    fn exec_coord_sql(
        coord: &Arc<LiveClusterCoordinator>,
        sql: &str,
    ) -> crate::runtime::RuntimeQueryResult {
        coord
            .intercept_query(sql, &[], None, 0, false)
            .expect("cluster SQL must succeed")
            .expect("cluster SQL must be handled by coordinator")
    }

    async fn wait_for_table_ranges_synced(
        cluster: &TwoNodeWaveDCluster,
        table: &str,
        expected_ranges: usize,
    ) {
        cluster.sups[0].broadcast_heartbeat_once().await;
        let coll_id = CollectionId::new(table).expect("valid collection id");
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                cluster.coords[0].sync_from_supervisor_log();
                cluster.coords[1].sync_from_supervisor_log();
                let c0 = cluster.coords[0]
                    .catalog_snapshot()
                    .ranges_for(&coll_id)
                    .count();
                let c1 = cluster.coords[1]
                    .catalog_snapshot()
                    .ranges_for(&coll_id)
                    .count();
                if c0 == expected_ranges && c1 == expected_ranges {
                    let _ = cluster.router.refresh_topology().await;
                    break;
                }
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
        })
        .await
        .expect("all cluster nodes must sync table ranges");
    }

    async fn setup_wave_f_join_tables(cluster: &TwoNodeWaveDCluster) {
        for ddl in [
            "CREATE TABLE dj_users (id INT PRIMARY KEY, name TEXT, city TEXT)",
            "CREATE TABLE dj_orders (customer_id INT, order_id INT, tier_id INT, amount INT)",
            "CREATE TABLE dj_tiers (tier_id INT PRIMARY KEY, label TEXT)",
            "CREATE TABLE dj_suppliers (id INT PRIMARY KEY, city TEXT, supplier TEXT)",
        ] {
            let res = exec_coord_sql(&cluster.coords[0], ddl);
            assert_eq!(res.statement_type, "create");
        }
        for table in ["dj_users", "dj_orders", "dj_tiers", "dj_suppliers"] {
            wait_for_table_ranges_synced(cluster, table, 2).await;
        }
        // Mark `dj_tiers` ranges with small estimated byte sizes so broadcast join is selected.
        let tiers_id = CollectionId::new("dj_tiers").expect("valid tiers collection id");
        let tier_rids: Vec<u64> = cluster.coords[0]
            .catalog_snapshot()
            .ranges_for(&tiers_id)
            .map(|r| r.range_id().value())
            .collect();
        for rid in tier_rids {
            cluster.coords[0]
                .placement_telemetry()
                .record_range_size_bytes("dj_tiers", rid, 512);
        }
        for stmt in [
            "INSERT INTO dj_users (id, name, city) VALUES (1, 'Alice', 'NYC')",
            "INSERT INTO dj_users (id, name, city) VALUES (2, 'Bob', 'LA')",
            "INSERT INTO dj_users (id, name, city) VALUES (3, 'Carol', 'NYC')",
            "INSERT INTO dj_users (id, name, city) VALUES (4, 'Dave', 'SF')",
            "INSERT INTO dj_users (id, name, city) VALUES (5, 'Eve', 'LA')",
            "INSERT INTO dj_users (id, name, city) VALUES (6, 'Frank', 'CHI')",
            "INSERT INTO dj_orders (customer_id, order_id, tier_id, amount) VALUES (1, 101, 1, 100)",
            "INSERT INTO dj_orders (customer_id, order_id, tier_id, amount) VALUES (1, 102, 2, 150)",
            "INSERT INTO dj_orders (customer_id, order_id, tier_id, amount) VALUES (2, 103, 1, 200)",
            "INSERT INTO dj_orders (customer_id, order_id, tier_id, amount) VALUES (3, 104, 2, 50)",
            "INSERT INTO dj_orders (customer_id, order_id, tier_id, amount) VALUES (4, 105, 1, 300)",
            "INSERT INTO dj_orders (customer_id, order_id, tier_id, amount) VALUES (5, 106, 2, 75)",
            "INSERT INTO dj_tiers (tier_id, label) VALUES (1, 'Gold')",
            "INSERT INTO dj_tiers (tier_id, label) VALUES (2, 'Silver')",
            "INSERT INTO dj_suppliers (id, city, supplier) VALUES (10, 'NYC', 'MetroSupply')",
            "INSERT INTO dj_suppliers (id, city, supplier) VALUES (20, 'LA', 'WestCoastCo')",
        ] {
            let _ = exec_coord_sql(&cluster.coords[0], stmt);
        }
    }

    fn verify_wave_f_join_queries(coord: &Arc<LiveClusterCoordinator>) {
        // 1. Co-located INNER JOIN.
        let colocated = exec_coord_sql(
            coord,
            "SELECT u.name, o.order_id, o.amount \
             FROM dj_users u INNER JOIN dj_orders o ON u.id = o.customer_id \
             ORDER BY o.order_id",
        );
        assert_eq!(colocated.result.records.len(), 6);
        assert!(coord.distributed_join_metrics_snapshot().colocated_total >= 1);

        // 2. Co-located LEFT OUTER JOIN (preserves unmatched user Frank).
        let left_outer = exec_coord_sql(
            coord,
            "SELECT u.name AS name, o.order_id AS order_id \
             FROM dj_users u LEFT OUTER JOIN dj_orders o ON u.id = o.customer_id \
             ORDER BY u.id, o.order_id",
        );
        assert_eq!(left_outer.result.records.len(), 7);
        let frank_row = left_outer
            .result
            .records
            .last()
            .expect("left outer must include Frank");
        assert_eq!(
            frank_row.get("name"),
            Some(&reddb_types::Value::text("Frank"))
        );
        assert_eq!(frank_row.get("order_id"), Some(&reddb_types::Value::Null));

        // 3. Broadcast INNER JOIN (small lookup table dj_tiers).
        let broadcast = exec_coord_sql(
            coord,
            "SELECT o.order_id, t.label \
             FROM dj_orders o INNER JOIN dj_tiers t ON o.tier_id = t.tier_id \
             ORDER BY o.order_id",
        );
        assert_eq!(broadcast.result.records.len(), 6);
        assert!(coord.distributed_join_metrics_snapshot().broadcast_total >= 1);

        // 4. Hash-Shuffle INNER JOIN (non-shard column city across multi-range tables).
        let shuffle = exec_coord_sql(
            coord,
            "SELECT u.name, s.supplier \
             FROM dj_users u INNER JOIN dj_suppliers s ON u.city = s.city \
             ORDER BY u.name",
        );
        assert_eq!(shuffle.result.records.len(), 4);
        let snap_after_shuffle = coord.distributed_join_metrics_snapshot();
        assert!(snap_after_shuffle.hash_shuffle_total >= 1);
        assert!(snap_after_shuffle.rows_shuffled_total > 0);

        // 5. Partial aggregate pushdown (GROUP BY ... HAVING).
        let grouped = exec_coord_sql(
            coord,
            "SELECT u.name, SUM(o.amount) AS total_amt, COUNT(*) AS cnt \
             FROM dj_users u INNER JOIN dj_orders o ON u.id = o.customer_id \
             GROUP BY u.name HAVING SUM(o.amount) >= 200 ORDER BY u.name",
        );
        assert_eq!(grouped.result.records.len(), 3);
        assert_eq!(
            grouped.result.records[0].get("total_amt"),
            Some(&reddb_types::Value::Integer(250))
        );
        assert_eq!(
            grouped.result.records[1].get("total_amt"),
            Some(&reddb_types::Value::Integer(200))
        );
        assert_eq!(
            grouped.result.records[2].get("total_amt"),
            Some(&reddb_types::Value::Integer(300))
        );
        assert!(
            coord
                .distributed_join_metrics_snapshot()
                .partial_agg_pushdown_total
                >= 1
        );

        // 6. Top-N pushdown (ORDER BY ... LIMIT).
        let topn = exec_coord_sql(
            coord,
            "SELECT u.name AS name, o.amount AS amount \
             FROM dj_users u INNER JOIN dj_orders o ON u.id = o.customer_id \
             ORDER BY o.amount DESC LIMIT 2",
        );
        assert_eq!(topn.result.records.len(), 2);
        assert_eq!(
            topn.result.records[0].get("amount"),
            Some(&reddb_types::Value::Integer(300))
        );
        assert_eq!(
            topn.result.records[1].get("amount"),
            Some(&reddb_types::Value::Integer(200))
        );
        let final_snap = coord.distributed_join_metrics_snapshot();
        assert!(final_snap.topn_pushdown_total >= 1);
        assert_eq!(final_snap.errors_total, 0);
        assert!(final_snap.total >= 6);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn wave_f_live_multinode_distributed_joins_e2e() {
        use crate::cluster::stateless_router::Caller;

        let cluster = boot_two_node_wave_d_cluster().await;
        setup_wave_f_join_tables(&cluster).await;
        verify_wave_f_join_queries(&cluster.coords[0]);

        // Also route a distributed JOIN through the stateless router (HTTP/PGWire path).
        let routed = cluster
            .router
            .forward_sql_structured(
                &Caller::default(),
                "SELECT u.name AS name, o.amount AS amount \
                 FROM dj_users u INNER JOIN dj_orders o ON u.id = o.customer_id \
                 ORDER BY o.amount DESC LIMIT 2",
                Vec::new(),
                None,
                false,
            )
            .await
            .expect("stateless router must execute distributed JOIN cleanly");
        assert_eq!(routed.rows.len(), 2);
        assert_eq!(routed.rows[0].get("amount"), Some(&serde_json::json!(300)));
        assert_eq!(routed.rows[1].get("amount"), Some(&serde_json::json!(200)));

        cluster.watcher.abort();
        let _ = cluster.watcher.await;
        for srv in cluster.servers {
            srv.abort();
            let _ = srv.await;
        }
    }

    async fn verify_wave_f_online_schema_ddl(cluster: &TwoNodeWaveDCluster) {
        use crate::runtime::IndexLifecycleState;

        let create = exec_coord_sql(
            &cluster.coords[0],
            "CREATE TABLE osc_items (id INT PRIMARY KEY, sku TEXT, price INT)",
        );
        assert_eq!(create.statement_type, "create");
        wait_for_table_ranges_synced(cluster, "osc_items", 2).await;

        for id in 1..=6 {
            let sql = format!(
                "INSERT INTO osc_items (id, sku, price) VALUES ({id}, 'SKU-{id}', {})",
                id * 10
            );
            let _ = exec_coord_sql(&cluster.coords[0], &sql);
        }

        // 1. Online CREATE INDEX across both data nodes with chunked backfill.
        let idx_res = exec_coord_sql(
            &cluster.coords[0],
            "CREATE INDEX idx_osc_sku ON osc_items (sku)",
        );
        assert_eq!(idx_res.statement_type, "create");
        for rt in &cluster.runtimes {
            assert_eq!(
                rt.index_store_ref()
                    .index_lifecycle("osc_items", "idx_osc_sku"),
                Some(IndexLifecycleState::Public),
                "index must reach Public on every live data node"
            );
        }
        let snap_after_idx = cluster.coords[0].online_schema_change_metrics_snapshot();
        assert!(snap_after_idx.jobs_completed_total >= 1);
        assert!(snap_after_idx.backfill_rows_total >= 6);
        assert!(snap_after_idx.phase_transitions_total >= 4);

        // 2. Online ALTER TABLE ADD COLUMN DEFAULT invoked from FOLLOWER node (forwards to leader).
        let alter_res = exec_coord_sql(
            &cluster.coords[1],
            "ALTER TABLE osc_items ADD COLUMN currency TEXT DEFAULT 'USD'",
        );
        assert_eq!(alter_res.statement_type, "alter");
        let rows = exec_coord_sql(
            &cluster.coords[0],
            "SELECT id, currency FROM osc_items ORDER BY id",
        );
        assert_eq!(rows.result.records.len(), 6);
        for rec in &rows.result.records {
            assert_eq!(
                rec.get("currency"),
                Some(&reddb_types::Value::text("USD")),
                "existing rows across all ranges must be backfilled with default value"
            );
        }
    }

    async fn verify_wave_f_online_schema_async_cancel_and_drop(cluster: &TwoNodeWaveDCluster) {
        use reddb_topology::online_schema::{
            SchemaChangeDirection, SchemaChangeJobStatus, SchemaChangeKind,
        };

        let start_json = cluster.coords[0]
            .start_online_schema_change_async(
                "osc_items".to_owned(),
                SchemaChangeKind::CreateIndex {
                    index_name: "idx_osc_price".to_owned(),
                    columns: vec!["price".to_owned()],
                    method: "btree".to_owned(),
                    unique: false,
                    predicate_sql: None,
                    raw_sql: "CREATE INDEX idx_osc_price ON osc_items (price)".to_owned(),
                },
                SchemaChangeDirection::Add,
            )
            .expect("start async online schema change");
        let job_id = start_json
            .get("job_id")
            .and_then(serde_json::Value::as_str)
            .expect("start response must include job_id")
            .to_owned();

        // Advance one F1 tick to DeleteOnly so cancel exercises F1 rollback transitions.
        let _ = cluster.coords[0]
            .online_schema_changes()
            .step_once(cluster.coords[0].as_ref());

        // Cancel from the FOLLOWER node to verify leader-forwarding of cancel admin RPC.
        let cancel_json = cluster.coords[1]
            .cancel_online_schema_change(&job_id)
            .expect("cancel online schema change via follower");
        assert_eq!(cancel_json["ok"], true);

        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let _ = cluster.coords[0]
                    .online_schema_changes()
                    .step_once(cluster.coords[0].as_ref());
                if cluster.coords[0]
                    .online_schema_changes()
                    .get_job(&job_id)
                    .is_some_and(|job| job.status == SchemaChangeJobStatus::Cancelled)
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("cancelled F1 job must roll back to Cancelled");

        for rt in &cluster.runtimes {
            assert_eq!(
                rt.index_store_ref()
                    .index_lifecycle("osc_items", "idx_osc_price"),
                None,
                "rolled-back index must be Absent on every node"
            );
        }

        let listed = cluster.coords[0].list_online_schema_changes_json();
        assert_eq!(listed["ok"], true);
        assert!(listed["total_jobs"].as_u64().unwrap_or(0) >= 3);

        // Online DROP INDEX cleans up idx_osc_sku across all data nodes.
        let drop_res = exec_coord_sql(&cluster.coords[0], "DROP INDEX idx_osc_sku ON osc_items");
        assert_eq!(drop_res.statement_type, "drop");
        for rt in &cluster.runtimes {
            assert_eq!(
                rt.index_store_ref()
                    .index_lifecycle("osc_items", "idx_osc_sku"),
                None,
                "dropped index must be Absent on every node"
            );
        }

        let osc_snap = cluster.coords[0].online_schema_change_metrics_snapshot();
        assert!(osc_snap.jobs_started_total >= 4);
        assert!(osc_snap.jobs_completed_total >= 3);
        assert!(osc_snap.jobs_cancelled_total >= 1);
        assert!(osc_snap.rollback_transitions_total >= 1);
        assert_eq!(osc_snap.active_jobs, 0);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn wave_f_live_multinode_online_schema_changes_and_metrics_e2e() {
        let cluster = boot_two_node_wave_d_cluster().await;
        verify_wave_f_online_schema_ddl(&cluster).await;
        verify_wave_f_online_schema_async_cancel_and_drop(&cluster).await;

        let server = crate::server::RedDBServer::new(cluster.runtimes[0].clone());
        let metrics_body = String::from_utf8(server.handle_metrics().body.to_vec())
            .expect("valid UTF-8 Prometheus metrics body");
        for metric_name in [
            "reddb_cluster_dist_join_total",
            "reddb_cluster_dist_join_colocated_total",
            "reddb_cluster_dist_join_broadcast_total",
            "reddb_cluster_dist_join_broadcast_fallback_to_shuffle_total",
            "reddb_cluster_dist_join_hash_shuffle_total",
            "reddb_cluster_dist_join_partial_agg_pushdown_total",
            "reddb_cluster_dist_join_topn_pushdown_total",
            "reddb_cluster_dist_join_rows_shuffled_total",
            "reddb_cluster_dist_join_errors_total",
            "reddb_cluster_online_schema_jobs_started_total",
            "reddb_cluster_online_schema_jobs_completed_total",
            "reddb_cluster_online_schema_jobs_cancelled_total",
            "reddb_cluster_online_schema_jobs_failed_total",
            "reddb_cluster_online_schema_phase_transitions_total",
            "reddb_cluster_online_schema_backfill_chunks_total",
            "reddb_cluster_online_schema_backfill_rows_total",
            "reddb_cluster_online_schema_active_jobs",
            "reddb_cluster_online_schema_rollback_transitions_total",
        ] {
            assert!(
                metrics_body.contains(metric_name),
                "missing expected Wave F Prometheus metric {metric_name}"
            );
        }

        cluster.watcher.abort();
        let _ = cluster.watcher.await;
        for srv in cluster.servers {
            srv.abort();
            let _ = srv.await;
        }
    }

    struct ThreeNodeBlock3Cluster {
        node_ids: Vec<String>,
        runtimes: Vec<crate::runtime::RedDBRuntime>,
        sups: Vec<std::sync::Arc<SupervisorNode>>,
        coords: Vec<std::sync::Arc<LiveClusterCoordinator>>,
        servers: Vec<tokio::task::JoinHandle<()>>,
    }

    impl ThreeNodeBlock3Cluster {
        async fn shutdown(self) {
            for sup in &self.sups {
                sup.stop();
            }
            for srv in self.servers {
                srv.abort();
                let _ = srv.await;
            }
        }

        async fn sync_all_nodes(&self, table: &str, expected_ranges: usize) {
            self.sups[0].broadcast_heartbeat_once().await;
            let coll_id = CollectionId::new(table).expect("valid collection id");
            tokio::time::timeout(Duration::from_secs(5), async {
                loop {
                    let mut all_ready = true;
                    for coord in &self.coords {
                        coord.sync_from_supervisor_log();
                        if coord.catalog_snapshot().ranges_for(&coll_id).count() != expected_ranges
                        {
                            all_ready = false;
                        }
                    }
                    if all_ready {
                        break;
                    }
                    self.sups[0].broadcast_heartbeat_once().await;
                    tokio::time::sleep(Duration::from_millis(15)).await;
                }
            })
            .await
            .expect("all 3 cluster nodes must sync table ranges");
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn spawn_block3_data_node(
        node_id: &str,
        url: &str,
        addr: String,
        listener: std::net::TcpListener,
        all_nodes: &[String],
        urls: &[String],
        secret: &str,
        domain_spec: &str,
        ranges_per_collection: usize,
        multi_raft_cfg: crate::cluster::multi_raft_runtime::MultiRaftRuntimeConfig,
    ) -> (
        crate::runtime::RedDBRuntime,
        std::sync::Arc<SupervisorNode>,
        std::sync::Arc<LiveClusterCoordinator>,
        tokio::task::JoinHandle<()>,
    ) {
        use crate::cluster::failure_domain::FailureDomainMap;
        use crate::cluster::{ClusterConfig, ClusterPeerInfo};
        use crate::grpc::{GrpcServerOptions, RedDBGrpcServer};
        use crate::replication::supervisor::{SupervisorConfig, SupervisorMode, SupervisorPeer};
        use crate::replication::{CommitPolicy, FailoverProfile};
        use crate::runtime::RedDBRuntime;

        let rt = RedDBRuntime::in_memory().expect("in-memory runtime");
        let sup_peers: Vec<SupervisorPeer> = all_nodes
            .iter()
            .zip(urls.iter())
            .map(|(id, peer_url)| SupervisorPeer::data(id, peer_url))
            .collect();
        let mut sup_cfg = SupervisorConfig::from_failover_profile(
            node_id,
            url,
            sup_peers,
            FailoverProfile::AGGRESSIVE,
        )
        .with_mode(SupervisorMode::ShardedCluster)
        .with_shared_secret(secret);
        sup_cfg.lease_window_ms = 30_000;
        sup_cfg.lease_safety_margin_ms = 30_000;
        sup_cfg.heartbeat_interval_ms = 3_600_000;
        sup_cfg.election_timeout_base_ms = 3_600_000;
        let sup = SupervisorNode::new_data(rt.clone(), sup_cfg);
        let domains =
            FailureDomainMap::parse_cluster_env(domain_spec).expect("parse failure domains");
        let peers: Vec<ClusterPeerInfo> = all_nodes
            .iter()
            .zip(urls.iter())
            .map(|(id, peer_url)| ClusterPeerInfo::data(id, peer_url, "", ""))
            .collect();
        let cfg = ClusterConfig::new("block3-e2e-cluster", node_id, url, "", "", peers)
            .with_failure_domains(domains)
            .with_replication_factor(3)
            .with_ranges_per_collection(ranges_per_collection)
            .with_default_commit_policy(CommitPolicy::Quorum)
            .with_failover_unreachable_ms(30_000)
            .with_multi_raft_config(multi_raft_cfg);
        let coord = LiveClusterCoordinator::new(cfg, std::sync::Arc::clone(&sup));
        coord
            .attach_runtime(rt.clone(), tokio::runtime::Handle::current())
            .expect("attach test runtime");
        let server = RedDBGrpcServer::with_options(
            rt.clone(),
            GrpcServerOptions {
                bind_addr: addr,
                tls: None,
            },
            std::sync::Arc::new(crate::auth::AuthStore::new(crate::auth::AuthConfig {
                require_auth: false,
                ..crate::auth::AuthConfig::default()
            })),
        )
        .with_supervisor(std::sync::Arc::clone(&sup));
        let handle = tokio::spawn(async move {
            let _ = server.serve_on(listener).await;
        });
        (rt, sup, coord, handle)
    }

    async fn boot_three_node_block3_cluster(
        label: &str,
        ranges_per_collection: usize,
        multi_raft_cfg: crate::cluster::multi_raft_runtime::MultiRaftRuntimeConfig,
    ) -> ThreeNodeBlock3Cluster {
        let secret = "block3-e2e-secret";
        let node_ids = vec![
            format!("{label}-a-us"),
            format!("{label}-b-eu"),
            format!("{label}-c-ap"),
        ];
        let listeners: Vec<std::net::TcpListener> = (0..3)
            .map(|_| {
                std::net::TcpListener::bind("127.0.0.1:0")
                    .expect("bind ephemeral loopback listener")
            })
            .collect();
        let addrs: Vec<String> = listeners
            .iter()
            .map(|l| l.local_addr().expect("listener local_addr").to_string())
            .collect();
        let urls: Vec<String> = addrs.iter().map(|a| format!("http://{a}")).collect();
        let domain_spec = format!(
            "{}=region=us-east:host=h1;{}=region=eu-west:host=h2;{}=region=ap-south:host=h3",
            node_ids[0], node_ids[1], node_ids[2]
        );

        let mut runtimes = Vec::with_capacity(3);
        let mut sups = Vec::with_capacity(3);
        let mut coords = Vec::with_capacity(3);
        let mut servers = Vec::with_capacity(3);
        for (idx, listener) in listeners.into_iter().enumerate() {
            let (rt, sup, coord, handle) = spawn_block3_data_node(
                &node_ids[idx],
                &urls[idx],
                addrs[idx].clone(),
                listener,
                &node_ids,
                &urls,
                secret,
                &domain_spec,
                ranges_per_collection,
                multi_raft_cfg.clone(),
            );
            runtimes.push(rt);
            sups.push(sup);
            coords.push(coord);
            servers.push(handle);
        }

        tokio::task::yield_now().await;
        let _ = sups[0].run_election_round().await;
        assert!(sups[0].is_control_leader());
        for _ in 0..3 {
            sups[0].broadcast_heartbeat_once().await;
        }

        ThreeNodeBlock3Cluster {
            node_ids,
            runtimes,
            sups,
            coords,
            servers,
        }
    }

    async fn wait_for_changefeed_mutations_and_resolved(
        cluster: &ThreeNodeBlock3Cluster,
        job_id: &str,
    ) -> crate::cluster::changefeed::ChangefeedHlc {
        use crate::cluster::changefeed::ChangefeedHlc;

        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let _ = cluster.coords[0]
                    .changefeeds()
                    .step_once(cluster.coords[0].as_ref());
                let polled = cluster.coords[1]
                    .poll_changefeed_events_json(job_id, 0, 256)
                    .expect("poll changefeed via follower");
                let events = polled["events"].as_array().expect("events array");
                let has_insert = events.iter().any(|e| e["kind"] == "insert");
                let has_update = events.iter().any(|e| {
                    e["kind"] == "update"
                        && e["before"]["amount"] == serde_json::json!(10)
                        && e["after"]["amount"] == serde_json::json!(999)
                });
                let has_delete = events.iter().any(|e| {
                    e["kind"] == "delete" && e["before"]["amount"] == serde_json::json!(20)
                });
                let resolved_hlc = events.iter().find_map(|e| {
                    (e["kind"] == "resolved")
                        .then(|| serde_json::from_value::<ChangefeedHlc>(e["hlc"].clone()).ok())
                        .flatten()
                });
                if has_insert && has_update && has_delete {
                    if let Some(hlc) = resolved_hlc.filter(|h| !h.is_zero()) {
                        return hlc;
                    }
                }
                tokio::time::sleep(Duration::from_millis(30)).await;
            }
        })
        .await
        .expect("changefeed must emit Insert, Update, Delete, and Resolved events")
    }

    async fn wait_for_changefeed_resolved_after(
        cluster: &ThreeNodeBlock3Cluster,
        job_id: &str,
        previous: crate::cluster::changefeed::ChangefeedHlc,
    ) -> crate::cluster::changefeed::ChangefeedHlc {
        use crate::cluster::changefeed::ChangefeedHlc;

        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let _ = cluster.coords[0]
                    .changefeeds()
                    .step_once(cluster.coords[0].as_ref());
                let polled = cluster.coords[0]
                    .poll_changefeed_events_json(job_id, 0, 256)
                    .expect("poll changefeed on leader");
                let events = polled["events"].as_array().expect("events array");
                let max_res = events
                    .iter()
                    .filter(|e| e["kind"] == "resolved")
                    .filter_map(|e| serde_json::from_value::<ChangefeedHlc>(e["hlc"].clone()).ok())
                    .max();
                if let Some(hlc) = max_res.filter(|&h| h > previous) {
                    return hlc;
                }
                tokio::time::sleep(Duration::from_millis(30)).await;
            }
        })
        .await
        .expect("resolved timestamp must advance monotonically")
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn block3_e2e_changefeed_captures_insert_update_delete_and_advances_resolved_hlc() {
        use crate::cluster::changefeed::{
            ChangefeedHlc, ChangefeedSinkKind, ChangefeedSpec, DEFAULT_CHANGEFEED_MAX_BATCH_ROWS,
        };
        use crate::cluster::multi_raft_runtime::MultiRaftRuntimeConfig;

        let cluster =
            boot_three_node_block3_cluster("cf3", 3, MultiRaftRuntimeConfig::default()).await;
        let create = exec_coord_sql(
            &cluster.coords[0],
            "CREATE TABLE cf_orders (id INT PRIMARY KEY, item TEXT, amount INT)",
        );
        assert_eq!(create.statement_type, "create");
        cluster.sync_all_nodes("cf_orders", 3).await;

        let spec = ChangefeedSpec {
            collections: vec!["cf_orders".to_owned()],
            sink: ChangefeedSinkKind::PollBuffer,
            start_hlc: ChangefeedHlc::ZERO,
            resolved_interval_ms: 100,
            include_before: true,
            max_batch_rows: DEFAULT_CHANGEFEED_MAX_BATCH_ROWS,
        };
        let created = cluster.coords[0]
            .create_changefeed(spec)
            .expect("create changefeed job on leader");
        let job_id = created["job_id"]
            .as_str()
            .expect("changefeed response has job_id")
            .to_owned();

        for id in 1..=6 {
            let _ = exec_coord_sql(
                &cluster.coords[0],
                &format!(
                    "INSERT INTO cf_orders (id, item, amount) VALUES ({id}, 'item-{id}', {})",
                    id * 10
                ),
            );
        }
        let _ = exec_coord_sql(
            &cluster.coords[0],
            "UPDATE cf_orders SET amount = 999 WHERE id = 1",
        );
        let _ = exec_coord_sql(&cluster.coords[0], "DELETE FROM cf_orders WHERE id = 2");

        let first_resolved = wait_for_changefeed_mutations_and_resolved(&cluster, &job_id).await;
        tokio::time::sleep(Duration::from_millis(120)).await;
        let _ = exec_coord_sql(
            &cluster.coords[0],
            "INSERT INTO cf_orders (id, item, amount) VALUES (7, 'item-7', 70)",
        );
        let second_resolved =
            wait_for_changefeed_resolved_after(&cluster, &job_id, first_resolved).await;
        assert!(second_resolved > first_resolved);

        let paused = cluster.coords[1]
            .pause_changefeed(&job_id)
            .expect("pause via follower");
        assert_eq!(paused["job"]["status"], "paused");
        let resumed = cluster.coords[2]
            .resume_changefeed(&job_id)
            .expect("resume via follower");
        assert_eq!(resumed["job"]["status"], "running");
        let cancelled = cluster.coords[1]
            .cancel_changefeed(&job_id)
            .expect("cancel via follower");
        assert_eq!(cancelled["job"]["status"], "cancelled");

        let server = crate::server::RedDBServer::new(cluster.runtimes[0].clone());
        let metrics_body =
            String::from_utf8(server.handle_metrics().body.to_vec()).expect("valid UTF-8 metrics");
        for name in [
            "reddb_cluster_changefeed_jobs_created_total",
            "reddb_cluster_changefeed_events_emitted_total",
            "reddb_cluster_changefeed_resolved_timestamps_emitted_total",
        ] {
            assert!(metrics_body.contains(name), "missing metric {name}");
        }

        cluster.shutdown().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn block3_e2e_protocol_version_and_online_range_merge() {
        use crate::cluster::multi_raft_runtime::MultiRaftRuntimeConfig;

        let cluster =
            boot_three_node_block3_cluster("merge3", 1, MultiRaftRuntimeConfig::default()).await;

        let topo_str = crate::json::to_string(&cluster.coords[0].topology_json(""))
            .expect("serialize topology json");
        let topo: serde_json::Value = serde_json::from_str(&topo_str).expect("valid topology json");
        assert_eq!(topo["cluster_protocol_version"], serde_json::json!(4));
        let caps = topo["active_capabilities"]
            .as_array()
            .expect("active_capabilities array");
        assert!(caps.iter().any(|c| c == "range_merge"));
        assert!(caps.iter().any(|c| c == "cluster_changefeed"));
        assert!(caps.iter().any(|c| c == "multi_raft_data_plane"));

        let proto = cluster.coords[0].protocol_status_json();
        assert_eq!(proto["ok"], true);
        assert_eq!(proto["cluster_protocol_version"], serde_json::json!(4));

        let create = exec_coord_sql(
            &cluster.coords[0],
            "CREATE TABLE b3_merge_orders (id INT PRIMARY KEY, label TEXT)",
        );
        assert_eq!(create.statement_type, "create");
        cluster.sync_all_nodes("b3_merge_orders", 1).await;

        for id in 1..=12 {
            let _ = exec_coord_sql(
                &cluster.coords[0],
                &format!("INSERT INTO b3_merge_orders (id, label) VALUES ({id}, 'row-{id}')"),
            );
        }

        let (retained, moved) = cluster.coords[0]
            .split_range_online("b3_merge_orders", 1, None)
            .await
            .expect("split range 1 into 2 ranges");
        assert_eq!(retained.range_id, 1);
        assert_eq!(moved.range_id, 2);
        cluster.sync_all_nodes("b3_merge_orders", 2).await;

        // Rebalance range 2 onto node 1 so merge exercises cross-owner alignment before merging.
        let _ = cluster.coords[0]
            .rebalance_range_online("b3_merge_orders", 2, &cluster.node_ids[1])
            .await
            .expect("rebalance range 2 to node 1");
        cluster.sync_all_nodes("b3_merge_orders", 2).await;

        for id in 13..=16 {
            let _ = exec_coord_sql(
                &cluster.coords[0],
                &format!("INSERT INTO b3_merge_orders (id, label) VALUES ({id}, 'row-{id}')"),
            );
        }

        let merged = cluster.coords[0]
            .merge_ranges_online("b3_merge_orders", 1, 2)
            .await
            .expect("online range merge succeeds");
        assert_eq!(merged["ok"], true);
        assert_eq!(merged["surviving_range_id"], serde_json::json!(1));
        assert_eq!(merged["absorbed_range_id"], serde_json::json!(2));
        assert!(cluster.coords[0].auto_merges_total() >= 1);
        cluster.sync_all_nodes("b3_merge_orders", 1).await;

        let rows = exec_coord_sql(
            &cluster.coords[0],
            "SELECT id, label FROM b3_merge_orders ORDER BY id",
        );
        assert_eq!(
            rows.result.records.len(),
            16,
            "all 16 rows must survive split + rebalance + online merge intact"
        );

        let server = crate::server::RedDBServer::new(cluster.runtimes[0].clone());
        let metrics_body =
            String::from_utf8(server.handle_metrics().body.to_vec()).expect("valid UTF-8 metrics");
        assert!(metrics_body.contains("reddb_cluster_auto_merges_total 1\n"));
        assert!(metrics_body.contains("reddb_cluster_protocol_effective_version 4\n"));

        cluster.shutdown().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn block3_e2e_multi_raft_engine_elects_and_commits_over_live_grpc() {
        use crate::cluster::multi_raft_runtime::{MultiRaftRuntimeConfig, MAX_RAFT_BATCH_MESSAGES};
        use reddb_topology::multi_raft::{RaftRole, RangeGroupId};

        let mr_cfg = MultiRaftRuntimeConfig {
            enabled: true,
            tick_interval_ms: 25,
            election_timeout_ms: 150,
            heartbeat_interval_ms: 40,
            proposal_timeout_ms: 3_000,
            max_batch_messages: MAX_RAFT_BATCH_MESSAGES,
        };
        let cluster = boot_three_node_block3_cluster("mr3", 1, mr_cfg).await;

        let create = exec_coord_sql(
            &cluster.coords[0],
            "CREATE TABLE b3_mr_orders (id INT PRIMARY KEY, note TEXT)",
        );
        assert_eq!(create.statement_type, "create");
        cluster.sync_all_nodes("b3_mr_orders", 1).await;

        let gid = RangeGroupId::new("b3_mr_orders", 1);
        let leader_idx = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                for (idx, coord) in cluster.coords.iter().enumerate() {
                    if coord
                        .multi_raft_engine()
                        .and_then(|eng| eng.group_status(&gid))
                        .is_some_and(|st| st.role == RaftRole::Leader)
                    {
                        return idx;
                    }
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        })
        .await
        .expect("3-node Multi-Raft group must elect a leader over live gRPC");

        let status = cluster.coords[leader_idx].multi_raft_status_json();
        assert_eq!(status["ok"], true);
        assert_eq!(status["enabled"], true);

        let follower_idx = (leader_idx + 1) % 3;
        let probe_leader = cluster.coords[leader_idx]
            .multi_raft_propose_probe("b3_mr_orders", 1, "probe-k1", "payload-1")
            .expect("probe commit on leader succeeds");
        assert_eq!(probe_leader["ok"], true);
        assert!(probe_leader["log_index"].as_u64().unwrap_or(0) >= 1);
        assert!(probe_leader["term"].as_u64().unwrap_or(0) >= 1);

        let probe_follower = cluster.coords[follower_idx]
            .multi_raft_propose_probe("b3_mr_orders", 1, "probe-k2", "payload-2")
            .expect("probe forwarded from follower to leader succeeds");
        assert_eq!(probe_follower["ok"], true);
        assert!(
            probe_follower["log_index"].as_u64().unwrap_or(0)
                > probe_leader["log_index"].as_u64().unwrap_or(0)
        );

        let metrics = cluster.coords[leader_idx].multi_raft_metrics_snapshot();
        assert!(metrics.commits_total >= 2);
        assert!(metrics.groups_total >= 1);

        let transfer = cluster.coords[leader_idx]
            .multi_raft_transfer_leader("b3_mr_orders", 1, &cluster.node_ids[follower_idx])
            .expect("leader transfer succeeds");
        assert_eq!(transfer["ok"], true);

        let server = crate::server::RedDBServer::new(cluster.runtimes[leader_idx].clone());
        let metrics_body =
            String::from_utf8(server.handle_metrics().body.to_vec()).expect("valid UTF-8 metrics");
        for name in [
            "reddb_cluster_multi_raft_groups_total",
            "reddb_cluster_multi_raft_leaders_total",
            "reddb_cluster_multi_raft_proposals_total",
            "reddb_cluster_multi_raft_commits_total",
            "reddb_cluster_multi_raft_elections_total",
            "reddb_cluster_multi_raft_batches_sent_total",
            "reddb_cluster_multi_raft_leader_transfers_total",
            "reddb_cluster_multi_raft_splits_committed_total",
        ] {
            assert!(metrics_body.contains(name), "missing metric {name}");
        }

        cluster.shutdown().await;
    }
}
