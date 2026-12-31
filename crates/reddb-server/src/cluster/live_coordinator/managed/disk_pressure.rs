use super::*;
use crate::cluster::hot_mirror_failover::HotMirrorFailoverEvidence;

const DISK_PRESSURE_SHED_COOLDOWN_MS: u64 = 2_000;
const DISK_PRESSURE_SHED_MAX_RANGES_PER_PASS: usize = 32;

const _: () = {
    assert!(DISK_PRESSURE_SHED_COOLDOWN_MS > 0);
    assert!(DISK_PRESSURE_SHED_MAX_RANGES_PER_PASS > 0);
};

#[derive(Debug)]
struct PlannedShed {
    wire_ranges: Vec<WireRangeOwnership>,
    evidence: Vec<HotMirrorFailoverEvidence>,
    deferred_ranges: usize,
}

#[allow(clippy::too_many_arguments)]
fn plan_disk_pressure_shed<FAuto, FWm>(
    catalog: &ShardOwnershipCatalog,
    local_node_id: &str,
    pressured_peers: &BTreeSet<String>,
    draining_peers: &BTreeSet<String>,
    live_peers: &BTreeSet<String>,
    regional_strict_keys: &BTreeSet<(String, u64)>,
    allows_auto_failover: FAuto,
    promotion_watermark: FWm,
) -> PlannedShed
where
    FAuto: Fn(&str, u64) -> bool,
    FWm: Fn(&RangeOwnership, &str) -> Option<(u64, u64)>,
{
    if pressured_peers.is_empty() {
        return PlannedShed {
            wire_ranges: Vec::new(),
            evidence: Vec::new(),
            deferred_ranges: 0,
        };
    }
    let mut owner_load = BTreeMap::<NodeIdentity, usize>::new();
    let mut owned_ranges = Vec::new();
    for range in catalog.entries() {
        let owner_id = node_id_from_identity(range.owner());
        let key = (
            range.collection().as_str().to_owned(),
            range.range_id().value(),
        );
        if pressured_peers.contains(&owner_id) {
            if !regional_strict_keys.contains(&key) {
                owned_ranges.push(range.clone());
            }
        } else {
            *owner_load.entry(range.owner().clone()).or_default() += 1;
        }
    }
    if owned_ranges.is_empty() {
        return PlannedShed {
            wire_ranges: Vec::new(),
            evidence: Vec::new(),
            deferred_ranges: 0,
        };
    }
    let mut scratch = catalog.clone();
    let mut wire_ranges = Vec::with_capacity(
        owned_ranges
            .len()
            .min(DISK_PRESSURE_SHED_MAX_RANGES_PER_PASS),
    );
    let mut evidence = Vec::with_capacity(wire_ranges.capacity());
    let mut deferred_ranges = 0usize;

    for range in owned_ranges {
        if wire_ranges.len() >= DISK_PRESSURE_SHED_MAX_RANGES_PER_PASS {
            deferred_ranges += 1;
            continue;
        }
        let coll_name = range.collection().as_str();
        let rid = range.range_id().value();
        let owner_id = node_id_from_identity(range.owner());
        if !allows_auto_failover(coll_name, rid) {
            tracing::warn!(
                target: "reddb::cluster",
                collection = %coll_name,
                range_id = rid,
                pressured_owner = %owner_id,
                "automatic disk-pressure owner shedding skipped for strict range without auto-failover"
            );
            continue;
        }
        let Some((owner_term, owner_lsn)) = promotion_watermark(&range, &owner_id) else {
            deferred_ranges += 1;
            continue;
        };
        let mut max_term = owner_term.max(1);
        let mut max_lsn = owner_lsn;
        let mut candidates: Vec<(NodeIdentity, u64, u64)> = Vec::new();
        for replica_id in range.hot_mirror_replicas() {
            let rep_name = node_id_from_identity(replica_id);
            if rep_name == owner_id
                || pressured_peers.contains(&rep_name)
                || draining_peers.contains(&rep_name)
            {
                continue;
            }
            let is_alive = rep_name == local_node_id || live_peers.contains(&rep_name);
            if !is_alive {
                continue;
            }
            let Some((term, lsn)) = promotion_watermark(&range, &rep_name) else {
                continue;
            };
            if (term, lsn) > (max_term, max_lsn) {
                max_term = term;
                max_lsn = lsn;
            }
            candidates.push((replica_id.clone(), term, lsn));
        }
        if candidates.is_empty() {
            deferred_ranges += 1;
            continue;
        }
        let watermark = CommitWatermark {
            term: max_term,
            lsn: max_lsn,
        };
        let mut inputs = HotMirrorInputs::new(
            &scratch,
            range.collection().clone(),
            range.range_id(),
            watermark,
        );
        for (cand, term, lsn) in &candidates {
            inputs = inputs.with_catch_up(CatchUpEvidence {
                candidate: cand.clone(),
                applied_term: *term,
                applied_lsn: *lsn,
            });
        }
        let plan = match plan_hot_mirror_failover(&inputs) {
            Ok(plan) => plan,
            Err(err) => {
                tracing::warn!(
                    target: "reddb::cluster",
                    collection = %coll_name,
                    range_id = rid,
                    pressured_owner = %owner_id,
                    error = %err,
                    "disk-pressure owner shedding planning skipped range"
                );
                deferred_ranges += 1;
                continue;
            }
        };
        let Some(chosen) = plan
            .eligible_candidates()
            .iter()
            .min_by_key(|id| (owner_load.get(*id).copied().unwrap_or(0), *id))
        else {
            deferred_ranges += 1;
            continue;
        };
        match execute_hot_mirror_failover(&mut scratch, &plan, chosen) {
            Ok(ev) => {
                let Some(updated) = scratch.range(range.collection(), range.range_id()).cloned()
                else {
                    continue;
                };
                assert!(
                    updated.epoch() > range.epoch(),
                    "invariant: shed range must strictly advance ownership epoch"
                );
                assert!(
                    !pressured_peers.contains(&node_id_from_identity(updated.owner())),
                    "invariant: shed range must transfer ownership to a non-pressured peer"
                );
                wire_ranges.push(WireRangeOwnership::from_range(&updated));
                *owner_load.entry(chosen.clone()).or_default() += 1;
                evidence.push(ev);
            }
            Err(err) => {
                tracing::warn!(
                    target: "reddb::cluster",
                    collection = %coll_name,
                    range_id = rid,
                    pressured_owner = %owner_id,
                    error = %err,
                    "disk-pressure owner shedding transition failed"
                );
                deferred_ranges += 1;
            }
        }
    }

    PlannedShed {
        wire_ranges,
        evidence,
        deferred_ranges,
    }
}

impl LiveClusterCoordinator {
    /// Picks initial owner candidates for a new collection, excluding disk-pressured peers
    /// whenever at least one healthy non-draining data peer exists.
    pub(crate) fn select_initial_owner_peers(
        data_peers: &[ClusterPeerInfo],
        disk_pressured: &BTreeSet<String>,
    ) -> Vec<ClusterPeerInfo> {
        assert!(
            !data_peers.is_empty(),
            "invariant: data_peers must be non-empty before selecting initial owners"
        );
        let healthy: Vec<ClusterPeerInfo> = data_peers
            .iter()
            .filter(|peer| !disk_pressured.contains(&peer.node_id))
            .cloned()
            .collect();
        if healthy.is_empty() {
            data_peers.to_vec()
        } else {
            healthy
        }
    }

    /// Orders mirror candidates for a new range with healthy peers ahead of disk-pressured
    /// peers so RF is still satisfied on small clusters while larger clusters avoid pressured
    /// peers for mirror slots too.
    pub(crate) fn ordered_mirror_candidates<'a>(
        data_peers: &'a [ClusterPeerInfo],
        owner_id: &str,
        disk_pressured: &BTreeSet<String>,
    ) -> Vec<&'a str> {
        let member_count = data_peers.len();
        let owner_pos = data_peers
            .iter()
            .position(|peer| peer.node_id == owner_id)
            .unwrap_or(0);
        let mut healthy = Vec::with_capacity(member_count);
        let mut pressured = Vec::new();
        for offset in 1..member_count {
            let peer_id = data_peers[(owner_pos + offset) % member_count]
                .node_id
                .as_str();
            if peer_id == owner_id {
                continue;
            }
            if disk_pressured.contains(peer_id) {
                pressured.push(peer_id);
            } else {
                healthy.push(peer_id);
            }
        }
        healthy.extend(pressured);
        healthy
    }

    /// Automatically sheds range ownership off disk-pressured members onto caught-up, healthy
    /// hot mirrors via `ClusterCatalogEvent::FailoverRanges` without requiring the disk-full
    /// node to write to its own disk.
    pub(crate) async fn shed_disk_pressured_owners(
        self: &Arc<Self>,
        live: &BTreeSet<String>,
    ) -> usize {
        self.shed_disk_pressured_owners_with(live, |range, node_id| {
            self.promotion_watermark(range, node_id)
        })
        .await
    }

    async fn shed_disk_pressured_owners_with<FWm>(
        self: &Arc<Self>,
        live: &BTreeSet<String>,
        promotion_watermark: FWm,
    ) -> usize
    where
        FWm: Fn(&RangeOwnership, &str) -> Option<(u64, u64)>,
    {
        if !self.supervisor.is_control_leader()
            || !self.supervisor.has_valid_cluster_lease()
            || self.supervisor.is_stopped()
        {
            return 0;
        }
        let pressured = self.disk_pressured_peers();
        if pressured.is_empty() {
            return 0;
        }
        let now_ms = u64::try_from(self.booted_at.elapsed().as_millis()).unwrap_or(u64::MAX);
        if now_ms < self.managed.next_shed.load(Ordering::Relaxed) {
            return 0;
        }
        let Ok(_pass) = self.rebalance_pass.try_lock() else {
            return 0;
        };
        self.sync_from_supervisor_log();
        let catalog_snapshot = self.catalog.read().clone();
        let draining = self.draining_peers.read().clone();
        let regional_keys: BTreeSet<(String, u64)> =
            self.regional_strict_ranges.read().keys().cloned().collect();
        let mut planned = plan_disk_pressure_shed(
            &catalog_snapshot,
            &self.config.node_id,
            &pressured,
            &draining,
            live,
            &regional_keys,
            |coll, rid| self.strict_writes.allows_auto_failover(coll, rid),
            promotion_watermark,
        );
        if planned.wire_ranges.is_empty() {
            return 0;
        }
        let event = ClusterCatalogEvent::FailoverRanges {
            ranges: planned.wire_ranges,
        };
        let Ok(payload) = serde_json::to_vec(&event) else {
            return 0;
        };
        let reply = self
            .supervisor
            .propose_to_leader(DurableControlPlaneKind::OwnershipTransition, payload)
            .await;
        if matches!(reply, Ok(ref r) if r.committed) {
            self.sync_from_supervisor_log();
            if self.supervisor.is_control_leader() {
                let _ = self.supervisor.broadcast_heartbeat_once().await;
            }
            {
                let catalog = self.catalog.read();
                planned.evidence.retain(|entry| entry.is_current(&catalog));
            }
            let promoted_count = planned.evidence.len();
            for entry in planned.evidence {
                tracing::info!(
                    target: "reddb::cluster",
                    collection = %entry.range.collection,
                    range_id = entry.range.range_id.value(),
                    previous_owner = %entry.previous_owner,
                    promoted_owner = %entry.promoted_owner,
                    old_epoch = entry.epoch.previous.value(),
                    new_epoch = entry.epoch.new.value(),
                    batched_ranges = promoted_count,
                    "automatic disk-pressure range owner shedding committed"
                );
            }
            if promoted_count == 0 || planned.deferred_ranges > 0 {
                self.managed.next_shed.store(
                    now_ms.saturating_add(DISK_PRESSURE_SHED_COOLDOWN_MS),
                    Ordering::Relaxed,
                );
            }
            promoted_count
        } else {
            tracing::warn!(
                target: "reddb::cluster",
                ?reply,
                "automatic disk-pressure owner shedding proposal deferred"
            );
            self.managed.next_shed.store(
                now_ms.saturating_add(DISK_PRESSURE_SHED_COOLDOWN_MS),
                Ordering::Relaxed,
            );
            0
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::replication::supervisor::SupervisorMode;
    use crate::replication::FailoverProfile;
    use reddb_grpc_proto::supervisor::SupervisorStatusReply;

    const MIB: u64 = 1 << 20;

    fn full_disk_reply(node_id: &str) -> SupervisorStatusReply {
        SupervisorStatusReply {
            node_id: node_id.to_owned(),
            profile: "data".to_owned(),
            ready_to_route: Some(false),
            volume_total_bytes: Some(20 * MIB),
            volume_available_bytes: Some(1_024 * 1024),
            ..Default::default()
        }
    }

    fn healthy_disk_reply(node_id: &str) -> SupervisorStatusReply {
        SupervisorStatusReply {
            node_id: node_id.to_owned(),
            profile: "data".to_owned(),
            ready_to_route: Some(true),
            volume_total_bytes: Some(20 * MIB),
            volume_available_bytes: Some(15 * MIB),
            ..Default::default()
        }
    }

    async fn three_node_leader_coord() -> (tempfile::TempDir, Arc<LiveClusterCoordinator>) {
        let dir = tempfile::tempdir().expect("tempdir");
        let runtime = RedDBRuntime::with_options(crate::RedDBOptions::persistent(
            dir.path().join("leader.rdb"),
        ))
        .expect("persistent runtime");
        let peers = vec![
            ClusterPeerInfo::data("n1", "http://127.0.0.1:59001", "http://127.0.0.1:8901", ""),
            ClusterPeerInfo::data("n2", "http://127.0.0.1:59002", "http://127.0.0.1:8902", ""),
            ClusterPeerInfo::data("n3", "http://127.0.0.1:59003", "http://127.0.0.1:8903", ""),
        ];
        // Single-voter supervisor so leader election and local control-plane proposals commit
        // deterministically without external network I/O, while all 3 peers are admitted in the
        // cluster topology.
        let sup_cfg = SupervisorConfig::from_failover_profile(
            "n1",
            "http://127.0.0.1:59001",
            vec![peers[0].to_supervisor_peer()],
            FailoverProfile::AGGRESSIVE,
        )
        .with_mode(SupervisorMode::ShardedCluster);
        let sup = SupervisorNode::new_data(runtime.clone(), sup_cfg);
        let cfg = ClusterConfig::new(
            "disk-pressure-test",
            "n1",
            "http://127.0.0.1:59001",
            "http://127.0.0.1:8901",
            "",
            peers,
        )
        .with_replication_factor(3)
        .with_ranges_per_collection(3);
        let coord = LiveClusterCoordinator::new(cfg, sup);
        {
            let mut map = coord.peers.write();
            for peer in &coord.config.peers {
                map.entry(peer.node_id.clone())
                    .or_insert_with(|| peer.clone());
            }
        }
        assert!(
            coord.runtime.set(runtime).is_ok(),
            "invariant: runtime unset"
        );
        let _ = coord.supervisor.run_election_round().await;
        assert!(coord.supervisor.is_control_leader());
        assert!(coord.supervisor.has_valid_cluster_lease());
        (dir, coord)
    }

    fn establish_three_ranges(coord: &LiveClusterCoordinator, collection: &str) {
        let coll_id = CollectionId::new(collection).expect("valid collection");
        let spans = [(0u16, 5461u16), (5461, 10922), (10922, 16384)];
        let layouts = [
            ("n1", ["n2", "n3"]),
            ("n2", ["n3", "n1"]),
            ("n3", ["n1", "n2"]),
        ];
        let mut catalog = coord.catalog.write();
        for (idx, ((lo, hi), (owner, mirrors))) in spans.into_iter().zip(layouts).enumerate() {
            let bounds = RangeBounds::new(
                RangeBound::key(lo.to_be_bytes()),
                RangeBound::key(hi.to_be_bytes()),
            )
            .expect("valid range bounds");
            let range = RangeOwnership::establish(
                coll_id.clone(),
                RangeId::new(u64::try_from(idx + 1).expect("invariant: range index fits u64")),
                ShardKeyMode::Hash,
                bounds,
                node_identity_for_id(owner),
                mirrors.map(node_identity_for_id),
                PlacementMetadata::with_replication_factor(3),
            );
            catalog.apply_update(range).expect("apply initial range");
        }
    }

    #[tokio::test]
    async fn new_collection_excludes_disk_pressured_peer_from_owners_while_keeping_rf3() {
        let (_dir, coord) = three_node_leader_coord().await;
        coord.record_peer_observation_for_test("n3", Instant::now(), Some(full_disk_reply("n3")));

        coord
            .ensure_collection_placed("orders", "id")
            .await
            .expect("CREATE TABLE placement must succeed with 2 healthy nodes");

        let coll = CollectionId::new("orders").expect("valid collection");
        let catalog = coord.catalog.read();
        let ranges: Vec<&RangeOwnership> = catalog.ranges_for(&coll).collect();
        assert_eq!(ranges.len(), 3);
        for range in &ranges {
            let owner = node_id_from_identity(range.owner());
            assert_ne!(
                owner, "n3",
                "disk-pressured peer must not own initial ranges when healthy peers exist"
            );
            assert_eq!(range.placement().replication_factor(), 3);
            assert_eq!(range.hot_mirror_replicas().len(), 2);
        }
    }

    #[test]
    fn initial_owner_selection_falls_back_when_all_peers_are_pressured() {
        let peers = vec![
            ClusterPeerInfo::data("n1", "http://n1:55055", "", ""),
            ClusterPeerInfo::data("n2", "http://n2:55055", "", ""),
            ClusterPeerInfo::data("n3", "http://n3:55055", "", ""),
        ];
        let all_pressured = BTreeSet::from(["n1".to_owned(), "n2".to_owned(), "n3".to_owned()]);
        let selected = LiveClusterCoordinator::select_initial_owner_peers(&peers, &all_pressured);
        assert_eq!(selected.len(), 3);

        let one_pressured = BTreeSet::from(["n3".to_owned()]);
        let ordered =
            LiveClusterCoordinator::ordered_mirror_candidates(&peers, "n1", &one_pressured);
        assert_eq!(ordered, vec!["n2", "n3"]);
    }

    #[test]
    fn plan_disk_pressure_shed_enforces_watermarks_auto_failover_and_load_balance() {
        let mut catalog = ShardOwnershipCatalog::new();
        let coll = CollectionId::new("events").expect("collection");
        let spans = [(0u16, 5461u16), (5461, 10922), (10922, 16384)];
        // Range 1 owned by n1 (healthy); Range 2 and Range 3 owned by n3 (disk-full).
        let specs = [
            (1u64, spans[0], "n1", ["n2", "n3"]),
            (2u64, spans[1], "n3", ["n1", "n2"]),
            (3u64, spans[2], "n3", ["n1", "n2"]),
        ];
        for (rid, (lo, hi), owner, mirrors) in specs {
            let range = RangeOwnership::establish(
                coll.clone(),
                RangeId::new(rid),
                ShardKeyMode::Hash,
                RangeBounds::new(
                    RangeBound::key(lo.to_be_bytes()),
                    RangeBound::key(hi.to_be_bytes()),
                )
                .expect("bounds"),
                node_identity_for_id(owner),
                mirrors.map(node_identity_for_id),
                PlacementMetadata::with_replication_factor(3),
            );
            catalog.apply_update(range).expect("apply");
        }

        let pressured = BTreeSet::from(["n3".to_owned()]);
        let draining = BTreeSet::new();
        let live = BTreeSet::from(["n1".to_owned(), "n2".to_owned(), "n3".to_owned()]);
        let regional = BTreeSet::new();

        // Range 2: n2 caught up to n3 (1, 10), n1 lagging (1, 9) -> must pick n2!
        // Range 3: strict range with auto_failover=false -> must skip!
        let planned = plan_disk_pressure_shed(
            &catalog,
            "n1",
            &pressured,
            &draining,
            &live,
            &regional,
            |_c, rid| rid != 3,
            |range, node| match (range.range_id().value(), node) {
                (2, "n3") => Some((1, 10)),
                (2, "n2") => Some((1, 10)),
                (2, "n1") => Some((1, 9)),
                _ => Some((1, 0)),
            },
        );
        assert_eq!(planned.wire_ranges.len(), 1);
        assert_eq!(planned.wire_ranges[0].range_id, 2);
        assert_eq!(planned.wire_ranges[0].owner_id, "n2");
        assert_eq!(planned.wire_ranges[0].hot_mirror_replicas, vec!["n1"]);
        assert_eq!(planned.wire_ranges[0].ownership_epoch, 2);

        // If ALL healthy mirrors lag behind n3, shedding must defer (zero RPO).
        let deferred = plan_disk_pressure_shed(
            &catalog,
            "n1",
            &pressured,
            &draining,
            &live,
            &regional,
            |_, _| true,
            |range, node| match (range.range_id().value(), node) {
                (2, "n3") | (3, "n3") => Some((1, 20)),
                _ => Some((1, 19)),
            },
        );
        assert!(deferred.wire_ranges.is_empty());
        assert_eq!(deferred.deferred_ranges, 2);
    }

    #[tokio::test]
    async fn shed_disk_pressured_owners_moves_owned_range_to_healthy_hot_mirror() {
        let (_dir, coord) = three_node_leader_coord().await;
        establish_three_ranges(&coord, "orders");
        coord.record_peer_observation_for_test("n3", Instant::now(), Some(full_disk_reply("n3")));
        let live = BTreeSet::from(["n1".to_owned(), "n2".to_owned(), "n3".to_owned()]);

        // Without remote owner watermark (default promotion_watermark), live owner shedding
        // safely defers rather than guessing owner LSN.
        assert_eq!(coord.shed_disk_pressured_owners(&live).await, 0);

        // Once heartbeats report matching watermarks across owner + healthy mirrors, shedding
        // commits FailoverRanges through the supervisor log and moves range 3 off n3.
        let shed = coord
            .shed_disk_pressured_owners_with(&live, |_range, _node| Some((1, 42)))
            .await;
        assert_eq!(shed, 1);

        let coll = CollectionId::new("orders").expect("valid collection");
        let range3 = coord
            .catalog
            .read()
            .range(&coll, RangeId::new(3))
            .cloned()
            .expect("range 3 exists");
        let new_owner = node_id_from_identity(range3.owner());
        assert!(
            new_owner == "n1" || new_owner == "n2",
            "range 3 must move to healthy mirror, got {new_owner}"
        );
        assert_eq!(range3.epoch().value(), 2);
        assert!(
            !range3
                .hot_mirror_replicas()
                .contains(&node_identity_for_id("n3")),
            "disk-pressured previous owner is dropped from hot mirrors until disk recovers"
        );
    }

    #[tokio::test]
    async fn rebalance_and_reconcile_return_skip_disk_pressured_peer_until_recovery() {
        let (_dir, coord) = three_node_leader_coord().await;
        let coll = CollectionId::new("orders").expect("valid collection");
        let spans = [(0u16, 5461u16), (5461, 10922), (10922, 16384)];
        // All 3 ranges are on healthy nodes (n1 owns 2, n2 owns 1, n3 owns 0).
        let layouts = [
            ("n1", ["n2", "n3"]),
            ("n2", ["n1", "n3"]),
            ("n1", ["n2", "n3"]),
        ];
        {
            let mut catalog = coord.catalog.write();
            for (idx, ((lo, hi), (owner, mirrors))) in spans.into_iter().zip(layouts).enumerate() {
                let range = RangeOwnership::establish(
                    coll.clone(),
                    RangeId::new(u64::try_from(idx + 1).expect("invariant: range index fits u64")),
                    ShardKeyMode::Hash,
                    RangeBounds::new(
                        RangeBound::key(lo.to_be_bytes()),
                        RangeBound::key(hi.to_be_bytes()),
                    )
                    .expect("bounds"),
                    node_identity_for_id(owner),
                    mirrors.map(node_identity_for_id),
                    PlacementMetadata::with_replication_factor(3),
                );
                catalog.apply_update(range).expect("apply range");
            }
        }

        // With n3 disk-pressured, rebalance must NOT attempt to move range 3 back to n3!
        coord.record_peer_observation_for_test("n3", Instant::now(), Some(full_disk_reply("n3")));
        let moved = coord
            .rebalance_cluster_online(None)
            .await
            .expect("rebalance with disk-pressured peer excluded succeeds as no-op");
        assert!(moved.is_empty());
        assert_eq!(
            coord
                .catalog
                .read()
                .ranges_for(&coll)
                .filter(|r| node_id_from_identity(r.owner()) == "n3")
                .count(),
            0
        );

        // Verify next_rebalance_move with pressured peers filtered out returns None, while once
        // n3 recovers (ready_to_route = true), n3 becomes eligible as a rebalance target again!
        let all_peers = vec!["n1".to_owned(), "n2".to_owned(), "n3".to_owned()];
        let pressured_now = coord.disk_pressured_peers();
        let active_while_full: Vec<String> = all_peers
            .iter()
            .filter(|id| !pressured_now.contains(*id))
            .cloned()
            .collect();
        assert_eq!(
            next_rebalance_move(&coord.catalog.read(), &coll, &active_while_full),
            None
        );

        coord.record_peer_observation_for_test(
            "n3",
            Instant::now(),
            Some(healthy_disk_reply("n3")),
        );
        let pressured_after = coord.disk_pressured_peers();
        assert!(pressured_after.is_empty());
        let active_after_recovery: Vec<String> = all_peers
            .iter()
            .filter(|id| !pressured_after.contains(*id))
            .cloned()
            .collect();
        assert_eq!(
            next_rebalance_move(&coord.catalog.read(), &coll, &active_after_recovery),
            Some((3, "n3".to_owned()))
        );
    }
}
