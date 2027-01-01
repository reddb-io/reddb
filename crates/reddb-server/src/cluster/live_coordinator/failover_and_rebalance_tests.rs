use super::tests::{mirror_batch, mirror_row, two_mirrored_ranges};
use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn http_join_distinguishes_committed_membership_from_rebalance_start() {
    use crate::replication::supervisor::{SupervisorConfig, SupervisorMode};
    for (attached, expected) in [(false, "not_started"), (true, "scheduled")] {
        let dir = tempfile::tempdir().unwrap();
        let runtime = RedDBRuntime::with_options(crate::RedDBOptions::persistent(
            dir.path().join("join.rdb"),
        ))
        .unwrap();
        let local = ClusterPeerInfo::data("a", "a:5001", "", "");
        let config = SupervisorConfig::from_failover_profile(
            "a",
            "a:5001",
            vec![local.to_supervisor_peer()],
            crate::replication::FailoverProfile::AGGRESSIVE,
        )
        .with_mode(SupervisorMode::ShardedCluster);
        let sup = SupervisorNode::new_data(runtime, config);
        let cfg = ClusterConfig::new("test", "a", "a:5001", "", "", vec![local]);
        let coord = LiveClusterCoordinator::new(cfg, sup);
        if attached {
            coord
                .tokio_handle
                .set(tokio::runtime::Handle::current())
                .unwrap();
        }
        let _ = coord.supervisor.run_election_round().await;
        assert!(coord.supervisor.is_control_leader());
        let invalid = ClusterPeerInfo::data("b", "", "", "");
        assert!(coord.join_member_for_http(invalid, true).is_err());
        assert!(coord.peer_info("b").is_none());
        let worker = ClusterPeerInfo::data("b", "127.0.0.1:0", "", "");
        assert_eq!(coord.join_member_for_http(worker, true).unwrap(), expected);
        assert!(coord.peer_info("b").is_some());
    }
}

#[tokio::test]
async fn overlapping_join_rebalances_wait_and_refresh_membership_before_planning() {
    let (peer, _, _) = two_mirrored_ranges(RedDBRuntime::in_memory().unwrap());
    let first = peer.rebalance_pass.lock().await;
    let queued = peer.rebalance_cluster_online(None);
    tokio::pin!(queued);
    tokio::select! {
        biased;
        result = &mut queued => panic!("concurrent join planned a second copy: {result:?}"),
        _ = tokio::task::yield_now() => {}
    }
    peer.peers.write().retain(|id, _| id == "node-1");
    drop(first);
    assert!(queued.await.unwrap().is_empty());
    assert_eq!(peer.catalog_snapshot().range_count(), 2);
}

#[tokio::test]
async fn managed_leader_waits_for_missing_data_peer_before_quiet_checkpoint() {
    use crate::replication::supervisor::{SupervisorConfig, SupervisorMode};
    let dir = tempfile::tempdir().unwrap();
    let runtime = RedDBRuntime::with_options(crate::RedDBOptions::persistent(
        dir.path().join("checkpoint.rdb"),
    ))
    .unwrap();
    let local = ClusterPeerInfo::data("a", "a:5001", "", "");
    let worker = ClusterPeerInfo::data("b", "b:5001", "", "");
    let config = SupervisorConfig::from_failover_profile(
        "a",
        "a:5001",
        vec![local.to_supervisor_peer()],
        crate::replication::FailoverProfile::AGGRESSIVE,
    )
    .with_mode(SupervisorMode::ShardedCluster);
    let sup = SupervisorNode::new_data_with_inventory(runtime, config, Some("test".into()));
    let cfg = ClusterConfig::new("test", "a", "a:5001", "", "", vec![local, worker.clone()]);
    let coord = LiveClusterCoordinator::new(cfg, sup);
    let _ = coord.supervisor.run_election_round().await;
    assert!(coord.supervisor.is_control_leader());
    assert!(!coord.checkpoint_recovery_pending());
    assert!(coord.checkpoint_quiet_period().is_some());
    coord.peers.write().insert(worker.node_id.clone(), worker);
    assert!(coord.checkpoint_recovery_pending());
    assert_eq!(coord.checkpoint_quiet_period(), None);
    coord
        .peers
        .write()
        .insert("b".into(), ClusterPeerInfo::witness("b", "b:5001"));
    assert!(!coord.checkpoint_recovery_pending());
    assert!(coord.checkpoint_quiet_period().is_some());
}

#[test]
fn rebalance_spreads_remainders_only_when_it_improves_global_load() {
    let peers = ["n1", "n2", "n3"].map(str::to_string);
    let mut catalog = ShardOwnershipCatalog::new();
    let orders = CollectionId::new("orders").expect("orders");
    for name in ["orders", "events", "metrics"] {
        let collection = CollectionId::new(name).expect("collection");
        for (idx, owner) in ["n1", "n2", "n3", "n1"].iter().enumerate() {
            let lower = idx as u16 * 4096;
            let mirror = ["n2", "n3", "n1", "n3"][idx];
            let range = RangeOwnership::establish(
                collection.clone(),
                RangeId::new(idx as u64 + 1),
                ShardKeyMode::Hash,
                RangeBounds::new(
                    RangeBound::key(lower.to_be_bytes()),
                    RangeBound::key((lower + 4096).to_be_bytes()),
                )
                .expect("range bounds"),
                node_identity_for_id(owner),
                [node_identity_for_id(mirror)],
                PlacementMetadata::with_replication_factor(2),
            );
            catalog.apply_update(range).expect("place range");
        }
        if name == "orders" {
            assert_eq!(next_rebalance_move(&catalog, &orders, &peers), None);
        }
    }
    for (name, id, target) in [("orders", 1, "n2"), ("events", 4, "n3")] {
        let collection = CollectionId::new(name).expect("collection");
        assert_eq!(
            next_rebalance_move(&catalog, &collection, &peers),
            Some((id, target.to_string()))
        );
        let old = catalog
            .range(&collection, RangeId::new(id))
            .expect("source");
        let moved = old.transfer_to(node_identity_for_id(target), [old.owner().clone()]);
        catalog.apply_update(moved).expect("transfer range");
    }
    let metrics = CollectionId::new("metrics").expect("metrics");
    assert_eq!(next_rebalance_move(&catalog, &metrics, &peers), None);
}

#[test]
fn rebalance_target_proven_caught_up_requires_backfill_on_quorum_lag_and_fresh_splits() {
    assert!(!rebalance_target_proven_caught_up(false, 30, 30));
    assert!(!rebalance_target_proven_caught_up(true, 0, 0));
    assert!(!rebalance_target_proven_caught_up(true, 30, 27));
    assert!(rebalance_target_proven_caught_up(true, 30, 30));
    assert!(rebalance_target_proven_caught_up(true, 30, 31));
}

#[test]
fn catalog_replay_evicts_only_ranges_still_unowned_at_commit() {
    let rt = RedDBRuntime::in_memory().unwrap();
    rt.exec(r#"CREATE TABLE "kv" (id INT PRIMARY KEY)"#);
    rt.exec(r#"INSERT INTO "kv" (id) VALUES (2),(3),(6),(12)"#);
    let (peer, lower, upper) = two_mirrored_ranges(rt.clone());
    assert!(peer.runtime.set(rt.clone()).is_ok());
    let image = |range: &RangeOwnership| {
        let wire = WireRangeOwnership::from_range(range);
        let mut rows: Vec<_> = peer
            .snapshot_rows(&rt.db().store(), &wire, 1)
            .unwrap()
            .into_iter()
            .map(|row| (row.entity_id, row.entity_bytes.unwrap()))
            .collect();
        rows.sort_unstable_by_key(|row| row.0);
        rows
    };
    let before_lower = image(&lower);
    let before_upper = image(&upper);
    assert_eq!((before_lower.len(), before_upper.len()), (2, 2));
    let local = peer.local_identity.clone();
    let other = node_identity_for_id("node-3");
    let removed = lower.update_replicas([other.clone()]);
    let rejoined = removed.update_replicas([local.clone(), other.clone()]);
    let promoted = rejoined.transfer_to(local, [lower.owner().clone(), other.clone()]);
    let departed = promoted.transfer_to(lower.owner().clone(), [other]);
    let entry = |index, range: &RangeOwnership| reddb_file::DurableControlPlaneEntry {
        index,
        term: 1,
        kind: DurableControlPlaneKind::OwnershipTransition,
        payload: serde_json::to_vec(&ClusterCatalogEvent::UpdateRange {
            range: WireRangeOwnership::from_range(range),
        })
        .unwrap(),
    };
    let entries = [
        entry(1, &removed),
        entry(2, &rejoined),
        entry(3, &promoted),
        entry(4, &departed),
    ];
    let current = || {
        peer.catalog
            .read()
            .range(lower.collection(), lower.range_id())
            .map(WireRangeOwnership::from_range)
    };
    peer.apply_committed_entries(3, &entries);
    assert_eq!(current(), Some(WireRangeOwnership::from_range(&promoted)));
    assert_eq!(image(&lower), before_lower);
    assert_eq!(image(&upper), before_upper);
    assert_eq!(peer.evicted_range_rows_total(), 0);
    peer.apply_committed_entries(4, &entries);
    assert_eq!(current(), Some(WireRangeOwnership::from_range(&departed)));
    assert!(image(&lower).is_empty());
    assert_eq!(image(&upper), before_upper);
    assert_eq!(peer.evicted_range_rows_total(), before_lower.len() as u64);
}

#[test]
fn replaying_a_departure_and_its_replacement_evicts_only_the_displaced_rows() {
    let rt = RedDBRuntime::in_memory().unwrap();
    rt.exec(r#"CREATE TABLE "kv" (id INT PRIMARY KEY)"#);
    rt.exec(r#"INSERT INTO "kv" (id) VALUES (2),(3),(6),(12)"#);
    let (peer, lower, upper) = two_mirrored_ranges(rt.clone());
    assert!(peer.runtime.set(rt.clone()).is_ok());
    let local_owner = lower.transfer_to(
        peer.local_identity.clone(),
        [lower.owner().clone(), node_identity_for_id("node-3")],
    );
    peer.apply_catalog_event(ClusterCatalogEvent::UpdateRange {
        range: WireRangeOwnership::from_range(&local_owner),
    });
    let departed = local_owner.transfer_to(lower.owner().clone(), [node_identity_for_id("node-3")]);
    let full = departed.update_replicas([
        node_identity_for_id("node-3"),
        node_identity_for_id("node-4"),
    ]);
    let mut pending = Evictions::new();
    peer.apply_catalog_change(
        ClusterCatalogEvent::FailoverRanges {
            ranges: vec![WireRangeOwnership::from_range(&departed)],
        },
        &mut pending,
    );
    peer.apply_catalog_change(
        ClusterCatalogEvent::UpdateRange {
            range: WireRangeOwnership::from_range(&full),
        },
        &mut pending,
    );
    peer.schedule_evictions(pending);
    let rows = |range| {
        peer.snapshot_rows(&rt.db().store(), &WireRangeOwnership::from_range(range), 1)
            .unwrap()
            .len()
    };
    assert_eq!(rows(&lower), 0);
    assert_eq!(rows(&upper), 2);
    assert_eq!(peer.evicted_range_rows_total(), 2);
}

#[test]
fn delayed_eviction_preserves_staged_snapshot_before_admission_and_after_restart() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("staged.rdb");
    for restart in [false, true] {
        let rt = RedDBRuntime::with_options(crate::RedDBOptions::persistent(&path)).unwrap();
        if !restart {
            rt.exec(r#"CREATE TABLE "kv" (id INT PRIMARY KEY)"#);
        }
        let (peer, lower, _) = two_mirrored_ranges(rt.clone());
        assert!(peer.runtime.set(rt.clone()).is_ok());
        let prior = lower.transfer_to(peer.local_identity.clone(), [lower.owner().clone()]);
        peer.apply_catalog_event(ClusterCatalogEvent::FailoverRanges {
            ranges: vec![WireRangeOwnership::from_range(&prior)],
        });
        let vacant = prior.transfer_to(lower.owner().clone(), []);
        let wire = WireRangeOwnership::from_range(&vacant);
        let mut delayed = Evictions::new();
        peer.apply_catalog_change(
            ClusterCatalogEvent::FailoverRanges {
                ranges: vec![wire.clone()],
            },
            &mut delayed,
        );
        assert_eq!(delayed.len(), 1);
        let epoch = wire.ownership_epoch;
        if !restart {
            let mut rows = Vec::new();
            for id in 1..=1024 {
                let key = value_to_shard_key_bytes(&Value::Integer(id));
                if hash_shard_key_to_slot(&key).value() < wire.slot_end {
                    let mut row = mirror_row(id as u64, epoch);
                    row.lsn = rows.len() as u64 + 1;
                    rows.push(row);
                    if rows.len() == 19 {
                        break;
                    }
                }
            }
            assert_eq!(rows.len(), 19);
            let ack = peer.handle_replicate_range_batch(ClusterRangeBatchRequest {
                owner_id: wire.owner_id.clone(),
                is_range_snapshot: true,
                reset_range_before_apply: true,
                snapshot_final: true,
                snapshot_watermark_lsn: 21,
                ..mirror_batch(&rows, epoch)
            });
            assert!(ack.accepted, "{}", ack.error);
        }
        let count = || {
            peer.snapshot_rows(&rt.db().store(), &wire, epoch)
                .unwrap()
                .len()
        };
        assert_eq!(count(), 19);
        peer.schedule_evictions(delayed);
        assert_eq!(count(), 19);
        assert_eq!(peer.evicted_range_rows_total(), 0);
        assert!(peer.promotion_watermark(&vacant, "node-1").is_none());
        if restart {
            let joined = vacant.update_replicas([peer.local_identity.clone()]);
            let replaced = joined.update_replicas([
                node_identity_for_id("node-3"),
                node_identity_for_id("node-4"),
            ]);
            for range in [joined, replaced] {
                peer.apply_catalog_event(ClusterCatalogEvent::UpdateRange {
                    range: WireRangeOwnership::from_range(&range),
                });
            }
            assert_eq!(count(), 0, "a subsequent replacement can reclaim the rows");
            assert_eq!(peer.evicted_range_rows_total(), 19);
        }
    }
}

#[test]
fn repair_cursor_wraps_when_filling_a_vacancy_reorders_ranges() {
    let (_, lower, upper) = two_mirrored_ranges(RedDBRuntime::in_memory().unwrap());
    let live = BTreeSet::from(["node-1".into(), "node-2".into(), "node-3".into()]);
    let order = |upper, cursor| {
        repair_order(vec![lower.clone(), upper], &live, cursor)
            .map(|(index, range)| (index, range.range_id().value()))
            .collect::<Vec<_>>()
    };
    let vacant = upper.update_replicas([node_identity_for_id("node-1")]);
    assert_eq!(order(vacant, 0), [(0, 1), (1, 0)]);
    assert_eq!(order(upper.clone(), 1), [(1, 1), (0, 0)]);
    assert_eq!(order(upper, 3), [(0, 0), (1, 1)]);
}

#[test]
fn repair_counts_live_destinations_before_catalog_vacancies() {
    let (_, range, _) = two_mirrored_ranges(RedDBRuntime::in_memory().unwrap());
    let live = BTreeSet::from(["node-1".to_owned(), "node-2".to_owned()]);
    let lost = range.update_replicas([node_identity_for_id("node-3")]);
    let vacant = range.update_replicas([node_identity_for_id("node-1")]);
    assert!(repair_priority(&lost, &live) < repair_priority(&vacant, &live));
    let mut restored = live;
    restored.insert("node-3".to_owned());
    assert!(repair_priority(&vacant, &restored) < repair_priority(&range, &restored));
}

#[test]
fn only_the_owner_probes_required_mirrors_during_recovery() {
    let (coord, range, _) = two_mirrored_ranges(RedDBRuntime::in_memory().unwrap());
    let mirror = node_identity_for_id("node-3");
    let peers = |r: &RangeOwnership, policy| {
        coord.degraded_write_peers(r.collection(), r.range_id(), r.epoch(), policy)
    };
    let apply = |r: &RangeOwnership| {
        coord.apply_catalog_event(ClusterCatalogEvent::UpdateRange {
            range: WireRangeOwnership::from_range(r),
        });
    };
    let remote = range.update_replicas(vec![mirror.clone()]);
    apply(&remote);
    assert!(peers(&remote, CommitPolicy::Quorum).is_empty());
    let local = remote.transfer_to(coord.local_identity.clone(), [mirror.clone()]);
    apply(&local);
    assert_eq!(peers(&local, CommitPolicy::Quorum), [mirror.clone()]);
    assert!(peers(&local, CommitPolicy::Local).is_empty());
    assert!(peers(&remote, CommitPolicy::Quorum).is_empty());
    let restored = local.update_replicas([mirror, node_identity_for_id("node-2")]);
    apply(&restored);
    assert!(peers(&restored, CommitPolicy::Quorum).is_empty());
}

#[tokio::test]
async fn delayed_owner_proposal_cannot_override_a_committed_mirror_change() {
    let (peer, lower, _) = two_mirrored_ranges(RedDBRuntime::in_memory().unwrap());
    let transfer = lower.transfer_to(
        node_identity_for_id("node-3"),
        [peer.local_identity.clone()],
    );
    let payload = serde_json::to_vec(&ClusterCatalogEvent::UpdateRange {
        range: WireRangeOwnership::from_range(&transfer),
    })
    .unwrap();
    let newer = lower.update_replicas(lower.hot_mirror_replicas().to_vec());
    peer.apply_catalog_event(ClusterCatalogEvent::UpdateRange {
        range: WireRangeOwnership::from_range(&newer),
    });
    assert!(peer.guard_placement_proposal(&payload).await.is_err());
}

#[tokio::test]
async fn ownership_proposal_cannot_publish_an_active_backfill_target() {
    let (peer, lower, upper) = two_mirrored_ranges(RedDBRuntime::in_memory().unwrap());
    let transfer = |range: &RangeOwnership| {
        let next = range.transfer_to(
            node_identity_for_id("node-3"),
            [peer.local_identity.clone()],
        );
        serde_json::to_vec(&ClusterCatalogEvent::UpdateRange {
            range: WireRangeOwnership::from_range(&next),
        })
        .unwrap()
    };
    let key = ("node-3".to_string(), "kv".to_string(), 0);
    peer.active_backfills.lock().insert(key.clone());
    let payload = transfer(&lower);
    assert!(peer.guard_placement_proposal(&payload).await.is_err());
    assert!(peer
        .guard_placement_proposal(&transfer(&upper))
        .await
        .is_ok());
    peer.active_backfills.lock().remove(&key);
    assert!(peer
        .guard_placement_proposal(&payload)
        .await
        .unwrap()
        .is_some());
}

#[tokio::test]
async fn failover_batch_checks_every_destination_before_commit() {
    let (peer, lower, upper) = two_mirrored_ranges(RedDBRuntime::in_memory().unwrap());
    let ranges = [&upper, &lower]
        .map(|range| {
            WireRangeOwnership::from_range(&range.transfer_to(
                node_identity_for_id("node-3"),
                [peer.local_identity.clone()],
            ))
        })
        .to_vec();
    let batch = serde_json::to_vec(&ClusterCatalogEvent::FailoverRanges { ranges }).unwrap();
    let key = (
        "node-3".to_string(),
        "kv".to_string(),
        lower.range_id().value(),
    );
    peer.active_backfills.lock().insert(key.clone());
    assert!(peer.guard_placement_proposal(&batch).await.is_err());
    peer.active_backfills.lock().remove(&key);
    let guard = peer
        .guard_placement_proposal(&batch)
        .await
        .unwrap()
        .unwrap();
    assert!(peer.placement_proposal.try_lock().is_err());
    drop(guard);
    assert!(peer.placement_proposal.try_lock().is_ok());
}

#[tokio::test]
async fn delayed_backfill_rpc_cannot_reset_the_new_owner() {
    let (peer, lower, _) = two_mirrored_ranges(RedDBRuntime::in_memory().unwrap());
    let prior = lower.transfer_to(
        peer.local_identity.clone(),
        [node_identity_for_id("node-3")],
    );
    peer.apply_catalog_event(ClusterCatalogEvent::UpdateRange {
        range: WireRangeOwnership::from_range(&prior),
    });
    let request = ClusterBackfillRangeRequest {
        collection: "kv".into(),
        range_id: 0,
        target_node_id: "node-3".into(),
        target_grpc_addr: "127.0.0.1:0".into(),
        ..Default::default()
    };
    let promoted = prior.transfer_to(
        node_identity_for_id("node-3"),
        [peer.local_identity.clone()],
    );
    peer.apply_catalog_event(ClusterCatalogEvent::UpdateRange {
        range: WireRangeOwnership::from_range(&promoted),
    });
    let reply = peer.handle_backfill_range(request).await;
    assert!(!reply.ok);
    assert!(reply.error.contains("current owner"), "{}", reply.error);
    assert_eq!(reply.records_sent, 0);
}

#[tokio::test]
async fn queued_backfill_rechecks_placement_after_an_ownership_commit() {
    let (peer, lower, _) = two_mirrored_ranges(RedDBRuntime::in_memory().unwrap());
    let next = lower.transfer_to(
        node_identity_for_id("node-3"),
        [peer.local_identity.clone()],
    );
    let event = ClusterCatalogEvent::UpdateRange {
        range: WireRangeOwnership::from_range(&next),
    };
    let guard = peer
        .guard_placement_proposal(&serde_json::to_vec(&event).unwrap())
        .await
        .unwrap()
        .unwrap();
    let copy = peer.backfill_range_from_source(&lower, "node-3", None, None);
    tokio::pin!(copy);
    tokio::select! {
        biased;
        result = &mut copy => panic!("backfill bypassed placement guard: {result:?}"),
        _ = tokio::task::yield_now() => {}
    }
    peer.apply_catalog_event(event);
    drop(guard);
    let err = copy.await.unwrap_err();
    assert!(err.to_string().contains("placement changed"), "{err}");
    assert!(peer.active_backfills.lock().is_empty());
}

#[test]
fn only_an_idle_fenced_local_restart_can_skip_lag_observation() {
    let (peer, range, _) = two_mirrored_ranges(RedDBRuntime::in_memory().unwrap());
    let mirror = peer.range_mirror_state("kv", 0);
    let ready = || peer.restart_probe_ready(&range, "node-1");
    mirror.state.lock().resume_epoch = Some(range.epoch().value());
    assert!(!ready());
    peer.snapshot_installs.begin(None, "kv", 0, 8192).unwrap();
    assert!(ready());
    assert!(!peer.restart_probe_ready(&range, "node-3"));
    assert!(peer.promotion_watermark(&range, "node-1").is_none());
    {
        let mut state = mirror.state.lock();
        assert!(!ready());
        state.snapshot = SnapshotInstall::NeedsReset;
    }
    assert!(!ready());
    mirror.state.lock().snapshot = SnapshotInstall::Idle;
    mirror.state.lock().resume_epoch = Some(range.epoch().value() + 1);
    assert!(!ready());
    mirror.state.lock().resume_epoch = None;
    assert!(!ready());
}

#[test]
fn failover_advances_only_an_armed_probe_on_the_same_mirror_range() {
    let transition = |armed, change: fn(&mut WireRangeOwnership)| {
        let (coord, lower, _) =
            two_mirrored_ranges(RedDBRuntime::in_memory().expect("in-memory runtime"));
        let mirror = coord.range_mirror_state("kv", 0);
        mirror.state.lock().resume_epoch = armed;
        coord
            .snapshot_installs
            .begin(None, "kv", 0, 8192)
            .expect("in-memory install fence");
        let mut wire = WireRangeOwnership::from_range(&lower.transfer_to(
            node_identity_for_id("node-3"),
            [coord.local_identity.clone()],
        ));
        change(&mut wire);
        coord.apply_catalog_event(ClusterCatalogEvent::FailoverRanges { ranges: vec![wire] });
        assert!(coord.range_install_incomplete("kv", 0));
        assert!(coord
            .local_range_watermarks_proto()
            .iter()
            .all(|w| w.range_id != 0));
        let state = mirror.state.lock();
        state.resume_epoch
    };
    assert_eq!(transition(Some(1), |_| {}), Some(2));
    assert_eq!(transition(None, |_| {}), None);
    assert_eq!(transition(Some(7), |_| {}), Some(7));
    assert_eq!(transition(Some(1), |r| r.slot_end = 4096), Some(1));
    assert_eq!(transition(Some(1), |r| r.ownership_epoch = 3), Some(1));
    assert_eq!(
        transition(Some(1), |r| r.owner_id = "node-1".into()),
        Some(1)
    );
    assert_eq!(
        transition(Some(1), |r| r.owner_id = "node-2".into()),
        Some(1)
    );
}

#[test]
fn failover_skips_a_busy_mirror_without_waiting_for_io() {
    let (coord, lower, _) =
        two_mirrored_ranges(RedDBRuntime::in_memory().expect("in-memory runtime"));
    let mirror = coord.range_mirror_state("kv", 0);
    let mut busy = mirror.state.lock();
    busy.resume_epoch = Some(1);
    let promoted = lower.transfer_to(
        node_identity_for_id("node-3"),
        [coord.local_identity.clone()],
    );
    coord.apply_catalog_event(ClusterCatalogEvent::FailoverRanges {
        ranges: vec![WireRangeOwnership::from_range(&promoted)],
    });
    assert_eq!(busy.resume_epoch, Some(1));
    let catalog = coord.catalog.read();
    let current = catalog
        .range(lower.collection(), lower.range_id())
        .expect("failover keeps the range in the catalog");
    assert_eq!(current.epoch(), promoted.epoch());
}

#[test]
fn failover_ranges_event_applies_atomically_across_all_promoted_ranges() {
    let runtime =
        RedDBRuntime::with_options(crate::RedDBOptions::in_memory()).expect("in-memory rt");
    let (coord, r0, r1) = two_mirrored_ranges(runtime);
    let coll = CollectionId::new("kv").unwrap();
    let r0_promoted = r0.transfer_to(
        node_identity_for_id("node-1"),
        [node_identity_for_id("node-3")],
    );
    let r1_promoted = r1.transfer_to(
        node_identity_for_id("node-3"),
        [node_identity_for_id("node-1")],
    );
    let event = ClusterCatalogEvent::FailoverRanges {
        ranges: vec![
            WireRangeOwnership::from_range(&r0_promoted),
            WireRangeOwnership::from_range(&r1_promoted),
        ],
    };
    let encoded = serde_json::to_vec(&event).expect("encode FailoverRanges");
    let decoded: ClusterCatalogEvent =
        serde_json::from_slice(&encoded).expect("decode FailoverRanges");
    coord.apply_catalog_event(decoded);
    let cat = coord.catalog.read();
    let after0 = cat.range(&coll, RangeId::new(0)).unwrap();
    let after1 = cat.range(&coll, RangeId::new(1)).unwrap();
    assert_eq!(node_id_from_identity(after0.owner()), "node-1");
    assert_eq!(after0.epoch().value(), 2);
    assert_eq!(node_id_from_identity(after1.owner()), "node-3");
    assert_eq!(after1.epoch().value(), 2);
}

#[test]
fn probe_durability_classes_validation_and_topology_proto_additive_fields() {
    let make_coord = |rt: RedDBRuntime, region_spec: &str| {
        let sup_cfg = crate::replication::supervisor::SupervisorConfig::from_failover_profile(
            "n2",
            "http://127.0.0.1:19998",
            vec![crate::replication::supervisor::SupervisorPeer::data(
                "n2",
                "http://127.0.0.1:19998",
            )],
            crate::replication::FailoverProfile::AGGRESSIVE,
        )
        .with_mode(crate::replication::supervisor::SupervisorMode::ShardedCluster);
        let sup = crate::replication::supervisor::SupervisorNode::new_data(rt.clone(), sup_cfg);
        let domains =
            crate::cluster::failure_domain::FailureDomainMap::parse_cluster_env(region_spec)
                .expect("parse failure domains");
        let coord = LiveClusterCoordinator::new(
            ClusterConfig::new("test-topo-add", "n2", "127.0.0.1:19998", "", "", vec![])
                .with_failure_domains(domains),
            Arc::clone(&sup),
        );
        assert!(coord.runtime.set(rt).is_ok());
        coord
    };
    let mem_rt = RedDBRuntime::in_memory().expect("in_memory runtime");
    let mem_coord = make_coord(mem_rt, "n2=region=us-east-1:zone=az-1");
    assert!(
        !mem_coord
            .handle_probe_range_cursor(ClusterRangeCursorProbeRequest {
                collection: "   ".into(),
                range_id: 1,
                expected_epoch: 0,
            })
            .ok
    );
    assert!(
        !mem_coord
            .handle_probe_range_cursor(ClusterRangeCursorProbeRequest {
                collection: "orders".into(),
                range_id: 0,
                expected_epoch: 0,
            })
            .ok
    );
    let mem_probe = mem_coord.handle_probe_range_cursor(ClusterRangeCursorProbeRequest {
        collection: "orders".into(),
        range_id: 1,
        expected_epoch: 0,
    });
    assert!(mem_probe.ok);
    assert_eq!(mem_probe.durability_class, "in_memory");
    assert_eq!(mem_probe.region, "us-east-1");
    let dir = tempfile::tempdir().expect("tempdir");
    let async_opts = crate::api::RedDBOptions::persistent(dir.path().join("async.rdb"))
        .with_durability_mode(crate::api::DurabilityMode::Async);
    let async_rt = RedDBRuntime::with_options(async_opts).expect("async runtime");
    let async_coord = make_coord(async_rt, "n2=region=ap-south-1");
    let async_probe = async_coord.handle_probe_range_cursor(ClusterRangeCursorProbeRequest {
        collection: "orders".into(),
        range_id: 1,
        expected_epoch: 0,
    });
    assert!(async_probe.ok);
    assert_eq!(async_probe.durability_class, "async_wal");
    assert_eq!(async_probe.region, "ap-south-1");
    let explicit = RangeBounds::new(
        RangeBound::key(b"a".to_vec()),
        RangeBound::key(b"m".to_vec()),
    )
    .expect("explicit bounds");
    let bounded_range = RangeOwnership::establish(
        CollectionId::new("orders").expect("collection"),
        RangeId::new(1),
        ShardKeyMode::Ordered,
        RangeBounds::full(),
        node_identity_for_id("n2"),
        Vec::<NodeIdentity>::new(),
        PlacementMetadata::with_replication_factor(1),
    )
    .with_range_bounds(explicit)
    .with_logical_partition_id("eu:p0");
    let open_range = RangeOwnership::establish(
        CollectionId::new("events").expect("collection"),
        RangeId::new(2),
        ShardKeyMode::Hash,
        RangeBounds::full(),
        node_identity_for_id("n2"),
        Vec::<NodeIdentity>::new(),
        PlacementMetadata::with_replication_factor(1),
    );
    {
        let mut catalog = mem_coord.catalog.write();
        catalog
            .apply_update(bounded_range)
            .expect("apply bounded range");
        catalog.apply_update(open_range).expect("apply open range");
    }
    let topo = mem_coord.build_topology_reply("");
    let peer = topo
        .peers
        .iter()
        .find(|p| p.node_id == "n2")
        .expect("peer n2 present");
    assert_eq!(peer.region_id, "us-east-1");
    let orders_range = topo
        .ranges
        .iter()
        .find(|r| r.collection == "orders" && r.range_id == 1)
        .expect("orders range present");
    assert!(orders_range.has_lower_bound);
    assert!(orders_range.has_upper_bound);
    assert_eq!(orders_range.lower_bound, b"a".to_vec());
    assert_eq!(orders_range.upper_bound, b"m".to_vec());
    assert_eq!(orders_range.logical_partition_id, "eu:p0");
    let events_range = topo
        .ranges
        .iter()
        .find(|r| r.collection == "events" && r.range_id == 2)
        .expect("events range present");
    assert!(!events_range.has_lower_bound);
    assert!(!events_range.has_upper_bound);
    assert!(events_range.lower_bound.is_empty());
    assert!(events_range.upper_bound.is_empty());
    assert!(events_range.logical_partition_id.is_empty());
    let watermarks = mem_coord.local_range_watermarks_proto();
    assert!(!watermarks.is_empty());
    assert!(watermarks.iter().all(|wm| wm.indexed_lsn == 0));
}

#[test]
fn coordinator_syncs_passive_rtt_and_builds_dry_run_placement_advice() {
    let rt = RedDBRuntime::in_memory().expect("invariant: in-memory runtime initializes");
    let sup_cfg = crate::replication::supervisor::SupervisorConfig::from_failover_profile(
        "us-1",
        "http://127.0.0.1:19981",
        vec![
            crate::replication::supervisor::SupervisorPeer::data("us-1", "http://127.0.0.1:19981"),
            crate::replication::supervisor::SupervisorPeer::data("eu-1", "http://127.0.0.1:19982"),
        ],
        crate::replication::FailoverProfile::AGGRESSIVE,
    )
    .with_mode(crate::replication::supervisor::SupervisorMode::ShardedCluster);
    let sup = crate::replication::supervisor::SupervisorNode::new_data(rt.clone(), sup_cfg);
    let domains = crate::cluster::failure_domain::FailureDomainMap::parse_cluster_env(
        "us-1=region=us-east:host=h1;eu-1=region=eu-west:host=h2",
    )
    .expect("invariant: test failure domains parse");
    let peers = vec![
        ClusterPeerInfo::data("us-1", "127.0.0.1:19981", "127.0.0.1:18981", ""),
        ClusterPeerInfo::data("eu-1", "127.0.0.1:19982", "127.0.0.1:18982", ""),
    ];
    let coord = LiveClusterCoordinator::new(
        ClusterConfig::new(
            "test-placement-advice",
            "us-1",
            "127.0.0.1:19981",
            "127.0.0.1:18981",
            "",
            peers,
        )
        .with_failure_domains(domains),
        Arc::clone(&sup),
    );
    assert!(coord.runtime.set(rt).is_ok());
    let orders = CollectionId::new("orders").expect("invariant: valid collection id");
    let range = RangeOwnership::establish(
        orders.clone(),
        RangeId::new(1),
        ShardKeyMode::Hash,
        RangeBounds::full(),
        node_identity_for_id("us-1"),
        [node_identity_for_id("eu-1")],
        PlacementMetadata::with_replication_factor(2),
    );
    let before_version = range.version().value();
    coord
        .catalog
        .write()
        .apply_update(range)
        .expect("invariant: install test range");
    let snap = coord.capture_forwarded_identity_snapshot();
    let mut fwd = ClusterForwardRequest::default();
    snap.apply_to(&mut fwd);
    assert_eq!(fwd.origin_region, "us-east");
    {
        let _guard = ForwardedOriginRegionGuard::enter(Some("eu-west".to_owned()));
        let nested = coord.capture_forwarded_identity_snapshot();
        let mut nested_req = ClusterForwardRequest::default();
        nested.apply_to(&mut nested_req);
        assert_eq!(nested_req.origin_region, "eu-west");
    }
    let base_ms = now_epoch_ms();
    let t0 = base_ms;
    let t1 = base_ms.saturating_add(60_000);
    let t2 = base_ms.saturating_add(120_000);
    let eval_ms = base_ms.saturating_add(180_000);
    sup.record_peer_rtt_ms("eu-1", 90.0);
    coord.sync_passive_rtt_from_supervisor(t0);
    coord.sync_passive_rtt_from_supervisor(t0);
    for ts in [t0, t1, t2] {
        coord
            .placement_telemetry()
            .record_range_write("orders", 1, "eu-west", 600, ts);
        coord
            .placement_telemetry()
            .record_range_fresh_read("orders", 1, "eu-west", 300, ts);
        coord
            .placement_telemetry()
            .record_range_write("orders", 1, "us-east", 50, ts);
    }
    let advice = coord.build_placement_advice_json(Some("orders"), eval_ms);
    let advice_repeat = coord.build_placement_advice_json(Some("orders"), eval_ms);
    assert_eq!(advice.to_string(), advice_repeat.to_string());
    assert_eq!(
        advice.get("ok").and_then(serde_json::Value::as_bool),
        Some(true)
    );
    assert_eq!(
        advice.get("mode").and_then(serde_json::Value::as_str),
        Some("dry_run")
    );
    assert_eq!(
        advice
            .get("auto_apply")
            .and_then(serde_json::Value::as_bool),
        Some(false)
    );
    assert_eq!(
        advice
            .get("auto_apply_enabled")
            .and_then(serde_json::Value::as_bool),
        Some(false)
    );
    assert_eq!(
        advice
            .get("constraints_honored")
            .and_then(serde_json::Value::as_bool),
        Some(true)
    );
    assert_eq!(
        advice
            .get("rtt_matrix")
            .and_then(|m| m.get("mode"))
            .and_then(serde_json::Value::as_str),
        Some("passive_only")
    );
    let recs = advice
        .get("recommendations")
        .and_then(serde_json::Value::as_array)
        .expect("invariant: advice includes recommendations");
    assert_eq!(recs.len(), 1);
    assert_eq!(
        recs[0]
            .get("recommended_owner_region")
            .and_then(serde_json::Value::as_str),
        Some("eu-west")
    );
    assert_eq!(
        recs[0]
            .get("recommended_owner_id")
            .and_then(serde_json::Value::as_str),
        Some("eu-1")
    );
    let after = coord
        .catalog_snapshot()
        .range(&orders, RangeId::new(1))
        .cloned()
        .expect("invariant: range still present");
    assert_eq!(after.owner(), &node_identity_for_id("us-1"));
    assert_eq!(after.version().value(), before_version);
}

#[tokio::test]
async fn restarted_replica_promoted_to_owner_clears_restart_fence_and_preserves_durable_install_fence(
) {
    let dir = tempfile::tempdir().expect("tempdir");
    let db_path = dir.path().join("n2.rdb");
    let peers = vec![
        ClusterPeerInfo::data("n1", "http://127.0.0.1:19981", "", ""),
        ClusterPeerInfo::data("n2", "http://127.0.0.1:19982", "", ""),
        ClusterPeerInfo::data("n3", "http://127.0.0.1:19983", "", ""),
    ];
    let sup_peers: Vec<_> = peers
        .iter()
        .map(ClusterPeerInfo::to_supervisor_peer)
        .collect();
    let make_wire = |collection: &str, range_id: u64, owner: &str, replicas: &[&str], epoch| {
        WireRangeOwnership {
            collection: collection.to_owned(),
            range_id,
            shard_key_mode: "hash".to_owned(),
            slot_start: 0,
            slot_end: PRODUCTION_HASH_SLOT_COUNT,
            owner_id: owner.to_owned(),
            hot_mirror_replicas: replicas.iter().map(|s| (*s).to_owned()).collect(),
            replication_factor: 3,
            ownership_epoch: epoch,
            catalog_version: epoch,
        }
    };
    let orders_init = make_wire("orders", 1, "n1", &["n2", "n3"], 1);
    let ledger_init = make_wire("ledger", 2, "n1", &["n2", "n3"], 1);
    let metrics_init = make_wire("metrics", 3, "n1", &["n2", "n3"], 1);
    let orders_failover = make_wire("orders", 1, "n2", &["n3"], 2);
    let ledger_failover = make_wire("ledger", 2, "n2", &["n3"], 2);
    let metrics_failover = make_wire("metrics", 3, "n2", &["n3"], 2);
    let cp_kind = u32::from(DurableControlPlaneKind::OwnershipTransition.as_u8());
    {
        let rt = RedDBRuntime::with_options(crate::api::RedDBOptions::persistent(&db_path))
            .expect("seed runtime");
        let sup_cfg = crate::replication::supervisor::SupervisorConfig::from_failover_profile(
            "n2",
            "http://127.0.0.1:19982",
            sup_peers.clone(),
            crate::replication::FailoverProfile::AGGRESSIVE,
        )
        .with_mode(crate::replication::supervisor::SupervisorMode::ShardedCluster);
        let sup = crate::replication::supervisor::SupervisorNode::new_data(rt.clone(), sup_cfg);
        let establish_orders = ClusterCatalogEvent::EstablishCollection {
            collection: "orders".into(),
            shard_column: "id".into(),
            shard_key_mode: "hash".into(),
            time_bucket_ns: None,
            ranges: vec![orders_init],
        };
        let establish_ledger = ClusterCatalogEvent::EstablishCollection {
            collection: "ledger".into(),
            shard_column: "id".into(),
            shard_key_mode: "hash".into(),
            time_bucket_ns: None,
            ranges: vec![ledger_init],
        };
        let establish_metrics = ClusterCatalogEvent::EstablishCollection {
            collection: "metrics".into(),
            shard_column: "id".into(),
            shard_key_mode: "hash".into(),
            time_bucket_ns: None,
            ranges: vec![metrics_init],
        };
        let failover_evt = ClusterCatalogEvent::FailoverRanges {
            ranges: vec![orders_failover, ledger_failover],
        };
        let hb_reply =
            sup.handle_heartbeat(reddb_grpc_proto::supervisor::SupervisorHeartbeatRequest {
                leader_id: "n1".into(),
                leader_addr: "http://127.0.0.1:19981".into(),
                term: 1,
                control_plane_commit_index: 3,
                control_plane_entries: vec![
                    reddb_grpc_proto::supervisor::SupervisorControlPlaneEntry {
                        index: 1,
                        term: 1,
                        kind: cp_kind,
                        payload: serde_json::to_vec(&establish_orders)
                            .expect("serialize establish orders"),
                    },
                    reddb_grpc_proto::supervisor::SupervisorControlPlaneEntry {
                        index: 2,
                        term: 1,
                        kind: cp_kind,
                        payload: serde_json::to_vec(&establish_ledger)
                            .expect("serialize establish ledger"),
                    },
                    reddb_grpc_proto::supervisor::SupervisorControlPlaneEntry {
                        index: 3,
                        term: 1,
                        kind: cp_kind,
                        payload: serde_json::to_vec(&establish_metrics)
                            .expect("serialize establish metrics"),
                    },
                    reddb_grpc_proto::supervisor::SupervisorControlPlaneEntry {
                        index: 4,
                        term: 1,
                        kind: cp_kind,
                        payload: serde_json::to_vec(&failover_evt).expect("serialize failover"),
                    },
                ],
                ..Default::default()
            });
        assert!(hb_reply.accepted, "seed heartbeat must be accepted");
        let seed_coord = LiveClusterCoordinator::new(
            ClusterConfig::new(
                "test-restart-fence",
                "n2",
                "http://127.0.0.1:19982",
                "",
                "",
                peers.clone(),
            ),
            Arc::clone(&sup),
        );
        seed_coord
            .snapshot_installs
            .begin(
                Some(db_path.as_path()),
                "ledger",
                2,
                PRODUCTION_HASH_SLOT_COUNT,
            )
            .expect("persist durable install fence for ledger/2");
        let _ = rt.graceful_shutdown(false);
    }
    let rt = RedDBRuntime::with_options(crate::api::RedDBOptions::persistent(&db_path))
        .expect("reopen runtime");
    let sup_cfg = crate::replication::supervisor::SupervisorConfig::from_failover_profile(
        "n2",
        "http://127.0.0.1:19982",
        sup_peers,
        crate::replication::FailoverProfile::AGGRESSIVE,
    )
    .with_mode(crate::replication::supervisor::SupervisorMode::ShardedCluster);
    let sup = crate::replication::supervisor::SupervisorNode::new_data(rt.clone(), sup_cfg);
    let coord = LiveClusterCoordinator::new(
        ClusterConfig::new(
            "test-restart-fence",
            "n2",
            "http://127.0.0.1:19982",
            "",
            "",
            peers,
        ),
        Arc::clone(&sup),
    );
    coord
        .attach_runtime(rt.clone(), tokio::runtime::Handle::current())
        .expect("attach restarted runtime");
    assert!(
        coord.range_install_incomplete("orders", 1),
        "restarted Replica orders/1 must carry in-memory restart fence before failover"
    );
    assert!(
        coord.range_install_incomplete("metrics", 3),
        "restarted Replica metrics/3 must carry in-memory restart fence before failover"
    );
    assert!(
        coord.range_install_incomplete("ledger", 2),
        "restarted Replica ledger/2 must carry durable incomplete install fence"
    );
    let (commit_before, entries) = sup
        .control_log_entries()
        .expect("read persisted control log");
    assert_eq!(commit_before, 3);
    assert_eq!(entries.len(), 4);
    let mut proto_entries: Vec<_> = entries
        .into_iter()
        .map(
            |e| reddb_grpc_proto::supervisor::SupervisorControlPlaneEntry {
                index: e.index,
                term: e.term,
                kind: u32::from(e.kind.as_u8()),
                payload: e.payload,
            },
        )
        .collect();
    let metrics_failover_evt = ClusterCatalogEvent::FailoverRanges {
        ranges: vec![metrics_failover],
    };
    proto_entries.push(reddb_grpc_proto::supervisor::SupervisorControlPlaneEntry {
        index: 5,
        term: 2,
        kind: cp_kind,
        payload: serde_json::to_vec(&metrics_failover_evt).expect("serialize metrics failover"),
    });
    let commit_reply =
        sup.handle_heartbeat(reddb_grpc_proto::supervisor::SupervisorHeartbeatRequest {
            leader_id: "n3".into(),
            leader_addr: "http://127.0.0.1:19983".into(),
            term: 2,
            control_plane_commit_index: 5,
            control_plane_entries: proto_entries,
            ..Default::default()
        });
    assert!(
        commit_reply.accepted,
        "post-restart commit heartbeat must be accepted"
    );
    coord.sync_from_supervisor_log();
    assert!(
        !coord.range_install_incomplete("orders", 1),
        "Case A: promoting restarted clean Replica orders/1 to Owner must clear its restart fence"
    );
    assert!(
        !coord.range_install_incomplete("metrics", 3),
        "Case B: promoting restarted clean Replica metrics/3 via post-restart Raft commit must clear its restart fence"
    );
    assert!(
        coord
            .range_mirrors
            .lock()
            .get(&("orders".to_owned(), 1))
            .is_none(),
        "promoted Owner orders/1 should drop its stale mirror state"
    );
    assert!(
        coord
            .range_mirrors
            .lock()
            .get(&("metrics".to_owned(), 3))
            .is_none(),
        "promoted Owner metrics/3 should drop its stale mirror state"
    );
    assert!(
        coord.range_install_incomplete("ledger", 2),
        "durable on-disk incomplete install fence must NOT be cleared on failover promotion"
    );
    sup.stop();
    rt.detach_cluster_coordinator();
    let _ = rt.graceful_shutdown(false);
}
