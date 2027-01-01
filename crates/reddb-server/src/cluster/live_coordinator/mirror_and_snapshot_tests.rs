use super::tests::{
    make_b32_record, mirror_batch, mirror_replica, mirror_replica_of, mirror_row, owner_batch,
    reply_after_stop, two_mirrored_ranges, wait_for_missing_predecessor, TestGrpcCluster,
};
use super::*;

#[tokio::test]
async fn b37_snapshot_install_marks_receiver_repair_active_until_complete() {
    use crate::replication::supervisor::SupervisorMode;
    use crate::replication::SupervisorConfig;
    use crate::RedDBOptions;
    let local = ClusterPeerInfo::data("a", "a:5001", "", "");
    let runtime = RedDBRuntime::in_memory().unwrap();
    let config = SupervisorConfig::from_failover_profile(
        "a",
        "a:5001",
        vec![local.to_supervisor_peer()],
        crate::replication::FailoverProfile::AGGRESSIVE,
    )
    .with_mode(SupervisorMode::ShardedCluster);
    let sup = SupervisorNode::new_data_with_inventory(runtime, config, Some("test".into()));
    let cfg = ClusterConfig::new("test", "a", "a:5001", "", "", vec![local]);
    let coord = LiveClusterCoordinator::new(cfg, sup);
    let _ = coord.supervisor.run_election_round().await;
    assert!(!coord.snapshot_install_active());
    assert!(!coord.checkpoint_recovery_pending());
    {
        let _guard = coord
            .snapshot_apply_gate
            .acquire(Duration::from_millis(50), || false)
            .expect("acquire gate");
        assert_eq!(coord.snapshot_apply_gate.active_count(), 1);
        assert!(coord.snapshot_install_active());
        assert!(coord.checkpoint_recovery_pending());
        assert_eq!(coord.checkpoint_quiet_period(), None);
    }
    assert_eq!(coord.snapshot_apply_gate.active_count(), 0);
    assert!(!coord.snapshot_install_active());
    coord
        .snapshot_installs
        .begin(None, "logs", 1, 8192)
        .expect("begin install");
    assert!(coord.snapshot_install_active());
    assert!(coord.checkpoint_recovery_pending());
    coord
        .snapshot_installs
        .finish(None, "logs", 1, 8192)
        .expect("finish install");
    assert!(!coord.snapshot_install_active());
    assert!(!coord.checkpoint_recovery_pending());
}

#[tokio::test]
async fn b37_pt2_degraded_range_marks_surviving_hot_mirror_recovery_pending() {
    use crate::replication::supervisor::SupervisorMode;
    use crate::replication::SupervisorConfig;
    use crate::RedDBOptions;
    let n1 = ClusterPeerInfo::data("node-1", "n1:5001", "", "");
    let n2 = ClusterPeerInfo::data("node-2", "n2:5001", "", "");
    let n3 = ClusterPeerInfo::data("node-3", "n3:5001", "", "");
    let runtime = RedDBRuntime::in_memory().unwrap();
    let config = SupervisorConfig::from_failover_profile(
        "node-2",
        "n2:5001",
        vec![
            n1.to_supervisor_peer(),
            n2.to_supervisor_peer(),
            n3.to_supervisor_peer(),
        ],
        crate::replication::FailoverProfile::AGGRESSIVE,
    )
    .with_mode(SupervisorMode::ShardedCluster);
    let sup = SupervisorNode::new_data_with_inventory(runtime, config, Some("test".into()));
    let cfg = ClusterConfig::new(
        "test",
        "node-2",
        "n2:5001",
        "",
        "",
        vec![n1.clone(), n2.clone(), n3.clone()],
    );
    let coord = LiveClusterCoordinator::new(cfg, sup);
    {
        let mut peers = coord.peers.write();
        peers.insert(n1.node_id.clone(), n1);
        peers.insert(n2.node_id.clone(), n2);
        peers.insert(n3.node_id.clone(), n3);
    }
    assert!(!coord.supervisor.is_control_leader());
    assert!(!coord.catalog_has_degraded_ranges());
    let coll = CollectionId::new("items").unwrap();
    let healthy = RangeOwnership::establish(
        coll.clone(),
        RangeId::new(0),
        ShardKeyMode::Hash,
        RangeBounds::new(
            RangeBound::key(0u16.to_be_bytes()),
            RangeBound::key(16384u16.to_be_bytes()),
        )
        .unwrap(),
        node_identity_for_id("node-1"),
        [
            node_identity_for_id("node-2"),
            node_identity_for_id("node-3"),
        ],
        PlacementMetadata::with_replication_factor(3),
    );
    coord.apply_catalog_event(ClusterCatalogEvent::EstablishCollection {
        collection: "items".into(),
        shard_column: "id".into(),
        shard_key_mode: "hash".into(),
        ranges: vec![WireRangeOwnership::from_range(&healthy)],
        time_bucket_ns: None,
    });
    assert!(!coord.catalog_has_degraded_ranges());
    assert!(!coord.checkpoint_recovery_pending());
    let rf1_coll = CollectionId::new("ephemeral").unwrap();
    let rf1 = RangeOwnership::establish(
        rf1_coll,
        RangeId::new(0),
        ShardKeyMode::Hash,
        RangeBounds::new(
            RangeBound::key(0u16.to_be_bytes()),
            RangeBound::key(16384u16.to_be_bytes()),
        )
        .unwrap(),
        node_identity_for_id("node-1"),
        [],
        PlacementMetadata::with_replication_factor(1),
    );
    coord.apply_catalog_event(ClusterCatalogEvent::EstablishCollection {
        collection: "ephemeral".into(),
        shard_column: "id".into(),
        shard_key_mode: "hash".into(),
        ranges: vec![WireRangeOwnership::from_range(&rf1)],
        time_bucket_ns: None,
    });
    assert!(!coord.catalog_has_degraded_ranges());
    let mut degraded_wire = WireRangeOwnership::from_range(&healthy);
    degraded_wire.hot_mirror_replicas = vec!["node-2".to_string()];
    degraded_wire.ownership_epoch += 1;
    coord.apply_catalog_event(ClusterCatalogEvent::UpdateRange {
        range: degraded_wire,
    });
    assert!(coord.catalog_has_degraded_ranges());
    assert!(coord.checkpoint_recovery_pending());
    assert_eq!(coord.checkpoint_quiet_period(), None);
    let mut recovered_wire = WireRangeOwnership::from_range(&healthy);
    recovered_wire.ownership_epoch += 2;
    coord.apply_catalog_event(ClusterCatalogEvent::UpdateRange {
        range: recovered_wire,
    });
    assert!(!coord.catalog_has_degraded_ranges());
    assert!(!coord.checkpoint_recovery_pending());
}

#[test]
fn owner_cursor_requires_contiguous_commits_and_current_authority() {
    let mut state = RangeMirrorState::new();
    state.record_owner_batch(4, 2, 159, 159);
    state.record_owner_batch(4, 2, 261, 102);
    state.record_owner_batch(5, 3, 281, 2);
    state.record_owner_batch(3, 3, 279, 18);
    state.record_owner_batch(5, 1, 279, 18);
    assert_eq!(state.applier.last_applied_lsn(), 261);
    assert_eq!((state.last_term, state.last_epoch), (4, 2));
    state.record_owner_batch(5, 3, 279, 18);
    assert_eq!(state.applier.last_applied_lsn(), 279);
    let mut restarted = RangeMirrorState::new();
    restarted.record_owner_batch(5, 3, 281, 2);
    assert_eq!(restarted.applier.last_applied_lsn(), 0);
}

#[tokio::test]
async fn mirror_quorum_timeout_does_not_cancel_delivery_or_report_a_definite_fence() {
    use tokio::sync::oneshot::channel;
    let (slow, first) = channel();
    let (fenced, second) = channel();
    fenced
        .send(MirrorShipOutcome::Fenced("epoch".into()))
        .unwrap();
    let (release, pause) = channel();
    let delivery = tokio::spawn(async move {
        pause.await.unwrap();
        slow.send(MirrorShipOutcome::Accepted).is_err()
    });
    let mut failures = Vec::new();
    let wait = wait_for_mirror_acks(vec![first, second], 1, Duration::from_millis(50), |e| {
        failures.push(e)
    });
    let result = tokio::time::timeout(Duration::from_secs(10), wait)
        .await
        .expect("the writer must stop waiting before the delayed mirror replies");
    assert_eq!(result, (0, None));
    assert_eq!(failures, ["mirror acknowledgement timeout"]);
    release.send(()).unwrap();
    assert!(delivery.await.unwrap());
}

#[tokio::test]
async fn one_epoch_fence_cannot_authorize_rollback_after_another_ack_was_lost() {
    use tokio::sync::oneshot::channel;
    for outcome in [
        None,
        Some(MirrorShipOutcome::Failed("lost reply".into())),
        Some(MirrorShipOutcome::Fenced("epoch".into())),
    ] {
        let definite = matches!(outcome, Some(MirrorShipOutcome::Fenced(_)));
        let (a, first) = channel();
        let (b, second) = channel();
        a.send(MirrorShipOutcome::Fenced("epoch".into())).unwrap();
        if let Some(msg) = outcome {
            b.send(msg).unwrap();
        } else {
            drop(b);
        }
        let (acks, fence) =
            wait_for_mirror_acks(vec![first, second], 1, Duration::from_secs(1), |_| {}).await;
        assert_eq!(acks, 0);
        assert_eq!(fence.is_some(), definite);
    }
}

#[tokio::test]
async fn mirror_quorum_accepts_any_peer_and_preserves_failures_and_fences() {
    use tokio::sync::oneshot::channel;
    let (slow, first) = channel();
    let (fast, second) = channel();
    fast.send(MirrorShipOutcome::Accepted).unwrap();
    let timeout = Duration::from_millis(CLUSTER_RPC_TIMEOUT_MS);
    let result = wait_for_mirror_acks(vec![first, second], 1, timeout, |_| unreachable!()).await;
    assert_eq!(result, (1, None));
    assert!(slow.is_closed());
    let (lost, first) = channel();
    let (failed, second) = channel();
    let (fenced, third) = channel();
    let (ok, fourth) = channel();
    drop(lost);
    failed
        .send(MirrorShipOutcome::Failed("timeout".into()))
        .unwrap();
    fenced
        .send(MirrorShipOutcome::Fenced("epoch".into()))
        .unwrap();
    let mut failures = Vec::new();
    let wait = wait_for_mirror_acks(vec![first, second, third, fourth], 2, timeout, |e| {
        failures.push(e)
    });
    let (result, ()) = tokio::join!(wait, async {
        tokio::task::yield_now().await;
        ok.send(MirrorShipOutcome::Accepted).unwrap();
    });
    assert_eq!(result, (1, Some("epoch".into())));
    assert_eq!(failures, ["timeout"]);
}

#[test]
fn lagging_active_mirror_grace_prevents_checkpoint_snapshot_storm() {
    assert_eq!(
        active_mirror_stall_grace(0, 600),
        Duration::from_millis(250)
    );
    assert_eq!(
        active_mirror_stall_grace(0, 3_000),
        Duration::from_millis(250)
    );
    assert_eq!(
        active_mirror_stall_grace(1_953, 600),
        Duration::from_millis(5_000)
    );
    assert_eq!(
        active_mirror_stall_grace(1_953, 3_000),
        Duration::from_millis(9_000)
    );
}

#[tokio::test]
async fn interrupted_snapshot_stays_fenced_after_restart() {
    const CHILD_DB: &str = "REDDB_TEST_INTERRUPTED_RANGE_DB";
    let dir = tempfile::tempdir().unwrap();
    let child = std::env::var_os(CHILD_DB);
    let path = child
        .clone()
        .map(std::path::PathBuf::from)
        .unwrap_or_else(|| dir.path().join("mirror.rdb"));
    if child.is_none() {
        let run = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "cluster::live_coordinator::mirror_and_snapshot_tests::interrupted_snapshot_stays_fenced_after_restart",
                "--nocapture",
            ])
            .env(CHILD_DB, &path)
            .output()
            .unwrap();
        assert_eq!(
            run.status.code(),
            Some(86),
            "{}",
            String::from_utf8_lossy(&run.stderr)
        );
    }
    let rt = RedDBRuntime::with_options(
        crate::RedDBOptions::persistent(path)
            .with_storage_profile(crate::StorageDeployPreset::Cluster.selection())
            .unwrap(),
    )
    .unwrap();
    if child.is_some() {
        rt.exec(r#"CREATE TABLE "kv" (id INT PRIMARY KEY)"#);
    }
    let (peer, _, _) = two_mirrored_ranges(rt.clone());
    peer.attach_runtime(rt.clone(), tokio::runtime::Handle::current())
        .unwrap();
    let mut reset = ClusterRangeBatchRequest {
        is_range_snapshot: true,
        reset_range_before_apply: true,
        snapshot_watermark_lsn: 2,
        ..mirror_batch(&[mirror_row(1, 1)], 1)
    };
    if child.is_some() {
        let reply = peer.handle_replicate_range_batch(reset);
        assert!(reply.accepted, "{}", reply.error);
        std::process::exit(86);
    }
    let server = crate::RedDBServer::new(rt);
    server.assert_local_collection_reads("kv", true);
    let error = peer
        .stream_range_snapshot_to_peer("kv", 0, "node-3", "127.0.0.1:0")
        .await
        .unwrap_err();
    assert!(error.to_string().contains("snapshot incomplete"), "{error}");
    reset.snapshot_final = true;
    reset.change_records_binary = encode_change_batch_binary(&[mirror_row(1, 1), mirror_row(2, 1)]);
    let reply = peer.handle_replicate_range_batch(reset);
    assert!(reply.accepted, "{}", reply.error);
    assert_eq!(reply.range_applied_lsn, 2);
    server.assert_local_collection_reads("kv", false);
}

#[test]
fn paged_range_reset_deletes_only_the_replaced_slots_after_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("paged.rdb");
    let open = || {
        RedDBRuntime::with_options(
            crate::RedDBOptions::persistent(&path).with_bounded_disk_residency(true),
        )
        .unwrap()
    };
    {
        let rt = open();
        rt.exec(r#"CREATE TABLE "kv" (id INT PRIMARY KEY)"#);
        rt.exec(r#"INSERT INTO "kv" (id) VALUES (2),(3),(6),(7)"#);
        rt.checkpoint().unwrap();
    }
    let rt = open();
    let (peer, lower, upper) = two_mirrored_ranges(rt.clone());
    assert!(peer.runtime.set(rt.clone()).is_ok());
    let coll = rt.db().store().get_collection("kv").unwrap();
    assert!(coll.has_backing());
    let count = || {
        let mut n = 0;
        coll.try_scan_for_each(None, usize::MAX, |_| {
            n += 1;
            true
        })
        .unwrap();
        n
    };
    assert_eq!(count(), 4);
    let expected = [2, 3, 6, 7]
        .into_iter()
        .filter(|&id| {
            hash_shard_key_to_slot(&value_to_shard_key_bytes(&Value::Integer(id))).value() < 8192
        })
        .count();
    for (range, n) in [(lower, expected), (upper, 4 - expected)] {
        let wire = WireRangeOwnership::from_range(&range);
        let rows = peer.snapshot_rows(&rt.db().store(), &wire, 1).unwrap();
        assert_eq!(rows.len(), n);
    }
    let store = rt.db().store();
    let held = RangeCursor {
        epoch: 1,
        term: 1,
        lsn: 4,
        tail: Some([4; 32]),
    };
    for name in ["kv", "other"] {
        store.stage_range_cursor(name, 0, Some(held)).unwrap();
        store.stage_range_cursor(name, 1, Some(held)).unwrap();
    }
    let removed = peer.evict_range_slot_rows("kv", 0, 0, 8192).unwrap();
    assert_eq!(removed, expected);
    assert_eq!(store.range_cursor("kv", 0).unwrap(), None);
    assert_eq!(store.range_cursor("other", 0).unwrap(), Some(held));
    assert_eq!(store.range_cursor("kv", 1).unwrap(), Some(held));
    assert_eq!(count(), 4 - expected);
    assert_eq!(
        peer.evict_range_slot_rows("kv", 1, 8192, 16384).unwrap(),
        4 - expected
    );
    assert_eq!(count(), 0);
}

#[test]
fn live_and_snapshot_series_use_the_receivers_tag_dictionary() {
    let source = RedDBRuntime::in_memory().unwrap();
    let ddl = "CREATE TIMESERIES cpu_metrics";
    source.exec(ddl);
    source.exec(
        r#"INSERT INTO cpu_metrics (metric,value,tags,timestamp)
               VALUES ('cpu',42,{"host":"east"},1796601600000000000)"#,
    );
    let (peer, lower, _) = two_mirrored_ranges(source.clone());
    let mut wire = WireRangeOwnership::from_range(&lower);
    wire.collection = "cpu_metrics".into();
    wire.slot_end = PRODUCTION_HASH_SLOT_COUNT;
    let store = source.db().store();
    let rows = peer.snapshot_rows(&store, &wire, 1).unwrap();
    assert_eq!(rows.len(), 1);
    let live = mirror_change_entity(
        &store,
        "cpu_metrics",
        ChangeOperation::Insert,
        rows[0].entity_id,
        "timeseries",
    )
    .unwrap()
    .unwrap();
    let authority = RangeAuthority {
        range_id: 0,
        min_term: 1,
        min_ownership_epoch: 1,
    };
    for snapshot in [true, false] {
        let target = RedDBRuntime::in_memory().unwrap();
        target.exec(ddl);
        crate::runtime::intern_timeseries_series(
            &target.db().store(),
            "cpu_metrics",
            "cpu",
            &HashMap::from([("host".to_string(), "west".to_string())]),
        )
        .unwrap();
        let apply = LogicalChangeApplier::new(0);
        if snapshot {
            apply
                .apply_fenced_batch(&target.db(), &rows, ApplyMode::Replica, Some(&authority))
                .unwrap();
        } else {
            let mut change = rows[0].clone();
            change.entity_kind = "row".into();
            change.entity_bytes = Some(UnifiedStore::serialize_entity(
                &live,
                store.format_version(),
            ));
            apply
                .apply_range_batch(&target.db(), &[change], &authority)
                .unwrap();
        }
        for (host, count) in [("east", 1), ("west", 0)] {
            let sql = format!("SELECT metric, tags FROM cpu_metrics WHERE tags.host = '{host}'");
            let result = target.exec(&sql);
            assert_eq!(
                result.result.records.len(),
                count,
                "{host} snapshot={snapshot}"
            );
        }
    }
}

#[test]
fn a_dropped_table_is_forgotten_and_a_dropped_index_is_not() {
    let coord = mirror_replica();
    let runtime = coord.runtime_ref().unwrap();
    let known = || coord.known_ddl_sqls.read().contains_key("notes");
    let apply = |sql: &str, shard_column: &str| {
        let reply = coord.handle_replicate_range_ddl(ClusterDdlSyncRequest {
            collection: "notes".into(),
            sql: sql.into(),
            shard_column: shard_column.into(),
            origin_node_id: "other".into(),
        });
        assert!(reply.ok, "{sql:?}: {}", reply.error);
    };
    for (index, table) in [
        ("DROP INDEX by_word ON notes", "DROP TABLE notes"),
        ("DROP  INDEX by_word ON notes", "DROP\nTABLE notes"),
        (
            "drop/* x */index by_word ON notes",
            "-- x\nDROP\tTABLE notes",
        ),
    ] {
        apply("CREATE TABLE notes (id INT PRIMARY KEY, word TEXT)", "id");
        assert!(known());
        apply("CREATE INDEX by_word ON notes (word) USING HASH", "");
        for _ in 0..2 {
            apply(index, "");
            assert!(known(), "{index:?}");
        }
        for _ in 0..2 {
            apply(table, "");
            assert!(!known(), "{table:?}");
        }
    }
    let _guard = LocalExecGuard::enter();
    runtime.exec("CREATE QUEUE jobs FANOUT");
    runtime.exec("QUEUE GROUP CREATE jobs g");
    let waits = runtime.queue_wait_registry();
    for seek in [
        "QUEUE GROUP SEEK jobs g TO EARLIEST",
        "QUEUE  GROUP\nSEEK jobs g TO EARLIEST",
    ] {
        let before = waits.snapshot("", "jobs");
        let reply = coord.handle_replicate_range_ddl(ClusterDdlSyncRequest {
            collection: "jobs".into(),
            sql: seek.into(),
            shard_column: String::new(),
            origin_node_id: "other".into(),
        });
        assert!(reply.ok, "{seek:?}: {}", reply.error);
        assert_eq!(
            waits.wait_until(&before, Instant::now()),
            crate::runtime::queue_wait_registry::WaitOutcome::Woken,
            "{seek:?}"
        );
    }
}

#[test]
fn a_copy_of_the_former_owner_confirms_no_row_that_it_does_not_store() {
    let owner = mirror_replica();
    let peer = mirror_replica();
    let id: Vec<u64> = (1..)
        .filter(|id| {
            let key = value_to_shard_key_bytes(&Value::Integer(*id as i64));
            hash_shard_key_to_slot(&key).value() < 8192
        })
        .take(8)
        .collect();
    let row = |id: u64, lsn: usize, epoch: u64| {
        let mut row = mirror_row(id, epoch);
        row.lsn = lsn as u64;
        row
    };
    let first: Vec<_> = (1..=5).map(|lsn| row(id[lsn - 1], lsn, 1)).collect();
    for (copy, count) in [(&owner, 3), (&peer, 5)] {
        let reply = copy.handle_replicate_range_batch(mirror_batch(&first[..count], 1));
        assert!(reply.accepted, "{}", reply.error);
    }
    let last = |lsn: usize| row(id[lsn + 1], lsn, 2);
    let mut next: Vec<_> = (4..=6).map(last).collect();
    owner.record_owner_commit("kv", 0, 2, 6, 2, &mut next);
    let stored = || {
        let _local = LocalExecGuard::enter();
        let rows = peer
            .runtime_ref()
            .unwrap()
            .exec(r#"SELECT id FROM "kv" ORDER BY id"#);
        let id = |row: &crate::storage::query::unified::UnifiedRecord| match row.get("id") {
            Some(Value::Integer(id)) => *id as u64,
            other => panic!("{other:?}"),
        };
        rows.result.records.iter().map(id).collect::<Vec<_>>()
    };
    let reply = peer.handle_replicate_range_batch(owner_batch(&owner, &next, 2));
    assert!(!reply.accepted && !reply.fenced, "confirmed {:?}", stored());
    assert!(peer.range_install_incomplete("kv", 0));
    let mut base: Vec<_> = (1..=3).map(|lsn| row(id[lsn - 1], lsn, 2)).collect();
    base.extend((4..=6).map(last));
    let copied = peer.handle_replicate_range_batch(ClusterRangeBatchRequest {
        is_range_snapshot: true,
        reset_range_before_apply: true,
        snapshot_final: true,
        snapshot_watermark_lsn: 6,
        ..owner_batch(&owner, &base, 2)
    });
    assert!(copied.accepted, "{}", copied.error);
    let reply = peer.handle_replicate_range_batch(owner_batch(&owner, &next, 2));
    assert!(reply.accepted, "{}", reply.error);
    assert_eq!(stored(), [&id[..3], &id[5..]].concat());
}

#[test]
fn a_copy_that_missed_nothing_of_its_new_owner_goes_on() {
    let owner = mirror_replica();
    let first: Vec<_> = (1..=5).map(|lsn| mirror_row(lsn, 1)).collect();
    owner.handle_replicate_range_batch(mirror_batch(&first, 1));
    for held in [4, 5] {
        let peer = mirror_replica();
        peer.handle_replicate_range_batch(mirror_batch(&first[..held], 1));
        let mut next = vec![mirror_row(6, 2)];
        owner.record_owner_commit("kv", 0, 2, 6, 2, &mut next);
        next = (1..=5)
            .map(|lsn| mirror_row(lsn, 2))
            .chain([mirror_row(6, 2)])
            .collect();
        let reply = peer.handle_replicate_range_batch(owner_batch(&owner, &next, 2));
        assert!(reply.accepted, "{held}: {}", reply.error);
    }
}

#[test]
fn live_wal_prioritizes_only_its_blocking_mirror_until_the_base_is_ready() {
    let peer = mirror_replica();
    peer.snapshot_installs.begin(None, "kv", 0, 8192).unwrap();
    let local = ("node-1".to_owned(), "kv".to_owned(), 0);
    assert!(!peer.blocks_live_wal(&local));
    let receiver = Arc::clone(&peer);
    let waiter = std::thread::spawn(move || {
        receiver.handle_replicate_range_batch(mirror_batch(&[mirror_row(2, 1)], 1))
    });
    let deadline = Instant::now() + Duration::from_secs(3);
    while !peer.blocks_live_wal(&local) {
        assert!(Instant::now() < deadline);
        std::thread::yield_now();
    }
    assert!(!peer.blocks_live_wal(&("node-3".to_owned(), "kv".to_owned(), 0)));
    assert!(!peer.blocks_live_wal(&("node-1".to_owned(), "kv".to_owned(), 1)));
    assert_eq!(peer.local_range_applied_lsn("kv", 0), 0);
    let snapshot = peer.handle_replicate_range_batch(ClusterRangeBatchRequest {
        is_range_snapshot: true,
        reset_range_before_apply: true,
        snapshot_final: true,
        snapshot_watermark_lsn: 1,
        ..mirror_batch(&[mirror_row(1, 1)], 1)
    });
    assert!(snapshot.accepted, "{}", snapshot.error);
    let ack = waiter.join().unwrap();
    assert!(ack.accepted, "{}", ack.error);
    assert_eq!(ack.range_applied_lsn, 2);
    assert!(!peer.blocks_live_wal(&local));
}

#[test]
fn restarting_mirror_waits_for_its_snapshot_before_acknowledging_live_wal() {
    let peer = mirror_replica();
    let ack = wait_for_missing_predecessor(&peer);
    std::thread::sleep(Duration::from_millis(650));
    let snapshot = peer.handle_replicate_range_batch(ClusterRangeBatchRequest {
        is_range_snapshot: true,
        reset_range_before_apply: true,
        snapshot_final: true,
        snapshot_watermark_lsn: 1,
        ..mirror_batch(&[mirror_row(1, 1)], 1)
    });
    assert!(snapshot.accepted, "{}", snapshot.error);
    let ack = ack.join().unwrap();
    assert!(ack.accepted, "{}", ack.error);
    assert_eq!(ack.range_applied_lsn, 2);
    assert_eq!(
        peer.runtime_ref()
            .unwrap()
            .db()
            .store()
            .get_collection("kv")
            .unwrap()
            .count(),
        2
    );
}

#[test]
fn stopping_the_node_ends_the_wait_for_a_preceding_batch() {
    let peer = mirror_replica();
    let ack = wait_for_missing_predecessor(&peer);
    let ack = reply_after_stop(&peer, ack);
    assert!(ack.error.contains("node stopped"), "{}", ack.error);
    assert_eq!(peer.local_range_applied_lsn("kv", 0), 0);
    let started = Instant::now();
    let late = peer.handle_replicate_range_batch(mirror_batch(&[mirror_row(3, 1)], 1));
    assert!(!late.accepted && !late.fenced, "{late:?}");
    assert!(started.elapsed() < Duration::from_millis(2_500));
}

#[test]
fn stopping_the_node_ends_the_wait_on_a_mirror_that_was_replaced() {
    let peer = mirror_replica();
    let ack = wait_for_missing_predecessor(&peer);
    peer.range_mirrors.lock().remove(&("kv".to_owned(), 0));
    reply_after_stop(&peer, ack);
}

#[test]
fn stopping_the_node_ends_the_wait_for_a_base_snapshot() {
    let peer = mirror_replica();
    peer.snapshot_installs.begin(None, "kv", 0, 8192).unwrap();
    let local = ("node-1".to_owned(), "kv".to_owned(), 0);
    let receiver = Arc::clone(&peer);
    let ack = std::thread::spawn(move || {
        receiver.handle_replicate_range_batch(mirror_batch(&[mirror_row(2, 1)], 1))
    });
    let deadline = Instant::now() + Duration::from_secs(3);
    while !peer.blocks_live_wal(&local) {
        assert!(Instant::now() < deadline);
        std::thread::yield_now();
    }
    reply_after_stop(&peer, ack);
    assert!(!peer.blocks_live_wal(&local));
    assert_eq!(peer.blocked_mirror_writes.load(Ordering::Acquire), 0);
}

#[test]
fn stopping_the_node_ends_the_wait_for_a_new_owner() {
    let peer = mirror_replica();
    peer.supervisor.attach_cluster_coordinator(&peer);
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let id = CollectionId::new("kv").unwrap();
    let owner = peer
        .catalog_snapshot()
        .range(&id, RangeId::new(0))
        .unwrap()
        .owner()
        .clone();
    let started = Instant::now();
    let changed = rt.block_on(async {
        let until = Instant::now() + Duration::from_secs(20);
        let wait = peer.wait_for_read_reassignment(&id, &[0], &owner, until);
        let stop = async {
            tokio::time::sleep(Duration::from_millis(50)).await;
            peer.supervisor.stop();
        };
        tokio::join!(wait, stop).0
    });
    assert!(!changed);
    assert!(started.elapsed() < Duration::from_secs(10));
}

#[test]
fn newer_snapshot_cannot_acknowledge_a_waiting_write_from_an_old_epoch() {
    let peer = mirror_replica();
    let ack = wait_for_missing_predecessor(&peer);
    let snapshot = peer.handle_replicate_range_batch(ClusterRangeBatchRequest {
        is_range_snapshot: true,
        reset_range_before_apply: true,
        snapshot_final: true,
        snapshot_watermark_lsn: 2,
        ..mirror_batch(&[mirror_row(1, 2)], 2)
    });
    assert!(snapshot.accepted, "{}", snapshot.error);
    let ack = ack.join().unwrap();
    assert!(
        !ack.accepted && !ack.fenced,
        "expected uncertain outcome, got {ack:?}"
    );
}

#[test]
fn removed_mirror_cannot_publish_progress_after_waking_up() {
    let peer = mirror_replica();
    let ack = wait_for_missing_predecessor(&peer);
    let mirror = peer.range_mirror_state("kv", 0);
    let mut state = mirror.state.lock();
    let catalog = peer.catalog_snapshot();
    let range = catalog
        .range(&CollectionId::new("kv").unwrap(), RangeId::new(0))
        .unwrap()
        .update_replicas(vec![node_identity_for_id("node-3")]);
    peer.apply_catalog_event(ClusterCatalogEvent::UpdateRange {
        range: WireRangeOwnership::from_range(&range),
    });
    state.last_epoch = 1;
    state.last_term = 1;
    state.applier.set_snapshot_watermark(1, 2);
    state.pending.clear();
    mirror.applied_cv.notify_all();
    drop(state);
    let ack = ack.join().unwrap();
    assert!(!ack.accepted && !ack.fenced);
    assert_eq!(peer.local_range_applied_lsn("kv", 0), 0);
}

#[test]
fn a_copy_without_room_on_its_disk_confirms_nothing() {
    let folder = tempfile::tempdir().unwrap();
    let options = crate::RedDBOptions::persistent(folder.path().join("copy.rdb"))
        .with_storage_profile(crate::StorageDeployPreset::Cluster.selection())
        .unwrap();
    let peer = mirror_replica_of(RedDBRuntime::with_options(options).unwrap());
    let store = peer.runtime_ref().unwrap().db().store();
    let batch = |lsn| mirror_batch(&[mirror_row(lsn, 1)], 1);
    let frame = |lsn| ClusterRangeStreamFrame {
        seq: lsn,
        collection: "kv".into(),
        range_id: 0,
        term: 1,
        ownership_epoch: 1,
        owner_id: "node-2".into(),
        change_records_binary: encode_change_batch_binary(&[mirror_row(lsn, 1)]),
        epoch_first_lsn: 0,
        previous_epoch: 0,
        ..Default::default()
    };
    let first = peer.handle_replicate_range_batch(batch(1));
    assert!(first.accepted, "{}", first.error);
    store.set_free_disk_for_test(Some(1));
    let reply = peer.handle_replicate_range_batch(batch(2));
    assert!(!reply.accepted && !reply.fenced, "{reply:?}");
    assert!(reply.error.contains("the disk is almost full"), "{reply:?}");
    assert_eq!(reply.range_applied_lsn, 1);
    for ack in peer.handle_replicate_range_stream_batch(vec![frame(2), frame(3)]) {
        assert!(!ack.accepted && !ack.fenced, "{ack:?}");
        assert_eq!(ack.range_applied_lsn, 1);
    }
    assert!(store.get("kv", EntityId::new(2)).is_none());
    assert_eq!(store.write_failure(), None, "no restart is needed");
    store.set_free_disk_for_test(None);
    let reply = peer.handle_replicate_range_batch(batch(2));
    assert!(reply.accepted, "{}", reply.error);
    let acks = peer.handle_replicate_range_stream_batch(vec![frame(3)]);
    assert!(acks.iter().all(|ack| ack.accepted), "{acks:?}");
    for id in 1..=3 {
        assert!(store.get("kv", EntityId::new(id)).is_some());
    }
}

#[test]
fn range_snapshot_must_not_erase_newer_writes() {
    let peer = mirror_replica();
    let rows = (1..=3).map(|lsn| mirror_row(lsn, 1)).collect::<Vec<_>>();
    let reply = peer.handle_replicate_range_batch(mirror_batch(&rows, 1));
    assert!(reply.accepted, "{}", reply.error);
    let stale = peer.handle_replicate_range_batch(ClusterRangeBatchRequest {
        is_range_snapshot: true,
        reset_range_before_apply: true,
        snapshot_final: true,
        snapshot_watermark_lsn: 2,
        ..mirror_batch(&[], 1)
    });
    assert!(!stale.accepted, "stale reset was acknowledged");
    assert_eq!(stale.range_applied_lsn, 3);
    let store = peer.runtime_ref().unwrap().db().store();
    assert!(store.get("kv", EntityId::new(3)).is_some());
}

#[test]
fn range_snapshot_reports_pending_failure_and_preserves_the_suffix() {
    let peer = mirror_replica();
    let mut bad = mirror_row(2, 1);
    bad.entity_bytes = Some(vec![0xff]);
    let pending = mirror_batch(&[bad, mirror_row(3, 1)], 1);
    assert!(!peer.handle_replicate_range_batch(pending).accepted);
    let reply = peer.handle_replicate_range_batch(ClusterRangeBatchRequest {
        is_range_snapshot: true,
        reset_range_before_apply: true,
        snapshot_final: true,
        snapshot_watermark_lsn: 1,
        ..mirror_batch(&[mirror_row(1, 1)], 1)
    });
    assert!(!reply.accepted && !reply.fenced, "unexpected ACK {reply:?}");
    assert_eq!(reply.range_applied_lsn, 1);
    let retry = peer.handle_replicate_range_batch(mirror_batch(&[mirror_row(2, 1)], 1));
    assert!(retry.accepted, "{}", retry.error);
    assert_eq!(retry.range_applied_lsn, 3);
    let store = peer.runtime_ref().unwrap().db().store();
    for id in 1..=3 {
        assert!(store.get("kv", EntityId::new(id)).is_some());
    }
}

#[test]
fn range_snapshot_checks_authority_before_reset_and_restarts_after_failed_apply() {
    let peer = mirror_replica();
    let row = mirror_row(1, 1);
    assert!(
        peer.handle_replicate_range_batch(mirror_batch(&[row.clone()], 1))
            .accepted
    );
    let snapshot = |row: ChangeRecord| ClusterRangeBatchRequest {
        is_range_snapshot: true,
        reset_range_before_apply: true,
        snapshot_final: true,
        snapshot_watermark_lsn: 1,
        ..mirror_batch(&[row], 1)
    };
    let mut wrong = row.clone();
    wrong.range_id = Some(1);
    assert!(peer.handle_replicate_range_batch(snapshot(wrong)).fenced);
    assert_eq!(peer.local_range_applied_lsn("kv", 0), 1);
    let mut invalid = row.clone();
    invalid.entity_bytes = Some(vec![0xff]);
    assert!(
        !peer
            .handle_replicate_range_batch(snapshot(invalid))
            .accepted
    );
    assert_eq!(peer.local_range_applied_lsn("kv", 0), 0);
    let continuation = ClusterRangeBatchRequest {
        reset_range_before_apply: false,
        ..snapshot(row.clone())
    };
    assert!(!peer.handle_replicate_range_batch(continuation).accepted);
    assert!(peer.handle_replicate_range_batch(snapshot(row)).accepted);
    assert_eq!(peer.local_range_applied_lsn("kv", 0), 1);
}

#[test]
fn topology_reports_only_complete_local_copies_at_the_projected_placement() {
    use crate::json::Value as Json;
    let peer = mirror_replica();
    let applied = || {
        let topology = peer.topology_json("kv");
        let range = topology["ranges"]
            .as_array()
            .unwrap()
            .iter()
            .find(|r| r["range_id"].as_u64() == Some(0))
            .unwrap();
        range.get("local_applied_lsn").unwrap().clone()
    };
    assert_eq!(applied(), Json::String("0".into()));
    peer.record_local_range_watermark("kv", 0, 1, u64::MAX, 1);
    assert_eq!(applied(), Json::String(u64::MAX.to_string()));
    let mut projected = peer
        .build_topology_reply("kv")
        .ranges
        .into_iter()
        .find(|r| r.range_id == 0)
        .unwrap();
    projected.ownership_epoch += 1;
    assert_eq!(peer.topology_local_applied_lsn(&projected), None);
    projected.ownership_epoch -= 1;
    projected.owner_id = "node-3".into();
    assert_eq!(peer.topology_local_applied_lsn(&projected), None);
    peer.snapshot_installs.begin(None, "kv", 0, 8192).unwrap();
    assert_eq!(applied(), Json::Null);
    peer.snapshot_installs.finish(None, "kv", 0, 8192).unwrap();
    assert_eq!(applied(), Json::String(u64::MAX.to_string()));
    let catalog = peer.catalog_snapshot();
    let range = catalog
        .range(&CollectionId::new("kv").unwrap(), RangeId::new(0))
        .unwrap();
    let vacant = range.update_replicas([node_identity_for_id("node-3")]);
    peer.apply_catalog_event(ClusterCatalogEvent::UpdateRange {
        range: WireRangeOwnership::from_range(&vacant),
    });
    assert_eq!(applied(), Json::Null);
}

#[test]
fn retrying_an_interrupted_snapshot_does_not_rewrite_its_verified_prefix() {
    let peer = mirror_replica();
    let chunk = |lsn: u64, timestamp: u64| {
        let mut row = mirror_row(lsn, 1);
        row.timestamp = timestamp;
        ClusterRangeBatchRequest {
            is_range_snapshot: true,
            reset_range_before_apply: lsn == 1,
            snapshot_watermark_lsn: 3,
            snapshot_final: lsn == 3,
            ..mirror_batch(&[row], 1)
        }
    };
    let send = |lsn, timestamp| {
        let reply = peer.handle_replicate_range_batch(chunk(lsn, timestamp));
        assert!(reply.accepted, "{}", reply.error);
        reply.range_applied_lsn
    };
    send(1, 10);
    send(2, 10);
    let coll = peer
        .runtime_ref()
        .unwrap()
        .db()
        .store()
        .get_collection("kv")
        .unwrap();
    let revisions = coll.checkpoint_revisions();
    send(1, 20);
    assert_eq!(coll.checkpoint_revisions(), revisions);
    send(2, 20);
    assert_eq!(coll.checkpoint_revisions(), revisions);
    assert!(peer.range_install_incomplete("kv", 0));
    assert_eq!(peer.local_range_applied_lsn("kv", 0), 0);
    assert_eq!(send(3, 20), 3);
    assert!(!peer.range_install_incomplete("kv", 0));
    assert_eq!(coll.count(), 3);
}

#[test]
fn snapshot_replay_cannot_skip_a_previously_applied_chunk_or_mix_images() {
    for changed in [false, true] {
        let peer = mirror_replica();
        let batch = |lsn| ClusterRangeBatchRequest {
            is_range_snapshot: true,
            reset_range_before_apply: lsn == 1,
            snapshot_watermark_lsn: 3,
            snapshot_final: lsn == 3,
            ..mirror_batch(&[mirror_row(lsn, 1)], 1)
        };
        for lsn in [1, 2, 1] {
            assert!(peer.handle_replicate_range_batch(batch(lsn)).accepted);
        }
        let mut bad = batch(3);
        if changed {
            let mut row = mirror_row(2, 1);
            row.entity_bytes = mirror_row(4, 1).entity_bytes;
            bad = batch(2);
            bad.change_records_binary = encode_change_batch_binary(&[row]);
        }
        assert!(!peer.handle_replicate_range_batch(bad).accepted);
        assert!(!peer.handle_replicate_range_batch(batch(3)).accepted);
        assert!(peer.range_install_incomplete("kv", 0));
        for lsn in 1..=3 {
            assert!(peer.handle_replicate_range_batch(batch(lsn)).accepted);
        }
        assert_eq!(peer.local_range_applied_lsn("kv", 0), 3);
    }
}

#[test]
fn partial_snapshot_withdraws_even_zero_lsn_promotion_evidence() {
    let peer = mirror_replica();
    let range = peer
        .catalog
        .read()
        .range(&CollectionId::new("kv").unwrap(), RangeId::new(0))
        .unwrap()
        .clone();
    let advertised = || {
        peer.local_range_watermarks_proto()
            .into_iter()
            .find(|wm| wm.collection == "kv" && wm.range_id == 0)
            .map(|wm| wm.applied_lsn)
    };
    assert_eq!(peer.promotion_watermark(&range, "node-3"), None);
    assert_eq!(advertised(), Some(0));
    let key = ("node-1".to_string(), "kv".to_string(), 0);
    peer.active_backfills.lock().insert(key.clone());
    assert_eq!(advertised(), None);
    peer.active_backfills.lock().remove(&key);
    let reset = ClusterRangeBatchRequest {
        is_range_snapshot: true,
        reset_range_before_apply: true,
        snapshot_watermark_lsn: 2,
        ..mirror_batch(&[mirror_row(1, 1)], 1)
    };
    assert!(peer.handle_replicate_range_batch(reset).accepted);
    assert_eq!(advertised(), None);
    assert_eq!(peer.promotion_watermark(&range, "node-1"), None);
    let finish = ClusterRangeBatchRequest {
        is_range_snapshot: true,
        snapshot_final: true,
        snapshot_watermark_lsn: 2,
        ..mirror_batch(&[mirror_row(2, 1)], 1)
    };
    assert!(peer.handle_replicate_range_batch(finish).accepted);
    assert_eq!(advertised(), Some(2));
}

#[tokio::test]
async fn partial_snapshot_cannot_become_a_backfill_source() {
    let peer = mirror_replica();
    let reset = ClusterRangeBatchRequest {
        is_range_snapshot: true,
        reset_range_before_apply: true,
        snapshot_watermark_lsn: 2,
        ..mirror_batch(&[mirror_row(1, 1)], 1)
    };
    assert!(peer.handle_replicate_range_batch(reset).accepted);
    let error = peer
        .stream_range_snapshot_to_peer("kv", 0, "node-3", "127.0.0.1:0")
        .await
        .expect_err("incomplete source");
    assert!(error.to_string().contains("snapshot incomplete"));
}

#[test]
fn completing_a_second_snapshot_invalidates_an_overlapping_read() {
    let peer = mirror_replica();
    let installs = &peer.snapshot_installs;
    installs.begin(None, "kv", 0, 8192).unwrap();
    let before = peer.collection_read_generation("kv");
    installs.begin(None, "kv", 1, 16384).unwrap();
    installs.finish(None, "kv", 1, 16384).unwrap();
    assert!(peer.check_read_generation("kv", before).is_err());
    assert!(peer.range_install_incomplete("kv", 0));
}

#[test]
fn split_during_snapshot_fences_both_children_and_rejects_parent_finish() {
    let peer = mirror_replica();
    let catalog = peer.catalog_snapshot();
    let coll = CollectionId::new("kv").unwrap();
    let range = catalog.range(&coll, RangeId::new(0)).unwrap();
    let parent = WireRangeOwnership::from_range(range);
    let installs = &peer.snapshot_installs;
    installs.begin(None, "kv", 0, parent.slot_end).unwrap();
    let split = parent.slot_end / 2;
    let retained = WireRangeOwnership {
        slot_end: split,
        ..parent.clone()
    };
    let moved = WireRangeOwnership {
        range_id: 2,
        slot_start: split,
        ..parent.clone()
    };
    installs.split(&retained, &moved);
    assert!(installs.finish(None, "kv", 0, parent.slot_end).is_err());
    installs.finish(None, "kv", 0, split).unwrap();
    assert!(peer.range_install_incomplete("kv", 2));
    assert!(!peer.range_install_incomplete("kv", 0));
}

#[test]
fn displaced_mirror_fence_does_not_block_document_projections() {
    let rt = RedDBRuntime::in_memory().unwrap();
    rt.exec(r#"CREATE DOCUMENT "kv""#);
    rt.exec(r#"INSERT INTO "kv" DOCUMENT VALUES ({"pet":1,"anexo":"Luna"})"#);
    let (peer, lower, upper) = two_mirrored_ranges(rt.clone());
    assert!(peer.runtime.set(rt).is_ok());
    peer.shard_columns
        .write()
        .insert("kv".into(), DOCUMENT_SHARD_COLUMN.into());
    let slot = hash_shard_key_to_slot(&native_document_key(&Value::Null)).value();
    let (owned, mirror) = if slot < 8192 {
        (lower, upper)
    } else {
        (upper, lower)
    };
    let apply = |range: &RangeOwnership| {
        peer.apply_catalog_event(ClusterCatalogEvent::UpdateRange {
            range: WireRangeOwnership::from_range(range),
        });
    };
    let other = node_identity_for_id("node-3");
    apply(&owned.transfer_to(peer.local_identity.clone(), [other.clone()]));
    let wire = WireRangeOwnership::from_range(&mirror);
    peer.snapshot_installs
        .begin(None, "kv", wire.range_id, wire.slot_end)
        .unwrap();
    let read = |sql: &str| peer.intercept_query(sql, &[], None, 0, true);
    let scan = r#"SELECT anexo FROM "kv" LIMIT 5"#;
    let blocked = || {
        assert!(matches!(
            read(scan),
            Err(RedDBError::Query(msg)) if msg == SCATTER_UNAVAILABLE
        ));
    };
    blocked();
    let removed = mirror.update_replicas([other.clone()]);
    apply(&removed);
    let count = read(r#"SELECT COUNT(*) FROM "kv""#).unwrap().unwrap();
    assert_eq!(extract_count_star(&count), Some(1));
    for sql in [scan, r#"SELECT anexo FROM "kv" WHERE pet = 1 LIMIT 5"#] {
        let result = read(sql).unwrap().unwrap().result;
        assert_eq!(result.records.len(), 1);
        assert_eq!(result.records[0].get("anexo"), Some(&Value::text("Luna")));
        assert_eq!(result.columns, ["anexo"]);
    }
    assert!(peer.range_install_incomplete("kv", wire.range_id));
    let _staged = peer.range_mirror_state("kv", wire.range_id);
    blocked();
    apply(&removed.update_replicas([peer.local_identity.clone(), other]));
    blocked();
}

#[test]
fn partial_snapshot_fences_only_the_affected_owner_range() {
    let peer = mirror_replica();
    let snapshot = ClusterRangeBatchRequest {
        is_range_snapshot: true,
        reset_range_before_apply: true,
        snapshot_watermark_lsn: 2,
        ..mirror_batch(&[mirror_row(1, 1)], 1)
    };
    assert!(peer.handle_replicate_range_batch(snapshot).accepted);
    let coll = CollectionId::new("kv").unwrap();
    let promote = |id| {
        let range = peer
            .catalog_snapshot()
            .range(&coll, RangeId::new(id))
            .unwrap()
            .transfer_to(
                peer.local_identity.clone(),
                [
                    node_identity_for_id("node-2"),
                    node_identity_for_id("node-3"),
                ],
            );
        peer.apply_catalog_event(ClusterCatalogEvent::UpdateRange {
            range: WireRangeOwnership::from_range(&range),
        });
        range.epoch()
    };
    let local = |sql: &str| {
        let cuts = peer.owned_range_cuts_now(&coll);
        let cut_policy = encode_leg_cut_v1("", "kv", peer.node_id(), &cuts);
        peer.handle_forward_query(ClusterForwardRequest {
            sql: sql.into(),
            collection: "kv".into(),
            commit_policy: cut_policy,
            local_only: true,
            hop: 1,
            ..Default::default()
        })
    };
    promote(1);
    let healthy = local(r#"SELECT id FROM "kv" WHERE id = 2"#);
    assert!(healthy.ok, "{}", healthy.error);
    let ambiguous = local(r#"SELECT id AS other_id FROM "kv""#);
    assert!(!ambiguous.ok && ambiguous.rows_json.is_empty());
    let scan = local(r#"SELECT id FROM "kv""#);
    assert!(scan.ok, "{}", scan.error);
    assert_eq!(scan.served_ranges, [1]);
    assert!(decode_forward_reply_to_runtime_result("", scan)
        .unwrap()
        .result
        .records
        .is_empty());
    let epoch = promote(0);
    for sql in [
        r#"SELECT id FROM "kv" WHERE id = 1"#,
        r#"SELECT id FROM "kv""#,
        r#"SELECT COUNT(*) FROM "kv""#,
        r#"SELECT SUM(id) FROM "kv""#,
    ] {
        let reply = local(sql);
        assert!(!reply.ok && reply.rows_json.is_empty(), "{sql}: {reply:?}");
        assert!(reply.served_ranges.is_empty());
    }
    assert!(local(r#"SELECT id FROM "kv" WHERE id = 2"#).ok);
    let result = peer.execute_local_range_write::<(), std::iter::Empty<_>>(
        &coll,
        b"1",
        RangeId::new(0),
        epoch,
        None,
        Duration::from_millis(CLUSTER_RPC_TIMEOUT_MS),
        || panic!("partial owner mutated storage"),
    );
    assert!(matches!(result, Err(RedDBError::Query(msg)) if msg == OWNER_UNAVAILABLE));
}

#[test]
fn incomplete_mirror_cannot_export_a_range_archive() {
    let peer = mirror_replica();
    let snapshot = ClusterRangeBatchRequest {
        is_range_snapshot: true,
        reset_range_before_apply: true,
        snapshot_watermark_lsn: 2,
        ..mirror_batch(&[mirror_row(1, 1)], 1)
    };
    assert!(peer.handle_replicate_range_batch(snapshot).accepted);
    let archive = peer.handle_export_range_archive(ClusterExportRangeArchiveRequest {
        collection: "kv".into(),
        range_id: 0,
        ..Default::default()
    });
    assert!(!archive.ok && archive.compressed_payload.is_empty());
}

#[test]
fn range_snapshot_defers_live_writes_until_matching_final() {
    let peer = mirror_replica();
    let snapshot = ClusterRangeBatchRequest {
        is_range_snapshot: true,
        reset_range_before_apply: true,
        snapshot_watermark_lsn: 2,
        ..mirror_batch(&[mirror_row(1, 1)], 1)
    };
    assert!(peer.handle_replicate_range_batch(snapshot.clone()).accepted);
    let live = mirror_batch(&[mirror_row(1, 1)], 1);
    let blocked = peer.handle_replicate_range_batch(live.clone());
    assert!(
        !blocked.accepted,
        "live write acknowledged on partial snapshot"
    );
    let finish = ClusterRangeBatchRequest {
        reset_range_before_apply: false,
        snapshot_final: true,
        change_records_binary: encode_change_batch_binary(&[mirror_row(2, 1)]),
        ..snapshot
    };
    let other = ClusterRangeBatchRequest {
        snapshot_watermark_lsn: 5,
        ..finish.clone()
    };
    assert!(!peer.handle_replicate_range_batch(other).accepted);
    let empty = ClusterRangeBatchRequest {
        change_records_binary: Vec::new(),
        ..finish.clone()
    };
    assert!(!peer.handle_replicate_range_batch(empty).accepted);
    let gap = ClusterRangeBatchRequest {
        change_records_binary: encode_change_batch_binary(&[mirror_row(3, 1)]),
        ..finish.clone()
    };
    assert!(!peer.handle_replicate_range_batch(gap).accepted);
    let reply = peer.handle_replicate_range_batch(finish.clone());
    assert!(reply.accepted, "{}", reply.error);
    assert_eq!(reply.range_applied_lsn, 2);
    assert!(!peer.handle_replicate_range_batch(finish).accepted);
    assert!(peer.handle_replicate_range_batch(live).accepted);
    assert_eq!(peer.local_range_applied_lsn("kv", 0), 2);
    assert_eq!(peer.next_range_lsn("kv", 0), 3);
}

#[test]
fn promoted_mirror_repairs_missing_predecessor_before_acknowledging_new_write() {
    let owner = mirror_replica();
    let peer = mirror_replica();
    let first: Vec<_> = (1..=33).map(|lsn| mirror_row(lsn, 1)).collect();
    assert!(
        owner
            .handle_replicate_range_batch(mirror_batch(&first, 1))
            .accepted
    );
    assert!(
        peer.handle_replicate_range_batch(mirror_batch(&first[..32], 1))
            .accepted
    );
    let mut next = vec![mirror_row(34, 2)];
    let stalled = peer.handle_replicate_range_batch(mirror_batch(&next, 2));
    assert!(!stalled.accepted && !stalled.fenced);
    assert_eq!(stalled.range_applied_lsn, 32);
    assert!(stalled.error.contains("preceding range LSN before 34"));
    owner.record_owner_commit("kv", 0, 2, 34, 2, &mut next);
    assert_eq!(next.len(), 17);
    let reply = peer.handle_replicate_range_batch(mirror_batch(&next, 2));
    assert!(reply.accepted, "{}", reply.error);
    assert_eq!(reply.range_applied_lsn, 34);
    assert!(
        peer.handle_replicate_range_batch(mirror_batch(&next, 2))
            .accepted
    );
    assert!(
        peer.handle_replicate_range_batch(mirror_batch(&first, 1))
            .fenced
    );
    let rt = peer.runtime_ref().unwrap();
    assert_eq!(rt.exec(r#"SELECT id FROM "kv""#).result.records.len(), 34);
    for id in 1..=34 {
        assert!(rt.db().store().get("kv", EntityId::new(id)).is_some());
    }
    let fresh = mirror_replica();
    let gap = fresh.handle_replicate_range_batch(mirror_batch(&next, 2));
    assert!(!gap.accepted && !gap.fenced);
    assert_eq!(gap.range_applied_lsn, 0);
    let empty = fresh.handle_replicate_range_batch(ClusterRangeBatchRequest {
        is_range_snapshot: true,
        reset_range_before_apply: true,
        snapshot_final: true,
        ..mirror_batch(&[], 2)
    });
    assert!(empty.accepted);
    assert_eq!(empty.range_applied_lsn, 0);
    let mut following = vec![mirror_row(35, 2)];
    owner.record_owner_commit("kv", 0, 2, 35, 2, &mut following);
    assert_eq!(following.len(), 1);
}

#[test]
fn mirror_upsert_ships_the_live_successor_of_the_public_cdc_id() {
    let db = RedDBRuntime::in_memory().unwrap();
    db.exec("CREATE TABLE events (id BIGINT PRIMARY KEY, payload TEXT)");
    db.exec("INSERT INTO events (id, payload) VALUES (7, 'initial')");
    let cursor = db.cdc_current_lsn();
    db.exec(
        "INSERT INTO events (id, payload) VALUES (7, 'updated') \
         ON CONFLICT (id) DO UPDATE SET payload = EXCLUDED.payload",
    );
    let event = db
        .cdc_poll(cursor, 16)
        .into_iter()
        .find(|e| e.collection == "events")
        .unwrap();
    assert_eq!(event.operation, ChangeOperation::Update);
    let store = db.db().store();
    let row = mirror_change_entity(
        &store,
        &event.collection,
        event.operation,
        event.entity_id,
        &event.entity_kind,
    )
    .unwrap()
    .unwrap();
    assert_eq!(row.logical_id().raw(), event.entity_id);
    assert_ne!(row.id.raw(), event.entity_id);
    assert_eq!(row.xmax, 0);
}

#[test]
fn kv_put_uses_the_key_to_select_the_compressed_third_copy() {
    let dir = tempfile::tempdir().unwrap();
    let db = RedDBRuntime::with_options(
        crate::RedDBOptions::persistent(dir.path().join("kv.rdb"))
            .with_storage_profile(crate::StorageDeployPreset::Cluster.selection())
            .unwrap(),
    )
    .unwrap();
    let (coord, _, _) = two_mirrored_ranges(RedDBRuntime::in_memory().unwrap());
    let policy = serde_json::from_value(serde_json::json!({
        "collection": "kv", "replication_factor": 3, "compress_third_replica": true
    }))
    .unwrap();
    coord.apply_catalog_event(ClusterCatalogEvent::SetTieringPolicy { policy });
    let store = db.db().store();
    assert!(store
        .checkpoint_compression
        .set(Box::new(move |name| coord.third_replica_rows(name)))
        .is_ok());
    db.exec(r#"CREATE KV "kv""#);
    let payload = "sensor-reading:".repeat(80);
    for upper in [false, true] {
        let key = (0..1000)
            .map(|n| format!("item{n}"))
            .find(|key| (hash_shard_key_to_slot(key.as_bytes()).value() >= 8192) == upper)
            .unwrap();
        db.exec(&format!(r#"KV PUT "kv".{key} = '{payload}'"#));
    }
    db.checkpoint().unwrap();
    let tree = store.get_or_create_btree("kv").unwrap();
    let mut cursor = tree.cursor_first().unwrap();
    let mut lengths = Vec::new();
    while let Some((_, bytes)) = cursor.next().unwrap() {
        let (entity, _) =
            UnifiedStore::deserialize_entity_record(&bytes, store.format_version()).unwrap();
        let row = entity.data.as_row().unwrap();
        let key = row.get_field("key").unwrap().display_string();
        let upper = hash_shard_key_to_slot(key.as_bytes()).value() >= 8192;
        assert_eq!(row.get_field("value"), Some(&Value::text(payload.clone())));
        lengths.push((upper, bytes.len()));
    }
    lengths.sort_unstable();
    assert_eq!(lengths.len(), 2);
    assert!(
        matches!(lengths[..], [(false, 1200..), (true, ..=255)]),
        "{lengths:?}"
    );
}

#[test]
fn compressed_third_replica_selects_by_range_and_reopens_without_a_coordinator() {
    use reddb_file::native_value::ReplicaCompression::{Dense, Fast};
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("third.rdb");
    let payload = Value::text("sensor-reading:".repeat(80));
    let key = |upper: bool| {
        (1..1000i64)
            .find(|n| (hash_shard_key_to_slot(n.to_string().as_bytes()).value() >= 8192) == upper)
            .unwrap()
    };
    {
        let runtime = RedDBRuntime::with_options(crate::RedDBOptions::in_memory()).unwrap();
        let (coord, _, _) = two_mirrored_ranges(runtime);
        let store = UnifiedStore::open(&path).unwrap();
        let selector = Arc::clone(&coord);
        assert!(store
            .checkpoint_compression
            .set(Box::new(move |name| selector.third_replica_rows(name)))
            .is_ok());
        store.create_collection("kv").unwrap();
        let set_policy = |dense: bool| {
            let policy = serde_json::from_value(serde_json::json!({
                "collection": "kv", "replication_factor": 3,
                "compress_third_replica": dense, "enabled": false
            }))
            .unwrap();
            coord.apply_catalog_event(ClusterCatalogEvent::SetTieringPolicy { policy });
        };
        let insert = |id, upper| {
            let row = crate::storage::UnifiedEntity::table_row(
                EntityId::new(id),
                "kv",
                id,
                vec![Value::Integer(key(upper)), payload.clone()],
            );
            store.insert("kv", row).unwrap();
        };
        let sizes = || {
            store.persist().unwrap();
            let tree = store.get_or_create_btree("kv").unwrap();
            let mut cursor = tree.cursor_first().unwrap();
            let mut lengths = Vec::new();
            while let Some((_, bytes)) = cursor.next().unwrap() {
                lengths.push(bytes.len());
            }
            lengths
        };
        set_policy(true);
        insert(1, false);
        insert(2, true);
        let initial = sizes();
        eprintln!("RF3 checkpoint row bytes [normal, dense]: {initial:?}");
        assert!(initial[0] > 1200 && initial[1] < 200);
        let snapshot = store.to_binary_dump_bytes().expect("encode test snapshot");
        let restored = UnifiedStore::load_from_bytes(&snapshot).unwrap();
        let row = restored.get("kv", EntityId::new(2)).unwrap();
        assert_eq!(row.data.as_row().unwrap().columns[1], payload);
        let select = coord.third_replica_rows("kv").unwrap();
        assert_eq!(select(&row), Some(Dense));
        let first = coord.track_write();
        let second = coord.track_write();
        assert_eq!(select(&row), Some(Fast));
        assert_eq!(select(&restored.get("kv", EntityId::new(1)).unwrap()), None);
        drop(first);
        assert_eq!(select(&row), Some(Fast));
        let fast = store.to_binary_dump_bytes().expect("encode test snapshot");
        let busy = UnifiedStore::load_from_bytes(&fast).unwrap();
        let saved = busy.get("kv", EntityId::new(2)).unwrap();
        assert_eq!(saved.data.as_row().unwrap().columns[1], payload);
        drop(second);
        assert_eq!(select(&row), Some(Dense));
        set_policy(false);
        assert!(coord.third_replica_rows("kv").is_none());
        assert!(
            store
                .to_binary_dump_bytes()
                .expect("encode test snapshot")
                .len()
                > snapshot.len() + 1000
        );
        insert(3, true);
        assert!(sizes()[2] > 1200);
        set_policy(true);
        insert(4, true);
        let _write = coord.track_write();
        assert!(sizes()[3] < 200);
    }
    let reopened = UnifiedStore::open(&path).unwrap();
    for id in 1..=4 {
        let row = reopened.get("kv", EntityId::new(id)).unwrap();
        assert_eq!(row.data.as_row().unwrap().columns[1], payload);
    }
}

#[test]
fn snapshot_apply_gate_bounds_concurrency_and_unblocks_on_drop() {
    let gate = Arc::new(SnapshotApplyGate::new(2));
    let p1 = gate
        .acquire(Duration::from_millis(50), || false)
        .expect("first permit");
    let p2 = gate
        .acquire(Duration::from_millis(50), || false)
        .expect("second permit");
    assert!(
        gate.acquire(Duration::from_millis(30), || false).is_none(),
        "third concurrent snapshot apply must wait/timeout when saturated"
    );
    let gate_bg = Arc::clone(&gate);
    let handle = std::thread::spawn(move || {
        let _p3 = gate_bg
            .acquire(Duration::from_secs(2), || false)
            .expect("unblocked once a permit drops");
    });
    std::thread::sleep(Duration::from_millis(25));
    drop(p1);
    handle.join().unwrap();
    drop(p2);
    assert_eq!(*gate.active.lock(), 0);
}

#[test]
fn snapshot_apply_gate_lets_waiters_go_when_the_node_stops() {
    let gate = SnapshotApplyGate::new(1);
    let _held = gate.acquire(Duration::from_millis(50), || false).unwrap();
    let stopped = AtomicBool::new(false);
    let started = Instant::now();
    std::thread::scope(|scope| {
        let waiter = scope.spawn(|| {
            gate.acquire(Duration::from_secs(20), || stopped.load(Ordering::Acquire))
                .is_none()
        });
        std::thread::sleep(Duration::from_millis(50));
        stopped.store(true, Ordering::Release);
        gate.wake_all();
        assert!(waiter.join().unwrap());
    });
    assert!(started.elapsed() < Duration::from_secs(10));
}

#[test]
fn snapshot_apply_gate_set_limit_updates_capacity_and_wakes_waiters() {
    let gate = SnapshotApplyGate::new(1);
    assert_eq!(gate.current_limit(), 1);
    let _g1 = gate
        .acquire(Duration::from_millis(20), || false)
        .expect("first slot acquired");
    assert!(
        gate.acquire(Duration::from_millis(10), || false).is_none(),
        "second slot should block while limit=1"
    );
    gate.set_limit(3);
    assert_eq!(gate.current_limit(), 3);
    let _g2 = gate
        .acquire(Duration::from_millis(20), || false)
        .expect("second slot acquired after raising limit");
    let _g3 = gate
        .acquire(Duration::from_millis(20), || false)
        .expect("third slot acquired after raising limit");
    assert!(
        gate.acquire(Duration::from_millis(10), || false).is_none(),
        "fourth slot should block while limit=3"
    );
}

#[test]
fn b09_readiness_snapshot_reflects_incomplete_snapshot_installs() {
    let installs = snapshot_installs::SnapshotInstalls::default();
    assert_eq!(installs.incomplete_count(), 0);
    installs.begin(None, "orders", 0, 8192).expect("begin 0");
    installs.begin(None, "orders", 1, 16384).expect("begin 1");
    assert_eq!(installs.incomplete_count(), 2);
    installs.finish(None, "orders", 0, 8192).expect("finish 0");
    assert_eq!(installs.incomplete_count(), 1);
    assert!(!installs.were_all_finished());
    installs.finish(None, "orders", 1, 16384).expect("finish 1");
    assert_eq!(installs.incomplete_count(), 0);
    installs
        .begin(None, "orders", 0, 8192)
        .expect("begin again");
    assert_eq!(installs.incomplete_count(), 1);
    assert!(installs.were_all_finished());
}

#[tokio::test]
async fn replicate_range_stream_batch_coalesces_multi_range_into_single_fsync_and_fences_stale_epoch(
) {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("mirror_stream.rdb");
    let opts = crate::api::RedDBOptions::persistent(&path)
        .with_durability_mode(crate::api::DurabilityMode::WalDurableGrouped);
    let rt = RedDBRuntime::with_options(opts).expect("open mirror runtime");
    rt.exec("CREATE TABLE m_a (id INT PRIMARY KEY, v TEXT)");
    rt.exec("CREATE TABLE m_b (id INT PRIMARY KEY, v TEXT)");
    let sup_cfg = crate::replication::supervisor::SupervisorConfig::from_failover_profile(
        "n2",
        "http://127.0.0.1:19992",
        vec![crate::replication::supervisor::SupervisorPeer::data(
            "n2",
            "http://127.0.0.1:19992",
        )],
        crate::replication::FailoverProfile::AGGRESSIVE,
    )
    .with_mode(crate::replication::supervisor::SupervisorMode::ShardedCluster);
    let sup = crate::replication::supervisor::SupervisorNode::new_data(rt.clone(), sup_cfg);
    let coord = LiveClusterCoordinator::new(
        ClusterConfig::new("test", "n2", "127.0.0.1:19992", "", "", vec![]),
        Arc::clone(&sup),
    );
    coord
        .attach_runtime(rt.clone(), tokio::runtime::Handle::current())
        .expect("attach runtime");
    let store = rt.db().store();
    let fmt = store.format_version();
    let make_rec = |coll: &str, range_id: u64, epoch: u64, lsn: u64, eid: u64| {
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
            term: 1,
            lsn,
            timestamp: 1000,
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
    };
    let f1 = ClusterRangeStreamFrame {
        seq: 10,
        collection: "m_a".into(),
        range_id: 1,
        term: 1,
        ownership_epoch: 2,
        owner_id: "n1".into(),
        change_records_binary: encode_change_batch_binary(&[make_rec("m_a", 1, 2, 1, 1001)]),
        ..Default::default()
    };
    let f2 = ClusterRangeStreamFrame {
        seq: 11,
        collection: "m_a".into(),
        range_id: 1,
        term: 1,
        ownership_epoch: 2,
        owner_id: "n1".into(),
        change_records_binary: encode_change_batch_binary(&[make_rec("m_a", 1, 2, 2, 1002)]),
        ..Default::default()
    };
    let f3 = ClusterRangeStreamFrame {
        seq: 12,
        collection: "m_b".into(),
        range_id: 2,
        term: 1,
        ownership_epoch: 2,
        owner_id: "n1".into(),
        change_records_binary: encode_change_batch_binary(&[make_rec("m_b", 2, 2, 1, 2001)]),
        ..Default::default()
    };
    let fsyncs_before = store.wal_fsync_count();
    let acks = coord.handle_replicate_range_stream_batch(vec![f1, f2, f3]);
    let fsyncs_after = store.wal_fsync_count();
    assert_eq!(acks.len(), 3);
    assert!(acks.iter().all(|a| a.accepted && !a.fenced));
    assert_eq!(acks[0].seq, 10);
    assert_eq!(acks[1].seq, 11);
    assert_eq!(acks[2].seq, 12);
    assert_eq!(acks[1].range_applied_lsn, 2);
    assert_eq!(acks[2].range_applied_lsn, 1);
    assert!(
        fsyncs_after.saturating_sub(fsyncs_before) <= 1,
        "expected <= 1 coalesced WAL fsync across 3 stream frames / 2 ranges (got {})",
        fsyncs_after.saturating_sub(fsyncs_before)
    );
    assert_eq!(coord.local_range_applied_lsn("m_a", 1), 2);
    assert_eq!(coord.local_range_applied_lsn("m_b", 2), 1);
    let stale = ClusterRangeStreamFrame {
        seq: 13,
        collection: "m_a".into(),
        range_id: 1,
        term: 1,
        ownership_epoch: 2,
        owner_id: "n1".into(),
        change_records_binary: encode_change_batch_binary(&[make_rec("m_a", 1, 1, 3, 1003)]),
        ..Default::default()
    };
    let stale_acks = coord.handle_replicate_range_stream_batch(vec![stale]);
    assert_eq!(stale_acks.len(), 1);
    assert!(!stale_acks[0].accepted);
    assert!(stale_acks[0].fenced);
    assert_eq!(coord.local_range_applied_lsn("m_a", 1), 2);
    let stale_frame_epoch = ClusterRangeStreamFrame {
        seq: 14,
        collection: "m_a".into(),
        range_id: 1,
        term: 1,
        ownership_epoch: 1,
        owner_id: "n1".into(),
        change_records_binary: encode_change_batch_binary(&[make_rec("m_a", 1, 1, 3, 1004)]),
        ..Default::default()
    };
    let stale_epoch_acks = coord.handle_replicate_range_stream_batch(vec![stale_frame_epoch]);
    assert_eq!(stale_epoch_acks.len(), 1);
    assert!(!stale_epoch_acks[0].accepted);
    assert!(stale_epoch_acks[0].fenced);
    assert_eq!(coord.local_range_applied_lsn("m_a", 1), 2);
    coord
        .snapshot_installs
        .begin(None, "m_c", 3, 16_384)
        .expect("mark incomplete install");
    let incomplete_frame = ClusterRangeStreamFrame {
        seq: 15,
        collection: "m_c".into(),
        range_id: 3,
        term: 1,
        ownership_epoch: 2,
        owner_id: "n1".into(),
        change_records_binary: encode_change_batch_binary(&[make_rec("m_c", 3, 2, 1, 3001)]),
        ..Default::default()
    };
    let incomplete_acks = coord.handle_replicate_range_stream_batch(vec![incomplete_frame]);
    assert_eq!(incomplete_acks.len(), 1);
    assert!(
        !incomplete_acks[0].accepted,
        "incomplete restarting mirror must never accept live stream WAL before snapshot reset"
    );
    assert_eq!(coord.local_range_applied_lsn("m_c", 3), 0);
    assert!(matches!(
        coord.range_mirror_state("m_c", 3).state.lock().snapshot,
        SnapshotInstall::NeedsReset
    ));
    sup.attach_cluster_coordinator(&coord);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind loopback");
    let addr = format!("http://{}", listener.local_addr().expect("local addr"));
    let svc = crate::grpc::GrpcSupervisorService::new(Arc::clone(&sup));
    let srv = tokio::spawn(async move {
        let _ = tonic::transport::Server::builder()
            .add_service(svc.into_server())
            .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener))
            .await;
    });
    let (tx, rx) = tokio::sync::mpsc::channel(8);
    let mut ack_stream = sup
        .open_replicate_range_stream(
            &addr,
            tokio_stream::wrappers::ReceiverStream::new(rx),
            Duration::from_secs(5),
        )
        .await
        .expect("open bidi mirror stream");
    tx.send(ClusterRangeStreamFrame {
        seq: 21,
        collection: "m_a".into(),
        range_id: 1,
        term: 1,
        ownership_epoch: 2,
        owner_id: "n1".into(),
        change_records_binary: encode_change_batch_binary(&[make_rec("m_a", 1, 2, 3, 1004)]),
        ..Default::default()
    })
    .await
    .expect("send frame 21");
    tx.send(ClusterRangeStreamFrame {
        seq: 22,
        collection: "m_b".into(),
        range_id: 2,
        term: 1,
        ownership_epoch: 2,
        owner_id: "n1".into(),
        change_records_binary: encode_change_batch_binary(&[make_rec("m_b", 2, 2, 2, 2002)]),
        ..Default::default()
    })
    .await
    .expect("send frame 22");
    let mut got = Vec::new();
    for _ in 0..2 {
        let ack = tokio::time::timeout(Duration::from_secs(5), ack_stream.message())
            .await
            .expect("ack timeout")
            .expect("ack status")
            .expect("ack frame");
        got.push(ack);
    }
    assert_eq!(got.len(), 2);
    assert!(got.iter().all(|a| a.accepted && !a.fenced));
    assert_eq!(coord.local_range_applied_lsn("m_a", 1), 3);
    assert_eq!(coord.local_range_applied_lsn("m_b", 2), 2);
    drop(tx);
    srv.abort();
}

struct B32MirrorOracle {
    durable_contiguous: HashMap<(String, u64), u64>,
    min_authority: HashMap<(String, u64), (u64, u64)>,
    incomplete: std::collections::HashSet<(String, u64)>,
}

impl B32MirrorOracle {
    fn new() -> Self {
        Self {
            durable_contiguous: HashMap::new(),
            min_authority: HashMap::new(),
            incomplete: std::collections::HashSet::new(),
        }
    }
    fn set_incomplete(&mut self, coll: &str, range_id: u64, flag: bool) {
        let key = (coll.to_string(), range_id);
        if flag {
            self.incomplete.insert(key);
        } else {
            self.incomplete.remove(&key);
        }
    }
    fn note_durable_sync(&mut self, coll: &str, range_id: u64, lsn: u64, term: u64, epoch: u64) {
        let key = (coll.to_string(), range_id);
        let cur = self.durable_contiguous.entry(key.clone()).or_insert(0);
        *cur = (*cur).max(lsn);
        let auth = self.min_authority.entry(key).or_insert((0, 0));
        auth.0 = auth.0.max(term);
        auth.1 = auth.1.max(epoch);
    }
    fn check_ack_and_watermark(
        &self,
        coll: &str,
        range_id: u64,
        ack: &ClusterRangeStreamAck,
        observed_watermark: Option<(u64, u64, u64)>,
    ) -> Result<(), String> {
        let key = (coll.to_string(), range_id);
        let durable = self.durable_contiguous.get(&key).copied().unwrap_or(0);
        let (min_term, min_epoch) = self.min_authority.get(&key).copied().unwrap_or((0, 0));
        if self.incomplete.contains(&key) {
            if ack.accepted {
                return Err(format!(
                    "B-32 oracle violation on {coll}/{range_id}: accepted live frame seq={} on incomplete snapshot install",
                    ack.seq
                ));
            }
            if ack.range_applied_lsn > durable {
                return Err(format!(
                    "B-32 oracle violation on {coll}/{range_id}: applied_lsn={} advanced beyond durable={} on incomplete install",
                    ack.range_applied_lsn, durable
                ));
            }
        }
        if ack.accepted && ack.range_applied_lsn > durable {
            return Err(format!(
                "B-32 oracle violation on {coll}/{range_id}: positive ACK seq={} reported applied_lsn={} > durable_contiguous={durable}",
                ack.seq, ack.range_applied_lsn
            ));
        }
        if let Some((wm_term, wm_lsn, wm_epoch)) = observed_watermark {
            if wm_lsn > durable {
                return Err(format!(
                    "B-32 oracle violation on {coll}/{range_id}: published watermark lsn={wm_lsn} exceeds durable_contiguous={durable}"
                ));
            }
            if wm_term < min_term || wm_epoch < min_epoch {
                return Err(format!(
                    "B-32 oracle violation on {coll}/{range_id}: authority lowered to ({wm_term},{wm_epoch}) below ({min_term},{min_epoch})"
                ));
            }
        }
        Ok(())
    }
}

fn build_b32_mirror_fixture(
    path: &std::path::Path,
    create_tables: bool,
) -> (RedDBRuntime, Arc<LiveClusterCoordinator>) {
    let opts = crate::api::RedDBOptions::persistent(path)
        .with_durability_mode(crate::api::DurabilityMode::WalDurableGrouped);
    let rt = RedDBRuntime::with_options(opts).expect("open mirror runtime");
    if create_tables {
        rt.exec("CREATE TABLE m_a (id INT PRIMARY KEY, v TEXT)");
        rt.exec("CREATE TABLE m_b (id INT PRIMARY KEY, v TEXT)");
    }
    let sup_cfg = crate::replication::supervisor::SupervisorConfig::from_failover_profile(
        "n2",
        "http://127.0.0.1:19996",
        vec![crate::replication::supervisor::SupervisorPeer::data(
            "n2",
            "http://127.0.0.1:19996",
        )],
        crate::replication::FailoverProfile::AGGRESSIVE,
    )
    .with_mode(crate::replication::supervisor::SupervisorMode::ShardedCluster);
    let sup = crate::replication::supervisor::SupervisorNode::new_data(rt.clone(), sup_cfg);
    let coord = LiveClusterCoordinator::new(
        ClusterConfig::new("test-b32", "n2", "127.0.0.1:19996", "", "", vec![]),
        Arc::clone(&sup),
    );
    assert!(coord.runtime.set(rt.clone()).is_ok());
    assert!(coord
        .tokio_handle
        .set(tokio::runtime::Handle::current())
        .is_ok());
    (rt, coord)
}

#[tokio::test]
async fn m18_b32_mirror_retry_durability_history_replay_and_reopen() {
    use deterministic_sim::{
        CoordinatorSimHook, Decision, Point, ReplaySchedule, Schedule, ScriptedSchedule, SimConfig,
        Step,
    };
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("m18_b32.rdb");
    let (rt, coord) = build_b32_mirror_fixture(&path, true);
    let fmt = rt.db().store().format_version();
    let mut oracle = B32MirrorOracle::new();
    let base_sched = Arc::new(ScriptedSchedule::new(SimConfig::new(
        "b32_phase1_to_3",
        31,
        "m_b/2+m_a/1",
    )));
    coord.install_sim_hook(Some(CoordinatorSimHook::new(
        0,
        base_sched as Arc<dyn deterministic_sim::Schedule>,
    )));
    coord
        .snapshot_installs
        .begin(None, "m_a", 1, 1)
        .expect("mark m_a/1 install incomplete");
    oracle.set_incomplete("m_a", 1, true);
    let live_on_incomplete = ClusterRangeStreamFrame {
        seq: 1,
        collection: "m_a".into(),
        range_id: 1,
        term: 2,
        ownership_epoch: 2,
        owner_id: "n1".into(),
        change_records_binary: encode_change_batch_binary(&[make_b32_record(
            fmt, "m_a", 1, 2, 2, 1, 1001,
        )]),
        ..Default::default()
    };
    let acks = coord.handle_replicate_range_stream_batch(vec![live_on_incomplete.clone()]);
    assert_eq!(acks.len(), 1);
    assert!(!acks[0].accepted, "incomplete install must reject live WAL");
    oracle
        .check_ack_and_watermark(
            "m_a",
            1,
            &acks[0],
            coord
                .range_watermarks
                .read()
                .get(&("m_a".into(), 1))
                .copied(),
        )
        .expect("oracle: incomplete install");
    coord
        .snapshot_installs
        .finish(None, "m_a", 1, 1)
        .expect("finish install");
    coord.range_mirror_state("m_a", 1).state.lock().snapshot = SnapshotInstall::Idle;
    oracle.set_incomplete("m_a", 1, false);
    let f_b1 = ClusterRangeStreamFrame {
        seq: 10,
        collection: "m_b".into(),
        range_id: 2,
        term: 2,
        ownership_epoch: 2,
        owner_id: "n1".into(),
        change_records_binary: encode_change_batch_binary(&[make_b32_record(
            fmt, "m_b", 2, 2, 2, 1, 2001,
        )]),
        ..Default::default()
    };
    let f_a1 = ClusterRangeStreamFrame {
        seq: 11,
        collection: "m_a".into(),
        range_id: 1,
        term: 2,
        ownership_epoch: 2,
        owner_id: "n1".into(),
        change_records_binary: encode_change_batch_binary(&[make_b32_record(
            fmt, "m_a", 1, 2, 2, 1, 1001,
        )]),
        ..Default::default()
    };
    let acks = coord.handle_replicate_range_stream_batch(vec![f_b1, f_a1]);
    assert!(acks.iter().all(|a| a.accepted && !a.fenced));
    oracle.note_durable_sync("m_b", 2, 1, 2, 2);
    oracle.note_durable_sync("m_a", 1, 1, 2, 2);
    oracle
        .check_ack_and_watermark(
            "m_b",
            2,
            &acks[0],
            coord
                .range_watermarks
                .read()
                .get(&("m_b".into(), 2))
                .copied(),
        )
        .expect("oracle: reversed m_b");
    oracle
        .check_ack_and_watermark(
            "m_a",
            1,
            &acks[1],
            coord
                .range_watermarks
                .read()
                .get(&("m_a".into(), 1))
                .copied(),
        )
        .expect("oracle: reversed m_a");
    let stale_epoch = ClusterRangeStreamFrame {
        seq: 12,
        collection: "m_a".into(),
        range_id: 1,
        term: 2,
        ownership_epoch: 1,
        owner_id: "n1".into(),
        change_records_binary: encode_change_batch_binary(&[make_b32_record(
            fmt, "m_a", 1, 2, 1, 2, 1002,
        )]),
        ..Default::default()
    };
    let stale_term = ClusterRangeStreamFrame {
        seq: 13,
        collection: "m_a".into(),
        range_id: 1,
        term: 1,
        ownership_epoch: 2,
        owner_id: "n1".into(),
        change_records_binary: encode_change_batch_binary(&[make_b32_record(
            fmt, "m_a", 1, 1, 2, 2, 1002,
        )]),
        ..Default::default()
    };
    let gapped_lsn = ClusterRangeStreamFrame {
        seq: 14,
        collection: "m_a".into(),
        range_id: 1,
        term: 2,
        ownership_epoch: 2,
        owner_id: "n1".into(),
        change_records_binary: encode_change_batch_binary(&[make_b32_record(
            fmt, "m_a", 1, 2, 2, 10, 1010,
        )]),
        ..Default::default()
    };
    let fenced_acks = coord.handle_replicate_range_stream_batch(vec![stale_epoch, stale_term]);
    assert!(fenced_acks.iter().all(|a| !a.accepted && a.fenced));
    for a in &fenced_acks {
        oracle
            .check_ack_and_watermark(
                "m_a",
                1,
                a,
                coord
                    .range_watermarks
                    .read()
                    .get(&("m_a".into(), 1))
                    .copied(),
            )
            .expect("oracle: stale fence");
    }
    let gap_acks = coord.handle_replicate_range_stream_batch(vec![gapped_lsn]);
    assert!(!gap_acks[0].accepted);
    oracle
        .check_ack_and_watermark(
            "m_a",
            1,
            &gap_acks[0],
            coord
                .range_watermarks
                .read()
                .get(&("m_a".into(), 1))
                .copied(),
        )
        .expect("oracle: gapped LSN");
    let schedule = Arc::new(
        ScriptedSchedule::new(SimConfig::new("b32_stage_failio_retry", 32, "m_a/1:lsn=2"))
            .on_step(
                Step::new(0, Point::MirrorStaged, 0),
                Decision::StopBeforeNextStage,
            )
            .on_step(Step::new(0, Point::BeforeSync, 0), Decision::FailIo),
    );
    let hook = CoordinatorSimHook::new(
        0,
        Arc::clone(&schedule) as Arc<dyn deterministic_sim::Schedule>,
    );
    coord.install_sim_hook(Some(Arc::clone(&hook)));
    let f_a2 = ClusterRangeStreamFrame {
        seq: 20,
        collection: "m_a".into(),
        range_id: 1,
        term: 2,
        ownership_epoch: 2,
        owner_id: "n1".into(),
        change_records_binary: encode_change_batch_binary(&[make_b32_record(
            fmt, "m_a", 1, 2, 2, 2, 1002,
        )]),
        ..Default::default()
    };
    let ack_stop = coord.handle_replicate_range_stream_batch(vec![f_a2.clone()]);
    assert!(!ack_stop[0].accepted);
    oracle
        .check_ack_and_watermark(
            "m_a",
            1,
            &ack_stop[0],
            coord
                .range_watermarks
                .read()
                .get(&("m_a".into(), 1))
                .copied(),
        )
        .expect("oracle: stop after stage");
    let ack_fail = coord.handle_replicate_range_stream_batch(vec![f_a2.clone()]);
    assert!(!ack_fail[0].accepted);
    assert!(ack_fail[0].error.contains("FailIo"));
    oracle
        .check_ack_and_watermark(
            "m_a",
            1,
            &ack_fail[0],
            coord
                .range_watermarks
                .read()
                .get(&("m_a".into(), 1))
                .copied(),
        )
        .expect("oracle: FailIo before sync");
    let f_a1_dup = ClusterRangeStreamFrame {
        seq: 21,
        collection: "m_a".into(),
        range_id: 1,
        term: 2,
        ownership_epoch: 2,
        owner_id: "n1".into(),
        change_records_binary: encode_change_batch_binary(&[make_b32_record(
            fmt, "m_a", 1, 2, 2, 1, 1001,
        )]),
        ..Default::default()
    };
    let f_a2_dup = ClusterRangeStreamFrame {
        seq: 22,
        ..f_a2.clone()
    };
    let ack_retry =
        coord.handle_replicate_range_stream_batch(vec![f_a1_dup, f_a2.clone(), f_a2_dup]);
    assert!(ack_retry.iter().all(|a| a.accepted && !a.fenced));
    oracle.note_durable_sync("m_a", 1, 2, 2, 2);
    for a in &ack_retry {
        oracle
            .check_ack_and_watermark(
                "m_a",
                1,
                a,
                coord
                    .range_watermarks
                    .read()
                    .get(&("m_a".into(), 1))
                    .copied(),
            )
            .expect("oracle: retry + duplicate");
    }
    let rows = rt.exec("SELECT id, v FROM m_a ORDER BY id").result.records;
    assert_eq!(rows.len(), 2, "duplicate frames must never double-apply");
    assert_eq!(rows[0].get("id"), Some(&Value::Integer(1001)));
    assert_eq!(rows[1].get("id"), Some(&Value::Integer(1002)));
    let recorded_trace = schedule.trace("b32_stage_failio_retry_ok");
    assert!(recorded_trace.actual_steps.len() >= 6);
    let replay = ReplaySchedule::from_trace(&recorded_trace);
    for (step, decision) in &recorded_trace.decisions {
        assert_eq!(replay.arrive(*step), *decision);
    }
    replay
        .verify_complete()
        .expect("authoritative replay of recorded B-32 trace must succeed");
    let pre_publish_sched = Arc::new(
        ScriptedSchedule::new(SimConfig::new(
            "b32_synced_before_publish",
            33,
            "m_a/1:lsn=3",
        ))
        .on_step(
            Step::new(0, Point::SyncedBeforePublish, 0),
            Decision::StopBeforeNextStage,
        ),
    );
    coord.install_sim_hook(Some(CoordinatorSimHook::new(
        0,
        Arc::clone(&pre_publish_sched) as Arc<dyn deterministic_sim::Schedule>,
    )));
    let f_a3 = ClusterRangeStreamFrame {
        seq: 30,
        collection: "m_a".into(),
        range_id: 1,
        term: 2,
        ownership_epoch: 2,
        owner_id: "n1".into(),
        change_records_binary: encode_change_batch_binary(&[make_b32_record(
            fmt, "m_a", 1, 2, 2, 3, 1003,
        )]),
        ..Default::default()
    };
    let fsyncs_before = rt.db().store().wal_fsync_count();
    let ack_lost = coord.handle_replicate_range_stream_batch(vec![f_a3.clone()]);
    assert!(
        !ack_lost[0].accepted,
        "lost reply before publish must not ACK"
    );
    assert_eq!(
        coord.local_range_applied_lsn("m_a", 1),
        2,
        "watermark must not advance when stopped at SyncedBeforePublish"
    );
    assert!(
        rt.db().store().wal_fsync_count() > fsyncs_before,
        "real WAL fsync must have completed before SyncedBeforePublish cut"
    );
    drop(coord);
    drop(rt);
    let (rt2, coord2) = build_b32_mirror_fixture(&path, false);
    let persisted_rows = rt2.exec("SELECT id, v FROM m_a ORDER BY id").result.records;
    assert_eq!(
        persisted_rows.len(),
        3,
        "durable WAL write before SyncedBeforePublish must survive restart"
    );
    let retry_all = coord2.handle_replicate_range_stream_batch(vec![ClusterRangeStreamFrame {
        seq: 31,
        collection: "m_a".into(),
        range_id: 1,
        term: 2,
        ownership_epoch: 2,
        owner_id: "n1".into(),
        change_records_binary: encode_change_batch_binary(&[
            make_b32_record(fmt, "m_a", 1, 2, 2, 1, 1001),
            make_b32_record(fmt, "m_a", 1, 2, 2, 2, 1002),
            make_b32_record(fmt, "m_a", 1, 2, 2, 3, 1003),
        ]),
        ..Default::default()
    }]);
    assert!(retry_all[0].accepted);
    assert_eq!(retry_all[0].range_applied_lsn, 3);
    let after_retry = rt2.exec("SELECT id, v FROM m_a ORDER BY id").result.records;
    assert_eq!(
        after_retry.len(),
        3,
        "idempotent retry after SyncedBeforePublish reopen must not duplicate rows"
    );
}

#[tokio::test]
async fn m18_b32_negative_control_pre_sync_watermark_advance_trips_oracle() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("m18_b32_neg.rdb");
    let (_rt, coord) = build_b32_mirror_fixture(&path, true);
    let mut oracle = B32MirrorOracle::new();
    oracle.note_durable_sync("m_a", 1, 2, 2, 2);
    coord.record_local_range_watermark("m_a", 1, 2, 3, 2);
    let bogus_ack = ClusterRangeStreamAck {
        seq: 99,
        accepted: false,
        range_applied_lsn: 2,
        fenced: false,
        error: "sim: pre-sync failure".into(),
        ..Default::default()
    };
    let err = oracle
        .check_ack_and_watermark(
            "m_a",
            1,
            &bogus_ack,
            coord
                .range_watermarks
                .read()
                .get(&("m_a".into(), 1))
                .copied(),
        )
        .expect_err("negative control: pre-sync watermark advance MUST trip B-32 oracle");
    assert!(
        err.contains("published watermark lsn=3 exceeds durable_contiguous=2"),
        "unexpected oracle error: {err}"
    );
    let bogus_pos_ack = ClusterRangeStreamAck {
        seq: 100,
        accepted: true,
        range_applied_lsn: 3,
        fenced: false,
        error: String::new(),
        ..Default::default()
    };
    let err2 = oracle
        .check_ack_and_watermark("m_a", 1, &bogus_pos_ack, Some((2, 2, 2)))
        .expect_err("negative control: positive ACK beyond durable prefix MUST trip oracle");
    assert!(
        err2.contains("positive ACK"),
        "unexpected oracle error: {err2}"
    );
}

fn b63_make_fragments(
    seed: u64,
    count: usize,
    payload_size: usize,
    incompressible: bool,
    single_fragment: bool,
) -> (u32, Vec<Arc<Vec<u8>>>) {
    let mut state = seed.wrapping_add(0x9e37_79b9_7f4a_7c15);
    let mut next_u64 = || {
        state = state
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        state
    };
    let records: Vec<ChangeRecord> = (0..count)
        .map(|i| ChangeRecord {
            term: 3,
            lsn: 101 + i as u64,
            timestamp: 1_700_000_000 + i as u64,
            operation: ChangeOperation::Insert,
            collection: "accounts".to_string(),
            entity_id: 10_000 + i as u64,
            entity_kind: "kv".to_string(),
            entity_bytes: Some(
                (0..payload_size)
                    .map(|j| {
                        if incompressible || j < 8 {
                            (next_u64() >> 24) as u8
                        } else {
                            b"customer-region-6-"[j % 18]
                        }
                    })
                    .collect(),
            ),
            range_id: Some(24),
            ownership_epoch: Some(5),
            ..Default::default()
        })
        .collect();
    let frags: Vec<Arc<Vec<u8>>> = records
        .chunks(if single_fragment { count.max(1) } else { 1 })
        .map(|chunk| Arc::new(encode_change_record_fragments(chunk)))
        .collect();
    (count as u32, frags)
}

fn b63_reference_frame(count: u32, frags: &[Arc<Vec<u8>>]) -> Vec<u8> {
    let slices: Vec<&[u8]> = frags.iter().map(|f| f.as_slice()).collect();
    frame_change_record_fragments(count, &slices, DEFAULT_CHANGE_BATCH_COMPRESS_THRESHOLD)
}

#[test]
fn b63_frame_mirror_batch_matches_reference_byte_for_byte_and_bypasses_tiny_and_oversize() {
    let cache = MirrorFrameShareCache::new();
    let mut enc = MirrorFrameEncoder::default();
    let peer_a = mirror_fnv1a_str("http://127.0.0.1:4101");
    let (c_tiny, f_tiny) = b63_make_fragments(1, 1, 256, false, true);
    let tiny_raw: usize = f_tiny.iter().map(|v| v.len()).sum();
    assert!(tiny_raw < DEFAULT_CHANGE_BATCH_COMPRESS_THRESHOLD);
    let key_tiny = MirrorFrameShareKey {
        collection: "accounts",
        range_id: 24,
        term: 3,
        ownership_epoch: 5,
        total_records: c_tiny,
        fragments: &f_tiny,
    };
    let out_tiny = frame_mirror_batch_parts(&key_tiny, 2, &mut enc, &cache, peer_a);
    assert_eq!(out_tiny, b63_reference_frame(c_tiny, &f_tiny));
    assert_eq!(out_tiny[5], CHANGE_BATCH_CODEC_RAW);
    assert_eq!(decode_change_batch_binary(&out_tiny).unwrap().len(), 1);
    assert!(decode_change_batch_binary(&out_tiny[..out_tiny.len() - 1]).is_err());
    let mut bad_magic = out_tiny.clone();
    bad_magic[0] = 0;
    assert!(decode_change_batch_binary(&bad_magic).is_err());
    assert!(!enc.has_retained_state());
    let snap = cache.metrics_snapshot();
    assert_eq!(snap.tiny_bypass_total, 1);
    assert_eq!(snap.zstd_ctx_creations_total, 0);
    assert_eq!(snap.share_candidates_total, 0);
    let (c_short, f_short) = b63_make_fragments(2, 8, 256, true, false);
    let key_short = MirrorFrameShareKey {
        collection: "accounts",
        range_id: 24,
        term: 3,
        ownership_epoch: 5,
        total_records: c_short,
        fragments: &f_short,
    };
    let out_short = frame_mirror_batch_parts(&key_short, 2, &mut enc, &cache, peer_a);
    assert_eq!(out_short, b63_reference_frame(c_short, &f_short));
    assert!(!enc.has_retained_state());
    let exact_below = vec![Arc::new(vec![
        b'a';
        DEFAULT_CHANGE_BATCH_COMPRESS_THRESHOLD - 1
    ])];
    let key_below = MirrorFrameShareKey {
        collection: "accounts",
        range_id: 24,
        term: 3,
        ownership_epoch: 5,
        total_records: 1,
        fragments: &exact_below,
    };
    assert_eq!(
        frame_mirror_batch_parts(&key_below, 2, &mut enc, &cache, peer_a),
        b63_reference_frame(1, &exact_below)
    );
    assert!(!enc.has_retained_state());
    let mut saw_zstd = false;
    let mut saw_raw = false;
    for (seed, count, size, noise, single) in [
        (10, 1, 8192, false, true),
        (11, 1, 8192, true, true),
        (12, 32, 256, false, false),
        (13, 32, 256, true, false),
        (14, 64, 1024, false, false),
        (15, 64, 1024, true, false),
    ] {
        let (cnt, frags) = b63_make_fragments(seed, count, size, noise, single);
        let key = MirrorFrameShareKey {
            collection: "accounts",
            range_id: 24,
            term: 3,
            ownership_epoch: 5,
            total_records: cnt,
            fragments: &frags,
        };
        let got = frame_mirror_batch_parts(&key, 1, &mut enc, &cache, peer_a);
        let gold = b63_reference_frame(cnt, &frags);
        assert_eq!(
            got, gold,
            "mismatch for seed={seed} noise={noise} single={single}"
        );
        assert_eq!(got[5], gold[5], "codec decision mismatch for seed={seed}");
        if got[5] == CHANGE_BATCH_CODEC_ZSTD {
            saw_zstd = true;
        } else if got[5] == CHANGE_BATCH_CODEC_RAW {
            saw_raw = true;
        }
        assert_eq!(decode_change_batch_binary(&got).unwrap().len(), count);
        if single {
            assert_eq!(
                enc.raw_scratch.capacity(),
                0,
                "single-fragment framing must borrow without growing raw_scratch"
            );
        }
    }
    assert!(
        saw_zstd && saw_raw,
        "expected test matrix to exercise both ZSTD and RAW codecs"
    );
    let snap = cache.metrics_snapshot();
    assert_eq!(snap.single_frag_borrowed_total, 2);
    assert_eq!(snap.zstd_ctx_creations_total, 1);
    assert_eq!(snap.zstd_ctx_reused_total, 5);
    let before_cap = enc.raw_scratch.capacity();
    let (c_over, f_over) =
        b63_make_fragments(99, 1, MAX_REUSED_ZSTD_BATCH_BYTES + 4096, false, true);
    let key_over = MirrorFrameShareKey {
        collection: "accounts",
        range_id: 24,
        term: 3,
        ownership_epoch: 5,
        total_records: c_over,
        fragments: &f_over,
    };
    let out_over = frame_mirror_batch_parts(&key_over, 2, &mut enc, &cache, peer_a);
    assert_eq!(out_over, b63_reference_frame(c_over, &f_over));
    assert_eq!(decode_change_batch_binary(&out_over).unwrap().len(), 1);
    assert_eq!(enc.raw_scratch.capacity(), before_cap);
    assert_eq!(cache.metrics_snapshot().oversize_fallback_total, 1);
}

#[test]
fn b63_encoder_bounds_zstd_context_scratch_ram_and_releases_on_idle() {
    let metrics = MirrorFrameMetrics::default();
    let mut enc = MirrorFrameEncoder::default();
    for i in 0..20u64 {
        let (cnt, frags) = b63_make_fragments(100 + i, 32, 256, false, false);
        let raw_len: usize = frags.iter().map(|v| v.len()).sum();
        let got = enc.encode_batch(cnt, &frags, raw_len, &metrics);
        assert_eq!(got, b63_reference_frame(cnt, &frags));
        assert!(enc.raw_scratch.capacity() <= MAX_RETAINED_MIRROR_SCRATCH_BYTES);
        if let Some(c) = enc.zstd.as_mut() {
            assert!(c.context_mut().sizeof() <= MAX_RETAINED_ZSTD_CTX_BYTES);
        }
    }
    let snap = metrics.snapshot();
    assert_eq!(snap.zstd_ctx_creations_total, 1);
    assert_eq!(snap.zstd_ctx_reused_total, 19);
    assert_eq!(snap.scratch_evictions_total, 0);
    let (cnt_wide, frags_wide) = b63_make_fragments(500, 64, 8192, true, false);
    let wide_raw: usize = frags_wide.iter().map(|v| v.len()).sum();
    assert!(wide_raw > MAX_RETAINED_MIRROR_SCRATCH_BYTES);
    assert!(wide_raw <= MAX_REUSED_ZSTD_BATCH_BYTES);
    let got_wide = enc.encode_batch(cnt_wide, &frags_wide, wide_raw, &metrics);
    assert_eq!(got_wide, b63_reference_frame(cnt_wide, &frags_wide));
    assert_eq!(
        enc.raw_scratch.capacity(),
        0,
        "oversized multi-frag scratch must be released after framing"
    );
    if let Some(c) = enc.zstd.as_mut() {
        assert!(c.context_mut().sizeof() <= MAX_RETAINED_ZSTD_CTX_BYTES);
    }
    assert_eq!(metrics.snapshot().scratch_evictions_total, 1);
    let (cnt_norm, frags_norm) = b63_make_fragments(600, 32, 256, false, false);
    let norm_raw: usize = frags_norm.iter().map(|v| v.len()).sum();
    let _ = enc.encode_batch(cnt_norm, &frags_norm, norm_raw, &metrics);
    assert!(enc.has_retained_state());
    enc.release_idle_buffers();
    assert!(!enc.has_retained_state());
    assert!(enc.zstd.is_none());
    assert_eq!(enc.raw_scratch.capacity(), 0);
}

#[test]
fn b63_identical_ordered_arc_pin_sharing_and_divergent_peer_isolation() {
    let cache = MirrorFrameShareCache::new();
    let mut enc_a = MirrorFrameEncoder::default();
    let mut enc_b = MirrorFrameEncoder::default();
    let peer_a = mirror_fnv1a_str("http://127.0.0.1:5101");
    let peer_b = mirror_fnv1a_str("http://127.0.0.1:5102");
    let (cnt, frags) = b63_make_fragments(42, 32, 256, false, false);
    let frags_b: Vec<Arc<Vec<u8>>> = frags.iter().map(Arc::clone).collect();
    let key_a = MirrorFrameShareKey {
        collection: "orders",
        range_id: 7,
        term: 4,
        ownership_epoch: 9,
        total_records: cnt,
        fragments: &frags,
    };
    let key_b = MirrorFrameShareKey {
        collection: "orders",
        range_id: 7,
        term: 4,
        ownership_epoch: 9,
        total_records: cnt,
        fragments: &frags_b,
    };
    let gold = b63_reference_frame(cnt, &frags);
    let out_a = frame_mirror_batch_parts(&key_a, 2, &mut enc_a, &cache, peer_a);
    assert_eq!(out_a, gold);
    assert!(cache.inner.lock().total_accounted_bytes > 0);
    assert_eq!(Arc::strong_count(&frags[0]), 3);
    let out_b = frame_mirror_batch_parts(&key_b, 2, &mut enc_b, &cache, peer_b);
    assert_eq!(out_b, gold);
    assert!(
        enc_b.zstd.is_none(),
        "Peer B must reuse Peer A's framed output without initializing its own Zstd context"
    );
    assert_eq!(
        cache.inner.lock().total_accounted_bytes,
        0,
        "RF=3 slot must evict immediately after Peer B consumes it"
    );
    assert_eq!(Arc::strong_count(&frags[0]), 2);
    let snap = cache.metrics_snapshot();
    assert_eq!(snap.share_candidates_total, 2);
    assert_eq!(snap.share_misses_total, 1);
    assert_eq!(snap.share_exact_overlap_hits_total, 1);
    let (_, extra_frag) = b63_make_fragments(43, 1, 256, false, true);
    let mut extended = frags.clone();
    extended.push(Arc::clone(&extra_frag[0]));
    let mut swapped = frags.clone();
    swapped.swap(0, 1);
    let cloned_arc: Vec<Arc<Vec<u8>>> = frags.iter().map(|f| Arc::new((**f).clone())).collect();
    let divergent_cases: Vec<(&str, &str, u64, u64, u64, u32, &[Arc<Vec<u8>>])> = vec![
        ("collection", "orders_other", 7, 4, 9, cnt, &frags),
        ("range_id", "orders", 8, 4, 9, cnt, &frags),
        ("term", "orders", 7, 5, 9, cnt, &frags),
        ("ownership_epoch", "orders", 7, 4, 10, cnt, &frags),
        ("total_records", "orders", 7, 4, 9, cnt + 1, &frags),
        ("fragment_len", "orders", 7, 4, 9, cnt + 1, &extended),
        ("fragment_order", "orders", 7, 4, 9, cnt, &swapped),
        ("distinct_arc_ptr", "orders", 7, 4, 9, cnt, &cloned_arc),
    ];
    for (label, coll, rid, term, epoch, rec_cnt, peer_frags) in divergent_cases {
        cache.clear();
        let hits_before = cache.metrics_snapshot().share_exact_overlap_hits_total;
        let _ = frame_mirror_batch_parts(&key_a, 2, &mut enc_a, &cache, peer_a);
        let div_key = MirrorFrameShareKey {
            collection: coll,
            range_id: rid,
            term,
            ownership_epoch: epoch,
            total_records: rec_cnt,
            fragments: peer_frags,
        };
        let out = frame_mirror_batch_parts(&div_key, 2, &mut enc_b, &cache, peer_b);
        assert_eq!(
            out,
            b63_reference_frame(rec_cnt, peer_frags),
            "divergent peer ({label}) must produce exact peer-specific output"
        );
        assert_eq!(
            cache.metrics_snapshot().share_exact_overlap_hits_total,
            hits_before,
            "divergent peer ({label}) must NEVER reuse Peer A's cached frame"
        );
    }
    assert!(
        cache.metrics_snapshot().share_divergent_mismatches_total >= 6,
        "same-range divergent probes must be counted"
    );
    cache.clear();
    let key_hash = mirror_share_key_hash(&key_a);
    let raw_len: usize = frags.iter().map(|v| v.len()).sum();
    let claim = match cache.probe_or_claim(&key_a, key_hash, peer_a, raw_len, 2) {
        ShareProbe::Claimed(c) => c,
        _ => panic!("expected first peer to claim InFlight"),
    };
    assert_eq!(cache.inner.lock().total_accounted_bytes, raw_len);
    let rx = match cache.probe_or_claim(&key_b, key_hash, peer_b, raw_len, 2) {
        ShareProbe::WaitInFlight(rx) => rx,
        _ => panic!("expected co-arriving Peer B to subscribe to InFlight"),
    };
    claim.finish(&gold);
    assert_eq!(
        cache.inner.lock().total_accounted_bytes,
        0,
        "completing InFlight after all RF=3 peers subscribed must evict immediately"
    );
    assert_eq!(rx.borrow().as_deref(), Some(&gold));
    let aborted_claim = match cache.probe_or_claim(&key_a, key_hash, peer_a, raw_len, 2) {
        ShareProbe::Claimed(c) => c,
        _ => panic!("expected fresh InFlight claim"),
    };
    let aborted_rx = match cache.probe_or_claim(&key_b, key_hash, peer_b, raw_len, 2) {
        ShareProbe::WaitInFlight(rx) => rx,
        _ => panic!("expected Peer B subscription"),
    };
    drop(aborted_claim);
    assert_eq!(
        cache.inner.lock().total_accounted_bytes,
        0,
        "aborted claim must release accounted bytes and pinned Arcs immediately"
    );
    assert!(aborted_rx.borrow().is_none());
    cache.clear();
    let evictions_before = cache.metrics_snapshot().share_evictions_total;
    for i in 0..30u64 {
        let (c_big, f_big) = b63_make_fragments(900 + i, 16, 8192, true, false);
        let k_big = MirrorFrameShareKey {
            collection: "orders",
            range_id: i % 8,
            term: 1,
            ownership_epoch: 1,
            total_records: c_big,
            fragments: &f_big,
        };
        let _ = frame_mirror_batch_parts(&k_big, 2, &mut enc_a, &cache, peer_a);
        assert!(
            cache.inner.lock().total_accounted_bytes <= MIRROR_SHARE_CACHE_MAX_BYTES,
            "share cache exceeded 2 MiB hard memory bound"
        );
    }
    assert!(
        cache.metrics_snapshot().share_evictions_total > evictions_before,
        "unconsumed slow-peer entries must be bounded by eviction"
    );
    cache.clear();
    let cand_before = cache.metrics_snapshot().share_candidates_total;
    let out_rf2 = frame_mirror_batch_parts(&key_a, 1, &mut enc_a, &cache, peer_a);
    assert_eq!(out_rf2, gold);
    assert_eq!(cache.metrics_snapshot().share_candidates_total, cand_before);
    assert_eq!(cache.inner.lock().total_accounted_bytes, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn b63_live_three_node_rf3_replication_converges_with_zstd_reuse_and_dead_peer_isolation() {
    use crate::api::DurabilityMode;
    let dir = tempfile::tempdir().expect("tempdir");
    let node_ids = ["n1", "n2", "n3"];
    let cluster = TestGrpcCluster::start_with_cfg(
        "b63-cluster",
        &node_ids,
        crate::replication::FailoverProfile::AGGRESSIVE,
        false,
        false,
        |i| {
            RedDBRuntime::with_options(
                crate::RedDBOptions::persistent(dir.path().join(format!("{}.rdb", node_ids[i])))
                    .with_durability_mode(DurabilityMode::WalDurableGrouped)
                    .with_storage_profile(crate::StorageDeployPreset::Cluster.selection())
                    .expect("cluster preset"),
            )
            .expect("persistent runtime")
        },
        |cfg| cfg.default_commit_policy = CommitPolicy::Quorum,
    );
    cluster.establish_collection(
        "b63_items",
        "id",
        Some("CREATE TABLE b63_items (id INT PRIMARY KEY, body TEXT)"),
        3,
        3,
        false,
    );
    let runtimes = cluster.rts;
    let coords = cluster.coords;
    let sups = cluster.sups;
    let servers = cluster.servers;
    let leader_idx = 0usize;
    let leader_coord = Arc::clone(&coords[leader_idx]);
    let exec = |coord: Arc<LiveClusterCoordinator>, sql: String| async move {
        tokio::task::spawn_blocking(move || coord.intercept_query(&sql, &[], None, 0, false))
            .await
            .expect("join")
    };
    for id in 1..=12i64 {
        let sql = format!("INSERT INTO b63_items (id, body) VALUES ({id}, 'tiny-{id}')");
        exec(Arc::clone(&leader_coord), sql)
            .await
            .expect("tiny insert")
            .expect("intercepted tiny");
    }
    let compressible_prefix = "reddb-replicated-zstd-block-".repeat(20);
    for wave in 0..6i64 {
        let mut bulk_values = Vec::with_capacity(36);
        for slot_i in 0..36i64 {
            let id = 200 + wave * 100 + slot_i;
            let body = format!(
                "wave-{wave}-row-{id}-region-{}-{compressible_prefix}-tail-{id}",
                id % 7
            );
            bulk_values.push(format!("({id}, '{body}')"));
        }
        let bulk_sql = format!(
            "INSERT INTO b63_items (id, body) VALUES {}",
            bulk_values.join(", ")
        );
        exec(Arc::clone(&leader_coord), bulk_sql)
            .await
            .expect("bulk insert")
            .expect("intercepted bulk");
    }
    let mut prng = 0x1234_5678_9abc_def0u64;
    for id in 900..=905i64 {
        let mut noise = String::with_capacity(8192);
        for _ in 0..512 {
            prng = prng
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            use std::fmt::Write;
            let _ = write!(&mut noise, "{prng:016x}");
        }
        let sql = format!("INSERT INTO b63_items (id, body) VALUES ({id}, '{noise}')");
        exec(Arc::clone(&leader_coord), sql)
            .await
            .expect("incompressible insert")
            .expect("intercepted noise");
    }
    let expected_total = 12 + 6 * 36 + 6;
    for _ in 0..80 {
        let counts: Vec<usize> = runtimes
            .iter()
            .map(|rt| {
                let _g = LocalExecGuard::enter();
                rt.execute_query("SELECT COUNT(*) AS c FROM b63_items")
                    .ok()
                    .and_then(|r| {
                        r.result
                            .records
                            .first()
                            .and_then(|rec| rec.get("c"))
                            .cloned()
                    })
                    .and_then(|v| match v {
                        Value::Integer(n) => Some(n as usize),
                        _ => None,
                    })
                    .unwrap_or(0)
            })
            .collect();
        if counts.iter().all(|&c| c == expected_total) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let mut node_rows: Vec<Vec<(i64, String)>> = Vec::new();
    for (i, rt) in runtimes.iter().enumerate() {
        let _g = LocalExecGuard::enter();
        let res = rt.exec("SELECT id, body FROM b63_items ORDER BY id").result;
        assert_eq!(
            res.records.len(),
            expected_total,
            "node {} did not converge to all {expected_total} rows",
            node_ids[i]
        );
        let rows: Vec<(i64, String)> = res
            .records
            .iter()
            .map(|rec| {
                let id = match rec.get("id") {
                    Some(Value::Integer(n)) => *n,
                    other => panic!("unexpected id: {other:?}"),
                };
                let body = match rec.get("body") {
                    Some(Value::Text(s)) => s.to_string(),
                    other => panic!("unexpected body: {other:?}"),
                };
                (id, body)
            })
            .collect();
        node_rows.push(rows);
    }
    assert_eq!(node_rows[0], node_rows[1], "n1 and n2 diverged");
    assert_eq!(node_rows[0], node_rows[2], "n1 and n3 diverged");
    let agg = coords
        .iter()
        .fold(MirrorFrameMetricsSnapshot::default(), |mut acc, c| {
            let s = c.mirror_frame_metrics();
            acc.frames_total += s.frames_total;
            acc.tiny_bypass_total += s.tiny_bypass_total;
            acc.oversize_fallback_total += s.oversize_fallback_total;
            acc.single_frag_borrowed_total += s.single_frag_borrowed_total;
            acc.zstd_ctx_creations_total += s.zstd_ctx_creations_total;
            acc.zstd_ctx_reused_total += s.zstd_ctx_reused_total;
            acc.zstd_ctx_evictions_total += s.zstd_ctx_evictions_total;
            acc.scratch_evictions_total += s.scratch_evictions_total;
            acc.share_candidates_total += s.share_candidates_total;
            acc.share_exact_overlap_hits_total += s.share_exact_overlap_hits_total;
            acc.share_misses_total += s.share_misses_total;
            acc.share_divergent_mismatches_total += s.share_divergent_mismatches_total;
            acc.share_evictions_total += s.share_evictions_total;
            acc
        });
    eprintln!("b63 live 3N mirror frame telemetry: {agg:?}");
    assert!(agg.frames_total >= 48, "expected mirror frames: {agg:?}");
    assert!(agg.tiny_bypass_total > 0, "expected tiny bypasses: {agg:?}");
    assert!(
        agg.single_frag_borrowed_total > 0,
        "expected single-frag borrows: {agg:?}"
    );
    assert!(
        agg.zstd_ctx_creations_total > 0
            && (agg.zstd_ctx_reused_total > 0 || agg.share_exact_overlap_hits_total > 0),
        "expected reused Zstd L1 contexts or shared frames across live 3N batches: {agg:?}"
    );
    assert!(
        agg.share_candidates_total >= 24,
        "expected RF=3 share candidates: {agg:?}"
    );
    let victim_idx = 2usize;
    let survivor_idx = 1usize;
    servers[victim_idx].abort();
    sups[victim_idx].stop();
    coords[victim_idx].clear_mirror_shippers();
    let mut leader_keys = Vec::new();
    for candidate in 10_000i64..20_000 {
        let slot =
            hash_shard_key_to_slot(&value_to_shard_key_bytes(&Value::Integer(candidate))).value();
        if slot < 5461 {
            leader_keys.push(candidate);
            if leader_keys.len() == 4 {
                break;
            }
        }
    }
    assert_eq!(leader_keys.len(), 4);
    let started = Instant::now();
    for id in &leader_keys {
        let sql = format!(
            "INSERT INTO b63_items (id, body) VALUES ({id}, '{compressible_prefix}-live-{id}')"
        );
        exec(Arc::clone(&leader_coord), sql)
            .await
            .expect("quorum insert with 1 dead peer must not stall")
            .expect("intercepted degraded insert");
    }
    assert!(
        started.elapsed() < Duration::from_secs(5),
        "healthy mirror stalled behind dead peer: {:?}",
        started.elapsed()
    );
    let _g = LocalExecGuard::enter();
    let surv_count = runtimes[survivor_idx]
        .exec("SELECT COUNT(*) AS c FROM b63_items WHERE id >= 10000")
        .result
        .records[0]
        .get("c")
        .cloned();
    assert_eq!(surv_count, Some(Value::Integer(4)));
    for i in 0..3 {
        coords[i].clear_mirror_shippers();
        assert_eq!(
            coords[i]
                .mirror_frame_share_cache
                .inner
                .lock()
                .total_accounted_bytes,
            0,
            "clear_mirror_shippers must release all cached share entries"
        );
        sups[i].stop();
        servers[i].abort();
    }
}

#[test]
fn b96_owner_restart_preserves_monotonic_lsn_and_replicates_updates_deletes_to_mirrors() {
    use crate::auth::{AuthConfig, AuthStore};
    use crate::grpc::{GrpcServerOptions, RedDBGrpcServer};
    use crate::replication::supervisor::{
        SupervisorConfig, SupervisorMode, SupervisorNode, SupervisorPeer,
    };
    use crate::replication::FailoverProfile;
    use crate::runtime::query_request::{PreparedRegistry, QueryRequest, QueryRequestExecutor};
    let dir = tempfile::tempdir().expect("tempdir");
    let node_ids = ["n0", "n1", "n2"];
    let db_paths: Vec<PathBuf> = node_ids
        .iter()
        .enumerate()
        .map(|(i, id)| dir.path().join(format!("{id}_{i}.rdb")))
        .collect();
    let cluster_rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .expect("tokio rt");
    let (
        upd_doc_a,
        del_doc_a,
        sec_upd_doc,
        upd_doc_b,
        del_doc_b,
        sec_del_doc,
        upd_tbl_id,
        del_tbl_id,
    ) = cluster_rt.block_on(async {
        let mut listeners = Vec::new();
        let mut addrs = Vec::new();
        let mut urls = Vec::new();
        for _ in 0..3 {
            let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind");
            let addr = listener.local_addr().expect("addr").to_string();
            urls.push(format!("http://{addr}"));
            addrs.push(addr);
            listeners.push(listener);
        }
        let sup_peers: Vec<SupervisorPeer> = (0..3)
            .map(|i| SupervisorPeer::data(node_ids[i], &urls[i]))
            .collect();
        let cluster_peers: Vec<ClusterPeerInfo> = (0..3)
            .map(|i| ClusterPeerInfo::data(node_ids[i], &urls[i], "", ""))
            .collect();
        async fn open_rt_retry(db_path: &std::path::Path) -> RedDBRuntime {
            let mut last_err = None;
            for _ in 0..250 {
                match RedDBRuntime::with_options(crate::api::RedDBOptions::persistent(db_path)) {
                    Ok(rt) => return rt,
                    Err(err) => {
                        last_err = Some(err);
                        tokio::time::sleep(Duration::from_millis(20)).await;
                    }
                }
            }
            panic!("open rt {}: {:?}", db_path.display(), last_err);
        }
        let spawn_node = |idx: usize,
                          listener: std::net::TcpListener,
                          rt: RedDBRuntime,
                          addr: &str,
                          url: &str| {
            rt.exec("SET CONFIG runtime.result_cache.enabled = false");
            let sup = SupervisorNode::new_data(
                rt.clone(),
                SupervisorConfig::from_failover_profile(
                    node_ids[idx],
                    url,
                    sup_peers.clone(),
                    FailoverProfile::CONSERVATIVE,
                )
                .with_mode(SupervisorMode::ShardedCluster),
            );
            let mut cluster_cfg = ClusterConfig::new(
                "b96-3n",
                node_ids[idx],
                url,
                "",
                "",
                cluster_peers.clone(),
            );
            cluster_cfg.failover_unreachable_ms = 60_000;
            let coord = LiveClusterCoordinator::new(cluster_cfg, Arc::clone(&sup));
            coord
                .attach_runtime(rt.clone(), tokio::runtime::Handle::current())
                .expect("attach");
            rt.attach_cluster_coordinator(Arc::clone(&coord));
            let srv = RedDBGrpcServer::with_options(
                rt.clone(),
                GrpcServerOptions {
                    bind_addr: addr.to_string(),
                    tls: None,
                },
                Arc::new(AuthStore::new(AuthConfig {
                    require_auth: false,
                    ..AuthConfig::default()
                })),
            )
            .with_supervisor(Arc::clone(&sup));
            let server = tokio::spawn(async move {
                let _ = srv.serve_on(listener).await;
            });
            (rt, coord, sup, server)
        };
        let mut rts: Vec<Option<RedDBRuntime>> = Vec::new();
        let mut coords: Vec<Option<Arc<LiveClusterCoordinator>>> = Vec::new();
        let mut sups: Vec<Option<Arc<SupervisorNode>>> = Vec::new();
        let mut servers: Vec<Option<tokio::task::JoinHandle<()>>> = Vec::new();
        for (i, listener) in listeners.into_iter().enumerate() {
            let rt = open_rt_retry(&db_paths[i]).await;
            let (rt, coord, sup, server) = spawn_node(i, listener, rt, &addrs[i], &urls[i]);
            rts.push(Some(rt));
            coords.push(Some(coord));
            sups.push(Some(sup));
            servers.push(Some(server));
        }
        let create_doc_sql = "CREATE DOCUMENT bench_docs";
        let create_tbl_sql = "CREATE TABLE bench_tbl (id INT PRIMARY KEY, score INT)";
        for rt in rts.iter().flatten() {
            let _guard = LocalExecGuard::enter();
            rt.exec(create_doc_sql);
            rt.exec(create_tbl_sql);
        }
        let build_6_ranges = |coll_name: &str| -> Vec<WireRangeOwnership> {
            let coll_id = CollectionId::new(coll_name).unwrap();
            let stride = PRODUCTION_HASH_SLOT_COUNT / 6;
            (0..6usize)
                .map(|idx| {
                    let lo = if idx == 0 {
                        RangeBound::Min
                    } else {
                        RangeBound::Key((stride * idx as u16).to_be_bytes().to_vec())
                    };
                    let hi = if idx == 5 {
                        RangeBound::Max
                    } else {
                        RangeBound::Key((stride * (idx as u16 + 1)).to_be_bytes().to_vec())
                    };
                    let owner = idx % 3;
                    let m1 = (owner + 1) % 3;
                    let m2 = (owner + 2) % 3;
                    let range = RangeOwnership::establish(
                        coll_id.clone(),
                        RangeId::new((idx + 1) as u64),
                        ShardKeyMode::Hash,
                        RangeBounds::new(lo, hi).expect("bounds"),
                        node_identity_for_id(node_ids[owner]),
                        vec![
                            node_identity_for_id(node_ids[m1]),
                            node_identity_for_id(node_ids[m2]),
                        ],
                        PlacementMetadata::with_replication_factor(3),
                    );
                    WireRangeOwnership::from_range(&range)
                })
                .collect()
        };
        let doc_ev = ClusterCatalogEvent::EstablishCollection {
            collection: "bench_docs".into(),
            shard_column: DOCUMENT_SHARD_COLUMN.into(),
            shard_key_mode: "hash".into(),
            ranges: build_6_ranges("bench_docs"),
            time_bucket_ns: None,
        };
        let tbl_ev = ClusterCatalogEvent::EstablishCollection {
            collection: "bench_tbl".into(),
            shard_column: "id".into(),
            shard_key_mode: "hash".into(),
            ranges: build_6_ranges("bench_tbl"),
            time_bucket_ns: None,
        };
        let apply_catalog = |c: &Arc<LiveClusterCoordinator>| {
            c.apply_catalog_event(doc_ev.clone());
            c.apply_catalog_event(tbl_ev.clone());
            {
                let mut ddl = c.known_ddl_sqls.write();
                ddl.insert(
                    "bench_docs".into(),
                    (create_doc_sql.into(), DOCUMENT_SHARD_COLUMN.into()),
                );
                ddl.insert("bench_tbl".into(), (create_tbl_sql.into(), "id".into()));
            }
            if let Some(rt) = c.runtime.get() {
                c.recover_persisted_owner_cursors(rt);
            }
        };
        for c in coords.iter().flatten() {
            apply_catalog(c);
        }
        let mut n1_doc_ids: Vec<(i64, u64)> = Vec::new();
        let mut n1_tbl_ids: Vec<(i64, u64)> = Vec::new();
        {
            let cat = coords[0].as_ref().unwrap().catalog.read();
            let doc_cid = CollectionId::new("bench_docs").unwrap();
            let tbl_cid = CollectionId::new("bench_tbl").unwrap();
            for id in 1..=60i64 {
                let doc_key = format!("\"d{id}\"").into_bytes();
                if let Some(r) = cat.route_shard_key(&doc_cid, &doc_key) {
                    if node_id_from_identity(r.owner()) == "n1" {
                        n1_doc_ids.push((id, r.range_id().value()));
                    }
                }
                let tbl_key = value_to_shard_key_bytes(&Value::Integer(id));
                if let Some(r) = cat.route_shard_key(&tbl_cid, &tbl_key) {
                    if node_id_from_identity(r.owner()) == "n1" {
                        n1_tbl_ids.push((id, r.range_id().value()));
                    }
                }
            }
        }
        assert!(
            n1_doc_ids.iter().filter(|&&(_, rid)| rid == 2).count() >= 3
                && n1_doc_ids.iter().filter(|&&(_, rid)| rid == 5).count() >= 3,
            "expected >=3 docs on each n1 range (2 & 5), got {n1_doc_ids:?}"
        );
        assert!(
            n1_tbl_ids.len() >= 4,
            "expected >=4 tbl rows on n1 ranges, got {}",
            n1_tbl_ids.len()
        );
        let rts_p1: Vec<_> = rts.iter().map(|r| r.as_ref().unwrap().clone()).collect();
        let coords_p1: Vec<_> = coords.iter().map(|c| Arc::clone(c.as_ref().unwrap())).collect();
        tokio::task::spawn_blocking(move || {
            let reg = PreparedRegistry::new();
            for id in 1..=60i64 {
                let sql = format!(
                    r#"INSERT INTO bench_docs DOCUMENT VALUES ({{"id":"d{id}","doc_id":{id},"score":{id},"tag":"v1_{id}"}})"#
                );
                QueryRequestExecutor::new(&rts_p1[(id as usize) % 3], &reg)
                    .execute(QueryRequest::sql(&sql, vec![]))
                    .unwrap_or_else(|e| panic!("seed doc {id}: {e}"));
            }
            let mut batch = String::from("INSERT INTO bench_tbl (id, score) VALUES ");
            for id in 1..=60i64 {
                if id > 1 {
                    batch.push_str(", ");
                }
                batch.push_str(&format!("({id}, {id})"));
            }
            QueryRequestExecutor::new(&rts_p1[0], &reg)
                .execute(QueryRequest::sql(&batch, vec![]))
                .expect("multi-row insert bench_tbl");
            for coll in ["bench_docs", "bench_tbl"] {
                for rid in 1..=6u64 {
                    let deadline = Instant::now() + Duration::from_secs(10);
                    loop {
                        let lsns: Vec<u64> = coords_p1
                            .iter()
                            .map(|c| c.local_range_applied_lsn(coll, rid))
                            .collect();
                        let max_l = *lsns.iter().max().unwrap_or(&0);
                        if max_l > 0 && lsns.iter().all(|&l| l == max_l) {
                            break;
                        }
                        assert!(
                            Instant::now() < deadline,
                            "pre-restart {coll}/{rid} did not converge: {lsns:?}"
                        );
                        std::thread::sleep(Duration::from_millis(15));
                    }
                }
            }
        })
        .await
        .expect("join phase 1");
        let pre_doc_r2 = coords[1]
            .as_ref()
            .unwrap()
            .local_range_applied_lsn("bench_docs", 2);
        let pre_doc_r5 = coords[1]
            .as_ref()
            .unwrap()
            .local_range_applied_lsn("bench_docs", 5);
        let pre_tbl_r2 = coords[1]
            .as_ref()
            .unwrap()
            .local_range_applied_lsn("bench_tbl", 2);
        let pre_tbl_r5 = coords[1]
            .as_ref()
            .unwrap()
            .local_range_applied_lsn("bench_tbl", 5);
        assert!(pre_doc_r2 > 0 && pre_doc_r5 > 0);
        assert!(pre_tbl_r2 > 0 && pre_tbl_r5 > 0);
        assert_eq!(
            rts[1]
                .as_ref()
                .unwrap()
                .db()
                .store()
                .range_cursor("bench_docs", 2)
                .expect("cursor r2")
                .map(|c| c.lsn),
            Some(pre_doc_r2)
        );
        assert_eq!(
            rts[1]
                .as_ref()
                .unwrap()
                .db()
                .store()
                .range_cursor("bench_docs", 5)
                .expect("cursor r5")
                .map(|c| c.lsn),
            Some(pre_doc_r5)
        );
        coords[1].as_ref().unwrap().clear_mirror_shippers();
        sups[1].as_ref().unwrap().stop();
        if let Some(mut srv) = servers[1].take() {
            srv.abort();
            let _ = (&mut srv).await;
        }
        rts[1].as_ref().unwrap().detach_cluster_coordinator();
        rts[1]
            .as_ref()
            .unwrap()
            .graceful_shutdown(true)
            .expect("shutdown n1");
        drop(coords[1].take());
        drop(sups[1].take());
        drop(rts[1].take());
        coords[0].as_ref().unwrap().clear_mirror_shippers();
        coords[2].as_ref().unwrap().clear_mirror_shippers();
        sups[0].as_ref().unwrap().evict_peer_channel(&urls[1]);
        sups[2].as_ref().unwrap().evict_peer_channel(&urls[1]);
        let listener_1 = std::net::TcpListener::bind(&addrs[1]).expect("rebind n1");
        let rt1 = open_rt_retry(&db_paths[1]).await;
        let (rt1, coord1, sup1, srv1) = spawn_node(1, listener_1, rt1, &addrs[1], &urls[1]);
        apply_catalog(&coord1);
        rts[1] = Some(rt1);
        coords[1] = Some(coord1);
        sups[1] = Some(sup1);
        servers[1] = Some(srv1);
        assert_eq!(
            coords[1]
                .as_ref()
                .unwrap()
                .local_range_applied_lsn("bench_docs", 2),
            pre_doc_r2,
            "n1 bench_docs/2 LSN must recover after owner restart"
        );
        assert_eq!(
            coords[1]
                .as_ref()
                .unwrap()
                .local_range_applied_lsn("bench_docs", 5),
            pre_doc_r5,
            "n1 bench_docs/5 LSN must recover after owner restart"
        );
        assert_eq!(
            coords[1]
                .as_ref()
                .unwrap()
                .local_range_applied_lsn("bench_tbl", 2),
            pre_tbl_r2,
            "n1 bench_tbl/2 LSN must recover after owner restart"
        );
        assert_eq!(
            coords[1]
                .as_ref()
                .unwrap()
                .local_range_applied_lsn("bench_tbl", 5),
            pre_tbl_r5,
            "n1 bench_tbl/5 LSN must recover after owner restart"
        );
        let upd_doc_a = n1_doc_ids
            .iter()
            .find(|&&(_, rid)| rid == 2)
            .map(|&(id, _)| id)
            .expect("doc in r2");
        let del_doc_a = n1_doc_ids
            .iter()
            .find(|&&(id, rid)| rid == 2 && id != upd_doc_a)
            .map(|&(id, _)| id)
            .expect("second doc in r2");
        let sec_upd_doc = n1_doc_ids
            .iter()
            .find(|&&(id, rid)| rid == 2 && id != upd_doc_a && id != del_doc_a)
            .map(|&(id, _)| id)
            .expect("third doc in r2");
        let upd_doc_b = n1_doc_ids
            .iter()
            .find(|&&(_, rid)| rid == 5)
            .map(|&(id, _)| id)
            .expect("doc in r5");
        let del_doc_b = n1_doc_ids
            .iter()
            .find(|&&(id, rid)| rid == 5 && id != upd_doc_b)
            .map(|&(id, _)| id)
            .expect("second doc in r5");
        let sec_del_doc = n1_doc_ids
            .iter()
            .find(|&&(id, rid)| rid == 5 && id != upd_doc_b && id != del_doc_b)
            .map(|&(id, _)| id)
            .expect("third doc in r5");
        let upd_tbl_id = n1_tbl_ids[0].0;
        let del_tbl_id = n1_tbl_ids[1].0;
        let rts_p3: Vec<_> = rts.iter().map(|r| r.as_ref().unwrap().clone()).collect();
        let coords_p3: Vec<_> = coords.iter().map(|c| Arc::clone(c.as_ref().unwrap())).collect();
        tokio::task::spawn_blocking(move || {
            let reg = PreparedRegistry::new();
            QueryRequestExecutor::new(&rts_p3[1], &reg)
                .execute(QueryRequest::sql(
                    &format!("UPDATE bench_docs SET score = 9001, tag = 'post_restart_a' WHERE doc_id = {upd_doc_a}"),
                    vec![],
                ))
                .expect("post-restart update doc a via owner");
            QueryRequestExecutor::new(&rts_p3[0], &reg)
                .execute(QueryRequest::sql(
                    &format!("UPDATE bench_docs SET score = 9002, tag = 'post_restart_b' WHERE doc_id = {upd_doc_b}"),
                    vec![],
                ))
                .expect("post-restart update doc b via mirror");
            QueryRequestExecutor::new(&rts_p3[0], &reg)
                .execute(QueryRequest::sql(
                    &format!("UPDATE bench_docs SET score = 9003, tag = 'sec_post_restart' WHERE tag = 'v1_{sec_upd_doc}'"),
                    vec![],
                ))
                .expect("post-restart secondary-key update doc via mirror");
            QueryRequestExecutor::new(&rts_p3[2], &reg)
                .execute(QueryRequest::sql(
                    &format!("DELETE FROM bench_docs WHERE tag = 'v1_{sec_del_doc}'"),
                    vec![],
                ))
                .expect("post-restart secondary-key delete doc via mirror");
            QueryRequestExecutor::new(&rts_p3[2], &reg)
                .execute(QueryRequest::sql(
                    &format!("DELETE FROM bench_docs WHERE doc_id = {del_doc_a}"),
                    vec![],
                ))
                .expect("post-restart delete doc a via mirror");
            QueryRequestExecutor::new(&rts_p3[1], &reg)
                .execute(QueryRequest::sql(
                    &format!("DELETE FROM bench_docs WHERE doc_id = {del_doc_b}"),
                    vec![],
                ))
                .expect("post-restart delete doc b via owner");
            QueryRequestExecutor::new(&rts_p3[0], &reg)
                .execute(QueryRequest::sql(
                    &format!("UPDATE bench_tbl SET score = 8888 WHERE id = {upd_tbl_id}"),
                    vec![],
                ))
                .expect("post-restart update tbl");
            QueryRequestExecutor::new(&rts_p3[2], &reg)
                .execute(QueryRequest::sql(
                    &format!("DELETE FROM bench_tbl WHERE id = {del_tbl_id}"),
                    vec![],
                ))
                .expect("post-restart delete tbl");
            for (coll, rid, pre) in [
                ("bench_docs", 2u64, pre_doc_r2),
                ("bench_docs", 5u64, pre_doc_r5),
            ] {
                let deadline = Instant::now() + Duration::from_secs(10);
                loop {
                    let lsns: Vec<u64> = coords_p3
                        .iter()
                        .map(|c| c.local_range_applied_lsn(coll, rid))
                        .collect();
                    if lsns[1] > pre && lsns.iter().all(|&l| l == lsns[1]) {
                        break;
                    }
                    assert!(
                        Instant::now() < deadline,
                        "post-restart {coll}/{rid} mirrors froze or diverged (pre={pre}, lsns={lsns:?})"
                    );
                    std::thread::sleep(Duration::from_millis(15));
                }
            }
            for rid in [2u64, 5u64] {
                let deadline = Instant::now() + Duration::from_secs(10);
                loop {
                    let lsns: Vec<u64> = coords_p3
                        .iter()
                        .map(|c| c.local_range_applied_lsn("bench_tbl", rid))
                        .collect();
                    if lsns.iter().all(|&l| l == lsns[1]) {
                        break;
                    }
                    assert!(
                        Instant::now() < deadline,
                        "post-restart bench_tbl/{rid} mirrors diverged: {lsns:?}"
                    );
                    std::thread::sleep(Duration::from_millis(15));
                }
            }
        })
        .await
        .expect("join phase 3");
        for i in 0..3 {
            coords[i].as_ref().unwrap().clear_mirror_shippers();
            sups[i].as_ref().unwrap().stop();
            if let Some(srv) = servers[i].take() {
                srv.abort();
                let _ = srv.await;
            }
            rts[i].as_ref().unwrap().detach_cluster_coordinator();
            rts[i]
                .as_ref()
                .unwrap()
                .graceful_shutdown(true)
                .expect("graceful shutdown");
        }
        drop(coords);
        drop(sups);
        drop(rts);
        (
            upd_doc_a,
            del_doc_a,
            sec_upd_doc,
            upd_doc_b,
            del_doc_b,
            sec_del_doc,
            upd_tbl_id,
            del_tbl_id,
        )
    });
    cluster_rt.shutdown_timeout(Duration::from_secs(2));
    for (idx, path) in db_paths.iter().enumerate() {
        let standalone = RedDBRuntime::with_options(crate::api::RedDBOptions::persistent(path))
            .expect("standalone reopen");
        let r_a = standalone.exec(&format!(
            "SELECT score, tag FROM bench_docs WHERE doc_id = {upd_doc_a}"
        ));
        assert_eq!(
            r_a.result.records.len(),
            1,
            "node {idx} missing updated doc {upd_doc_a}"
        );
        assert_eq!(
            r_a.result.records[0].get("score").unwrap().display_string(),
            "9001"
        );
        assert_eq!(
            r_a.result.records[0].get("tag"),
            Some(&Value::text("post_restart_a"))
        );
        let r_b = standalone.exec(&format!(
            "SELECT score, tag FROM bench_docs WHERE doc_id = {upd_doc_b}"
        ));
        assert_eq!(
            r_b.result.records.len(),
            1,
            "node {idx} missing updated doc {upd_doc_b}"
        );
        assert_eq!(
            r_b.result.records[0].get("score").unwrap().display_string(),
            "9002"
        );
        assert_eq!(
            r_b.result.records[0].get("tag"),
            Some(&Value::text("post_restart_b"))
        );
        let d_a = standalone.exec(&format!(
            "SELECT doc_id FROM bench_docs WHERE doc_id = {del_doc_a}"
        ));
        assert!(
            d_a.result.records.is_empty(),
            "node {idx} resurrected deleted doc {del_doc_a}"
        );
        let d_b = standalone.exec(&format!(
            "SELECT doc_id FROM bench_docs WHERE doc_id = {del_doc_b}"
        ));
        assert!(
            d_b.result.records.is_empty(),
            "node {idx} resurrected deleted doc {del_doc_b}"
        );
        let total_docs = standalone.exec("SELECT COUNT(*) AS cnt FROM bench_docs");
        assert_eq!(
            total_docs.result.records[0].get("cnt"),
            Some(&Value::Integer(57)),
            "node {idx} total doc count diverged (expected 60 - 3 deletes = 57)"
        );
        let r_sec = standalone.exec(&format!(
            "SELECT score, tag FROM bench_docs WHERE doc_id = {sec_upd_doc}"
        ));
        assert_eq!(r_sec.result.records.len(), 1);
        assert_eq!(
            r_sec.result.records[0]
                .get("score")
                .unwrap()
                .display_string(),
            "9003"
        );
        assert_eq!(
            r_sec.result.records[0].get("tag"),
            Some(&Value::text("sec_post_restart"))
        );
        let d_sec = standalone.exec(&format!(
            "SELECT doc_id FROM bench_docs WHERE doc_id = {sec_del_doc}"
        ));
        assert!(
            d_sec.result.records.is_empty(),
            "node {idx} resurrected secondary-key deleted doc {sec_del_doc}"
        );
        let t_u = standalone.exec(&format!(
            "SELECT score FROM bench_tbl WHERE id = {upd_tbl_id}"
        ));
        assert_eq!(t_u.result.records.len(), 1);
        assert_eq!(
            t_u.result.records[0].get("score"),
            Some(&Value::Integer(8888)),
            "node {idx} missed post-restart bench_tbl UPDATE"
        );
        let t_d = standalone.exec(&format!("SELECT id FROM bench_tbl WHERE id = {del_tbl_id}"));
        assert!(
            t_d.result.records.is_empty(),
            "node {idx} resurrected deleted bench_tbl row {del_tbl_id}"
        );
    }
}

#[test]
fn b96_stale_owner_without_persisted_cursor_fails_closed_and_advances_floor_from_mirror_reply() {
    use crate::auth::{AuthConfig, AuthStore};
    use crate::grpc::{GrpcServerOptions, RedDBGrpcServer};
    use crate::replication::supervisor::{
        SupervisorConfig, SupervisorMode, SupervisorNode, SupervisorPeer,
    };
    use crate::replication::FailoverProfile;
    use crate::runtime::query_request::{PreparedRegistry, QueryRequest, QueryRequestExecutor};
    let dir = tempfile::tempdir().expect("tempdir");
    let node_ids = ["n0", "n1", "n2"];
    let db_paths: Vec<PathBuf> = node_ids
        .iter()
        .enumerate()
        .map(|(i, id)| dir.path().join(format!("{id}_{i}.rdb")))
        .collect();
    let cluster_rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .expect("tokio rt");
    let target_id = cluster_rt.block_on(async {
        let mut listeners = Vec::new();
        let mut addrs = Vec::new();
        let mut urls = Vec::new();
        for _ in 0..3 {
            let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind");
            let addr = listener.local_addr().expect("addr").to_string();
            urls.push(format!("http://{addr}"));
            addrs.push(addr);
            listeners.push(listener);
        }
        let sup_peers: Vec<SupervisorPeer> = (0..3)
            .map(|i| SupervisorPeer::data(node_ids[i], &urls[i]))
            .collect();
        let cluster_peers: Vec<ClusterPeerInfo> = (0..3)
            .map(|i| ClusterPeerInfo::data(node_ids[i], &urls[i], "", ""))
            .collect();
        async fn open_rt_retry(db_path: &std::path::Path) -> RedDBRuntime {
            let mut last_err = None;
            for _ in 0..250 {
                match RedDBRuntime::with_options(crate::api::RedDBOptions::persistent(db_path)) {
                    Ok(rt) => return rt,
                    Err(err) => {
                        last_err = Some(err);
                        tokio::time::sleep(Duration::from_millis(20)).await;
                    }
                }
            }
            panic!("open rt {}: {:?}", db_path.display(), last_err);
        }
        let spawn_node = |idx: usize,
                          listener: std::net::TcpListener,
                          rt: RedDBRuntime,
                          addr: &str,
                          url: &str| {
            rt.exec("SET CONFIG runtime.result_cache.enabled = false");
            let sup = SupervisorNode::new_data(
                rt.clone(),
                SupervisorConfig::from_failover_profile(
                    node_ids[idx],
                    url,
                    sup_peers.clone(),
                    FailoverProfile::CONSERVATIVE,
                )
                .with_mode(SupervisorMode::ShardedCluster),
            );
            let mut cluster_cfg =
                ClusterConfig::new("b96-neg", node_ids[idx], url, "", "", cluster_peers.clone());
            cluster_cfg.failover_unreachable_ms = 60_000;
            let coord = LiveClusterCoordinator::new(cluster_cfg, Arc::clone(&sup));
            coord
                .attach_runtime(rt.clone(), tokio::runtime::Handle::current())
                .expect("attach");
            rt.attach_cluster_coordinator(Arc::clone(&coord));
            let srv = RedDBGrpcServer::with_options(
                rt.clone(),
                GrpcServerOptions {
                    bind_addr: addr.to_string(),
                    tls: None,
                },
                Arc::new(AuthStore::new(AuthConfig {
                    require_auth: false,
                    ..AuthConfig::default()
                })),
            )
            .with_supervisor(Arc::clone(&sup));
            let server = tokio::spawn(async move {
                let _ = srv.serve_on(listener).await;
            });
            (rt, coord, sup, server)
        };
        let mut rts: Vec<Option<RedDBRuntime>> = Vec::new();
        let mut coords: Vec<Option<Arc<LiveClusterCoordinator>>> = Vec::new();
        let mut sups: Vec<Option<Arc<SupervisorNode>>> = Vec::new();
        let mut servers: Vec<Option<tokio::task::JoinHandle<()>>> = Vec::new();
        for (i, listener) in listeners.into_iter().enumerate() {
            let rt = open_rt_retry(&db_paths[i]).await;
            let (rt, coord, sup, server) = spawn_node(i, listener, rt, &addrs[i], &urls[i]);
            rts.push(Some(rt));
            coords.push(Some(coord));
            sups.push(Some(sup));
            servers.push(Some(server));
        }
        let create_sql = "CREATE TABLE items (id INT PRIMARY KEY, val INT)";
        for rt in rts.iter().flatten() {
            let _guard = LocalExecGuard::enter();
            rt.exec(create_sql);
        }
        let coll_id = CollectionId::new("items").unwrap();
        let stride = PRODUCTION_HASH_SLOT_COUNT / 3;
        let ranges: Vec<WireRangeOwnership> = (0..3usize)
            .map(|idx| {
                let lo = if idx == 0 {
                    RangeBound::Min
                } else {
                    RangeBound::Key((stride * idx as u16).to_be_bytes().to_vec())
                };
                let hi = if idx == 2 {
                    RangeBound::Max
                } else {
                    RangeBound::Key((stride * (idx as u16 + 1)).to_be_bytes().to_vec())
                };
                let m1 = (idx + 1) % 3;
                let m2 = (idx + 2) % 3;
                let range = RangeOwnership::establish(
                    coll_id.clone(),
                    RangeId::new((idx + 1) as u64),
                    ShardKeyMode::Hash,
                    RangeBounds::new(lo, hi).expect("bounds"),
                    node_identity_for_id(node_ids[idx]),
                    vec![
                        node_identity_for_id(node_ids[m1]),
                        node_identity_for_id(node_ids[m2]),
                    ],
                    PlacementMetadata::with_replication_factor(3),
                );
                WireRangeOwnership::from_range(&range)
            })
            .collect();
        let ev = ClusterCatalogEvent::EstablishCollection {
            collection: "items".into(),
            shard_column: "id".into(),
            shard_key_mode: "hash".into(),
            ranges,
            time_bucket_ns: None,
        };
        for c in coords.iter().flatten() {
            c.apply_catalog_event(ev.clone());
            c.known_ddl_sqls
                .write()
                .insert("items".into(), (create_sql.into(), "id".into()));
        }
        let mut n1_keys = Vec::new();
        {
            let cat = coords[0].as_ref().unwrap().catalog.read();
            for id in 1..=30i64 {
                if let Some(r) =
                    cat.route_shard_key(&coll_id, &value_to_shard_key_bytes(&Value::Integer(id)))
                {
                    if r.range_id().value() == 2 {
                        n1_keys.push(id);
                    }
                }
            }
        }
        assert!(n1_keys.len() >= 4);
        let target_id = n1_keys[0];
        let rts_seed: Vec<_> = rts.iter().map(|r| r.as_ref().unwrap().clone()).collect();
        let coords_seed: Vec<_> = coords
            .iter()
            .map(|c| Arc::clone(c.as_ref().unwrap()))
            .collect();
        let keys_seed = n1_keys.clone();
        tokio::task::spawn_blocking(move || {
            let reg = PreparedRegistry::new();
            for &id in &keys_seed {
                QueryRequestExecutor::new(&rts_seed[1], &reg)
                    .execute(QueryRequest::sql(
                        &format!("INSERT INTO items (id, val) VALUES ({id}, 10)"),
                        vec![],
                    ))
                    .expect("seed item");
            }
            let deadline = Instant::now() + Duration::from_secs(10);
            loop {
                let lsns: Vec<u64> = coords_seed
                    .iter()
                    .map(|c| c.local_range_applied_lsn("items", 2))
                    .collect();
                if lsns[1] >= 4 && lsns.iter().all(|&l| l == lsns[1]) {
                    break;
                }
                assert!(Instant::now() < deadline, "seed convergence: {lsns:?}");
                std::thread::sleep(Duration::from_millis(15));
            }
        })
        .await
        .expect("join seed");
        let pre_lsn = coords[1]
            .as_ref()
            .unwrap()
            .local_range_applied_lsn("items", 2);
        assert!(pre_lsn >= 4);
        rts[1]
            .as_ref()
            .unwrap()
            .db()
            .store()
            .stage_range_cursor("items", 2, None)
            .expect("wipe owner cursor");
        coords[1].as_ref().unwrap().clear_mirror_shippers();
        sups[1].as_ref().unwrap().stop();
        if let Some(mut srv) = servers[1].take() {
            srv.abort();
            let _ = (&mut srv).await;
        }
        rts[1].as_ref().unwrap().detach_cluster_coordinator();
        rts[1]
            .as_ref()
            .unwrap()
            .graceful_shutdown(true)
            .expect("shutdown n1");
        drop(coords[1].take());
        drop(sups[1].take());
        drop(rts[1].take());
        coords[0].as_ref().unwrap().clear_mirror_shippers();
        coords[2].as_ref().unwrap().clear_mirror_shippers();
        sups[0].as_ref().unwrap().evict_peer_channel(&urls[1]);
        sups[2].as_ref().unwrap().evict_peer_channel(&urls[1]);
        let listener_1 = std::net::TcpListener::bind(&addrs[1]).expect("rebind n1");
        let rt1 = open_rt_retry(&db_paths[1]).await;
        let (rt1, coord1, sup1, srv1) = spawn_node(1, listener_1, rt1, &addrs[1], &urls[1]);
        coord1.apply_catalog_event(ev.clone());
        coord1
            .known_ddl_sqls
            .write()
            .insert("items".into(), (create_sql.into(), "id".into()));
        rts[1] = Some(rt1);
        coords[1] = Some(coord1);
        sups[1] = Some(sup1);
        servers[1] = Some(srv1);
        assert_eq!(
            coords[1]
                .as_ref()
                .unwrap()
                .local_range_applied_lsn("items", 2),
            0
        );
        let rts_drill: Vec<_> = rts.iter().map(|r| r.as_ref().unwrap().clone()).collect();
        let coords_drill: Vec<_> = coords
            .iter()
            .map(|c| Arc::clone(c.as_ref().unwrap()))
            .collect();
        tokio::task::spawn_blocking(move || {
            let reg = PreparedRegistry::new();
            let first = QueryRequestExecutor::new(&rts_drill[1], &reg).execute(QueryRequest::sql(
                &format!("UPDATE items SET val = 555 WHERE id = {target_id}"),
                vec![],
            ));
            assert!(
                first.is_err(),
                "stale-LSN write when mirror is ahead MUST fail closed, got {first:?}"
            );
            assert!(
                coords_drill[1].local_range_applied_lsn("items", 2) >= pre_lsn,
                "stale-LSN mirror reply must advance owner floor to >= {pre_lsn}, got {}",
                coords_drill[1].local_range_applied_lsn("items", 2)
            );
            QueryRequestExecutor::new(&rts_drill[1], &reg)
                .execute(QueryRequest::sql(
                    &format!("UPDATE items SET val = 777 WHERE id = {target_id}"),
                    vec![],
                ))
                .expect("post-floor-advance update must succeed");
            let deadline = Instant::now() + Duration::from_secs(10);
            loop {
                let lsns: Vec<u64> = coords_drill
                    .iter()
                    .map(|c| c.local_range_applied_lsn("items", 2))
                    .collect();
                if lsns[1] > pre_lsn && lsns.iter().all(|&l| l == lsns[1]) {
                    break;
                }
                assert!(
                    Instant::now() < deadline,
                    "post-floor-advance mirrors did not converge: {lsns:?}"
                );
                std::thread::sleep(Duration::from_millis(15));
            }
        })
        .await
        .expect("join drill");
        for i in 0..3 {
            coords[i].as_ref().unwrap().clear_mirror_shippers();
            sups[i].as_ref().unwrap().stop();
            if let Some(srv) = servers[i].take() {
                srv.abort();
                let _ = srv.await;
            }
            rts[i].as_ref().unwrap().detach_cluster_coordinator();
            rts[i]
                .as_ref()
                .unwrap()
                .graceful_shutdown(true)
                .expect("graceful shutdown");
        }
        drop(coords);
        drop(sups);
        drop(rts);
        target_id
    });
    cluster_rt.shutdown_timeout(Duration::from_secs(2));
    for (idx, path) in db_paths.iter().enumerate() {
        let standalone = RedDBRuntime::with_options(crate::api::RedDBOptions::persistent(path))
            .expect("standalone reopen");
        let r = standalone.exec(&format!("SELECT val FROM items WHERE id = {target_id}"));
        assert_eq!(r.result.records.len(), 1);
        assert_eq!(
            r.result.records[0].get("val"),
            Some(&Value::Integer(777)),
            "node {idx} missing val=777 after owner floor advance"
        );
    }
}

#[tokio::test]
async fn probe_range_cursor_and_fetch_wal_tail_survive_crash_reopen_with_exact_digest() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("probe_tail_crash.rdb");
    let open_fixture = |create_table: bool| {
        let opts = crate::api::RedDBOptions::persistent(&path)
            .with_durability_mode(crate::api::DurabilityMode::WalDurableGrouped);
        let rt = RedDBRuntime::with_options(opts).expect("open persistent runtime");
        if create_table {
            rt.execute_query("CREATE TABLE m_a (id INT PRIMARY KEY, v TEXT)")
                .expect("create m_a");
        }
        let sup_cfg = crate::replication::supervisor::SupervisorConfig::from_failover_profile(
            "n2",
            "http://127.0.0.1:19997",
            vec![crate::replication::supervisor::SupervisorPeer::data(
                "n2",
                "http://127.0.0.1:19997",
            )],
            crate::replication::FailoverProfile::AGGRESSIVE,
        )
        .with_mode(crate::replication::supervisor::SupervisorMode::ShardedCluster);
        let sup = crate::replication::supervisor::SupervisorNode::new_data(rt.clone(), sup_cfg);
        let domains = crate::cluster::failure_domain::FailureDomainMap::parse_cluster_env(
            "n2=region=eu-west-1:zone=az-a:host=h2",
        )
        .expect("parse failure domains");
        let coord = LiveClusterCoordinator::new(
            ClusterConfig::new("test-probe-tail", "n2", "127.0.0.1:19997", "", "", vec![])
                .with_failure_domains(domains),
            Arc::clone(&sup),
        );
        assert!(coord.runtime.set(rt.clone()).is_ok());
        assert!(coord
            .tokio_handle
            .set(tokio::runtime::Handle::current())
            .is_ok());
        (rt, coord)
    };
    let (rt, coord) = open_fixture(true);
    let fmt = rt.db().store().format_version();
    let r1 = make_b32_record(fmt, "m_a", 1, 2, 3, 1, 1001);
    let r2 = make_b32_record(fmt, "m_a", 1, 2, 3, 2, 1002);
    let r3 = make_b32_record(fmt, "m_a", 1, 2, 3, 3, 1003);
    let expected_tail_hash = crate::replication::logical::range_position_hash(&r3).to_vec();
    let acks = coord.handle_replicate_range_stream_batch(vec![ClusterRangeStreamFrame {
        seq: 1,
        collection: "m_a".into(),
        range_id: 1,
        term: 2,
        ownership_epoch: 3,
        owner_id: "n1".into(),
        change_records_binary: encode_change_batch_binary(&[r1, r2, r3]),
        ..Default::default()
    }]);
    assert_eq!(acks.len(), 1);
    assert!(
        acks[0].accepted,
        "mirror stream apply must succeed: {:?}",
        acks[0]
    );
    assert_eq!(acks[0].range_applied_lsn, 3);
    let persisted_committed = rt
        .db()
        .store()
        .stage_range_committed_lsn("m_a", 1, 2)
        .expect("stage committed_lsn");
    assert_eq!(persisted_committed, 2);
    rt.db()
        .store()
        .sync_control_metadata()
        .expect("sync range cursor v2");
    let probe = coord.handle_probe_range_cursor(ClusterRangeCursorProbeRequest {
        collection: "m_a".into(),
        range_id: 1,
        expected_epoch: 3,
    });
    assert!(probe.ok, "probe failed: {}", probe.error);
    assert_eq!(probe.node_id, "n2");
    assert_eq!(probe.region, "eu-west-1");
    assert_eq!(probe.durability_class, "full_durable");
    assert_eq!(probe.epoch, 3);
    assert_eq!(probe.term, 2);
    assert_eq!(probe.durable_lsn, 3);
    assert_eq!(probe.applied_lsn, 3);
    assert_eq!(probe.known_committed_lsn, 2);
    assert_eq!(probe.tail_hash_blake3, expected_tail_hash);
    assert!(probe.gap_free);
    let skewed_probe = coord.handle_probe_range_cursor(ClusterRangeCursorProbeRequest {
        collection: "m_a".into(),
        range_id: 1,
        expected_epoch: 99,
    });
    assert!(skewed_probe.ok);
    assert_eq!(skewed_probe.epoch, 3);
    coord
        .snapshot_installs
        .begin(None, "m_a", 1, 1)
        .expect("mark incomplete");
    assert!(
        !coord
            .handle_probe_range_cursor(ClusterRangeCursorProbeRequest {
                collection: "m_a".into(),
                range_id: 1,
                expected_epoch: 3,
            })
            .gap_free
    );
    coord
        .snapshot_installs
        .finish(None, "m_a", 1, 1)
        .expect("finish incomplete");
    coord
        .range_mirror_state("m_a", 1)
        .state
        .lock()
        .pending
        .insert(5, make_b32_record(fmt, "m_a", 1, 2, 3, 5, 1005));
    assert!(
        !coord
            .handle_probe_range_cursor(ClusterRangeCursorProbeRequest {
                collection: "m_a".into(),
                range_id: 1,
                expected_epoch: 3,
            })
            .gap_free
    );
    coord
        .range_mirror_state("m_a", 1)
        .state
        .lock()
        .pending
        .remove(&5);
    let tail = coord.handle_fetch_range_wal_tail(ClusterFetchRangeWalTailRequest {
        collection: "m_a".into(),
        range_id: 1,
        ownership_epoch: 3,
        after_lsn: 1,
        through_lsn: 3,
        expected_tail_hash: expected_tail_hash.clone(),
    });
    assert!(tail.ok, "fetch tail failed: {}", tail.error);
    assert!(!tail.needs_snapshot);
    assert_eq!(tail.first_lsn, 2);
    assert_eq!(tail.last_lsn, 3);
    assert_eq!(tail.tail_hash_blake3, expected_tail_hash);
    let decoded = decode_change_batch_binary(&tail.wal).expect("decode framed tail WAL");
    let lsns: Vec<u64> = decoded.iter().map(|r| r.lsn).collect();
    let eids: Vec<u64> = decoded.iter().map(|r| r.entity_id).collect();
    assert_eq!(lsns, vec![2, 3]);
    assert_eq!(eids, vec![1002, 1003]);
    let noop = coord.handle_fetch_range_wal_tail(ClusterFetchRangeWalTailRequest {
        collection: "m_a".into(),
        range_id: 1,
        ownership_epoch: 3,
        after_lsn: 3,
        through_lsn: 3,
        expected_tail_hash: Vec::new(),
    });
    assert!(noop.ok);
    assert!(!noop.needs_snapshot);
    assert_eq!(noop.first_lsn, 3);
    assert_eq!(noop.last_lsn, 3);
    assert!(noop.wal.is_empty());
    let bad_hash_len = coord.handle_fetch_range_wal_tail(ClusterFetchRangeWalTailRequest {
        collection: "m_a".into(),
        range_id: 1,
        ownership_epoch: 3,
        after_lsn: 1,
        through_lsn: 3,
        expected_tail_hash: vec![0xAA; 7],
    });
    assert!(!bad_hash_len.ok);
    assert!(!bad_hash_len.needs_snapshot);
    assert_eq!(
        bad_hash_len.error,
        "expected_tail_hash must be 0 or 32 bytes"
    );
    let hash_mismatch = coord.handle_fetch_range_wal_tail(ClusterFetchRangeWalTailRequest {
        collection: "m_a".into(),
        range_id: 1,
        ownership_epoch: 3,
        after_lsn: 1,
        through_lsn: 3,
        expected_tail_hash: vec![0xFF; 32],
    });
    assert!(!hash_mismatch.ok);
    assert!(!hash_mismatch.needs_snapshot);
    let beyond_tip = coord.handle_fetch_range_wal_tail(ClusterFetchRangeWalTailRequest {
        collection: "m_a".into(),
        range_id: 1,
        ownership_epoch: 3,
        after_lsn: 1,
        through_lsn: 9,
        expected_tail_hash: Vec::new(),
    });
    assert!(!beyond_tip.ok);
    assert!(beyond_tip.needs_snapshot);
    drop(coord);
    drop(rt);
    let (_rt2, coord2) = open_fixture(false);
    let reopened_probe = coord2.handle_probe_range_cursor(ClusterRangeCursorProbeRequest {
        collection: "m_a".into(),
        range_id: 1,
        expected_epoch: 3,
    });
    assert!(
        reopened_probe.ok,
        "reopen probe failed: {}",
        reopened_probe.error
    );
    assert_eq!(reopened_probe.node_id, "n2");
    assert_eq!(reopened_probe.region, "eu-west-1");
    assert_eq!(reopened_probe.durability_class, "full_durable");
    assert_eq!(reopened_probe.epoch, 3);
    assert_eq!(reopened_probe.term, 2);
    assert_eq!(reopened_probe.durable_lsn, 3);
    assert_eq!(reopened_probe.applied_lsn, 3);
    assert_eq!(reopened_probe.known_committed_lsn, 2);
    assert_eq!(reopened_probe.tail_hash_blake3, expected_tail_hash);
    assert!(reopened_probe.gap_free);
    let post_crash_tail = coord2.handle_fetch_range_wal_tail(ClusterFetchRangeWalTailRequest {
        collection: "m_a".into(),
        range_id: 1,
        ownership_epoch: 3,
        after_lsn: 1,
        through_lsn: 3,
        expected_tail_hash: Vec::new(),
    });
    assert!(!post_crash_tail.ok);
    assert!(post_crash_tail.needs_snapshot);
}
