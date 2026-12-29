use super::*;
use crate::replication::cdc::{ChangeOperation, ChangeRecord};
use std::time::{SystemTime, UNIX_EPOCH};

#[test]
fn pg_publisher_identity_survives_reopen_and_reports_native_progress() {
    use crate::storage::unified::UnifiedStore;

    let directory = tempfile::tempdir().expect("fixture");
    let path = directory.path().join("primary.rdb");
    let open = || {
        let store = UnifiedStore::open(&path).expect("open publisher");
        PrimaryReplication::new_with_store(
            Some(&path),
            &crate::replication::ReplicationConfig::primary(),
            Arc::new(store),
        )
        .expect("open replication metadata")
    };
    let first = open();
    let (system_id, timeline, head) = first.pg_identify_system().expect("identify publisher");
    assert_eq!((timeline, head), (reddb_file::TimelineId::initial().0, 0));
    first
        .try_append_logical_records(&mut [(1, vec![1])])
        .expect("append durable change");
    drop(first);
    let reopened = open();
    assert_eq!(
        reopened
            .pg_identify_system()
            .expect("identify reopened publisher"),
        (system_id, timeline, 1)
    );
}

#[test]
fn failed_internal_slot_publication_blocks_wal_pruning_until_durable_retry() {
    use crate::storage::unified::{store::StoreWalCaptureGuard, UnifiedStore};
    let directory = tempfile::tempdir().expect("fixture");
    let path = directory.path().join("data.rdb");
    let store = Arc::new(UnifiedStore::open(&path).expect("store"));
    let primary = PrimaryReplication::new_with_store(
        Some(&path),
        &crate::replication::ReplicationConfig::primary(),
        Arc::clone(&store),
    )
    .expect("primary");
    primary.register_replica("replica-a".into());
    primary.ack_replica_lsn("replica-a", 10, 8);
    assert_eq!(primary.retention_floor_lsn(), Some(8));
    {
        // An independent ACK must never be swallowed by a user transaction.
        let _capture = StoreWalCaptureGuard::begin(None);
        primary.ack_replica_lsn("replica-a", 100, 80);
        assert!(primary.ensure_slot_metadata_durable().is_err());
        assert_eq!(primary.retention_floor_lsn(), Some(0));
        assert_eq!(
            primary.prune_retained_wal_through(100).expect("no prune"),
            0
        );
    }
    let bytes = crate::replication::metadata::read(&store, crate::replication::metadata::SLOTS)
        .expect("durable slots")
        .expect("catalog");
    let catalog = reddb_file::ReplicationSlotCatalog::decode(&bytes).expect("decode");
    assert_eq!(catalog.slots[0].confirmed_flush_lsn, 8);
    primary.ack_replica_lsn("replica-a", 100, 80);
    primary
        .ensure_slot_metadata_durable()
        .expect("durable retry");
    assert_eq!(primary.retention_floor_lsn(), Some(80));
}

fn temp_data_path(name: &str) -> PathBuf {
    let suffix = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    std::env::temp_dir().join(format!("reddb_{name}_{suffix}.rdb"))
}

#[test]
fn wal_batch_replays_segment_ahead_of_spool_without_duplicate_lsns() {
    let directory = tempfile::tempdir().expect("fixture");
    let path = directory.path().join("data.rdb");
    let primary = PrimaryReplication::new(Some(&path));
    let entries: Vec<_> = (1u64..=8)
        .map(|lsn| (lsn, lsn.to_le_bytes().to_vec()))
        .collect();
    let plan = primary
        .primary_replica_file_plan
        .as_ref()
        .expect("segment plan");
    let borrowed: Vec<_> = entries
        .iter()
        .map(|(lsn, bytes)| (*lsn, bytes.as_slice()))
        .collect();
    plan.append_wal_records(&borrowed)
        .expect("persist segment before failure");
    drop(primary);
    let recovered = PrimaryReplication::new(Some(&path));
    recovered
        .try_append_logical_records(&mut entries.clone())
        .expect("project outbox after restart");
    recovered
        .try_append_logical_records(&mut entries.clone())
        .expect("idempotent retry");
    assert_eq!(recovered.current_logical_lsn(), 8);
    let spool = recovered.logical_wal_spool.as_ref().expect("spool");
    assert_eq!(
        spool.read_since(0, 16).expect("read replayed records"),
        entries
    );
}

#[test]
fn logical_wal_spool_roundtrip_and_prune() {
    let data_path = temp_data_path("logical_spool");
    let spool_path = LogicalWalSpool::path_for(&data_path);
    let spool = LogicalWalSpool::open(&data_path).expect("open spool");
    assert_eq!(spool.oldest_lsn().unwrap(), None);

    let record1 = ChangeRecord {
        term: 2,
        lsn: 7,
        timestamp: 1,
        operation: ChangeOperation::Insert,
        collection: "users".to_string(),
        entity_id: 10,
        entity_kind: "row".to_string(),
        entity_bytes: Some(vec![1, 2, 3]),
        metadata: None,
        publication: None,
        old_key: None,
        refresh_records: None,
        range_id: None,
        ownership_epoch: None,
    };
    let record2 = ChangeRecord {
        term: 2,
        lsn: 8,
        timestamp: 2,
        operation: ChangeOperation::Update,
        collection: "users".to_string(),
        entity_id: 10,
        entity_kind: "row".to_string(),
        entity_bytes: Some(vec![4, 5, 6]),
        metadata: None,
        publication: None,
        old_key: None,
        refresh_records: None,
        range_id: None,
        ownership_epoch: None,
    };

    spool
        .append_with_term_and_timestamp(record1.term, record1.lsn, 11, &record1.encode())
        .expect("append 1");
    spool
        .append_with_term_and_timestamp(record2.term, record2.lsn, 12, &record2.encode())
        .expect("append 2");

    let entries = spool.read_since(0, usize::MAX).expect("read");
    assert_eq!(entries.len(), 2);
    assert_eq!(entries[0].0, 7);
    assert_eq!(entries[1].0, 8);
    assert_eq!(spool.oldest_lsn().unwrap(), Some(7));
    assert_eq!(ChangeRecord::decode(&entries[0].1).unwrap().term, 2);

    let framed =
        reddb_file::read_and_repair_logical_wal_entries(&spool_path).expect("read framed entries");
    assert_eq!(framed[0].term, 2);
    assert_eq!(framed[0].timestamp_ms, 11);

    spool.prune_through(7).expect("prune");
    let retained = spool.read_since(0, usize::MAX).expect("read retained");
    assert_eq!(retained.len(), 1);
    assert_eq!(retained[0].0, 8);
    assert_eq!(spool.oldest_lsn().unwrap(), Some(8));
    assert_eq!(ChangeRecord::decode(&retained[0].1).unwrap().term, 2);

    drop(spool);
    let spool = LogicalWalSpool::open(&data_path).expect("reopen pruned spool");
    assert_eq!(spool.oldest_lsn().unwrap(), Some(8));
    spool.prune_through(8).expect("prune last record");
    assert_eq!(spool.oldest_lsn().unwrap(), None);
    spool.append(12, b"next").expect("append after prune");
    assert_eq!(spool.oldest_lsn().unwrap(), Some(12));
    let _ = fs::remove_file(spool_path);
}

// Issue #991 — a logical record stamped with range identity and ownership
// epoch must survive derivation through the logical-WAL spool: the primary
// appends the encoded ChangeRecord, and a replica/recovery read decodes the
// range authority unchanged. The binary v3 envelope carries the payload
// opaquely, so no format bump is needed for the range metadata to flow.
#[test]
fn logical_wal_spool_preserves_range_authority() {
    let data_path = temp_data_path("logical_spool_range");
    let spool_path = LogicalWalSpool::path_for(&data_path);
    let spool = LogicalWalSpool::open(&data_path).expect("open spool");

    let record = ChangeRecord {
        term: 5,
        lsn: 21,
        timestamp: 7,
        operation: ChangeOperation::Insert,
        collection: "orders".to_string(),
        entity_id: 99,
        entity_kind: "row".to_string(),
        entity_bytes: Some(vec![7, 7, 7]),
        metadata: None,
        publication: None,
        old_key: None,
        refresh_records: None,
        range_id: None,
        ownership_epoch: None,
    }
    .with_range_authority(13, 4);

    spool
        .append_with_term_and_timestamp(record.term, record.lsn, 7, &record.encode())
        .expect("append stamped record");

    let entries = spool.read_since(0, usize::MAX).expect("read");
    assert_eq!(entries.len(), 1);
    let derived = ChangeRecord::decode(&entries[0].1).expect("decode derived record");
    assert_eq!(derived.range_id, Some(13));
    assert_eq!(derived.ownership_epoch, Some(4));
    assert_eq!(derived.term, 5);

    let framed =
        reddb_file::read_and_repair_logical_wal_entries(&spool_path).expect("read framed entries");
    assert_eq!(framed[0].term, 5);
    assert_eq!(framed[0].ownership_epoch, Some(4));
    assert_eq!(framed[0].version, reddb_file::LOGICAL_WAL_SPOOL_VERSION_V3);

    let _ = fs::remove_file(spool_path);
}

#[test]
fn logical_wal_spool_reads_v2_without_term() {
    let data_path = temp_data_path("logical_spool_v2");
    let spool_path = LogicalWalSpool::path_for(&data_path);
    let payload =
        br#"{"lsn":3,"timestamp":44,"operation":"delete","collection":"users","rid":9,"kind":"row"}"#;
    let lsn = 3u64;
    let timestamp = 44u64;
    let frame =
        reddb_file::encode_logical_wal_v2_for_compat(lsn, timestamp, payload).expect("v2 frame");
    fs::write(&spool_path, frame).expect("write v2 spool");

    let spool = LogicalWalSpool::open(&data_path).expect("open v2 spool");
    let records = spool.read_since(0, usize::MAX).expect("read v2 spool");
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].0, 3);
    let decoded = ChangeRecord::decode(&records[0].1).expect("decode v2 payload");
    assert_eq!(decoded.term, crate::replication::DEFAULT_REPLICATION_TERM);
    assert_eq!(decoded.lsn, 3);

    let framed = reddb_file::read_and_repair_logical_wal_entries(&spool_path)
        .expect("read framed v2 entries");
    assert_eq!(framed[0].term, 0);
    assert_eq!(framed[0].ownership_epoch, None);

    let _ = fs::remove_file(spool_path);
}

#[test]
fn topology_epoch_monotonic_on_register_and_unregister() {
    let primary = PrimaryReplication::new(None);
    let e0 = primary.topology_epoch();
    primary.register_replica("r1".to_string());
    let e1 = primary.topology_epoch();
    primary.register_replica("r2".to_string());
    let e2 = primary.topology_epoch();
    assert!(e1 > e0, "register must bump epoch ({e0} -> {e1})");
    assert!(e2 > e1, "second register must bump epoch ({e1} -> {e2})");

    let removed = primary.unregister_replica("r1");
    assert!(removed);
    let e3 = primary.topology_epoch();
    assert!(e3 > e2, "unregister must bump epoch ({e2} -> {e3})");

    let absent = primary.unregister_replica("ghost");
    assert!(!absent);
    assert_eq!(primary.topology_epoch(), e3);
}

#[test]
fn register_replica_is_idempotent_on_reconnect() {
    let primary = PrimaryReplication::new(None);

    primary.register_replica("r1".to_string());
    assert_eq!(primary.replica_count(), 1);
    let epoch_after_first = primary.topology_epoch();

    primary.note_replica_pull("r1", 42);
    primary.ack_replica_lsn("r1", 40, 40);
    let before = primary
        .replica_snapshots()
        .into_iter()
        .find(|r| r.id == "r1")
        .expect("r1 present");
    assert_eq!(before.last_sent_lsn, 42);
    assert_eq!(before.last_acked_lsn, 40);
    assert_eq!(before.last_durable_lsn, 40);

    let resume_lsn = primary.register_replica("r1".to_string());

    assert_eq!(primary.replica_count(), 1);
    assert_eq!(primary.topology_epoch(), epoch_after_first);
    let after = primary
        .replica_snapshots()
        .into_iter()
        .find(|r| r.id == "r1")
        .expect("r1 still present");
    assert_eq!(after.last_sent_lsn, 42);
    assert_eq!(after.last_acked_lsn, 40);
    assert_eq!(after.last_durable_lsn, 40);
    assert_eq!(resume_lsn, 40);
}

#[test]
fn replica_slot_persists_and_reconnect_resumes_from_restart_lsn() {
    let data_path = temp_data_path("replication_slots");
    let spool_path = LogicalWalSpool::path_for(&data_path);
    let slot_path = PrimaryReplication::slot_path_for(&data_path);
    let slot_catalog_path = PrimaryReplication::slot_catalog_path_for(&data_path);

    {
        let primary = PrimaryReplication::new(Some(&data_path));
        primary.register_replica("r1".to_string());
        primary.note_replica_pull("r1", 12);
        primary.ack_replica_lsn("r1", 10, 8);

        let slot = primary
            .slot_snapshots()
            .into_iter()
            .find(|slot| slot.replica_id == "r1")
            .expect("r1 slot present");
        assert_eq!(slot.restart_lsn, 8);
        assert_eq!(slot.confirmed_lsn(), 10);
    }

    let catalog = reddb_file::ReplicationSlotCatalog::read_from_path(&slot_catalog_path)
        .expect("binary slot catalog");
    let file_slot = catalog
        .slots
        .iter()
        .find(|slot| slot.replica_id == "r1")
        .expect("r1 binary slot");
    assert_eq!(file_slot.restart_lsn, 8);
    assert_eq!(file_slot.confirmed_write_lsn, 10);
    assert_eq!(file_slot.confirmed_flush_lsn, 8);
    assert_eq!(file_slot.confirmed_apply_lsn, 8);
    assert!(file_slot.active);

    let reopened = PrimaryReplication::new(Some(&data_path));
    let slot = reopened
        .slot_snapshots()
        .into_iter()
        .find(|slot| slot.replica_id == "r1")
        .expect("r1 slot loaded after reopen");
    assert_eq!(slot.restart_lsn, 8);
    assert_eq!(slot.confirmed_lsn(), 10);
    assert_eq!(reopened.register_replica("r1".to_string()), 8);

    let _ = fs::remove_file(spool_path);
    let _ = fs::remove_file(slot_path);
    let _ = fs::remove_dir_all(PrimaryReplication::primary_replica_root_for(&data_path));
}

#[test]
fn binary_replication_slot_catalog_can_bootstrap_without_legacy_json() {
    let data_path = temp_data_path("replication_slots_binary_only");
    let spool_path = LogicalWalSpool::path_for(&data_path);
    let slot_path = PrimaryReplication::slot_path_for(&data_path);

    {
        let primary = PrimaryReplication::new(Some(&data_path));
        primary.register_replica("r1".to_string());
        primary.ack_replica_lsn("r1", 17, 13);
    }
    fs::remove_file(&slot_path).expect("remove legacy json slot file");

    let reopened = PrimaryReplication::new(Some(&data_path));
    let slot = reopened
        .slot_snapshots()
        .into_iter()
        .find(|slot| slot.replica_id == "r1")
        .expect("r1 slot loaded from binary catalog");
    assert_eq!(slot.restart_lsn, 13);
    assert_eq!(slot.confirmed_lsn(), 17);
    assert_eq!(reopened.register_replica("r1".to_string()), 13);

    let _ = fs::remove_file(spool_path);
    let _ = fs::remove_dir_all(PrimaryReplication::primary_replica_root_for(&data_path));
}

#[test]
fn retention_floor_follows_slowest_slot_and_prunes_wal() {
    let primary = PrimaryReplication::new(None);
    primary.register_replica("fast".to_string());
    primary.register_replica("slow".to_string());

    for lsn in 1..=6 {
        primary.wal_buffer.append(lsn, vec![lsn as u8]);
    }

    primary.ack_replica_lsn("fast", 5, 5);
    primary.ack_replica_lsn("slow", 3, 2);

    assert_eq!(primary.retention_floor_lsn(), Some(2));
    assert_eq!(primary.prune_retained_wal_through(6).unwrap(), 2);
    let retained: Vec<_> = primary
        .wal_buffer
        .read_since(0, usize::MAX)
        .into_iter()
        .map(|(lsn, _)| lsn)
        .collect();
    assert_eq!(retained, vec![3, 4, 5, 6]);

    primary.ack_replica_lsn("slow", 6, 6);
    assert_eq!(primary.retention_floor_lsn(), Some(5));
    assert_eq!(primary.prune_retained_wal_through(6).unwrap(), 5);
    let retained: Vec<_> = primary
        .wal_buffer
        .read_since(0, usize::MAX)
        .into_iter()
        .map(|(lsn, _)| lsn)
        .collect();
    assert_eq!(retained, vec![6]);
}

#[test]
fn bootstrap_slot_pin_prevents_wal_removed_rebootstrap_after_prune() {
    let primary = PrimaryReplication::new(None);
    for lsn in 1..=5 {
        primary.wal_buffer.append(lsn, vec![lsn as u8]);
    }

    let slot_lsn = primary.register_replica("bootstrapping".to_string());
    assert_eq!(slot_lsn, 5);

    for lsn in 6..=8 {
        primary.wal_buffer.append(lsn, vec![lsn as u8]);
    }

    assert_eq!(primary.prune_retained_wal_through(8).unwrap(), 5);
    assert_eq!(
        primary.slot_rebootstrap_reason("bootstrapping", 0, primary.wal_buffer.oldest_lsn()),
        None
    );
}

#[test]
fn default_config_enables_finite_slot_retention_cap() {
    let config = crate::replication::ReplicationConfig::primary();

    assert!(config.slot_retention_max_lag_lsn > 0);
}

#[test]
fn retention_cap_invalidates_slow_slot_and_releases_wal_floor() {
    let primary = PrimaryReplication::new_with_config(
        None,
        &crate::replication::ReplicationConfig::primary().with_slot_retention_max_lag_lsn(3),
    );
    primary.register_replica("fast".to_string());
    primary.register_replica("slow".to_string());

    for lsn in 1..=6 {
        primary.wal_buffer.append(lsn, vec![lsn as u8]);
    }
    primary.ack_replica_lsn("fast", 6, 6);

    assert_eq!(primary.prune_retained_wal_through(6).unwrap(), 6);

    let slow = primary
        .slot_snapshots()
        .into_iter()
        .find(|slot| slot.replica_id == "slow")
        .expect("slow slot present");
    assert_eq!(
        slow.invalidation_reason,
        Some(ReplicationSlotInvalidationCause::Horizon)
    );

    let retained: Vec<_> = primary
        .wal_buffer
        .read_since(0, usize::MAX)
        .into_iter()
        .map(|(lsn, _)| lsn)
        .collect();
    assert!(retained.is_empty());
}

#[test]
fn invalidated_slot_only_accepts_its_durable_snapshot_proof_across_reopen() {
    use crate::storage::unified::UnifiedStore;

    let directory = tempfile::tempdir().expect("fixture");
    let path = directory.path().join("data.rdb");
    let config =
        crate::replication::ReplicationConfig::primary().with_slot_retention_max_lag_lsn(1);
    let replica_id = "replica-a";
    let snapshot_lsn = 2;
    let snapshot_token = "snapshot:replica-a:2:fixture:nonce";
    let replacement_token = "snapshot:replica-a:2:fixture:replacement";

    {
        let store = Arc::new(UnifiedStore::open(&path).expect("store"));
        let primary = PrimaryReplication::new_with_store(Some(&path), &config, Arc::clone(&store))
            .expect("primary");
        primary.register_replica(replica_id.into());
        primary.append_logical_record(1, vec![1]);
        primary.append_logical_record(snapshot_lsn, vec![2]);
        primary.enforce_retention_limits(0);
        assert_eq!(
            primary.slot_snapshots()[0].invalidation_reason,
            Some(ReplicationSlotInvalidationCause::Horizon)
        );
        assert!(primary
            .record_replica_rebootstrap_snapshot(
                replica_id,
                snapshot_token,
                reddb_file::TimelineId::initial(),
                snapshot_lsn,
                false,
            )
            .expect("record issued snapshot proof"));
        assert!(
            primary
                .accept_replica_rebootstrap_snapshot(
                    replica_id,
                    Some("snapshot:replica-a:2:fixture:forged"),
                    snapshot_lsn,
                )
                .is_err(),
            "a forged proof must not repair an invalidated slot"
        );
        assert!(primary.slot_snapshots()[0].invalidation_reason.is_some());
    }

    {
        let store = Arc::new(UnifiedStore::open(&path).expect("reopen store"));
        let primary = PrimaryReplication::new_with_store(Some(&path), &config, Arc::clone(&store))
            .expect("reopen primary");
        let invalidated = primary
            .slot_snapshots()
            .into_iter()
            .find(|slot| slot.replica_id == replica_id)
            .expect("invalidated slot after reopen");
        assert_eq!(
            invalidated.invalidation_reason,
            Some(ReplicationSlotInvalidationCause::Horizon),
            "failed proof must not become a valid cursor after reopen"
        );
        crate::replication::metadata::write(
            &store,
            &replica_rebootstrap_proof_key(replica_id),
            &[],
        )
        .expect("simulate crash after proof consumption");
        assert!(
            !primary
                .accept_replica_rebootstrap_snapshot(
                    replica_id,
                    Some(snapshot_token),
                    snapshot_lsn,
                )
                .expect("missing proof requests a fresh snapshot"),
            "a consumed proof must not repair the slot"
        );
        assert!(primary.slot_snapshots()[0].invalidation_reason.is_some());
        assert!(primary
            .record_replica_rebootstrap_snapshot(
                replica_id,
                replacement_token,
                reddb_file::TimelineId::initial(),
                snapshot_lsn,
                false,
            )
            .expect("record replacement snapshot proof"));
        assert!(primary
            .accept_replica_rebootstrap_snapshot(replica_id, Some(replacement_token), snapshot_lsn,)
            .expect("accept installed snapshot proof"));
    }

    let store = Arc::new(UnifiedStore::open(&path).expect("verify repaired store"));
    let primary = PrimaryReplication::new_with_store(Some(&path), &config, store)
        .expect("verify repaired primary");
    let repaired = primary
        .slot_snapshots()
        .into_iter()
        .find(|slot| slot.replica_id == replica_id)
        .expect("repaired slot after reopen");
    assert_eq!(repaired.invalidation_reason, None);
    assert!(repaired.active);
    assert_eq!(repaired.restart_lsn, snapshot_lsn);
    assert_eq!(repaired.confirmed_write_lsn, snapshot_lsn);
    assert_eq!(repaired.confirmed_flush_lsn, snapshot_lsn);
    assert_eq!(repaired.confirmed_apply_lsn, snapshot_lsn);
}

#[test]
fn slot_invalidation_cause_codes_cover_wal_removed_horizon_and_idle_timeout() {
    let wal_removed = PrimaryReplication::new_with_config(
        None,
        &crate::replication::ReplicationConfig::primary()
            .with_slot_retention_max_lag_lsn(3)
            .with_slot_idle_timeout_ms(10),
    );
    wal_removed.register_replica("wal".to_string());
    assert_eq!(
        wal_removed.slot_rebootstrap_reason("wal", 0, Some(2)),
        Some(ReplicationSlotInvalidationCause::WalRemoved)
    );

    let horizon = PrimaryReplication::new_with_config(
        None,
        &crate::replication::ReplicationConfig::primary().with_slot_retention_max_lag_lsn(3),
    );
    horizon.register_replica("horizon".to_string());
    for lsn in 1..=4 {
        horizon.wal_buffer.append(lsn, vec![lsn as u8]);
    }
    horizon.enforce_retention_limits(0);
    assert_eq!(
        horizon
            .slot_snapshots()
            .into_iter()
            .find(|slot| slot.replica_id == "horizon")
            .and_then(|slot| slot.invalidation_reason),
        Some(ReplicationSlotInvalidationCause::Horizon)
    );

    let idle = PrimaryReplication::new_with_config(
        None,
        &crate::replication::ReplicationConfig::primary().with_slot_idle_timeout_ms(10),
    );
    idle.register_replica("idle".to_string());
    idle.touch_slot("idle", 1);
    idle.enforce_retention_limits(12);
    assert_eq!(
        idle.slot_snapshots()
            .into_iter()
            .find(|slot| slot.replica_id == "idle")
            .and_then(|slot| slot.invalidation_reason),
        Some(ReplicationSlotInvalidationCause::IdleTimeout)
    );
}

#[test]
fn wal_buffer_fan_out_shares_refcounted_payload() {
    let buffer = WalBuffer::new(8);
    buffer.append(1, vec![0xDE, 0xAD, 0xBE, 0xEF]);

    let replica_a = buffer.read_since_shared(0, usize::MAX);
    let replica_b = buffer.read_since_shared(0, usize::MAX);
    assert_eq!(replica_a.len(), 1);
    assert_eq!(replica_b.len(), 1);

    assert!(Arc::ptr_eq(&replica_a[0].1, &replica_b[0].1));
    assert_eq!(&*replica_a[0].1, &[0xDE, 0xAD, 0xBE, 0xEF]);
    assert!(Arc::strong_count(&replica_a[0].1) >= 3);

    let owned = buffer.read_since(0, usize::MAX);
    assert_eq!(owned, vec![(1u64, vec![0xDE, 0xAD, 0xBE, 0xEF])]);
}

#[test]
fn spool_seek_index_resume_is_sublinear() {
    let data_path = temp_data_path("seek_index");
    let spool_path = LogicalWalSpool::path_for(&data_path);
    let spool = LogicalWalSpool::open(&data_path).expect("open spool");

    for lsn in 1..=200u64 {
        spool
            .append_with_term_and_timestamp(1, lsn, lsn, &[(lsn % 251) as u8, 0xAB])
            .expect("append");
    }

    assert_eq!(spool.read_since(0, usize::MAX).expect("full").len(), 200);
    assert_eq!(spool.seek_floor_offset(0), 0);

    let resumed = spool.read_since(130, usize::MAX).expect("resume");
    assert_eq!(resumed.first().map(|(lsn, _)| *lsn), Some(131));
    assert_eq!(resumed.last().map(|(lsn, _)| *lsn), Some(200));
    assert_eq!(resumed.len(), 70);
    assert!(spool.seek_floor_offset(130) > 0);

    drop(spool);
    let reopened = LogicalWalSpool::open(&data_path).expect("reopen spool");
    assert!(reopened.seek_floor_offset(130) > 0);
    assert_eq!(
        reopened
            .read_since(130, usize::MAX)
            .expect("resume reopen")
            .len(),
        70
    );

    let _ = fs::remove_file(spool_path);
}

#[test]
fn plan_replica_resume_partial_within_window_full_past_cap() {
    let within = PrimaryReplication::new(None);
    within.register_replica("blip".to_string());
    for lsn in 1..=5 {
        within.wal_buffer.append(lsn, vec![lsn as u8]);
    }
    let before = within.partial_resync_count();
    match within.plan_replica_resume("blip", 2, within.wal_buffer.oldest_lsn()) {
        ResumeMode::PartialResync { resume_lsn } => assert_eq!(resume_lsn, 2),
        other => panic!("brief blip must resume via partial resync, got {other:?}"),
    }
    assert_eq!(within.partial_resync_count(), before + 1);
    assert_eq!(within.full_resync_count(), 0);

    let past_cap = PrimaryReplication::new_with_config(
        None,
        &crate::replication::ReplicationConfig::primary().with_slot_retention_max_lag_lsn(3),
    );
    past_cap.register_replica("slow".to_string());
    for lsn in 1..=6 {
        past_cap.wal_buffer.append(lsn, vec![lsn as u8]);
    }
    past_cap.enforce_retention_limits(0);
    let before_full = past_cap.partial_resync_count();
    let before_full_count = past_cap.full_resync_count();
    match past_cap.plan_replica_resume("slow", 0, past_cap.wal_buffer.oldest_lsn()) {
        ResumeMode::FullRebootstrap { cause } => {
            assert_eq!(cause, ReplicationSlotInvalidationCause::Horizon)
        }
        other => panic!("slot past the cap must re-bootstrap, got {other:?}"),
    }
    assert_eq!(past_cap.partial_resync_count(), before_full);
    assert_eq!(past_cap.full_resync_count(), before_full_count + 1);
}

#[test]
fn ensure_replica_registered_self_registers_then_is_a_noop() {
    let primary = PrimaryReplication::new(None);
    for lsn in 1..=5 {
        primary.wal_buffer.append(lsn, vec![lsn as u8]);
    }

    assert!(primary.ensure_replica_registered("r1", 0));
    assert_eq!(primary.replica_count(), 1);
    assert_eq!(primary.slot_snapshots()[0].restart_lsn, 0);
    let epoch_after_register = primary.topology_epoch();

    primary.note_replica_pull("r1", 7);
    assert_eq!(
        primary
            .replica_snapshots()
            .into_iter()
            .find(|r| r.id == "r1")
            .map(|r| r.last_sent_lsn),
        Some(7)
    );

    assert!(!primary.ensure_replica_registered("r1", 0));
    assert_eq!(primary.replica_count(), 1);
    assert_eq!(primary.topology_epoch(), epoch_after_register);
    assert_eq!(
        primary
            .replica_snapshots()
            .into_iter()
            .find(|r| r.id == "r1")
            .map(|r| r.last_sent_lsn),
        Some(7)
    );
}

#[test]
fn replication_progress_uses_sent_applied_and_durable_registry_lsns() {
    let now = crate::utils::now_unix_millis() as u128;
    let replicas = vec![
        ReplicaState {
            id: "fast".to_string(),
            last_acked_lsn: 90,
            last_sent_lsn: 120,
            last_durable_lsn: 80,
            apply_error_count: 0,
            divergence_count: 0,
            connected_at_unix_ms: now,
            last_seen_at_unix_ms: now,
            region: None,
            rebootstrapping: false,
        },
        ReplicaState {
            id: "slow".to_string(),
            last_acked_lsn: 70,
            last_sent_lsn: 100,
            last_durable_lsn: 60,
            apply_error_count: 0,
            divergence_count: 0,
            connected_at_unix_ms: now,
            last_seen_at_unix_ms: now,
            region: None,
            rebootstrapping: false,
        },
    ];

    let progress = ReplicationProgress::from_replicas(&replicas).expect("registered replicas");

    assert_eq!(progress.lag_lsn, 50);
    assert_eq!(progress.safe_replay_lsn, 60);
}

#[test]
fn wal_buffer_bounded_eviction_binary_search_and_ram_coverage() {
    let buffer = WalBuffer::new(4);
    for lsn in 1..=6u64 {
        buffer.append_bounded(lsn, vec![lsn as u8; 16]);
    }
    assert_eq!(buffer.len(), 4, "bounded ring must cap RAM at max_size");
    assert_eq!(buffer.oldest_lsn(), Some(3));
    assert_eq!(buffer.current_lsn(), 6);

    // Caught-up replica (since_lsn = 2 -> next is 3 == oldest) is covered in RAM.
    let covered = buffer
        .read_since_shared_bounded_if_covered(2, 10, usize::MAX)
        .expect("since_lsn=2 must be covered when oldest=3");
    let lsns: Vec<u64> = covered.iter().map(|(lsn, _)| *lsn).collect();
    assert_eq!(lsns, vec![3, 4, 5, 6]);

    // Mid-ring binary search lookup returns exact suffix.
    let mid = buffer
        .read_since_shared_bounded_if_covered(4, 10, usize::MAX)
        .expect("since_lsn=4 must be covered");
    let mid_lsns: Vec<u64> = mid.iter().map(|(lsn, _)| *lsn).collect();
    assert_eq!(mid_lsns, vec![5, 6]);

    // Lagging replica (since_lsn = 1 -> needs LSN 2, evicted) must return None to trigger spool fallback.
    assert!(
        buffer
            .read_since_shared_bounded_if_covered(1, 10, usize::MAX)
            .is_none(),
        "evicted prefix must fall back to durable spool"
    );
}

#[test]
fn logical_wal_spool_append_batch_is_idempotent_and_windows_safe_on_prune() {
    let data_path = temp_data_path("spool_append_batch");
    let spool_path = LogicalWalSpool::path_for(&data_path);
    let spool = LogicalWalSpool::open(&data_path).expect("open spool");

    let owned: Vec<(u64, Vec<u8>)> = (1..=32u64)
        .map(|lsn| (lsn, vec![(lsn % 251) as u8; 24]))
        .collect();
    let refs: Vec<(u64, &[u8])> = owned.iter().map(|(l, b)| (*l, b.as_slice())).collect();
    spool.append_batch(&refs).expect("append batch 1..=32");
    // Re-appending an overlapping batch must skip LSNs <= current_lsn cleanly.
    spool
        .append_batch(&refs[..16])
        .expect("idempotent overlapping batch");
    assert_eq!(spool.current_lsn(), 32);
    assert_eq!(spool.read_since(0, usize::MAX).expect("read").len(), 32);

    // Pruning while the spool holds a cached writer handle must close it and succeed cleanly.
    spool.prune_through(20).expect("prune through 20");
    assert_eq!(spool.oldest_lsn().expect("oldest"), Some(21));
    let remaining = spool.read_since(0, usize::MAX).expect("read after prune");
    assert_eq!(remaining.len(), 12);
    assert_eq!(remaining[0].0, 21);

    // Further appends after prune re-open the writer cleanly.
    spool
        .append_batch(&[(33, b"after-prune".as_slice())])
        .expect("append after prune");
    assert_eq!(spool.current_lsn(), 33);
    drop(spool);

    let reopened = LogicalWalSpool::open(&data_path).expect("reopen spool");
    assert_eq!(reopened.current_lsn(), 33);
    assert_eq!(reopened.oldest_lsn().expect("reopened oldest"), Some(21));
    let _ = fs::remove_file(spool_path);
}

#[test]
fn a_part_of_a_record_is_removed_before_the_next_append() {
    type Append = fn(&LogicalWalSpool) -> io::Result<()>;
    let appends: [(&str, Append); 3] = [
        ("one", |spool| {
            spool.append_batch_buffered(&[(2, b"two".as_slice())])
        }),
        ("several", |spool| {
            spool.append_batch_buffered(&[(2, b"two".as_slice()), (3, b"three".as_slice())])
        }),
        ("synced", |spool| spool.append(2, b"two")),
    ];
    let record = reddb_file::encode_logical_wal_v3(1, None, 2, 0, b"two").expect("record");
    for (name, append) in appends {
        // The part can also be shorter than the first field of a record.
        for part in [2, 20, record.len() - 1] {
            let data_path = temp_data_path(&format!("spool_part_{name}_{part}"));
            let spool_path = LogicalWalSpool::path_for(&data_path);
            let spool = LogicalWalSpool::open(&data_path).expect("open spool");
            spool.append(1, b"first").expect("first record");
            // The part that arrived, and a handle that makes the write fail.
            OpenOptions::new()
                .append(true)
                .open(&spool_path)
                .and_then(|mut file| file.write_all(&record[..part]))
                .expect("part of a record");
            spool.state.lock().expect("state").writer =
                Some(File::open(&spool_path).expect("read-only handle"));
            append(&spool).expect_err("the write fails");
            assert_eq!(spool.current_lsn(), 1);

            append(&spool).expect("the same records again");
            spool.append(9, b"last").expect("a later record");
            let written = spool.read_since(0, usize::MAX).expect("read");
            assert_eq!(
                written.last().map(|(lsn, _)| *lsn),
                Some(9),
                "{name} {part}"
            );
            drop(spool);
            let reopened = LogicalWalSpool::open(&data_path).expect("reopen");
            assert_eq!(
                reopened.read_since(0, usize::MAX).expect("read again"),
                written,
                "{name} {part}"
            );
            let _ = fs::remove_file(spool_path);
        }
    }
}

#[test]
fn a_failed_append_does_not_forget_the_sync_of_earlier_records() {
    type Append = fn(&LogicalWalSpool) -> io::Result<()>;
    let appends: [Append; 3] = [
        |spool| spool.append_batch_buffered(&[(2, b"two".as_slice())]),
        |spool| spool.append_batch_buffered(&[(2, b"two".as_slice()), (3, b"three".as_slice())]),
        |spool| spool.append(2, b"two"),
    ];
    for (index, append) in appends.into_iter().enumerate() {
        let data_path = temp_data_path(&format!("spool_unsynced_{index}"));
        let spool_path = LogicalWalSpool::path_for(&data_path);
        let spool = LogicalWalSpool::open(&data_path).expect("open spool");
        spool
            .append_batch_buffered(&[(1, b"first".as_slice())])
            .expect("a record without a sync");
        spool.state.lock().expect("state").writer =
            Some(File::open(&spool_path).expect("read-only handle"));
        append(&spool).expect_err("the write fails");
        assert!(spool.state.lock().expect("state").dirty, "{index}");

        spool.sync_data().expect("sync with a new handle");
        assert!(!spool.state.lock().expect("state").dirty, "{index}");
        assert_eq!(spool.read_since(0, usize::MAX).expect("read").len(), 1);
        drop(spool);
        let _ = fs::remove_file(spool_path);
    }
}

#[test]
fn rpc_ack_wakes_commit_waiter_immediately_and_flushes_dirty_slots() {
    let data_path = temp_data_path("rpc_ack_dirty_slots");
    let primary = PrimaryReplication::new(Some(&data_path));
    primary.register_replica("r1".to_string());
    primary.note_replica_pull("r1", 5);

    primary.ack_replica_lsn_from_rpc("r1", 5, 5, 0, 0);
    assert_eq!(primary.commit_waiter.commit_watermark(1), 5);
    assert!(
        primary.has_dirty_slots(),
        "small RPC ACK step should stay amortized in memory until flush/stride"
    );

    primary.flush_dirty_slots();
    assert!(!primary.has_dirty_slots());
    let catalog = reddb_file::ReplicationSlotCatalog::read_from_path(
        PrimaryReplication::slot_catalog_path_for(&data_path),
    )
    .expect("read flushed slot catalog");
    let slot = catalog
        .slots
        .iter()
        .find(|slot| slot.replica_id == "r1")
        .expect("r1 slot");
    assert_eq!(slot.restart_lsn, 5);
    let _ = fs::remove_dir_all(PrimaryReplication::primary_replica_root_for(&data_path));
    let _ = fs::remove_file(PrimaryReplication::slot_path_for(&data_path));
    let _ = fs::remove_file(LogicalWalSpool::path_for(&data_path));
}

#[test]
fn automatic_spool_pruning_respects_replica_slot_and_fork_floors() {
    let data_path = temp_data_path("auto_spool_prune");
    let primary = PrimaryReplication::new(Some(&data_path));
    primary.set_cleanup_min_bytes_for_test(0);
    primary.register_replica("r1".to_string());
    let mut records: Vec<(u64, Vec<u8>)> = (1..=3_500u64)
        .map(|lsn| (lsn, vec![(lsn % 251) as u8; 8]))
        .collect();
    primary
        .try_append_logical_records(&mut records)
        .expect("append 3500 records");
    primary.ack_replica_lsn("r1", 3_500, 3_500);

    // Fork pinned at LSN 1500 must cap pruning: 476 records could go, 3,024 would be written again.
    let blocked_by_fork = primary
        .maybe_prune_logical_wal_spool(&[1_500])
        .expect("prune check with fork");
    assert_eq!(blocked_by_fork, None);

    // Without the fork pin, floor=3500 -> prunes through 3500-1024=2476.
    let pruned = primary
        .maybe_prune_logical_wal_spool(&[])
        .expect("prune check without fork");
    assert_eq!(pruned, Some(2_476));
    assert_eq!(
        primary
            .logical_wal_spool
            .as_ref()
            .unwrap()
            .oldest_lsn()
            .expect("oldest after auto prune"),
        Some(2_477)
    );
    let _ = fs::remove_dir_all(PrimaryReplication::primary_replica_root_for(&data_path));
    let _ = fs::remove_file(PrimaryReplication::slot_path_for(&data_path));
    let _ = fs::remove_file(LogicalWalSpool::path_for(&data_path));
}

/// Writes one short record for each number, 512 with one call.
fn append_short_records(primary: &PrimaryReplication, lsns: std::ops::RangeInclusive<u64>) {
    let (mut first, last) = (*lsns.start(), *lsns.end());
    while first <= last {
        let end = last.min(first + 511);
        let mut records: Vec<_> = (first..=end).map(|lsn| (lsn, vec![7; 300])).collect();
        primary
            .try_append_logical_records(&mut records)
            .expect("append");
        first = end + 1;
    }
}

/// A replica comes back and confirms, and the log is long. Writers go on while
/// the half that another confirmation has to wait for is copied (B-1097).
#[test]
fn writers_do_not_wait_for_the_cleanup_of_a_long_log() {
    use crate::storage::unified::UnifiedStore;
    use std::time::{Duration, Instant};

    let directory = tempfile::tempdir().expect("folder");
    let path = directory.path().join("data.rdb");
    let config = crate::replication::ReplicationConfig::primary();
    let store = Arc::new(UnifiedStore::open(&path).expect("store"));
    let open = || {
        PrimaryReplication::new_with_store(Some(&path), &config, Arc::clone(&store))
            .expect("primary")
    };
    let mut last = 200_000;
    let removable = 110_000 - 1_024;

    let primary = open();
    primary.set_cleanup_min_bytes_for_test(0);
    primary.register_replica("back".to_string());
    append_short_records(&primary, 1..=last);
    primary.ack_replica_lsn("back", 110_000, 110_000);
    let (mut longest, mut written) = (Duration::ZERO, 0);
    let took = std::thread::scope(|scope| {
        let running = scope.spawn(|| {
            let started = Instant::now();
            let removed = primary.maybe_prune_logical_wal_spool(&[]).expect("cleanup");
            assert_eq!(removed, Some(removable));
            started.elapsed()
        });
        while !running.is_finished() {
            let started = Instant::now();
            drop(store.vault_publication_lock.lock());
            assert_eq!(primary.current_logical_lsn(), last);
            last += 1;
            append_short_records(&primary, last..=last);
            longest = longest.max(started.elapsed());
            written += 1;
            std::thread::sleep(Duration::from_micros(200));
        }
        running.join().expect("cleanup")
    });
    println!("longest wait {longest:?}, cleanup {took:?}, {written} records meanwhile");
    drop(primary);

    let primary = open();
    let spool = primary.logical_wal_spool.as_ref().expect("log file");
    let kept = spool.read_since(0, usize::MAX).expect("records");
    assert!(kept
        .into_iter()
        .map(|(lsn, _)| lsn)
        .eq(removable + 1..=last));
    // Several hundred on any machine, and one or two if writers had to wait.
    // The longest wait depends on the disk, so it is only printed.
    assert!(written >= 50, "{written} records in {took:?}");
}

thread_local! {
    /// Runs in the cleanups of this thread as often as the number says, each
    /// time after a copy and before the cleanup takes its locks.
    static KEPT_RECORDS_COPIED: std::cell::Cell<Option<(u32, fn(&PrimaryReplication))>> =
        const { std::cell::Cell::new(None) };
}

pub(super) fn kept_records_copied(primary: &PrimaryReplication) {
    if let Some((times, run)) = KEPT_RECORDS_COPIED.take() {
        run(primary);
        KEPT_RECORDS_COPIED.set((times > 1).then_some((times - 1, run)));
    }
}

/// While a cleanup copies, a replica claims a position whose records aren't in
/// the copy. This cleanup removes nothing then, and the next one works.
#[test]
fn a_cleanup_gives_up_when_a_replica_needs_more_than_was_copied() {
    let data_path = temp_data_path("cleanup_older_claim");
    let config = crate::replication::ReplicationConfig::primary();
    let primary = PrimaryReplication::new_with_config(Some(&data_path), &config);
    primary.set_cleanup_min_bytes_for_test(0);
    let spool = primary.logical_wal_spool.as_ref().expect("log file");
    let kept = || -> Vec<u64> {
        let records = spool.read_since(0, usize::MAX).expect("records");
        records.into_iter().map(|(lsn, _)| lsn).collect()
    };
    primary.register_replica("fast".to_string());
    append_short_records(&primary, 1..=9_000);
    primary.ack_replica_lsn("fast", 9_000, 9_000);

    KEPT_RECORDS_COPIED.set(Some((1, |primary| {
        append_short_records(primary, 9_001..=9_100);
        assert!(primary.ensure_replica_registered("older", 3_000));
    })));
    let removed = primary.maybe_prune_logical_wal_spool(&[]).expect("cleanup");
    assert_eq!(removed, None);
    assert!(kept().into_iter().eq(1..=9_100));

    // A second cleanup beside a running one does nothing, and it doesn't wait.
    primary.ack_replica_lsn("older", 9_100, 9_100);
    primary.ack_replica_lsn("fast", 9_100, 9_100);
    KEPT_RECORDS_COPIED.set(Some((1, |primary| {
        let second = primary.prune_retained_wal_through(5_000);
        assert_eq!(second.expect("second cleanup"), 0);
    })));
    let removed = primary.maybe_prune_logical_wal_spool(&[]).expect("cleanup");
    assert_eq!(removed, Some(9_100 - 1_024));
    assert!(kept().into_iter().eq(9_100 - 1_024 + 1..=9_100));

    let _ = fs::remove_dir_all(PrimaryReplication::primary_replica_root_for(&data_path));
    let _ = fs::remove_file(PrimaryReplication::slot_path_for(&data_path));
    let _ = fs::remove_file(LogicalWalSpool::path_for(&data_path));
}

/// A small log stays as it is: a cleanup costs syncs and a stop of the writers.
#[test]
fn a_cleanup_waits_until_it_removes_enough() {
    let data_path = temp_data_path("cleanup_enough");
    let config = crate::replication::ReplicationConfig::primary();
    let primary = PrimaryReplication::new_with_config(Some(&data_path), &config);
    let spool = primary.logical_wal_spool.as_ref().expect("log file");
    primary.register_replica("fast".to_string());
    let clean_up_at = |lsn: u64| {
        append_short_records(&primary, primary.current_logical_lsn() + 1..=lsn);
        primary.ack_replica_lsn("fast", lsn, lsn);
        // The log segments have their own turn; that one is not looked at here.
        let due = primary.begin_due_log_cleanup(lsn)?;
        due.spool
            .then(|| primary.maybe_prune_logical_wal_spool(&[]).expect("cleanup"))
    };
    assert_eq!(clean_up_at(20_000), Some(None), "64 MB are not reached");
    primary.set_cleanup_min_bytes_for_test(6_000_000);
    assert_eq!(clean_up_at(20_100), None, "looked a moment ago");
    // A record takes more than 300 bytes.
    assert_eq!(clean_up_at(24_000), Some(Some(24_000 - 1_024)));
    let (mut number, mut at) = (0, 24_000);
    while at < 124_000 {
        at += 500;
        number += u32::from(clean_up_at(at).flatten().is_some());
    }
    assert!((2..=6).contains(&number), "{number} cleanups for 34 MB");
    assert!(spool.split_at(u64::MAX).0 < 8_000_000);

    let _ = fs::remove_dir_all(PrimaryReplication::primary_replica_root_for(&data_path));
    let _ = fs::remove_file(PrimaryReplication::slot_path_for(&data_path));
    let _ = fs::remove_file(LogicalWalSpool::path_for(&data_path));
}

/// A backup has archived everything, but a replica is far behind. The cleanup
/// would write nearly the whole log again to remove a few records.
#[test]
fn a_cleanup_after_a_backup_waits_until_it_is_worth_it() {
    let data_path = temp_data_path("cleanup_archived");
    let config = crate::replication::ReplicationConfig::primary();
    let primary = PrimaryReplication::new_with_config(Some(&data_path), &config);
    primary.register_replica("late".to_string());
    append_short_records(&primary, 1..=20_000);
    primary.ack_replica_lsn("late", 5_000, 5_000);
    let archive = || primary.prune_archived_wal_through(20_000).expect("cleanup");
    primary.set_cleanup_min_bytes_for_test(0);
    assert_eq!(archive(), 0, "5,000 records could go, 15,000 stay");
    primary.ack_replica_lsn("late", 15_000, 15_000);
    primary.set_cleanup_min_bytes_for_test(CLEANUP_MIN_BYTES);
    assert_eq!(archive(), 0, "64 MB are not reached");
    primary.set_cleanup_min_bytes_for_test(0);
    assert_eq!(archive(), 15_000);
    let spool = primary.logical_wal_spool.as_ref().expect("log file");
    assert_eq!(spool.oldest_lsn().expect("oldest record"), Some(15_001));

    let _ = fs::remove_dir_all(PrimaryReplication::primary_replica_root_for(&data_path));
    let _ = fs::remove_file(PrimaryReplication::slot_path_for(&data_path));
    let _ = fs::remove_file(LogicalWalSpool::path_for(&data_path));
}

/// Two backups run at once. The end of one doesn't release what the other needs.
#[test]
fn each_backup_holds_the_log_for_itself() {
    let primary = PrimaryReplication::new(None);
    let first = primary.hold_log_for_backup(100);
    let second = primary.hold_log_for_backup(200);
    let same = primary.hold_log_for_backup(200);
    assert_eq!(primary.retention_floor_lsn(), Some(100));
    drop(first);
    drop(same);
    assert_eq!(primary.retention_floor_lsn(), Some(200));
    drop(second);
    assert_eq!(primary.retention_floor_lsn(), None);
}

/// Too much to copy while writers wait was written meanwhile. The cleanup goes
/// on with what it has. If that happens every time, it gives up, and the next
/// one waits until the log is twice as long.
#[test]
fn a_cleanup_goes_on_when_the_writers_are_faster() {
    let data_path = temp_data_path("cleanup_fast_writers");
    let config = crate::replication::ReplicationConfig::primary();
    let primary = PrimaryReplication::new_with_config(Some(&data_path), &config);
    primary.set_cleanup_min_bytes_for_test(0);
    let spool = primary.logical_wal_spool.as_ref().expect("log file");
    primary.register_replica("fast".to_string());
    append_short_records(&primary, 1..=20_000);
    primary.ack_replica_lsn("fast", 20_000, 20_000);
    let write = |primary: &PrimaryReplication| {
        let last = primary.current_logical_lsn();
        append_short_records(primary, last + 1..=last + 15_000)
    };
    let kept = || {
        let records = spool.read_since(0, usize::MAX).expect("records");
        records.into_iter().map(|(lsn, _)| lsn)
    };

    KEPT_RECORDS_COPIED.set(Some((CLEANUP_TRIES - 1, write)));
    let removed = primary.maybe_prune_logical_wal_spool(&[]).expect("cleanup");
    assert_eq!(removed, Some(20_000 - 1_024), "the last try works");
    let last = 20_000 + 15_000 * u64::from(CLEANUP_TRIES - 1);
    assert!(kept().eq(20_000 - 1_024 + 1..=last));

    primary.ack_replica_lsn("fast", last, last);
    KEPT_RECORDS_COPIED.set(Some((CLEANUP_TRIES, write)));
    let removed = primary.maybe_prune_logical_wal_spool(&[]).expect("cleanup");
    let longer = last + 15_000 * u64::from(CLEANUP_TRIES);
    assert_eq!(removed, None);
    assert!(kept().eq(20_000 - 1_024 + 1..=longer));
    assert!(KEPT_RECORDS_COPIED.take().is_none());

    let next = 2 * last;
    append_short_records(&primary, longer + 1..=next);
    primary.ack_replica_lsn("fast", next - 30_000, next - 30_000);
    assert!(!primary.spool_prune_candidate(), "too early");
    primary.ack_replica_lsn("fast", next, next);
    assert!(primary.spool_prune_candidate());
    let removed = primary.maybe_prune_logical_wal_spool(&[]).expect("cleanup");
    assert_eq!(removed, Some(next - 1_024));
    assert!(kept().eq(next - 1_024 + 1..=next));

    let _ = fs::remove_dir_all(PrimaryReplication::primary_replica_root_for(&data_path));
    let _ = fs::remove_file(PrimaryReplication::slot_path_for(&data_path));
    let _ = fs::remove_file(LogicalWalSpool::path_for(&data_path));
}

/// B-611: replica `late` catches up. `late` may never lose its place for being
/// behind, and a cleanup must not write more than it removes.
#[test]
fn a_cleanup_waits_for_a_late_replica_and_keeps_its_place() {
    let data_path = temp_data_path("cleanup_late_replica");
    let config = crate::replication::ReplicationConfig::primary()
        .with_slot_retention_max_lag_lsn(1_000)
        .with_slot_idle_timeout_ms(0);
    let primary = PrimaryReplication::new_with_config(Some(&data_path), &config);
    primary.set_cleanup_min_bytes_for_test(0);
    primary.register_replica("fast".to_string());
    primary.register_replica("late".to_string());
    let mut records: Vec<_> = (1..=9_000u64).map(|lsn| (lsn, vec![7; 8])).collect();
    primary
        .try_append_logical_records(&mut records)
        .expect("append");
    primary.ack_replica_lsn("fast", 9_000, 9_000);

    // 2,976 records could go, but 6,024 would have to be written again.
    primary.ack_replica_lsn("late", 4_000, 4_000);
    let pruned = primary.maybe_prune_logical_wal_spool(&[]).expect("cleanup");
    assert_eq!(pruned, None);

    primary.ack_replica_lsn("late", 6_000, 6_000);
    assert!(primary.begin_due_log_cleanup(9_000).is_none(), "too early");
    primary.ack_replica_lsn("late", 6_100, 6_100);
    let due = primary.begin_due_log_cleanup(9_000).expect("a cleanup");
    assert!(due.spool && !due.segments);
    let segment_bytes = primary.wal_segment_bytes().expect("segments");
    assert!(
        primary.begin_due_log_cleanup(2 * segment_bytes).is_none(),
        "one cleanup at a time"
    );
    let pruned = primary.maybe_prune_logical_wal_spool(&[]).expect("cleanup");
    assert_eq!(pruned, Some(5_076));
    drop(due);
    let slots = primary.slot_snapshots();
    assert!(slots.iter().all(|slot| slot.invalidation_reason.is_none()));
    let spool = primary.logical_wal_spool.as_ref().expect("spool");
    assert_eq!(spool.oldest_lsn().expect("oldest"), Some(5_077));

    // The turned down cleanup did not mark its segments as done.
    let due = primary.begin_due_log_cleanup(2 * segment_bytes);
    assert!(due.expect("a cleanup").segments);

    let _ = fs::remove_dir_all(PrimaryReplication::primary_replica_root_for(&data_path));
    let _ = fs::remove_file(PrimaryReplication::slot_path_for(&data_path));
    let _ = fs::remove_file(LogicalWalSpool::path_for(&data_path));
}

/// B-611: replica `lost` must be rebuilt. While it gets its snapshot, the
/// primary keeps everything that follows the snapshot, also after a restart.
#[test]
fn a_cleanup_keeps_what_follows_the_snapshot_of_a_rebuilt_replica() {
    use crate::storage::unified::UnifiedStore;

    let directory = tempfile::tempdir().expect("folder");
    let path = directory.path().join("data.rdb");
    let config = crate::replication::ReplicationConfig::primary()
        .with_slot_retention_max_lag_lsn(1_000)
        .with_slot_idle_timeout_ms(0);
    let open = || {
        let store = Arc::new(UnifiedStore::open(&path).expect("store"));
        PrimaryReplication::new_with_store(Some(&path), &config, store).expect("primary")
    };
    let append = |primary: &PrimaryReplication, lsns: std::ops::RangeInclusive<u64>| {
        let mut records: Vec<_> = lsns.map(|lsn| (lsn, vec![7; 8])).collect();
        primary
            .try_append_logical_records(&mut records)
            .expect("append");
    };
    let token = "snapshot:lost:6000:fixture:nonce";
    {
        let primary = open();
        primary.register_replica("fast".to_string());
        primary.register_replica("lost".to_string());
        append(&primary, 1..=6_000);
        primary.ack_replica_lsn("fast", 6_000, 6_000);
        let lost = primary.enforce_retention_limits(0);
        assert_eq!(lost.len(), 1, "only `lost` is behind");
        assert!(primary
            .record_replica_rebootstrap_snapshot(
                "lost",
                token,
                reddb_file::TimelineId::initial(),
                6_000,
                false,
            )
            .expect("snapshot"));

        append(&primary, 6_001..=9_000);
        primary.ack_replica_lsn("fast", 9_000, 9_000);
        primary.set_cleanup_min_bytes_for_test(0);
        let pruned = primary.maybe_prune_logical_wal_spool(&[]).expect("cleanup");
        assert_eq!(pruned, Some(6_000 - 1_024));
    }
    let primary = open();
    assert_eq!(primary.retention_floor_lsn(), Some(6_000));
    assert!(primary
        .accept_replica_rebootstrap_snapshot("lost", Some(token), 6_000)
        .expect("the replica is back"));
    let spool = primary.logical_wal_spool.as_ref().expect("spool");
    let oldest = spool.oldest_lsn().expect("oldest record");
    assert_eq!(primary.slot_rebootstrap_reason("lost", 6_000, oldest), None);
    assert_eq!(primary.retention_floor_lsn(), Some(6_000));
    assert!(primary.rebuild_pins.lock().is_empty());
}

fn b554_send(primary: &PrimaryReplication, lsns: &[u64]) -> io::Result<()> {
    let mut records: Vec<_> = lsns.iter().map(|&lsn| (lsn, vec![lsn as u8])).collect();
    primary.try_append_logical_records_outbox_backed(&mut records)
}

fn b554_assert_both_files(primary: &PrimaryReplication, last: u64) {
    let expected: Vec<_> = (1..=last).map(|lsn| (lsn, vec![lsn as u8])).collect();
    let spool = primary.logical_wal_spool.as_ref().expect("spool");
    assert_eq!(spool.read_since(0, 100).expect("read spool"), expected);
    let plan = primary.primary_replica_file_plan.as_ref().expect("plan");
    let segment = reddb_file::PrimaryReplicaWalSegment::read_from_path(plan.wal_segment_path(1))
        .expect("read segment");
    let written: Vec<_> = segment
        .records
        .into_iter()
        .map(|record| (record.lsn, record.payload))
        .collect();
    assert_eq!(written, expected);
}

/// B-554: both files only grow at their end. A record that is written after a
/// failed batch leaves a gap that no repair can fill.
#[test]
fn nothing_is_written_after_a_failed_background_write_until_the_repair() {
    let directory = tempfile::tempdir().expect("fixture");
    let primary = PrimaryReplication::new(Some(&directory.path().join("data.rdb")));
    let _stream = primary.register_active_wal_stream();
    b554_send(&primary, &[1]).unwrap();
    primary.sync_durable_projections().unwrap();
    assert_eq!(primary.durable_projection_lsn(), 1);
    {
        // The next batch arrives while the worker has one that the segment
        // refuses.
        let _busy = primary.primary_replica_wal_lock.lock().unwrap();
        b554_send(&primary, &[2, 2]).unwrap();
        std::thread::sleep(std::time::Duration::from_millis(50));
        b554_send(&primary, &[3]).unwrap();
    }
    assert!(primary.sync_durable_projections().is_err());
    assert!(primary.needs_boot_projection_reconcile());
    assert!(primary.projection_failures_total() > 0);
    // The error is reported once. A later sync must not count what is missing.
    primary.sync_durable_projections().unwrap();
    assert_eq!(primary.durable_projection_lsn(), 1);
    b554_assert_both_files(&primary, 1);
    assert!(primary
        .try_append_logical_records(&mut [(4, vec![4])])
        .is_err());

    primary.begin_projection_repair();
    primary
        .try_append_logical_records(&mut [(2, vec![2]), (3, vec![3]), (4, vec![4])])
        .unwrap();
    primary.sync_durable_projections().unwrap();
    primary.mark_boot_projection_reconciled();
    b554_send(&primary, &[5]).unwrap();
    primary.sync_durable_projections().unwrap();
    assert_eq!(primary.durable_projection_lsn(), 5);
    b554_assert_both_files(&primary, 5);
}

/// B-866: the records are safe in the log, so a statement does not wait for
/// the two files, with a connected replica or without one.
#[test]
fn a_statement_waits_for_the_files_only_when_much_is_waiting() {
    let directory = tempfile::tempdir().expect("fixture");
    let primary = PrimaryReplication::new(Some(&directory.path().join("data.rdb")));
    let busy = primary.primary_replica_wal_lock.lock().unwrap();
    b554_send(&primary, &[1]).unwrap();
    b554_send(&primary, &[2]).unwrap();
    assert_eq!(primary.current_logical_lsn(), 2);
    assert_eq!(primary.durable_projection_lsn(), 0);
    let large = WAITING_PROJECTION_BYTES_MAX;
    std::thread::scope(|scope| {
        let send = |lsn: u64| {
            primary.try_append_logical_records_outbox_backed(&mut [(lsn, vec![0; large])])
        };
        let waits = scope.spawn(move || send(3));
        std::thread::sleep(std::time::Duration::from_millis(50));
        assert_eq!(primary.current_logical_lsn(), 2);
        drop(busy);
        waits.join().unwrap().unwrap();
    });
    let spool = primary.complete_logical_spool().unwrap().expect("spool");
    let records = spool.read_since(0, 100).expect("read spool");
    assert_eq!(records.len(), 3);
    assert_eq!(records[2].1.len(), large);
    primary.sync_durable_projections().unwrap();
    assert_eq!(primary.durable_projection_lsn(), 3);
    assert_eq!(primary.projection_failures_total(), 0);
}

/// B-554: some records are written directly. Earlier ones can still wait for
/// the background worker.
#[test]
fn a_direct_write_waits_for_the_records_in_the_background() {
    let directory = tempfile::tempdir().expect("fixture");
    let primary = PrimaryReplication::new(Some(&directory.path().join("data.rdb")));
    let send_now = |lsn: u64| primary.try_append_logical_records(&mut [(lsn, vec![lsn as u8])]);
    b554_send(&primary, &[1]).unwrap();
    primary.sync_durable_projections().unwrap();

    let busy = primary.primary_replica_wal_lock.lock().unwrap();
    b554_send(&primary, &[2]).unwrap();
    std::thread::sleep(std::time::Duration::from_millis(50));
    b554_send(&primary, &[3]).unwrap();
    std::thread::scope(|scope| {
        let direct = scope.spawn(|| send_now(4));
        std::thread::sleep(std::time::Duration::from_millis(50));
        drop(busy);
        direct.join().unwrap().unwrap();
    });
    // Nothing waits any more, so the next direct write goes on at once.
    let waiting = || {
        primary
            .waiting_projections
            .load(std::sync::atomic::Ordering::Acquire)
    };
    assert_eq!(waiting(), 0);
    send_now(5).unwrap();
    assert_eq!(waiting(), 0);
    primary.sync_durable_projections().unwrap();
    b554_assert_both_files(&primary, 5);
}

/// B-554: the outbox may forget a record only when both files have it.
#[test]
fn a_sync_does_not_count_records_that_still_wait_in_the_background() {
    let directory = tempfile::tempdir().expect("fixture");
    let primary = PrimaryReplication::new(Some(&directory.path().join("data.rdb")));
    let _stream = primary.register_active_wal_stream();
    b554_send(&primary, &[1]).unwrap();
    primary.sync_durable_projections().unwrap();
    {
        let _busy = primary.primary_replica_wal_lock.lock().unwrap();
        b554_send(&primary, &[2]).unwrap();
        assert_eq!(primary.current_logical_lsn(), 2);
        primary.sync_durable_projections_locked().unwrap();
        assert_eq!(primary.durable_projection_lsn(), 1);
    }
    primary.sync_durable_projections().unwrap();
    assert_eq!(primary.durable_projection_lsn(), 2);
    b554_assert_both_files(&primary, 2);
}

#[test]
fn only_a_few_snapshots_are_kept_and_those_in_use_stay() {
    let primary = PrimaryReplication::new(None);
    let pin = |token: &str| {
        primary.pin_replication_snapshot(
            token.to_string(),
            "replica".to_string(),
            1,
            0,
            None,
            reddb_file::ServerlessWriterLeaseTempFile::new("pin-test"),
        )
    };
    let age = |token: &str, seconds: u64| {
        let mut cache = primary.pinned_snapshots.lock().unwrap();
        let used = &mut cache.get_mut(token).unwrap().0;
        *used = used.checked_sub(Duration::from_secs(seconds)).unwrap();
    };
    let kept = |token: &str| {
        let cache = primary.pinned_snapshots.lock().unwrap();
        cache.contains_key(token)
    };
    for index in 0..PINNED_SNAPSHOT_MAX_ENTRIES {
        assert!(pin(&format!("copy-{index}")));
    }
    assert!(!primary.has_room_for_snapshot());
    assert!(!pin("one-more"), "all copies are in use");

    // The time counts from the last piece, not from the start of the copy.
    for _ in 0..3 {
        age("copy-1", 400);
        let piece = primary.read_pinned_snapshot_chunk("copy-1", "replica", 0, 1);
        assert!(piece.expect("read").is_some(), "a slow copy stays");
    }

    age("copy-2", 40);
    assert!(pin("one-more"), "an unused copy makes room");
    assert!(!kept("copy-2") && kept("copy-0") && kept("one-more"));

    primary.unpin_replication_snapshot("one-more");
    age("copy-0", 601);
    assert!(primary.drop_unused_snapshots());
    assert!(!kept("copy-0") && kept("copy-1") && kept("copy-3"));
}
