use super::*;
use crate::replication::cdc::{ChangeOperation, ChangeRecord};
use crate::replication::ReplicationConfig;
use crate::storage::unified::{store::StoreWalCaptureGuard, UnifiedStore};
use std::ops::RangeInclusive;
use std::time::{SystemTime, UNIX_EPOCH};

struct TempPrimaryPath(PathBuf);

impl TempPrimaryPath {
    fn new(name: &str) -> Self {
        let suffix = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        Self(std::env::temp_dir().join(format!("reddb_{name}_{suffix}.rdb")))
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempPrimaryPath {
    fn drop(&mut self) {
        let _ = fs::remove_file(LogicalWalSpool::path_for(&self.0));
        let _ = fs::remove_file(PrimaryReplication::slot_path_for(&self.0));
        let _ = fs::remove_dir_all(PrimaryReplication::primary_replica_root_for(&self.0));
    }
}

fn open_store_primary(
    path: &Path,
    config: &ReplicationConfig,
) -> (Arc<UnifiedStore>, PrimaryReplication) {
    let store = Arc::new(UnifiedStore::open(path).expect("open store"));
    let primary = PrimaryReplication::new_with_store(Some(path), config, Arc::clone(&store))
        .expect("open primary");
    (store, primary)
}

fn change_record(
    term: u64,
    lsn: u64,
    timestamp: u64,
    operation: ChangeOperation,
    collection: &str,
    entity_id: u64,
    bytes: &[u8],
) -> ChangeRecord {
    ChangeRecord {
        term,
        lsn,
        timestamp,
        operation,
        collection: collection.to_string(),
        entity_id,
        entity_kind: "row".to_string(),
        entity_bytes: Some(bytes.to_vec()),
        metadata: None,
        publication: None,
        old_key: None,
        refresh_records: None,
        range_id: None,
        ownership_epoch: None,
    }
}

fn slot_for(primary: &PrimaryReplication, id: &str) -> ReplicationSlot {
    primary
        .slot_snapshots()
        .into_iter()
        .find(|slot| slot.replica_id == id)
        .expect("replica slot present")
}

fn replica_for(primary: &PrimaryReplication, id: &str) -> ReplicaState {
    primary
        .replica_snapshots()
        .into_iter()
        .find(|r| r.id == id)
        .expect("replica present")
}

fn retained_lsns(primary: &PrimaryReplication) -> Vec<u64> {
    primary
        .wal_buffer
        .read_since(0, usize::MAX)
        .into_iter()
        .map(|(lsn, _)| lsn)
        .collect()
}

fn append_dummy_wal(primary: &PrimaryReplication, range: RangeInclusive<u64>) {
    for lsn in range {
        primary.wal_buffer.append(lsn, vec![lsn as u8]);
    }
}

fn replica_state(id: &str, sent: u64, acked: u64, durable: u64, now: u128) -> ReplicaState {
    ReplicaState {
        id: id.to_string(),
        last_acked_lsn: acked,
        last_sent_lsn: sent,
        last_durable_lsn: durable,
        apply_error_count: 0,
        divergence_count: 0,
        connected_at_unix_ms: now,
        last_seen_at_unix_ms: now,
        region: None,
        rebootstrapping: false,
    }
}

#[test]
fn pg_publisher_identity_survives_reopen_and_reports_native_progress() {
    let directory = tempfile::tempdir().expect("fixture");
    let path = directory.path().join("primary.rdb");
    let cfg = ReplicationConfig::primary();
    let (_, first) = open_store_primary(&path, &cfg);
    let (system_id, timeline, head) = first.pg_identify_system().expect("identify publisher");
    assert_eq!((timeline, head), (reddb_file::TimelineId::initial().0, 0));
    first
        .try_append_logical_records(&mut [(1, vec![1])])
        .expect("append durable change");
    drop(first);
    let (_, reopened) = open_store_primary(&path, &cfg);
    assert_eq!(
        reopened.pg_identify_system().expect("identify reopened"),
        (system_id, timeline, 1)
    );
}

#[test]
fn failed_internal_slot_publication_blocks_wal_pruning_until_durable_retry() {
    let directory = tempfile::tempdir().expect("fixture");
    let path = directory.path().join("data.rdb");
    let (store, primary) = open_store_primary(&path, &ReplicationConfig::primary());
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

#[test]
fn wal_batch_replays_segment_ahead_of_spool_without_duplicate_lsns() {
    let directory = tempfile::tempdir().expect("fixture");
    let path = directory.path().join("data.rdb");
    let primary = PrimaryReplication::new(Some(&path));
    let entries: Vec<_> = (1u64..=8)
        .map(|lsn| (lsn, lsn.to_le_bytes().to_vec()))
        .collect();
    let borrowed: Vec<_> = entries.iter().map(|(l, b)| (*l, b.as_slice())).collect();
    primary
        .primary_replica_file_plan
        .as_ref()
        .expect("segment plan")
        .append_wal_records(&borrowed)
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
    assert_eq!(
        recovered
            .logical_wal_spool
            .as_ref()
            .expect("spool")
            .read_since(0, 16)
            .expect("read replayed records"),
        entries
    );
}

#[test]
fn logical_wal_spool_roundtrip_and_prune() {
    let tmp = TempPrimaryPath::new("logical_spool");
    let spool_path = LogicalWalSpool::path_for(tmp.path());
    let spool = LogicalWalSpool::open(tmp.path()).expect("open spool");
    assert_eq!(spool.oldest_lsn().unwrap(), None);

    let r1 = change_record(2, 7, 1, ChangeOperation::Insert, "users", 10, &[1, 2, 3]);
    let r2 = change_record(2, 8, 2, ChangeOperation::Update, "users", 10, &[4, 5, 6]);
    spool
        .append_with_term_and_timestamp(r1.term, r1.lsn, 11, &r1.encode())
        .expect("append 1");
    spool
        .append_with_term_and_timestamp(r2.term, r2.lsn, 12, &r2.encode())
        .expect("append 2");

    let entries = spool.read_since(0, usize::MAX).expect("read");
    assert_eq!((entries.len(), entries[0].0, entries[1].0), (2, 7, 8));
    assert_eq!(spool.oldest_lsn().unwrap(), Some(7));
    assert_eq!(ChangeRecord::decode(&entries[0].1).unwrap().term, 2);

    let framed =
        reddb_file::read_and_repair_logical_wal_entries(&spool_path).expect("read framed entries");
    assert_eq!((framed[0].term, framed[0].timestamp_ms), (2, 11));

    spool.prune_through(7).expect("prune");
    let retained = spool.read_since(0, usize::MAX).expect("read retained");
    assert_eq!((retained.len(), retained[0].0), (1, 8));
    assert_eq!(spool.oldest_lsn().unwrap(), Some(8));
    assert_eq!(ChangeRecord::decode(&retained[0].1).unwrap().term, 2);

    drop(spool);
    let spool = LogicalWalSpool::open(tmp.path()).expect("reopen pruned spool");
    assert_eq!(spool.oldest_lsn().unwrap(), Some(8));
    spool.prune_through(8).expect("prune last record");
    assert_eq!(spool.oldest_lsn().unwrap(), None);
    spool.append(12, b"next").expect("append after prune");
    assert_eq!(spool.oldest_lsn().unwrap(), Some(12));
}

// Issue #991 — a logical record stamped with range identity and ownership
// epoch must survive derivation through the logical-WAL spool unchanged.
#[test]
fn logical_wal_spool_preserves_range_authority() {
    let tmp = TempPrimaryPath::new("logical_spool_range");
    let spool_path = LogicalWalSpool::path_for(tmp.path());
    let spool = LogicalWalSpool::open(tmp.path()).expect("open spool");

    let record = change_record(5, 21, 7, ChangeOperation::Insert, "orders", 99, &[7, 7, 7])
        .with_range_authority(13, 4);
    spool
        .append_with_term_and_timestamp(record.term, record.lsn, 7, &record.encode())
        .expect("append stamped record");

    let entries = spool.read_since(0, usize::MAX).expect("read");
    assert_eq!(entries.len(), 1);
    let derived = ChangeRecord::decode(&entries[0].1).expect("decode derived record");
    assert_eq!(
        (derived.range_id, derived.ownership_epoch, derived.term),
        (Some(13), Some(4), 5)
    );

    let framed =
        reddb_file::read_and_repair_logical_wal_entries(&spool_path).expect("read framed entries");
    assert_eq!(
        (framed[0].term, framed[0].ownership_epoch, framed[0].version),
        (5, Some(4), reddb_file::LOGICAL_WAL_SPOOL_VERSION_V3)
    );
}

#[test]
fn logical_wal_spool_reads_v2_without_term() {
    let tmp = TempPrimaryPath::new("logical_spool_v2");
    let spool_path = LogicalWalSpool::path_for(tmp.path());
    let payload =
        br#"{"lsn":3,"timestamp":44,"operation":"delete","collection":"users","rid":9,"kind":"row"}"#;
    let frame = reddb_file::encode_logical_wal_v2_for_compat(3, 44, payload).expect("v2 frame");
    fs::write(&spool_path, frame).expect("write v2 spool");

    let spool = LogicalWalSpool::open(tmp.path()).expect("open v2 spool");
    let records = spool.read_since(0, usize::MAX).expect("read v2 spool");
    assert_eq!((records.len(), records[0].0), (1, 3));
    let decoded = ChangeRecord::decode(&records[0].1).expect("decode v2 payload");
    assert_eq!(
        (decoded.term, decoded.lsn),
        (crate::replication::DEFAULT_REPLICATION_TERM, 3)
    );

    let framed = reddb_file::read_and_repair_logical_wal_entries(&spool_path)
        .expect("read framed v2 entries");
    assert_eq!((framed[0].term, framed[0].ownership_epoch), (0, None));
}

#[test]
fn topology_epoch_monotonic_on_register_and_unregister() {
    let primary = PrimaryReplication::new(None);
    let e0 = primary.topology_epoch();
    primary.register_replica("r1".into());
    let e1 = primary.topology_epoch();
    primary.register_replica("r2".into());
    let e2 = primary.topology_epoch();
    assert!(e1 > e0, "register must bump epoch ({e0} -> {e1})");
    assert!(e2 > e1, "second register must bump epoch ({e1} -> {e2})");

    assert!(primary.unregister_replica("r1"));
    let e3 = primary.topology_epoch();
    assert!(e3 > e2, "unregister must bump epoch ({e2} -> {e3})");
    assert!(!primary.unregister_replica("ghost"));
    assert_eq!(primary.topology_epoch(), e3);
}

#[test]
fn register_replica_is_idempotent_on_reconnect() {
    let primary = PrimaryReplication::new(None);
    primary.register_replica("r1".into());
    assert_eq!(primary.replica_count(), 1);
    let epoch_after_first = primary.topology_epoch();

    primary.note_replica_pull("r1", 42);
    primary.ack_replica_lsn("r1", 40, 40);
    let before = replica_for(&primary, "r1");
    assert_eq!(
        (
            before.last_sent_lsn,
            before.last_acked_lsn,
            before.last_durable_lsn
        ),
        (42, 40, 40)
    );

    let resume_lsn = primary.register_replica("r1".into());
    assert_eq!(primary.replica_count(), 1);
    assert_eq!(primary.topology_epoch(), epoch_after_first);
    let after = replica_for(&primary, "r1");
    assert_eq!(
        (
            after.last_sent_lsn,
            after.last_acked_lsn,
            after.last_durable_lsn,
            resume_lsn
        ),
        (42, 40, 40, 40)
    );
}

#[test]
fn replica_slot_persists_and_reconnect_resumes_from_restart_lsn() {
    let tmp = TempPrimaryPath::new("replication_slots");
    let slot_catalog_path = PrimaryReplication::slot_catalog_path_for(tmp.path());

    {
        let primary = PrimaryReplication::new(Some(tmp.path()));
        primary.register_replica("r1".into());
        primary.note_replica_pull("r1", 12);
        primary.ack_replica_lsn("r1", 10, 8);
        let slot = slot_for(&primary, "r1");
        assert_eq!((slot.restart_lsn, slot.confirmed_lsn()), (8, 10));
    }

    let catalog = reddb_file::ReplicationSlotCatalog::read_from_path(&slot_catalog_path)
        .expect("binary slot catalog");
    let file_slot = catalog
        .slots
        .iter()
        .find(|slot| slot.replica_id == "r1")
        .expect("r1 binary slot");
    assert_eq!(
        (
            file_slot.restart_lsn,
            file_slot.confirmed_write_lsn,
            file_slot.confirmed_flush_lsn,
            file_slot.confirmed_apply_lsn,
            file_slot.active,
        ),
        (8, 10, 8, 8, true)
    );

    let reopened = PrimaryReplication::new(Some(tmp.path()));
    let slot = slot_for(&reopened, "r1");
    assert_eq!((slot.restart_lsn, slot.confirmed_lsn()), (8, 10));
    assert_eq!(reopened.register_replica("r1".into()), 8);
}

#[test]
fn binary_replication_slot_catalog_can_bootstrap_without_legacy_json() {
    let tmp = TempPrimaryPath::new("replication_slots_binary_only");
    {
        let primary = PrimaryReplication::new(Some(tmp.path()));
        primary.register_replica("r1".into());
        primary.ack_replica_lsn("r1", 17, 13);
    }
    fs::remove_file(PrimaryReplication::slot_path_for(tmp.path()))
        .expect("remove legacy json slot file");

    let reopened = PrimaryReplication::new(Some(tmp.path()));
    let slot = slot_for(&reopened, "r1");
    assert_eq!((slot.restart_lsn, slot.confirmed_lsn()), (13, 17));
    assert_eq!(reopened.register_replica("r1".into()), 13);
}

#[test]
fn retention_floor_follows_slowest_slot_and_prunes_wal() {
    let primary = PrimaryReplication::new(None);
    primary.register_replica("fast".into());
    primary.register_replica("slow".into());
    append_dummy_wal(&primary, 1..=6);

    primary.ack_replica_lsn("fast", 5, 5);
    primary.ack_replica_lsn("slow", 3, 2);
    assert_eq!(primary.retention_floor_lsn(), Some(2));
    assert_eq!(primary.prune_retained_wal_through(6).unwrap(), 2);
    assert_eq!(retained_lsns(&primary), vec![3, 4, 5, 6]);

    primary.ack_replica_lsn("slow", 6, 6);
    assert_eq!(primary.retention_floor_lsn(), Some(5));
    assert_eq!(primary.prune_retained_wal_through(6).unwrap(), 5);
    assert_eq!(retained_lsns(&primary), vec![6]);
}

#[test]
fn bootstrap_slot_pin_prevents_wal_removed_rebootstrap_after_prune() {
    let primary = PrimaryReplication::new(None);
    append_dummy_wal(&primary, 1..=5);
    assert_eq!(primary.register_replica("bootstrapping".into()), 5);
    append_dummy_wal(&primary, 6..=8);

    assert_eq!(primary.prune_retained_wal_through(8).unwrap(), 5);
    assert_eq!(
        primary.slot_rebootstrap_reason("bootstrapping", 0, primary.wal_buffer.oldest_lsn()),
        None
    );
}

#[test]
fn default_config_enables_finite_slot_retention_cap() {
    assert!(ReplicationConfig::primary().slot_retention_max_lag_lsn > 0);
}

#[test]
fn retention_cap_invalidates_slow_slot_and_releases_wal_floor() {
    let primary = PrimaryReplication::new_with_config(
        None,
        &ReplicationConfig::primary().with_slot_retention_max_lag_lsn(3),
    );
    primary.register_replica("fast".into());
    primary.register_replica("slow".into());
    append_dummy_wal(&primary, 1..=6);
    primary.ack_replica_lsn("fast", 6, 6);

    assert_eq!(primary.prune_retained_wal_through(6).unwrap(), 6);
    assert_eq!(
        slot_for(&primary, "slow").invalidation_reason,
        Some(ReplicationSlotInvalidationCause::Horizon)
    );
    assert!(retained_lsns(&primary).is_empty());
}

#[test]
fn invalidated_slot_only_accepts_its_durable_snapshot_proof_across_reopen() {
    let directory = tempfile::tempdir().expect("fixture");
    let path = directory.path().join("data.rdb");
    let config = ReplicationConfig::primary().with_slot_retention_max_lag_lsn(1);
    let (replica_id, snapshot_lsn) = ("replica-a", 2);
    let snapshot_token = "snapshot:replica-a:2:fixture:nonce";
    let replacement_token = "snapshot:replica-a:2:fixture:replacement";

    {
        let (_, primary) = open_store_primary(&path, &config);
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
        let (store, primary) = open_store_primary(&path, &config);
        assert_eq!(
            slot_for(&primary, replica_id).invalidation_reason,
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
            .accept_replica_rebootstrap_snapshot(replica_id, Some(replacement_token), snapshot_lsn)
            .expect("accept installed snapshot proof"));
    }

    let (_, primary) = open_store_primary(&path, &config);
    let repaired = slot_for(&primary, replica_id);
    assert_eq!(
        (
            repaired.invalidation_reason,
            repaired.active,
            repaired.restart_lsn,
            repaired.confirmed_write_lsn,
            repaired.confirmed_flush_lsn,
            repaired.confirmed_apply_lsn,
        ),
        (
            None,
            true,
            snapshot_lsn,
            snapshot_lsn,
            snapshot_lsn,
            snapshot_lsn
        )
    );
}

#[test]
fn slot_invalidation_cause_codes_cover_wal_removed_horizon_and_idle_timeout() {
    let wal_removed = PrimaryReplication::new_with_config(
        None,
        &ReplicationConfig::primary()
            .with_slot_retention_max_lag_lsn(3)
            .with_slot_idle_timeout_ms(10),
    );
    wal_removed.register_replica("wal".into());
    assert_eq!(
        wal_removed.slot_rebootstrap_reason("wal", 0, Some(2)),
        Some(ReplicationSlotInvalidationCause::WalRemoved)
    );

    let horizon = PrimaryReplication::new_with_config(
        None,
        &ReplicationConfig::primary().with_slot_retention_max_lag_lsn(3),
    );
    horizon.register_replica("horizon".into());
    append_dummy_wal(&horizon, 1..=4);
    horizon.enforce_retention_limits(0);
    assert_eq!(
        slot_for(&horizon, "horizon").invalidation_reason,
        Some(ReplicationSlotInvalidationCause::Horizon)
    );

    let idle = PrimaryReplication::new_with_config(
        None,
        &ReplicationConfig::primary().with_slot_idle_timeout_ms(10),
    );
    idle.register_replica("idle".into());
    idle.touch_slot("idle", 1);
    idle.enforce_retention_limits(12);
    assert_eq!(
        slot_for(&idle, "idle").invalidation_reason,
        Some(ReplicationSlotInvalidationCause::IdleTimeout)
    );
}

#[test]
fn wal_buffer_fan_out_shares_refcounted_payload() {
    let buffer = WalBuffer::new(8);
    buffer.append(1, vec![0xDE, 0xAD, 0xBE, 0xEF]);

    let replica_a = buffer.read_since_shared(0, usize::MAX);
    let replica_b = buffer.read_since_shared(0, usize::MAX);
    assert_eq!((replica_a.len(), replica_b.len()), (1, 1));
    assert!(Arc::ptr_eq(&replica_a[0].1, &replica_b[0].1));
    assert_eq!(&*replica_a[0].1, &[0xDE, 0xAD, 0xBE, 0xEF]);
    assert!(Arc::strong_count(&replica_a[0].1) >= 3);
    assert_eq!(
        buffer.read_since(0, usize::MAX),
        vec![(1u64, vec![0xDE, 0xAD, 0xBE, 0xEF])]
    );
}

#[test]
fn spool_seek_index_resume_is_sublinear() {
    let tmp = TempPrimaryPath::new("seek_index");
    let spool = LogicalWalSpool::open(tmp.path()).expect("open spool");
    for lsn in 1..=200u64 {
        spool
            .append_with_term_and_timestamp(1, lsn, lsn, &[(lsn % 251) as u8, 0xAB])
            .expect("append");
    }

    assert_eq!(spool.read_since(0, usize::MAX).expect("full").len(), 200);
    assert_eq!(spool.seek_floor_offset(0), 0);

    let resumed = spool.read_since(130, usize::MAX).expect("resume");
    assert_eq!(
        (
            resumed.first().map(|(l, _)| *l),
            resumed.last().map(|(l, _)| *l),
            resumed.len(),
        ),
        (Some(131), Some(200), 70)
    );
    assert!(spool.seek_floor_offset(130) > 0);

    drop(spool);
    let reopened = LogicalWalSpool::open(tmp.path()).expect("reopen spool");
    assert!(reopened.seek_floor_offset(130) > 0);
    assert_eq!(
        reopened.read_since(130, usize::MAX).expect("reopen").len(),
        70
    );
}

#[test]
fn plan_replica_resume_partial_within_window_full_past_cap() {
    let within = PrimaryReplication::new(None);
    within.register_replica("blip".into());
    append_dummy_wal(&within, 1..=5);
    let before = within.partial_resync_count();
    assert_eq!(
        within.plan_replica_resume("blip", 2, within.wal_buffer.oldest_lsn()),
        ResumeMode::PartialResync { resume_lsn: 2 }
    );
    assert_eq!(
        (within.partial_resync_count(), within.full_resync_count()),
        (before + 1, 0)
    );

    let past_cap = PrimaryReplication::new_with_config(
        None,
        &ReplicationConfig::primary().with_slot_retention_max_lag_lsn(3),
    );
    past_cap.register_replica("slow".into());
    append_dummy_wal(&past_cap, 1..=6);
    past_cap.enforce_retention_limits(0);
    let (before_partial, before_full) = (
        past_cap.partial_resync_count(),
        past_cap.full_resync_count(),
    );
    assert_eq!(
        past_cap.plan_replica_resume("slow", 0, past_cap.wal_buffer.oldest_lsn()),
        ResumeMode::FullRebootstrap {
            cause: ReplicationSlotInvalidationCause::Horizon,
        }
    );
    assert_eq!(
        (
            past_cap.partial_resync_count(),
            past_cap.full_resync_count()
        ),
        (before_partial, before_full + 1)
    );
}

#[test]
fn ensure_replica_registered_self_registers_then_is_a_noop() {
    let primary = PrimaryReplication::new(None);
    append_dummy_wal(&primary, 1..=5);

    assert!(primary.ensure_replica_registered("r1", 0));
    assert_eq!(primary.replica_count(), 1);
    assert_eq!(primary.slot_snapshots()[0].restart_lsn, 0);
    let epoch_after_register = primary.topology_epoch();

    primary.note_replica_pull("r1", 7);
    assert_eq!(replica_for(&primary, "r1").last_sent_lsn, 7);

    assert!(!primary.ensure_replica_registered("r1", 0));
    assert_eq!(primary.replica_count(), 1);
    assert_eq!(primary.topology_epoch(), epoch_after_register);
    assert_eq!(replica_for(&primary, "r1").last_sent_lsn, 7);
}

#[test]
fn replication_progress_uses_sent_applied_and_durable_registry_lsns() {
    let now = crate::utils::now_unix_millis() as u128;
    let replicas = vec![
        replica_state("fast", 120, 90, 80, now),
        replica_state("slow", 100, 70, 60, now),
    ];
    let progress = ReplicationProgress::from_replicas(&replicas).expect("registered replicas");
    assert_eq!((progress.lag_lsn, progress.safe_replay_lsn), (50, 60));
}

#[test]
fn wal_buffer_bounded_eviction_binary_search_and_ram_coverage() {
    let buffer = WalBuffer::new(4);
    for lsn in 1..=6u64 {
        buffer.append_bounded(lsn, vec![lsn as u8; 16]);
    }
    assert_eq!(
        (buffer.len(), buffer.oldest_lsn(), buffer.current_lsn()),
        (4, Some(3), 6)
    );

    let covered_lsns = |since| {
        buffer
            .read_since_shared_bounded_if_covered(since, 10, usize::MAX)
            .map(|v| v.iter().map(|(lsn, _)| *lsn).collect::<Vec<_>>())
    };
    assert_eq!(covered_lsns(2), Some(vec![3, 4, 5, 6]));
    assert_eq!(covered_lsns(4), Some(vec![5, 6]));
    assert_eq!(covered_lsns(1), None);
}

#[test]
fn logical_wal_spool_append_batch_is_idempotent_and_windows_safe_on_prune() {
    let tmp = TempPrimaryPath::new("spool_append_batch");
    let spool = LogicalWalSpool::open(tmp.path()).expect("open spool");

    let owned: Vec<_> = (1..=32u64)
        .map(|lsn| (lsn, vec![(lsn % 251) as u8; 24]))
        .collect();
    let refs: Vec<_> = owned.iter().map(|(l, b)| (*l, b.as_slice())).collect();
    spool.append_batch(&refs).expect("append batch 1..=32");
    // Overlapping batch must skip LSNs <= current_lsn cleanly.
    spool.append_batch(&refs[..16]).expect("idempotent batch");
    assert_eq!(spool.current_lsn(), 32);
    assert_eq!(spool.read_since(0, usize::MAX).expect("read").len(), 32);

    // Pruning while holding a cached writer handle must close it and succeed cleanly.
    spool.prune_through(20).expect("prune through 20");
    assert_eq!(spool.oldest_lsn().expect("oldest"), Some(21));
    let remaining = spool.read_since(0, usize::MAX).expect("read after prune");
    assert_eq!((remaining.len(), remaining[0].0), (12, 21));

    spool
        .append_batch(&[(33, b"after-prune".as_slice())])
        .expect("append after prune");
    assert_eq!(spool.current_lsn(), 33);
    drop(spool);

    let reopened = LogicalWalSpool::open(tmp.path()).expect("reopen spool");
    assert_eq!(
        (
            reopened.current_lsn(),
            reopened.oldest_lsn().expect("oldest")
        ),
        (33, Some(21))
    );
}

#[test]
fn rpc_ack_wakes_commit_waiter_immediately_and_flushes_dirty_slots() {
    let tmp = TempPrimaryPath::new("rpc_ack_dirty_slots");
    let primary = PrimaryReplication::new(Some(tmp.path()));
    primary.register_replica("r1".into());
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
        PrimaryReplication::slot_catalog_path_for(tmp.path()),
    )
    .expect("read flushed slot catalog");
    let slot = catalog
        .slots
        .iter()
        .find(|slot| slot.replica_id == "r1")
        .expect("r1 slot");
    assert_eq!(slot.restart_lsn, 5);
}

#[test]
fn automatic_spool_pruning_respects_replica_slot_and_fork_floors() {
    let tmp = TempPrimaryPath::new("auto_spool_prune");
    let primary = PrimaryReplication::new(Some(tmp.path()));
    primary.register_replica("r1".into());
    let mut records: Vec<_> = (1..=3_500u64)
        .map(|lsn| (lsn, vec![(lsn % 251) as u8; 8]))
        .collect();
    primary
        .try_append_logical_records(&mut records)
        .expect("append 3500 records");
    primary.ack_replica_lsn("r1", 3_500, 3_500);

    // Fork pinned at LSN 1500 caps pruning (target = 1500 - 1024 = 476 < 1 + 2048 -> None).
    assert_eq!(
        primary.maybe_prune_logical_wal_spool(&[1_500]).unwrap(),
        None
    );
    // Without fork pin, floor=3500 -> target=2476 >= 1+2048 -> prunes through 2476.
    assert_eq!(
        primary.maybe_prune_logical_wal_spool(&[]).unwrap(),
        Some(2_476)
    );
    assert_eq!(
        primary
            .logical_wal_spool
            .as_ref()
            .unwrap()
            .oldest_lsn()
            .expect("oldest after auto prune"),
        Some(2_477)
    );
}
