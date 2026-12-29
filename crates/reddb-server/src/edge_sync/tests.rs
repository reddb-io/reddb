use std::io::{self, SeekFrom};
use std::sync::{Arc, Mutex};

use reddb_file::edge_journal::{
    EdgeJournal, EdgeJournalConfig, EdgeJournalError, EDGE_JOURNAL_CONTROL_REGION_BYTES,
};
use reddb_file::VfsFile;
use reddb_wire::edge_sync::{
    CustodyReceipt, CustodyTier, EdgeSyncError, GapRange, RelayStatus, SampleRecord,
    StreamIdentity, SyncBatch,
};

use super::*;

#[derive(Clone)]
struct CrashableMemoryFile {
    state: Arc<Mutex<CrashableMemoryState>>,
    cursor: u64,
}

struct CrashableMemoryState {
    capacity_bytes: usize,
    live: Vec<u8>,
    durable: Vec<u8>,
    sync_count: u64,
    fail_after_sync_count: Option<u64>,
}

impl CrashableMemoryFile {
    fn new(capacity_bytes: usize) -> Self {
        Self {
            state: Arc::new(Mutex::new(CrashableMemoryState {
                capacity_bytes,
                live: Vec::new(),
                durable: Vec::new(),
                sync_count: 0,
                fail_after_sync_count: None,
            })),
            cursor: 0,
        }
    }

    fn reopen_handle(&self) -> Self {
        Self {
            state: Arc::clone(&self.state),
            cursor: 0,
        }
    }

    fn power_cut(&self) {
        let mut state = self.state.lock().expect("invariant: mock file lock");
        state.live = state.durable.clone();
        state.fail_after_sync_count = None;
    }

    fn durable_slice(&self, offset: usize, len: usize) -> Vec<u8> {
        let state = self.state.lock().expect("invariant: mock file lock");
        state.durable[offset..offset + len].to_vec()
    }

    fn fail_after_next_syncs(&self, additional_syncs: u64) {
        let mut state = self.state.lock().expect("invariant: mock file lock");
        state.fail_after_sync_count = Some(state.sync_count + additional_syncs);
    }

    fn fail_if_triggered(state: &CrashableMemoryState) -> io::Result<()> {
        if state
            .fail_after_sync_count
            .is_some_and(|limit| state.sync_count >= limit)
        {
            return Err(io::Error::new(
                io::ErrorKind::BrokenPipe,
                "simulated power cut at sync boundary",
            ));
        }
        Ok(())
    }
}

impl VfsFile for CrashableMemoryFile {
    fn try_clone(&self) -> io::Result<Self> {
        Ok(Self {
            state: Arc::clone(&self.state),
            cursor: self.cursor,
        })
    }

    fn file_len(&self) -> io::Result<u64> {
        let state = self.state.lock().expect("invariant: mock file lock");
        u64::try_from(state.live.len())
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "len overflow"))
    }

    fn set_len(&self, len: u64) -> io::Result<()> {
        let mut state = self.state.lock().expect("invariant: mock file lock");
        Self::fail_if_triggered(&state)?;
        let len_usize =
            usize::try_from(len).map_err(|_| io::Error::from(io::ErrorKind::InvalidInput))?;
        if len_usize > state.capacity_bytes {
            return Err(io::Error::new(
                io::ErrorKind::WriteZero,
                "mock device capacity exceeded",
            ));
        }
        state.live.resize(len_usize, 0);
        Ok(())
    }

    fn reserve(&self, offset: u64, len: u64) -> io::Result<()> {
        let state = self.state.lock().expect("invariant: mock file lock");
        let end = offset
            .checked_add(len)
            .ok_or_else(|| io::Error::from(io::ErrorKind::InvalidInput))?;
        let end_usize =
            usize::try_from(end).map_err(|_| io::Error::from(io::ErrorKind::InvalidInput))?;
        if end_usize > state.capacity_bytes {
            return Err(io::Error::new(
                io::ErrorKind::WriteZero,
                "mock device capacity exceeded on reserve",
            ));
        }
        Ok(())
    }

    fn write_all(&mut self, buf: &[u8]) -> io::Result<()> {
        let mut state = self.state.lock().expect("invariant: mock file lock");
        Self::fail_if_triggered(&state)?;
        let start = usize::try_from(self.cursor)
            .map_err(|_| io::Error::from(io::ErrorKind::InvalidInput))?;
        let end = start
            .checked_add(buf.len())
            .ok_or_else(|| io::Error::from(io::ErrorKind::InvalidInput))?;
        if end > state.capacity_bytes {
            return Err(io::Error::new(
                io::ErrorKind::WriteZero,
                "mock device capacity exceeded on write",
            ));
        }
        if end > state.live.len() {
            state.live.resize(end, 0);
        }
        state.live[start..end].copy_from_slice(buf);
        self.cursor =
            u64::try_from(end).map_err(|_| io::Error::from(io::ErrorKind::InvalidInput))?;
        Ok(())
    }

    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let state = self.state.lock().expect("invariant: mock file lock");
        let start = usize::try_from(self.cursor)
            .map_err(|_| io::Error::from(io::ErrorKind::InvalidInput))?;
        if start >= state.live.len() {
            return Ok(0);
        }
        let avail = state.live.len() - start;
        let count = avail.min(buf.len());
        buf[..count].copy_from_slice(&state.live[start..start + count]);
        self.cursor +=
            u64::try_from(count).map_err(|_| io::Error::from(io::ErrorKind::InvalidInput))?;
        Ok(count)
    }

    fn seek(&mut self, pos: SeekFrom) -> io::Result<u64> {
        let len = self.file_len()?;
        let next = match pos {
            SeekFrom::Start(offset) => Some(offset),
            SeekFrom::Current(delta) => self.cursor.checked_add_signed(delta),
            SeekFrom::End(delta) => len.checked_add_signed(delta),
        }
        .ok_or_else(|| io::Error::from(io::ErrorKind::InvalidInput))?;
        self.cursor = next;
        Ok(next)
    }

    fn sync_all(&self) -> io::Result<()> {
        let mut state = self.state.lock().expect("invariant: mock file lock");
        Self::fail_if_triggered(&state)?;
        state.durable = state.live.clone();
        state.sync_count += 1;
        Ok(())
    }
}

fn fixture_stream(generation: u64) -> StreamIdentity {
    StreamIdentity::new("tenant-a", "edge-sensor-01", "telemetry", generation)
        .expect("invariant: valid fixture stream identity")
}

fn make_cloud_authority(seed: u8) -> CustodyAuthority {
    CustodyAuthority::from_seed(
        "cloud-us-east-1",
        "cloud-k1",
        CustodyTier::Cloud,
        [seed; 32],
    )
    .expect("invariant: valid cloud custody authority")
}

fn make_gateway_authority(seed: u8) -> CustodyAuthority {
    CustodyAuthority::from_seed(
        "site-gateway-a",
        "gw-k1",
        CustodyTier::RedundantGateway,
        [seed; 32],
    )
    .expect("invariant: valid gateway custody authority")
}

fn cloud_only_trust(cloud: &CustodyAuthority) -> CustodyTrustPolicy {
    CustodyTrustPolicy::new()
        .with_cloud_key(cloud.key_id(), cloud.verifying_key())
        .expect("invariant: valid cloud key registration")
}

fn gateway_enabled_trust(
    cloud: &CustodyAuthority,
    gateway: &CustodyAuthority,
) -> CustodyTrustPolicy {
    cloud_only_trust(cloud)
        .with_gateway_key(gateway.key_id(), gateway.verifying_key())
        .expect("invariant: valid gateway key registration")
        .with_allow_gateway_custody(true)
}

fn make_record(seq: u64, payload: &[u8]) -> SampleRecord {
    let ts = i64::try_from(1_735_000_000_000u64 + seq).expect("invariant: fixture timestamp fits");
    SampleRecord::new(seq, ts, payload.to_vec()).expect("invariant: valid fixture record")
}

fn small_journal_config() -> EdgeJournalConfig {
    // 24 KiB total, 20% reserved -> data_start_offset = 8 KiB, 4 segments of 4 KiB each.
    EdgeJournalConfig {
        total_capacity_bytes: 24 * 1024,
        reserved_percent: 20,
        segment_size_bytes: 4096,
    }
}

fn read_journal_batch(
    journal: &EdgeJournal<CrashableMemoryFile>,
    stream: &StreamIdentity,
    after_seq: u64,
    max_records: usize,
) -> SyncBatch {
    let records = journal
        .read_batch(after_seq, max_records, 32 * 1024)
        .expect("read journal batch")
        .into_iter()
        .map(|s| SampleRecord::new(s.sequence, s.event_time_ns, s.payload).expect("valid record"))
        .collect();
    SyncBatch::new(stream.clone(), records).expect("valid sync batch")
}

fn seed_full_64k_journal(disk: &CrashableMemoryFile) -> EdgeJournal<CrashableMemoryFile> {
    let config = EdgeJournalConfig {
        total_capacity_bytes: 64 * 1024,
        reserved_percent: 20,
        segment_size_bytes: 4096,
    };
    let mut journal =
        EdgeJournal::create_or_open(disk.reopen_handle(), config, 1).expect("create journal");
    let layout = journal.layout();
    assert_eq!(layout.data_start_offset, 16 * 1024);
    assert_eq!(layout.segment_count, 12);

    // 1900 B payloads fit 2 per 4 KiB segment -> 24 samples fill all 12 segments.
    for seq in 1..=24u64 {
        let mut payload = vec![u8::try_from(seq).expect("small seq"); 1900];
        payload[0..8].copy_from_slice(&seq.to_le_bytes());
        let assigned = journal
            .append(i64::try_from(seq * 1000).expect("fits i64"), &payload)
            .expect("append within capacity");
        assert_eq!(assigned, seq);
    }
    journal.flush().expect("flush full ring");

    let overflow_payload = vec![0xee; 1900];
    for expected_drops in 1..=3u64 {
        let err = journal
            .append(99_999, &overflow_payload)
            .expect_err("full ring rejects new append");
        assert!(matches!(
            err,
            EdgeJournalError::BufferFull {
                dropped_samples_total,
                ..
            } if dropped_samples_total == expected_drops
        ));
    }

    let headroom_offset =
        usize::try_from(EDGE_JOURNAL_CONTROL_REGION_BYTES).expect("invariant: 8192 fits usize");
    let headroom_len =
        usize::try_from(layout.data_start_offset - EDGE_JOURNAL_CONTROL_REGION_BYTES)
            .expect("invariant: headroom fits usize");
    let headroom = disk.durable_slice(headroom_offset, headroom_len);
    assert!(headroom.iter().all(|&b| b == 0));
    journal
}

#[test]
fn edge_sync_step8_offline_buffer_full_resumable_upload_reclaim_and_cloud_retention() {
    let disk = CrashableMemoryFile::new(64 * 1024);
    let journal = seed_full_64k_journal(&disk);
    assert_eq!(journal.stats().dropped_samples_total, 3);
    assert_eq!(journal.stats().active_segments, 12);

    let stream = fixture_stream(1);
    let cloud_auth = make_cloud_authority(11);
    let trust = cloud_only_trust(&cloud_auth);
    assert!(!trust.allow_gateway_custody());
    let cloud_store = InMemoryEdgeStore::new();
    let cloud_receiver =
        Arc::new(EdgeReceiver::new(cloud_store.clone(), cloud_auth, 3).expect("cloud receiver"));
    let transport = DirectReceiverTransport::new(Arc::clone(&cloud_receiver), "tenant-a", 10_000);
    let mut uploader = EdgeUploader::new(journal, stream.clone(), trust, transport, 4, 64 * 1024)
        .expect("construct uploader");

    // Round 1 uploads 4 records (2 segments), verifies Cloud receipt, reclaims 2 segments.
    let round1 = uploader.sync_once().expect("round 1 sync succeeds");
    assert_eq!(round1.uploaded_records, 4);
    assert!(!round1.caught_up);
    let r1_receipt = round1.receipt.expect("round 1 receipt present");
    assert_eq!(r1_receipt.payload.custody_tier, CustodyTier::Cloud);
    assert_eq!(r1_receipt.payload.contiguous_seq, 4);
    assert_eq!(
        round1.reclaim.expect("round 1 reclaim").reclaimed_segments,
        2
    );
    assert_eq!(uploader.journal().stats().active_segments, 10);

    // New samples append cleanly WHILE bounded upload continues.
    assert_eq!(
        uploader
            .journal_mut()
            .append_durable(25_000, b"live-sample-25")
            .expect("append resumes after reclaim"),
        25
    );
    assert_eq!(
        uploader
            .journal_mut()
            .append_durable(26_000, b"live-sample-26")
            .expect("append 26 succeeds"),
        26
    );

    let catchup = uploader
        .sync_until_caught_up(16)
        .expect("catch up succeeds");
    assert!(catchup.caught_up);
    assert_eq!(catchup.uploaded_records_total, 22);
    assert_eq!(uploader.journal().stats().durable_receipt_seq, 26);
    assert_eq!(uploader.journal().stats().active_segments, 0);
    assert_eq!(uploader.journal().stats().dropped_samples_total, 3);

    // Cloud history remains completely intact after local device eviction!
    let cloud_samples = cloud_store.committed_samples(&stream);
    assert_eq!(cloud_samples.len(), 26);
    assert_eq!(cloud_samples[0].payload[0..8], 1u64.to_le_bytes());
    assert_eq!(cloud_samples[24].payload, b"live-sample-25");
    assert_eq!(cloud_samples[25].payload, b"live-sample-26");

    let status = cloud_receiver
        .stream_status("tenant-a", &stream)
        .expect("cloud stream status");
    assert!(status.read_only);
    assert_eq!(status.last_contiguous_seq, 26);
    assert!(status.known_gaps.is_empty());
    assert!(matches!(
        cloud_receiver.reject_cloud_write_to_device_stream(&stream),
        EdgeReceiverError::DeviceStreamReadOnly { .. }
    ));
}

fn assert_trust_policy_rejections(
    trust_cloud_only: &CustodyTrustPolicy,
    trust_with_gateway: &CustodyTrustPolicy,
    gateway_key_id: &str,
    valid_receipt: &CustodyReceipt,
    stream: &StreamIdentity,
) {
    assert!(matches!(
        trust_cloud_only.verify_for_eviction(valid_receipt, &fixture_stream(2)),
        Err(EdgeCustodyError::StaleGeneration {
            expected: 2,
            received: 1,
        })
    ));
    let other_tenant =
        StreamIdentity::new("tenant-b", "edge-sensor-01", "telemetry", 1).expect("other tenant");
    assert!(matches!(
        trust_cloud_only.verify_for_eviction(valid_receipt, &other_tenant),
        Err(EdgeCustodyError::StreamMismatch { .. })
    ));

    let mut tampered = valid_receipt.clone();
    tampered.payload.contiguous_seq = 999;
    assert!(matches!(
        trust_cloud_only.verify_for_eviction(&tampered, stream),
        Err(EdgeCustodyError::InvalidSignature { .. })
    ));

    // Gateway key registered ONLY in gateway allowlist cannot forge a Cloud receipt.
    let forged_cloud =
        CustodyAuthority::from_seed("fake-cloud", gateway_key_id, CustodyTier::Cloud, [22; 32])
            .expect("forged cloud authority")
            .sign_receipt(stream.clone(), 103, 1, 2_000)
            .expect("signed forged cloud receipt");
    assert!(matches!(
        trust_with_gateway.verify_for_eviction(&forged_cloud, stream),
        Err(EdgeCustodyError::UntrustedKey {
            custody_tier: CustodyTier::Cloud,
            ..
        })
    ));
}

#[test]
fn edge_sync_gap_tracking_dedup_conflict_generation_and_tenant_isolation() {
    let stream = fixture_stream(1);
    let cloud_auth = make_cloud_authority(21);
    let gateway_auth = make_gateway_authority(22);
    let trust_cloud_only = cloud_only_trust(&cloud_auth);
    let trust_with_gateway = gateway_enabled_trust(&cloud_auth, &gateway_auth);
    let store = InMemoryEdgeStore::new();
    let receiver = EdgeReceiver::new(store.clone(), cloud_auth, 3).expect("receiver");

    let initial_records: Vec<SampleRecord> = (1..=100u64)
        .map(|seq| make_record(seq, format!("rec-{seq}").as_bytes()))
        .collect();
    let out_100 = receiver
        .ingest_batch(
            "tenant-a",
            &SyncBatch::new(stream.clone(), initial_records).expect("batch 1..=100"),
            1_000,
        )
        .expect("ingest 1..=100");
    assert_eq!(out_100.commit.contiguous_seq, 100);
    assert!(out_100.commit.known_gaps.is_empty());

    // ADR 0089 example: deliver 101 & 103 -> receipt 101, known_gaps = [102..=102].
    let batch_gap = SyncBatch::new(
        stream.clone(),
        vec![make_record(101, b"rec-101"), make_record(103, b"rec-103")],
    )
    .expect("batch [101, 103]");
    let out_gap = receiver
        .ingest_batch("tenant-a", &batch_gap, 1_010)
        .expect("ingest [101, 103]");
    assert_eq!(out_gap.receipt.payload.contiguous_seq, 101);
    assert_eq!(
        out_gap.commit.known_gaps,
        vec![GapRange::new(102, 102).expect("gap 102")]
    );
    let status_gap = receiver
        .stream_status("tenant-a", &stream)
        .expect("status with gap");
    assert!(status_gap.read_only);
    assert_eq!(status_gap.known_gaps, out_gap.commit.known_gaps);

    // Deliver 102 -> receipt advances to 103, known_gaps clears to [].
    let out_fill = receiver
        .ingest_batch(
            "tenant-a",
            &SyncBatch::new(stream.clone(), vec![make_record(102, b"rec-102")]).expect("102"),
            1_020,
        )
        .expect("ingest [102]");
    assert_eq!(out_fill.receipt.payload.contiguous_seq, 103);
    assert!(out_fill.commit.known_gaps.is_empty());

    // Replay [101, 102, 103] -> zero duplicates; altered 102 aborts atomically (no 104).
    let replay = SyncBatch::new(
        stream.clone(),
        vec![
            make_record(101, b"rec-101"),
            make_record(102, b"rec-102"),
            make_record(103, b"rec-103"),
        ],
    )
    .expect("replay batch");
    let out_replay = receiver
        .ingest_batch("tenant-a", &replay, 1_030)
        .expect("idempotent replay");
    assert_eq!(out_replay.commit.accepted_records, 0);
    assert_eq!(out_replay.commit.deduplicated_records, 3);
    assert_eq!(store.committed_samples(&stream).len(), 103);

    let conflict = SyncBatch::new(
        stream.clone(),
        vec![make_record(102, b"TAMPERED"), make_record(104, b"rec-104")],
    )
    .expect("conflict batch");
    assert!(matches!(
        receiver.ingest_batch("tenant-a", &conflict, 1_040),
        Err(EdgeReceiverError::ConflictingPayload { sequence: 102, .. })
    ));
    assert_eq!(store.committed_samples(&stream).len(), 103);

    // Out-of-order window and gap-count DoS caps + tenant isolation.
    let far_seq = 103 + EDGE_OUT_OF_ORDER_WINDOW_MAX + 1;
    let far_batch = SyncBatch::new(stream.clone(), vec![make_record(far_seq, b"far")]).expect("b");
    assert!(matches!(
        receiver.ingest_batch("tenant-a", &far_batch, 1_050),
        Err(EdgeReceiverError::OutOfOrderWindowExceeded { sequence, .. }) if sequence == far_seq
    ));
    let gap_stream = StreamIdentity::new("tenant-a", "edge-sensor-02", "gaps", 1).expect("gs");
    let too_many_gap_records: Vec<SampleRecord> = (1..=u64::try_from(EDGE_PENDING_GAPS_MAX + 1)
        .expect("fits u64"))
        .map(|i| make_record(i * 2, b"g"))
        .collect();
    let gap_dos_batch = SyncBatch::new(gap_stream.clone(), too_many_gap_records).expect("dos");
    assert!(matches!(
        receiver.ingest_batch("tenant-a", &gap_dos_batch, 1_055),
        Err(EdgeReceiverError::TooManyPendingGaps { .. })
    ));
    assert!(store.committed_samples(&gap_stream).is_empty());

    assert!(matches!(
        receiver.ingest_batch("tenant-b", &replay, 1_060),
        Err(EdgeReceiverError::TenantMismatch { .. })
    ));
    assert!(matches!(
        receiver.stream_status("tenant-b", &stream),
        Err(EdgeReceiverError::TenantMismatch { .. })
    ));

    assert_trust_policy_rejections(
        &trust_cloud_only,
        &trust_with_gateway,
        gateway_auth.key_id(),
        &out_fill.receipt,
        &stream,
    );
}

fn append_numbered_durable(
    journal: &mut EdgeJournal<CrashableMemoryFile>,
    seqs: std::ops::RangeInclusive<u64>,
) {
    for seq in seqs {
        let mut rec_payload = vec![u8::try_from(seq).expect("small seq"); 1500];
        rec_payload[0..8].copy_from_slice(&seq.to_le_bytes());
        assert_eq!(
            journal
                .append_durable(i64::try_from(seq).expect("small seq"), &rec_payload)
                .expect("durable append"),
            seq
        );
    }
}

#[test]
fn edge_sync_crash_between_receiver_commit_receipt_reply_and_local_eviction() {
    let config = small_journal_config();
    let disk = CrashableMemoryFile::new(24 * 1024);
    let stream = fixture_stream(1);
    let cloud_auth = make_cloud_authority(31);
    let trust = cloud_only_trust(&cloud_auth);
    let cloud_store = InMemoryEdgeStore::new();
    let cloud_receiver =
        Arc::new(EdgeReceiver::new(cloud_store.clone(), cloud_auth, 3).expect("cloud receiver"));

    let mut journal =
        EdgeJournal::create_or_open(disk.reopen_handle(), config, 1).expect("create journal");
    append_numbered_durable(&mut journal, 1..=2);

    let make_uploader = |j: EdgeJournal<CrashableMemoryFile>| {
        let transport =
            DirectReceiverTransport::new(Arc::clone(&cloud_receiver), "tenant-a", 20_000);
        EdgeUploader::new(j, stream.clone(), trust.clone(), transport, 2, 32 * 1024)
            .expect("create uploader")
    };
    let mut uploader = make_uploader(journal);

    // (a) Crash after receiver commits atomically, BEFORE receipt reply reaches device.
    cloud_store.arm_fail_after_commit_before_reply();
    assert!(matches!(
        uploader.sync_once(),
        Err(EdgeUploadError::Receiver(
            EdgeReceiverError::StoreUnavailable { .. }
        ))
    ));
    assert_eq!(cloud_store.committed_samples(&stream).len(), 2);
    assert_eq!(uploader.journal().stats().durable_receipt_seq, 0);

    let recovered_a = uploader.sync_once().expect("replay after lost reply");
    assert!(recovered_a.caught_up);
    assert_eq!(cloud_store.committed_samples(&stream).len(), 2);
    assert_eq!(uploader.journal().stats().durable_receipt_seq, 2);
    assert_eq!(uploader.journal().stats().active_segments, 0);

    // (b) Crash AFTER device receives & verifies receipt, BEFORE local journal persists it.
    append_numbered_durable(uploader.journal_mut(), 3..=4);
    disk.fail_after_next_syncs(0);
    assert!(matches!(
        uploader.sync_once(),
        Err(EdgeUploadError::Journal(EdgeJournalError::Io(_)))
    ));
    assert_eq!(cloud_store.committed_samples(&stream).len(), 4);
    drop(uploader);

    disk.power_cut();
    let reopened_b =
        EdgeJournal::create_or_open(disk.reopen_handle(), config, 1).expect("reopen after (b)");
    assert_eq!(reopened_b.stats().durable_receipt_seq, 2);
    assert_eq!(reopened_b.stats().active_segments, 1);
    let mut uploader = make_uploader(reopened_b);
    let recovered_b = uploader.sync_once().expect("reopen replays 3..=4");
    assert!(recovered_b.caught_up);
    assert_eq!(cloud_store.committed_samples(&stream).len(), 4);
    assert_eq!(uploader.journal().stats().active_segments, 0);

    // (c) Crash AFTER Phase 1 persists receipt (seq 6), BEFORE Phase 2 segment reclaim finishes.
    append_numbered_durable(uploader.journal_mut(), 5..=8);
    assert_eq!(uploader.journal().stats().active_segments, 2);
    disk.fail_after_next_syncs(1);
    assert!(matches!(
        uploader.sync_once(),
        Err(EdgeUploadError::Journal(EdgeJournalError::Io(_)))
    ));
    drop(uploader);

    disk.power_cut();
    let reopened_c =
        EdgeJournal::create_or_open(disk.reopen_handle(), config, 1).expect("reopen after (c)");
    assert_eq!(reopened_c.stats().durable_receipt_seq, 6);
    assert_eq!(reopened_c.stats().active_segments, 2);
    let unacked = reopened_c
        .read_batch(6, 8, 32 * 1024)
        .expect("samples 7..=8 above contiguous_seq 6 survive crash");
    assert_eq!(unacked.len(), 2);
    assert_eq!(unacked[0].sequence, 7);
    assert_eq!(unacked[1].sequence, 8);

    // Reopen finishes catching up 7..=8 and reclaiming BOTH segments with zero loss/duplicates.
    let mut uploader = make_uploader(reopened_c);
    let final_catchup = uploader
        .sync_until_caught_up(8)
        .expect("catch up after (c)");
    assert!(final_catchup.caught_up);
    assert_eq!(uploader.journal().stats().durable_receipt_seq, 8);
    assert_eq!(uploader.journal().stats().active_segments, 0);

    let all_cloud = cloud_store.committed_samples(&stream);
    assert_eq!(all_cloud.len(), 8);
    for (idx, sample) in all_cloud.iter().enumerate() {
        assert_eq!(sample.sequence, u64::try_from(idx + 1).expect("small idx"));
    }
    assert_eq!(all_cloud[6].payload[0..8], 7u64.to_le_bytes());
    assert_eq!(all_cloud[7].payload[0..8], 8u64.to_le_bytes());
}

fn assert_gateway_quorum_loss_and_cloud_drain(
    gateway: &Arc<RedundantGatewayCluster>,
    uploader: &mut EdgeUploader<CrashableMemoryFile, RedundantGatewayTransport>,
    cloud_receiver: &EdgeReceiver<InMemoryEdgeStore>,
    stream: &StreamIdentity,
) {
    // Kill replica 1 too (only 1 of 3 alive -> < 2): BOTH uploader and direct ingest refuse.
    gateway
        .set_replica_offline(1, true)
        .expect("kill replica 1");
    for seq in 5..=6u64 {
        let payload = format!("gw-{seq}").into_bytes();
        let ts = i64::try_from(1_735_000_000_000u64 + seq).expect("ts fits");
        assert_eq!(
            uploader
                .journal_mut()
                .append_durable(ts, &payload)
                .expect("append 5..=6"),
            seq
        );
    }
    assert!(matches!(
        uploader.sync_once(),
        Err(EdgeUploadError::GatewayQuorumUnavailable {
            acked_replicas: 1,
            required_replicas: 2,
        })
    ));
    let batch_5_6 = SyncBatch::new(
        stream.clone(),
        vec![make_record(5, b"gw-5"), make_record(6, b"gw-6")],
    )
    .expect("batch [5, 6]");
    assert!(matches!(
        gateway.ingest_batch("tenant-a", &batch_5_6, 39_000),
        Err(EdgeUploadError::GatewayQuorumUnavailable {
            acked_replicas: 1,
            required_replicas: 2,
        })
    ));
    assert_eq!(uploader.journal().stats().durable_receipt_seq, 4);

    // Untrusted upstream cannot trick gateway into reclaiming local backlog.
    let rogue_cloud =
        EdgeReceiver::new(InMemoryEdgeStore::new(), make_cloud_authority(99), 1).expect("rogue");
    assert!(matches!(
        gateway.drain_to_cloud("tenant-a", stream, &rogue_cloud, 2, 40_000),
        Err(EdgeUploadError::Custody(
            EdgeCustodyError::InvalidSignature { .. }
        ))
    ));
    assert_eq!(gateway.cloud_acked_seq(stream), 0);
    assert_eq!(
        gateway
            .replica(0)
            .expect("replica 0")
            .committed_samples(stream)
            .len(),
        4
    );

    // Surviving replica 0 drains 1..=4 to real cloud & reclaims locally after Cloud receipt!
    let drain_1 = gateway
        .drain_to_cloud("tenant-a", stream, cloud_receiver, 2, 41_000)
        .expect("surviving replica drains 1..=4 to cloud");
    assert_eq!(drain_1.forwarded_records, 4);
    assert_eq!(drain_1.reclaimed_replica_records, 4);
    assert_eq!(gateway.cloud_acked_seq(stream), 4);
    assert_eq!(
        drain_1
            .cloud_receipt
            .expect("cloud receipt")
            .payload
            .custody_tier,
        CustodyTier::Cloud
    );
    assert!(gateway
        .replica(0)
        .expect("replica 0")
        .committed_samples(stream)
        .is_empty());
}

#[test]
fn edge_gateway_custody_survives_replica_kill_out_of_order_and_duplicate_replay() {
    let stream = fixture_stream(1);
    let cloud_auth = make_cloud_authority(41);
    let gateway_auth = make_gateway_authority(42);

    // RedundantGateway authority refuses to sign with durable_replica_count < 2.
    assert!(matches!(
        gateway_auth.sign_receipt(stream.clone(), 1, 1, 1_000),
        Err(EdgeCustodyError::Wire(EdgeSyncError::InvalidReplicaCount {
            custody_tier: CustodyTier::RedundantGateway,
            durable_replica_count: 1,
            min_required: 2,
        }))
    ));

    let cloud_trust_only = cloud_only_trust(&cloud_auth);
    let device_gw_trust = gateway_enabled_trust(&cloud_auth, &gateway_auth);
    let cloud_store = InMemoryEdgeStore::new();
    let cloud_receiver = EdgeReceiver::new(cloud_store.clone(), cloud_auth, 3).expect("cloud");
    let gateway = Arc::new(
        RedundantGatewayCluster::new(
            vec![
                InMemoryEdgeStore::new(),
                InMemoryEdgeStore::new(),
                InMemoryEdgeStore::new(),
            ],
            2,
            gateway_auth,
            cloud_trust_only.clone(),
        )
        .expect("3-replica redundant gateway"),
    );

    // Out-of-order [1, 3] hits all 3 replicas; cloud-only device rejects RedundantGateway receipt.
    let gw_batch_1 = SyncBatch::new(
        stream.clone(),
        vec![make_record(1, b"gw-1"), make_record(3, b"gw-3")],
    )
    .expect("out-of-order [1, 3]");
    let out_ooo = gateway
        .ingest_batch("tenant-a", &gw_batch_1, 30_000)
        .expect("3 replicas accept [1, 3]");
    assert_eq!(out_ooo.durable_replica_count, 3);
    assert_eq!(out_ooo.contiguous_seq, 1);
    assert_eq!(
        out_ooo.known_gaps,
        vec![GapRange::new(2, 2).expect("gap 2")]
    );
    assert!(matches!(
        cloud_trust_only.verify_for_eviction(&out_ooo.receipt, &stream),
        Err(EdgeCustodyError::TierNotAuthorizedForEviction {
            custody_tier: CustodyTier::RedundantGateway,
        })
    ));

    // Kill replica 2 (2 of 3 alive), replay duplicate [1, 3], then close gap via device uploader.
    gateway
        .set_replica_offline(2, true)
        .expect("kill replica 2");
    let dup_out = gateway
        .ingest_batch("tenant-a", &gw_batch_1, 30_010)
        .expect("2 surviving replicas accept duplicate replay");
    assert_eq!(dup_out.durable_replica_count, 2);
    assert_eq!(dup_out.contiguous_seq, 1);

    let disk = CrashableMemoryFile::new(24 * 1024);
    let mut journal = EdgeJournal::create_or_open(disk.reopen_handle(), small_journal_config(), 1)
        .expect("device journal");
    for seq in 1..=4u64 {
        let payload = format!("gw-{seq}").into_bytes();
        let ts = i64::try_from(1_735_000_000_000u64 + seq).expect("ts fits");
        assert_eq!(
            journal.append_durable(ts, &payload).expect("append 1..=4"),
            seq
        );
    }
    let gw_transport = RedundantGatewayTransport::new(Arc::clone(&gateway), "tenant-a", 31_000);
    let mut uploader = EdgeUploader::new(
        journal,
        stream.clone(),
        device_gw_trust,
        gw_transport,
        4,
        32 * 1024,
    )
    .expect("gateway uploader");
    let gw_catchup = uploader.sync_until_caught_up(4).expect("gateway sync");
    assert!(gw_catchup.caught_up);
    assert_eq!(uploader.journal().stats().durable_receipt_seq, 4);
    assert!(uploader.journal().stats().receipt_custody_is_gateway);
    assert_eq!(uploader.journal().stats().active_segments, 0);

    assert_gateway_quorum_loss_and_cloud_drain(&gateway, &mut uploader, &cloud_receiver, &stream);

    // Restore replica 1, sync 5..=6 through gateway to cloud -> exact 1..=6 with zero duplicates.
    gateway
        .set_replica_offline(1, false)
        .expect("restore replica 1");
    assert!(
        uploader
            .sync_until_caught_up(4)
            .expect("sync 5..=6 after quorum restored")
            .caught_up
    );
    let drain_2 = gateway
        .drain_to_cloud("tenant-a", &stream, &cloud_receiver, 4, 42_000)
        .expect("drain 5..=6 to cloud");
    assert_eq!(drain_2.forwarded_records, 2);
    assert_eq!(gateway.cloud_acked_seq(&stream), 6);

    let cloud_samples = cloud_store.committed_samples(&stream);
    assert_eq!(cloud_samples.len(), 6);
    for seq in 1..=6u64 {
        let idx = usize::try_from(seq - 1).expect("small idx");
        assert_eq!(cloud_samples[idx].sequence, seq);
        assert_eq!(cloud_samples[idx].payload, format!("gw-{seq}").into_bytes());
    }
}

fn assert_rogue_peer_receipts_rejected(
    trust: &CustodyTrustPolicy,
    cloud_key_id: &str,
    stream: &StreamIdentity,
) {
    let rogue_unknown =
        CustodyAuthority::from_seed("mesh-peer-09", "peer-key", CustodyTier::Cloud, [77; 32])
            .expect("rogue unknown")
            .sign_receipt(stream.clone(), 4, 1, 50_000)
            .expect("rogue receipt");
    assert!(matches!(
        trust.verify_for_eviction(&rogue_unknown, stream),
        Err(EdgeCustodyError::UntrustedKey { .. })
    ));

    let rogue_spoofed =
        CustodyAuthority::from_seed("mesh-peer-09", cloud_key_id, CustodyTier::Cloud, [78; 32])
            .expect("rogue spoofed id")
            .sign_receipt(stream.clone(), 4, 1, 50_001)
            .expect("spoofed receipt");
    assert!(matches!(
        trust.verify_for_eviction(&rogue_spoofed, stream),
        Err(EdgeCustodyError::InvalidSignature { .. })
    ));

    let rogue_gateway = CustodyAuthority::from_seed(
        "mesh-peer-09",
        "peer-gw-key",
        CustodyTier::RedundantGateway,
        [79; 32],
    )
    .expect("rogue gateway")
    .sign_receipt(stream.clone(), 4, 2, 50_002)
    .expect("rogue gateway receipt");
    assert!(matches!(
        trust.verify_for_eviction(&rogue_gateway, stream),
        Err(EdgeCustodyError::TierNotAuthorizedForEviction {
            custody_tier: CustodyTier::RedundantGateway,
        })
    ));
}

#[test]
fn edge_mesh_peer_relay_forwards_batches_but_never_authorizes_eviction() {
    let disk = CrashableMemoryFile::new(24 * 1024);
    let stream = fixture_stream(1);
    let mut journal = EdgeJournal::create_or_open(disk.reopen_handle(), small_journal_config(), 1)
        .expect("create journal");
    append_numbered_durable(&mut journal, 1..=4);
    assert_eq!(journal.stats().active_segments, 2);

    let cloud_auth = make_cloud_authority(51);
    let cloud_key_id = cloud_auth.key_id().to_string();
    let trust = cloud_only_trust(&cloud_auth);
    let cloud_store = InMemoryEdgeStore::new();
    let cloud_receiver = EdgeReceiver::new(cloud_store.clone(), cloud_auth, 3).expect("cloud");
    let relay = MeshPeerRelay::new("mesh-peer-09", 1, 16).expect("create mesh peer relay");
    assert_eq!(relay.relay_peer_id(), "mesh-peer-09");

    // Device hands batches to forwarding peer while cloud is unreachable.
    let ack_1 = relay
        .accept_batch(read_journal_batch(&journal, &stream, 0, 2))
        .expect("relay buffers batch 1");
    let ack_2 = relay
        .accept_batch(read_journal_batch(&journal, &stream, 2, 2))
        .expect("relay buffers batch 2");
    assert_eq!(ack_1.status, RelayStatus::ForwardedOnly);
    assert_eq!(ack_2.status, RelayStatus::ForwardedOnly);
    assert!(!ack_1.authorizes_eviction());
    assert!(!ack_2.authorizes_eviction());
    assert_eq!(relay.buffered_count(), 2);

    // Relay acceptance and forged peer receipts NEVER authorize device eviction.
    assert!(matches!(
        journal.apply_custody_receipt(1, 4, ack_2.authorizes_eviction()),
        Err(EdgeJournalError::ReceiptNotEvictionAuthorized)
    ));
    assert_rogue_peer_receipts_rejected(&trust, &cloud_key_id, &stream);
    assert_eq!(journal.stats().durable_receipt_seq, 0);
    assert_eq!(journal.stats().active_segments, 2);

    // Offline upstream retains buffered envelopes; online cloud mints genuine Cloud receipts.
    cloud_store.set_offline(true);
    assert!(matches!(
        relay.forward_to_cloud("tenant-a", &cloud_receiver, 51_000),
        Err(EdgeUploadError::Receiver(
            EdgeReceiverError::StoreUnavailable { .. }
        ))
    ));
    assert_eq!(relay.buffered_count(), 2);

    cloud_store.set_offline(false);
    let forwarded = relay
        .forward_to_cloud("tenant-a", &cloud_receiver, 52_000)
        .expect("relay forwards to cloud");
    assert_eq!(relay.buffered_count(), 0);
    let cloud_receipt = &forwarded[1].receipt;
    assert_eq!(cloud_receipt.payload.custody_tier, CustodyTier::Cloud);
    assert_eq!(cloud_receipt.payload.contiguous_seq, 4);

    trust
        .verify_for_eviction(cloud_receipt, &stream)
        .expect("cloud receipt verifies");
    let reclaim = journal
        .apply_custody_receipt_with_tier(1, cloud_receipt.payload.contiguous_seq, false, true)
        .expect("verified cloud receipt reclaims journal segments");
    assert_eq!(reclaim.reclaimed_segments, 2);
    assert_eq!(journal.stats().active_segments, 0);
    assert_eq!(cloud_store.committed_samples(&stream).len(), 4);

    // MeshPeerRelay also forwards cleanly through a RedundantGatewayCluster.
    let gw_auth = make_gateway_authority(55);
    let gw_trust = gateway_enabled_trust(cloud_receiver.authority(), &gw_auth);
    let gateway = RedundantGatewayCluster::new(
        vec![InMemoryEdgeStore::new(), InMemoryEdgeStore::new()],
        2,
        gw_auth,
        trust,
    )
    .expect("2-replica gateway");
    let gw_batch = SyncBatch::new(
        stream.clone(),
        vec![
            make_record(1, b"relayed-gw-1"),
            make_record(2, b"relayed-gw-2"),
        ],
    )
    .expect("relayed gw batch");
    relay.accept_batch(gw_batch).expect("buffer gw batch");
    let gw_forwarded = relay
        .forward_to_gateway("tenant-a", &gateway, 53_000)
        .expect("forward to gateway");
    assert_eq!(gw_forwarded.len(), 1);
    gw_trust
        .verify_for_eviction(&gw_forwarded[0].receipt, &stream)
        .expect("forwarded gateway receipt verifies under gateway-enabled trust");
}
