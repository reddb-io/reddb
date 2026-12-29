use super::*;
use std::sync::Arc;

#[derive(Clone)]
struct FaultyMemoryFile {
    state: Arc<Mutex<FaultyMemoryState>>,
    cursor: u64,
}

struct FaultyMemoryState {
    capacity_bytes: usize,
    live: Vec<u8>,
    durable: Vec<u8>,
    sync_count: u64,
    fail_after_sync_count: Option<u64>,
}

impl FaultyMemoryFile {
    fn new(capacity_bytes: usize) -> Self {
        Self {
            state: Arc::new(Mutex::new(FaultyMemoryState {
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
        let mut state = self.state.lock().expect("invariant: mock lock");
        state.live = state.durable.clone();
        state.fail_after_sync_count = None;
    }

    fn corrupt_durable_range(&self, offset: usize, bytes: &[u8]) {
        let mut state = self.state.lock().expect("invariant: mock lock");
        let end = offset + bytes.len();
        assert!(
            end <= state.durable.len(),
            "corrupt range within durable file"
        );
        state.durable[offset..end].copy_from_slice(bytes);
        if end <= state.live.len() {
            state.live[offset..end].copy_from_slice(bytes);
        }
    }

    fn durable_slice(&self, offset: usize, len: usize) -> Vec<u8> {
        let state = self.state.lock().expect("invariant: mock lock");
        state.durable[offset..offset + len].to_vec()
    }

    fn fail_after_next_syncs(&self, additional_syncs: u64) {
        let mut state = self.state.lock().expect("invariant: mock lock");
        state.fail_after_sync_count = Some(state.sync_count + additional_syncs);
    }

    fn fail_if_triggered(state: &FaultyMemoryState) -> io::Result<()> {
        if state
            .fail_after_sync_count
            .is_some_and(|limit| state.sync_count >= limit)
        {
            return Err(io::Error::new(
                io::ErrorKind::BrokenPipe,
                "simulated crash after sync barrier",
            ));
        }
        Ok(())
    }
}

impl VfsFile for FaultyMemoryFile {
    fn try_clone(&self) -> io::Result<Self> {
        Ok(Self {
            state: Arc::clone(&self.state),
            cursor: self.cursor,
        })
    }

    fn file_len(&self) -> io::Result<u64> {
        let state = self.state.lock().expect("invariant: mock lock");
        u64::try_from(state.live.len())
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "len overflow"))
    }

    fn set_len(&self, len: u64) -> io::Result<()> {
        let mut state = self.state.lock().expect("invariant: mock lock");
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
        let state = self.state.lock().expect("invariant: mock lock");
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
        let mut state = self.state.lock().expect("invariant: mock lock");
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
        let state = self.state.lock().expect("invariant: mock lock");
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
        let mut state = self.state.lock().expect("invariant: mock lock");
        Self::fail_if_triggered(&state)?;
        state.durable = state.live.clone();
        state.sync_count += 1;
        Ok(())
    }
}

fn small_config() -> EdgeJournalConfig {
    // 24 KiB total, 20% reserved -> ceil(4915.2) = 4916 -> max(8192) = 8192 data_start_offset,
    // leaving 16 KiB usable = 4 segments of 4 KiB each (reserved = 8 KiB = 33.3% >= 20%).
    EdgeJournalConfig {
        total_capacity_bytes: 24 * 1024,
        reserved_percent: 20,
        segment_size_bytes: 4096,
    }
}

#[test]
fn append_bounded_read_restart_and_generation_reset_rejects_stale_receipts() {
    let config = small_config();
    let disk = FaultyMemoryFile::new(24 * 1024);

    let mut journal =
        EdgeJournal::create_or_open(disk.reopen_handle(), config, 1).expect("create journal");
    assert_eq!(journal.stats().generation, 1);
    assert_eq!(journal.stats().next_seq, 1);
    assert_eq!(journal.stats().total_segments, 4);

    for i in 1..=6u64 {
        let payload = format!("sample-{i:04}").into_bytes();
        let seq = journal
            .append_durable(1_000_000 + i64::try_from(i).expect("small i"), &payload)
            .expect("append_durable succeeds");
        assert_eq!(seq, i);
    }

    // Bounded batch reads resume cleanly by record count and byte budget.
    let batch_1 = journal.read_batch(0, 2, 1024).expect("batch 1");
    assert_eq!(batch_1.len(), 2);
    assert_eq!(batch_1[0].sequence, 1);
    assert_eq!(batch_1[1].sequence, 2);

    let batch_2 = journal.read_batch(2, 10, 24).expect("batch 2");
    assert_eq!(batch_2.len(), 2); // 11 bytes each -> 22 <= 24, 33 > 24
    assert_eq!(batch_2[0].sequence, 3);
    assert_eq!(batch_2[1].sequence, 4);

    drop(journal);

    // Reopen preserves generation, monotonic sequence, and every synced sample.
    let mut reopened =
        EdgeJournal::create_or_open(disk.reopen_handle(), config, 99).expect("reopen journal");
    assert_eq!(reopened.stats().generation, 1);
    assert_eq!(reopened.stats().next_seq, 7);
    let seq7 = reopened
        .append_durable(2_000_000, b"sample-0007")
        .expect("seq 7");
    assert_eq!(seq7, 7);

    let all = reopened.read_batch(0, 16, 4096).expect("read all");
    assert_eq!(all.len(), 7);
    assert_eq!(all[6].payload, b"sample-0007");

    // Reset generation: old receipts for generation 1 must never touch generation 2!
    let gen2 = reopened.reset_new_generation().expect("reset generation");
    assert_eq!(gen2, 2);
    assert_eq!(reopened.stats().next_seq, 1);
    assert_eq!(reopened.stats().durable_receipt_seq, 0);
    assert_eq!(reopened.stats().active_segments, 0);

    let new_seq1 = reopened
        .append_durable(3_000_000, b"gen2-sample-1")
        .expect("gen2 sample 1");
    assert_eq!(new_seq1, 1);

    let err = reopened
        .apply_custody_receipt(1, 1, true)
        .expect_err("stale generation 1 receipt must be rejected");
    assert!(matches!(
        err,
        EdgeJournalError::StaleGeneration {
            expected: 2,
            received: 1,
        }
    ));
    assert_eq!(reopened.stats().durable_receipt_seq, 0);
    assert_eq!(reopened.stats().unacked_sample_count, 1);
}

#[test]
fn buffer_full_preserves_unacked_data_reserved_headroom_and_resumes_after_receipt() {
    // 64 KiB total, 20% reserved -> ceil(13107.2) = 13108 -> aligned 16384 data_start_offset
    // -> 12 segments of 4096 bytes each; bytes 8192..16384 are pure reserved headroom.
    let config = EdgeJournalConfig {
        total_capacity_bytes: 64 * 1024,
        reserved_percent: 20,
        segment_size_bytes: 4096,
    };
    let disk = FaultyMemoryFile::new(64 * 1024);
    let mut journal =
        EdgeJournal::create_or_open(disk.reopen_handle(), config, 1).expect("create journal");
    let layout = journal.layout();
    assert_eq!(layout.data_start_offset, 16 * 1024);
    assert_eq!(layout.segment_count, 12);

    // Each 1900-byte payload + 44 overhead = 1944 bytes -> 2 samples per 4096-byte segment
    // (128 header + 2 * 1944 = 4016 <= 4096; 3rd does not fit) -> 24 samples fill 12 segments.
    let payload = vec![0x5a; 1900];
    for expected_seq in 1..=24u64 {
        let seq = journal
            .append(i64::try_from(expected_seq).expect("small seq"), &payload)
            .expect("append within capacity");
        assert_eq!(seq, expected_seq);
    }
    journal.flush().expect("flush full buffer");
    assert_eq!(journal.stats().active_segments, 12);
    assert_eq!(
        journal.stats().used_segment_bytes,
        layout.usable_budget_bytes
    );

    // Appending past capacity must NOT overwrite unacked data, must increment dropped counter.
    for expected_drops in 1..=3u64 {
        let err = journal
            .append(999, &payload)
            .expect_err("full buffer must reject append");
        assert!(matches!(
            err,
            EdgeJournalError::BufferFull {
                usable_bytes,
                used_bytes,
                dropped_samples_total,
            } if usable_bytes == layout.usable_budget_bytes
                && used_bytes == layout.usable_budget_bytes
                && dropped_samples_total == expected_drops
        ));
    }
    assert_eq!(journal.stats().dropped_samples_total, 3);
    assert_eq!(journal.stats().next_seq, 25);

    // Reserved headroom between superblocks (8192) and data_start_offset (16384) untouched!
    let headroom = disk.durable_slice(8192, 8192);
    assert!(
        headroom.iter().all(|&b| b == 0),
        "reserved headroom must never be touched by segment writes"
    );

    // Non-eviction-authorizing receipt (mesh relay or disallowed gateway) must not free space.
    let relay_err = journal
        .apply_custody_receipt(1, 24, false)
        .expect_err("non-authorizing receipt rejected");
    assert!(matches!(
        relay_err,
        EdgeJournalError::ReceiptNotEvictionAuthorized
    ));
    assert_eq!(journal.stats().active_segments, 12);
    assert_eq!(journal.stats().durable_receipt_seq, 0);

    // All 24 original unacked samples remain completely intact!
    let retained = journal.read_batch(0, 64, 1024 * 1024).expect("read all 24");
    assert_eq!(retained.len(), 24);
    assert_eq!(retained[0].sequence, 1);
    assert_eq!(retained[23].sequence, 24);

    // Apply valid custody receipt covering first 4 samples (first 2 segments).
    let outcome = journal
        .apply_custody_receipt(1, 4, true)
        .expect("valid receipt reclaims covered segments");
    assert!(outcome.receipt_advanced);
    assert_eq!(outcome.durable_receipt_seq, 4);
    assert_eq!(outcome.reclaimed_segments, 2);
    assert_eq!(outcome.reclaimed_bytes, 2 * 4096);
    assert_eq!(journal.stats().active_segments, 10);

    // Appends resume cleanly after space is freed, and dropped counter persists across restart.
    let seq25 = journal
        .append_durable(25, b"resumed-after-reclaim")
        .expect("append resumes after reclaim");
    assert_eq!(seq25, 25);
    drop(journal);

    let reopened =
        EdgeJournal::create_or_open(disk.reopen_handle(), config, 1).expect("reopen after reclaim");
    assert_eq!(reopened.stats().dropped_samples_total, 3);
    assert_eq!(reopened.stats().durable_receipt_seq, 4);
    assert_eq!(reopened.stats().next_seq, 26);
    let unacked = reopened
        .read_batch(4, 64, 1024 * 1024)
        .expect("read unacked after reopen");
    assert_eq!(unacked.len(), 21);
    assert_eq!(unacked[0].sequence, 5);
    assert_eq!(unacked[20].sequence, 25);
    assert_eq!(unacked[20].payload, b"resumed-after-reclaim");
}

#[test]
fn edge_journal_power_cut_and_torn_write_preserves_unacked_samples_and_receipt_floor() {
    let config = small_config();
    let disk = FaultyMemoryFile::new(24 * 1024);

    let mut journal =
        EdgeJournal::create_or_open(disk.reopen_handle(), config, 1).expect("create journal");
    let payload = vec![0x33; 1500]; // 2 records per 4 KiB segment

    // Sync 4 samples across segments 0 and 1, then receipt segment 0 (seq 1..=2).
    for seq in 1..=4u64 {
        assert_eq!(
            journal
                .append_durable(100 + i64::try_from(seq).expect("small seq"), &payload)
                .expect("durable append"),
            seq
        );
    }
    let reclaim = journal
        .apply_custody_receipt(1, 2, true)
        .expect("receipt seq 2");
    assert_eq!(reclaim.reclaimed_segments, 1);

    // Append seq 5 durably (now active: seg 1 [3,4,5]).
    assert_eq!(
        journal
            .append_durable(105, b"synced-tail-sample-5")
            .expect("durable seq 5"),
        5
    );
    let pre_crash_stats = journal.stats();
    let inactive_sb_slot = journal.active_superblock_slot ^ 1;
    let tail_seg_idx = journal.tail_segment_index;
    let tail_valid_bytes = usize::try_from(
        journal
            .segments
            .back()
            .expect("invariant: tail exists")
            .valid_bytes,
    )
    .expect("fits usize");
    let tail_seg_offset =
        usize::try_from(journal.layout().segment_offset(tail_seg_idx)).expect("fits usize");

    // Append an UNSYNCED sample 6 (not flushed) before power dies.
    assert_eq!(
        journal
            .append(106, b"unsynced-lost-on-power-cut")
            .expect("unsynced append"),
        6
    );
    drop(journal);

    // Simulate power cut dropping unsynced writes AND leaving BOTH:
    // 1) a torn write in the inactive superblock slot, and
    // 2) a torn partial record written at the tail of the active segment.
    disk.power_cut();
    let torn_sb_offset =
        usize::try_from(u64::from(inactive_sb_slot) * EDGE_JOURNAL_SUPERBLOCK_BYTES)
            .expect("fits usize");
    let mut torn_sb = [0xeeu8; 128];
    torn_sb[0..8].copy_from_slice(&SUPERBLOCK_MAGIC);
    disk.corrupt_durable_range(torn_sb_offset, &torn_sb);

    let mut torn_tail_record = Vec::new();
    torn_tail_record.extend_from_slice(&RECORD_MAGIC);
    torn_tail_record.extend_from_slice(&64u32.to_le_bytes()); // declared 64B payload
    torn_tail_record.extend_from_slice(&[0xffu8; 20]); // truncated + bad CRC
    disk.corrupt_durable_range(tail_seg_offset + tail_valid_bytes, &torn_tail_record);

    // Reopen must recover exact prior superblock, receipt floor, and every synced sample.
    let mut recovered = EdgeJournal::create_or_open(disk.reopen_handle(), config, 1)
        .expect("recover cleanly from torn superblock and torn tail record");
    assert_eq!(recovered.stats().generation, pre_crash_stats.generation);
    assert_eq!(
        recovered.stats().durable_receipt_seq,
        pre_crash_stats.durable_receipt_seq
    );
    assert_eq!(recovered.stats().next_seq, pre_crash_stats.next_seq);
    assert_eq!(recovered.stats().unacked_sample_count, 3);

    let unacked = recovered
        .read_batch(2, 16, 16 * 1024)
        .expect("read unacked");
    assert_eq!(unacked.len(), 3);
    assert_eq!(unacked[0].sequence, 3);
    assert_eq!(unacked[1].sequence, 4);
    assert_eq!(unacked[2].sequence, 5);
    assert_eq!(unacked[2].payload, b"synced-tail-sample-5");

    // Subsequent durable append cleanly overwrites the torn tail and survives another restart.
    let seq6 = recovered
        .append_durable(206, b"clean-post-recovery-6")
        .expect("append after recovery");
    assert_eq!(seq6, 6);
    drop(recovered);

    let reopened_again = EdgeJournal::create_or_open(disk.reopen_handle(), config, 1)
        .expect("reopen after post-recovery append");
    let after = reopened_again
        .read_batch(2, 16, 16 * 1024)
        .expect("read after second reopen");
    assert_eq!(after.len(), 4);
    assert_eq!(after[3].sequence, 6);
    assert_eq!(after[3].payload, b"clean-post-recovery-6");
}

#[test]
fn edge_journal_crash_between_receipt_persist_and_segment_reclaim_is_idempotent() {
    let config = small_config();
    let disk = FaultyMemoryFile::new(24 * 1024);

    let mut journal =
        EdgeJournal::create_or_open(disk.reopen_handle(), config, 1).expect("create journal");
    let payload = vec![0x77; 1500]; // 2 samples per 4 KiB segment

    // Fill 2 segments (seg 0: seq 1..=2, seg 1: seq 3..=4).
    for seq in 1..=4u64 {
        assert_eq!(
            journal
                .append_durable(500 + i64::try_from(seq).expect("small seq"), &payload)
                .expect("durable append"),
            seq
        );
    }
    assert_eq!(journal.stats().active_segments, 2);

    // Inject a crash immediately AFTER Phase 1 superblock receipt `sync_all()` succeeds
    // and BEFORE Phase 2 segment reclamation can persist its superblock update.
    disk.fail_after_next_syncs(1);
    let crash_err = journal
        .apply_custody_receipt(1, 2, true)
        .expect_err("Phase 2 must fail on simulated crash after Phase 1 sync");
    assert!(matches!(crash_err, EdgeJournalError::Io(_)));
    drop(journal);

    // Power cycle drops any unsynced Phase 2 writes; Phase 1 receipt superblock is durable.
    disk.power_cut();
    let mut recovered = EdgeJournal::create_or_open(disk.reopen_handle(), config, 1)
        .expect("reopen after crash between receipt persist and reclaim");
    assert_eq!(recovered.stats().durable_receipt_seq, 2);
    assert_eq!(recovered.stats().active_segments, 2);
    assert_eq!(recovered.stats().unacked_sample_count, 2);

    // Unacked data above contiguous_seq (3, 4) is 100% intact!
    let unacked = recovered
        .read_batch(2, 16, 16 * 1024)
        .expect("read unacked");
    assert_eq!(unacked.len(), 2);
    assert_eq!(unacked[0].sequence, 3);
    assert_eq!(unacked[1].sequence, 4);

    // Replaying the same receipt finishes segment reclamation cleanly without advancing floor.
    let replay_outcome = recovered
        .apply_custody_receipt(1, 2, true)
        .expect("replay finishes reclamation");
    assert!(!replay_outcome.receipt_advanced);
    assert_eq!(replay_outcome.durable_receipt_seq, 2);
    assert_eq!(replay_outcome.reclaimed_segments, 1);
    assert_eq!(replay_outcome.reclaimed_bytes, 4096);
    assert_eq!(recovered.stats().active_segments, 1);

    // Second replay is a strict no-op (idempotent) and unacked samples remain intact.
    let noop_outcome = recovered
        .apply_custody_receipt(1, 2, true)
        .expect("second replay is idempotent no-op");
    assert!(!noop_outcome.receipt_advanced);
    assert_eq!(noop_outcome.reclaimed_segments, 0);
    assert_eq!(noop_outcome.reclaimed_bytes, 0);

    let unacked_after = recovered
        .read_batch(2, 16, 16 * 1024)
        .expect("unacked samples survive reclamation");
    assert_eq!(unacked_after.len(), 2);
    assert_eq!(unacked_after[0].sequence, 3);
    assert_eq!(unacked_after[1].sequence, 4);
}

#[test]
fn edge_journal_adr0089_sizing_and_drain_slower_than_ingest_respects_reserved_headroom() {
    // ADR 0089 qualification math: decimal 1 GB device with 20% reserved -> ~800 MB usable.
    let one_gb_config = EdgeJournalConfig::new(1_000_000_000);
    let one_gb_layout = one_gb_config.layout().expect("1 GB layout valid");
    assert_eq!(
        one_gb_layout.usable_budget_bytes + one_gb_layout.reserved_budget_bytes,
        1_000_000_000
    );
    assert!(one_gb_layout.reserved_budget_bytes >= 200_000_000);
    assert!(one_gb_layout.usable_budget_bytes <= 800_000_000);
    assert!(one_gb_layout.usable_budget_bytes >= 799_000_000);

    // Raw upper bound at 6,000 B/s is ~37 hours (133,333 s); 24h backlog (518.4 MB) draining
    // at 16,000 B/s while 6,000 B/s arrives (net 10,000 B/s) takes 51,840 s = 14.4 hours.
    let raw_offline_seconds = one_gb_layout.usable_budget_bytes / 6_000;
    assert!((133_000..=134_000).contains(&raw_offline_seconds));
    let backlog_24h_bytes: u64 = 24 * 3600 * 6_000;
    assert_eq!(backlog_24h_bytes, 518_400_000);
    let drain_seconds = backlog_24h_bytes / (16_000 - 6_000);
    assert_eq!(drain_seconds, 51_840); // 14.4 * 3600

    // Scaled drain-slower-than-ingest simulation: ingest 3 samples/tick, confirm 1 sample/tick.
    // 48 KiB with 20% reserved -> data_start_offset = 12 KiB (4 KiB pure headroom after A/B).
    let config = EdgeJournalConfig {
        total_capacity_bytes: 48 * 1024,
        reserved_percent: 20,
        segment_size_bytes: 4096,
    };
    let disk = FaultyMemoryFile::new(48 * 1024);
    let mut journal =
        EdgeJournal::create_or_open(disk.reopen_handle(), config, 1).expect("create journal");
    let layout = journal.layout();
    assert!(layout.reserved_budget_bytes >= (48 * 1024 * 20) / 100);
    assert_eq!(layout.data_start_offset, 12 * 1024);

    let payload = vec![0x11; 1200]; // 3 samples per 4 KiB segment
    let mut hit_buffer_full = false;
    let mut confirmed_seq = 0u64;

    for tick in 0..40u64 {
        for sub in 0..3u64 {
            match journal.append(
                i64::try_from(tick * 10 + sub).expect("small tick"),
                &payload,
            ) {
                Ok(_) => {}
                Err(EdgeJournalError::BufferFull { .. }) => {
                    hit_buffer_full = true;
                    break;
                }
                Err(other) => {
                    panic!("unexpected error during drain-slower-than-ingest: {other}")
                }
            }
        }
        if hit_buffer_full {
            break;
        }
        confirmed_seq += 1;
        journal
            .apply_custody_receipt(1, confirmed_seq, true)
            .expect("slow drain receipt succeeds");
    }

    assert!(
        hit_buffer_full,
        "drain slower than ingest must hit bounded BufferFull"
    );
    assert!(journal.stats().dropped_samples_total >= 1);

    // Reserved headroom beyond control superblocks (8192..data_start_offset) remains pristine.
    let headroom_bytes = layout.data_start_offset - EDGE_JOURNAL_CONTROL_REGION_BYTES;
    let headroom_len = usize::try_from(headroom_bytes).expect("fits usize");
    assert_eq!(headroom_len, 4096);
    let headroom = disk.durable_slice(
        usize::try_from(EDGE_JOURNAL_CONTROL_REGION_BYTES).expect("fits usize"),
        headroom_len,
    );
    assert!(headroom.iter().all(|&b| b == 0));

    // Even at full capacity, persisting a catch-up receipt succeeds via reserved control space.
    let latest_seq = journal.stats().next_seq - 1;
    let catchup = journal
        .apply_custody_receipt(1, latest_seq, true)
        .expect("receipt succeeds even when data ring is full");
    assert!(catchup.reclaimed_segments >= 1);
    assert_eq!(journal.stats().active_segments, 0);
}
