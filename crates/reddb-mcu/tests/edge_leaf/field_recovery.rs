use super::*;
use reddb_mcu::file::edge_journal::ReclaimOutcome;
use reddb_wire::edge_sync::SampleRecord;

fn readings(count: u8, bytes: usize) -> Vec<SampleRecord> {
    (1..=count)
        .map(|n| {
            let payload = (0..=u8::MAX)
                .cycle()
                .take(bytes)
                .map(|byte| byte.wrapping_add(n))
                .collect();
            let time = 1_700_000_000_000_000_123 + i64::from(n) * 10_000_000;
            SampleRecord::new(u64::from(n), time, payload).expect("valid reading")
        })
        .collect()
}

fn capture(
    sensor: &mut Sensor<impl VfsFile>,
    rows: &[SampleRecord],
) -> Result<(), EdgeJournalError> {
    for row in rows {
        assert_eq!(
            sensor.append(row.event_time_ns, &row.payload)?,
            row.sequence
        );
    }
    Ok(())
}

fn assert_pending(
    sensor: &Sensor<impl VfsFile>,
    durable: u64,
    expected: &[SampleRecord],
) -> Result<(), EdgeJournalError> {
    let stats = sensor.stats();
    let count = u64::try_from(expected.len()).expect("small fixture");
    assert_eq!(stats.durable_receipt_seq, durable);
    assert_eq!(stats.next_seq, durable + count + 1);
    assert_eq!(stats.unacked_sample_count, count);
    assert_eq!(
        stats.oldest_unacked_seq,
        expected.first().map_or(0, |r| r.sequence)
    );

    let mut remaining = expected.iter();
    let mut after = 0;
    loop {
        let page = sensor.read_pending(after, MAX_BATCH_RECORDS)?;
        if page.is_empty() {
            break;
        }
        for sample in page {
            let row = remaining.next().expect("unexpected pending sample");
            assert_eq!(sample.generation, stream().generation);
            assert_eq!(sample.sequence, row.sequence);
            assert_eq!(sample.event_time_ns, row.event_time_ns);
            assert_eq!(sample.payload, row.payload);
            after = sample.sequence;
        }
    }
    assert_eq!(remaining.len(), 0);
    Ok(())
}

fn checked_upload(sensor: &mut Sensor<impl VfsFile>, expected: &[SampleRecord]) -> Upload {
    let upload = prepare(sensor, 0);
    let batch = decode_sync_batch_json(upload.body()).expect("valid sensor batch");
    assert_eq!(batch.stream, stream());
    assert_eq!(batch.records, expected);
    upload
}

fn confirm(
    sensor: &mut Sensor<impl VfsFile>,
    upload: Upload,
    through: u64,
) -> Result<ReclaimOutcome, EdgeJournalError> {
    let ack = receipt(stream(), through, CustodyTier::Cloud, 2, 7);
    let result = sensor.finish_upload(0, upload, Ok((200, &ack)))?;
    let Progress::Confirmed(outcome) = result else {
        panic!("expected custody through {through}, got {result:?}");
    };
    assert!(outcome.receipt_advanced);
    Ok(outcome)
}

fn assert_full(sensor: &mut Sensor<impl VfsFile>, blocked: &SampleRecord) {
    let stats = sensor.stats();
    assert_eq!(stats.active_segments, stats.total_segments);
    assert!(matches!(
        sensor.append(blocked.event_time_ns, &blocked.payload),
        Err(EdgeJournalError::BufferFull { .. })
    ));
    assert_eq!(sensor.stats().next_seq, blocked.sequence);
}

#[test]
fn full_ring_reuses_only_the_covered_segment_after_reboot() -> Result<(), EdgeJournalError> {
    let dir = tempfile::tempdir()?;
    let rows = readings(21, 512);
    let mut sensor = open(&dir, Destination::ReplicatedCloud);
    assert!(matches!(
        sensor.prepare_upload(0, false)?,
        Preparation::Progress(Progress::Offline)
    ));
    capture(&mut sensor, &rows[..14])?;
    let blocked = &rows[14];
    assert_full(&mut sensor, blocked);
    drop(sensor);

    for (status, copies, signer, reason) in [
        (202, 2, 7, RetryReason::Http(202)),
        (200, 1, 7, RetryReason::InsufficientCustody),
        (200, 2, 8, RetryReason::InvalidReceipt),
    ] {
        let mut sensor = open(&dir, Destination::ReplicatedCloud);
        assert_pending(&sensor, 0, &rows[..14])?;
        for batch in rows[..6].chunks_exact(2) {
            let upload = checked_upload(&mut sensor, batch);
            assert_eq!(
                sensor.finish_upload(0, upload, Ok((202, QUEUED)))?,
                Progress::Retry {
                    reason: RetryReason::Http(202),
                    after_ms: 0
                }
            );
        }
        let upload = checked_upload(&mut sensor, &rows[6..8]);
        let ack = receipt(stream(), 8, CustodyTier::Cloud, copies, signer);
        assert!(matches!(
            sensor.finish_upload(0, upload, Ok((status, &ack)))?,
            Progress::Retry { reason: actual, .. } if actual == reason
        ));
        assert_full(&mut sensor, blocked);
        assert_pending(&sensor, 0, &rows[..14])?;
    }

    let mut sensor = open(&dir, Destination::ReplicatedCloud);
    for batch in rows[..6].chunks_exact(2) {
        let upload = checked_upload(&mut sensor, batch);
        let outcome = confirm(&mut sensor, upload, batch[1].sequence)?;
        assert_eq!(outcome.reclaimed_segments, 0);
    }
    drop(sensor);
    let mut sensor = open(&dir, Destination::ReplicatedCloud);
    assert_full(&mut sensor, blocked);
    assert_pending(&sensor, 6, &rows[6..14])?;
    let upload = checked_upload(&mut sensor, &rows[6..8]);
    assert_eq!(confirm(&mut sensor, upload, 7)?.reclaimed_segments, 1);
    capture(&mut sensor, &rows[14..])?;
    drop(sensor);

    assert_eq!(
        std::fs::metadata(dir.path().join("samples"))?.len(),
        16 * 1024
    );
    let mut sensor = open(&dir, Destination::ReplicatedCloud);
    assert_eq!(sensor.stats().dropped_samples_total, 5);
    assert_eq!(sensor.stats().active_segments, 2);
    assert_pending(&sensor, 7, &rows[7..])?;
    for batch in rows[7..].chunks_exact(2) {
        let upload = checked_upload(&mut sensor, batch);
        let outcome = confirm(&mut sensor, upload, batch[1].sequence)?;
        assert_eq!(outcome.durable_receipt_seq, batch[1].sequence);
    }
    assert_eq!(sensor.stats().active_segments, 0);
    assert_pending(&sensor, 21, &[])
}

fn deliver(upload: &Upload, received: &mut Vec<SampleRecord>) -> u64 {
    let batch = decode_sync_batch_json(upload.body()).expect("valid sensor batch");
    assert_eq!(batch.stream, stream());
    for row in batch.records {
        let index = usize::try_from(row.sequence - 1).expect("small fixture");
        if let Some(previous) = received.get(index) {
            assert_eq!(
                previous, &row,
                "retry changed a previously delivered reading"
            );
        } else {
            assert_eq!(index, received.len(), "gap in deliveries");
            received.push(row);
        }
    }
    received.last().expect("nonempty delivery").sequence
}

#[test]
fn delayed_receipt_after_reboot_preserves_logical_readings() -> Result<(), EdgeJournalError> {
    let dir = tempfile::tempdir()?;
    let rows = readings(15, 32);
    let mut received = Vec::new();
    let mut sensor = open(&dir, Destination::ReplicatedCloud);
    capture(&mut sensor, &rows[..11])?;
    let first = prepare_from(&mut sensor, 0, 1);
    let watermark = deliver(&first, &mut received);
    assert_eq!(watermark, 4);
    let delayed = receipt(stream(), watermark, CustodyTier::Cloud, 2, 7);
    assert!(matches!(
        sensor.finish_upload(0, first, Err(io::ErrorKind::TimedOut.into()))?,
        Progress::Retry {
            reason: RetryReason::Transport,
            ..
        }
    ));
    drop(sensor);

    let mut sensor = open(&dir, Destination::ReplicatedCloud);
    assert_pending(&sensor, 0, &rows[..11])?;
    let retry = prepare_from(&mut sensor, 0, 1);
    assert_eq!(deliver(&retry, &mut received), 4);
    assert_eq!(
        sensor.finish_upload(0, retry, Ok((202, QUEUED)))?,
        Progress::Retry {
            reason: RetryReason::Http(202),
            after_ms: 0
        }
    );
    let next = prepare_from(&mut sensor, 0, 5);
    assert_eq!(deliver(&next, &mut received), 8);
    assert_eq!(confirm(&mut sensor, next, 6)?.durable_receipt_seq, 6);
    drop(sensor);

    let mut sensor = open(&dir, Destination::ReplicatedCloud);
    assert_pending(&sensor, 6, &rows[6..11])?;
    let lost = checked_upload(&mut sensor, &rows[6..10]);
    assert!(matches!(
        sensor.finish_upload(0, lost, Err(io::ErrorKind::NotConnected.into()))?,
        Progress::Retry {
            reason: RetryReason::Transport,
            ..
        }
    ));
    assert!(matches!(
        sensor.prepare_upload(0, false)?,
        Preparation::Progress(Progress::Offline)
    ));
    capture(&mut sensor, &rows[11..])?;
    let retry = prepare_from(&mut sensor, 0, 7);
    assert_eq!(deliver(&retry, &mut received), 10);
    assert_eq!(
        sensor.finish_upload(0, retry, Ok((200, &delayed)))?,
        Progress::Replaying { after_seq: 4 }
    );
    assert_pending(&sensor, 6, &rows[6..])?;

    for (first, through, reclaimed) in [(5, 8, 0), (9, 12, 0), (13, 15, 1)] {
        let upload = prepare_from(&mut sensor, 0, first);
        let watermark = deliver(&upload, &mut received);
        let outcome = confirm(&mut sensor, upload, watermark)?;
        assert_eq!(outcome.durable_receipt_seq, through);
        assert_eq!(outcome.reclaimed_segments, reclaimed);
    }
    assert_eq!(received, rows);
    drop(sensor);

    let mut sensor = open(&dir, Destination::ReplicatedCloud);
    assert_pending(&sensor, 15, &[])?;
    assert!(matches!(
        sensor.prepare_upload(0, true)?,
        Preparation::Progress(Progress::Idle)
    ));
    assert_eq!(sensor.append(42, b"next reading")?, 16);
    Ok(())
}
