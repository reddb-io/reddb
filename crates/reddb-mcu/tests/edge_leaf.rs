#![cfg(feature = "edge-sync")]

use ed25519_dalek::{Signer, SigningKey};
use reddb_mcu::edge::{
    Destination, Leaf, Preparation, Progress, RetryReason, Sensor, StreamIdentity, Upload,
    MAX_BATCH_BYTES, MAX_BATCH_RECORDS, MAX_REPLY_BYTES,
};
use reddb_mcu::file::{edge_journal::EdgeJournalError, OpenMode, StdVfs, Vfs, VfsFile};
use reddb_wire::edge_sync::{
    decode_sync_batch_json, encode_custody_receipt_json, CustodyReceipt, CustodyReceiptPayload,
    CustodyTier, EDGE_SYNC_PROTOCOL_VERSION,
};
use std::io;

fn stream() -> StreamIdentity {
    StreamIdentity::new("default", "pump-1", "telemetry", 1).unwrap()
}

#[test]
fn refuses_to_relabel_an_existing_journal() {
    let dir = tempfile::tempdir().unwrap();
    let mut leaf = open(&dir, Destination::Standalone);
    leaf.append(1, b"pending").unwrap();
    drop(leaf);
    for id in [
        StreamIdentity::new("other", "pump-1", "telemetry", 1).unwrap(),
        StreamIdentity::new("default", "pump-2", "telemetry", 1).unwrap(),
        StreamIdentity::new("default", "pump-1", "other", 1).unwrap(),
        StreamIdentity::new("default", "pump-1", "telemetry", 2).unwrap(),
    ] {
        let file = StdVfs
            .open(&dir.path().join("samples"), OpenMode::create_keep())
            .unwrap();
        assert!(Leaf::open(
            file,
            16384,
            id,
            Destination::Standalone,
            SigningKey::from_bytes(&[7; 32]).verifying_key().to_bytes()
        )
        .is_err());
    }
    assert_eq!(
        open(&dir, Destination::Standalone)
            .stats()
            .unacked_sample_count,
        1
    );
}

#[test]
fn replays_retained_gaps_but_reports_a_missing_reclaimed_prefix() {
    let dir = tempfile::tempdir().unwrap();
    let mut leaf = open(&dir, Destination::Standalone);
    for i in 1..=5 {
        leaf.append(i, b"pending").unwrap();
    }
    let mut scratch = [0; MAX_REPLY_BYTES];
    for (seq, first) in [(2, 1), (0, 3), (4, 1), (5, 5)] {
        let ack = receipt(stream(), seq, CustodyTier::Cloud, 1, 7);
        let p = leaf
            .tick(0, true, &mut scratch, |_, body, target| {
                assert_eq!(
                    decode_sync_batch_json(body).unwrap().records[0].sequence,
                    first
                );
                answer(&ack, target)
            })
            .unwrap();
        if seq == 0 {
            assert_eq!(p, Progress::Replaying { after_seq: 0 });
            assert_eq!(leaf.stats().durable_receipt_seq, 2);
        }
    }
    leaf.append(6, b"new").unwrap();
    let ack = receipt(stream(), 0, CustodyTier::Cloud, 1, 7);
    leaf.tick(1, true, &mut scratch, |_, _, target| answer(&ack, target))
        .unwrap();
    assert_eq!(
        leaf.tick(2, true, &mut scratch, |_, _, _| panic!())
            .unwrap(),
        Progress::RepairRequired { missing_from: 1 }
    );
    assert_eq!(leaf.stats().unacked_sample_count, 1);
    let rejection = leaf
        .tick(3, true, &mut scratch, |_, _, _| Ok((400, 0)))
        .unwrap();
    assert_eq!(rejection, Progress::Rejected { status: 400 });
    assert_eq!(leaf.stats().unacked_sample_count, 1);
}

fn open(dir: &tempfile::TempDir, mode: Destination) -> Leaf<impl VfsFile> {
    let file = StdVfs
        .open(&dir.path().join("samples"), OpenMode::create_keep())
        .unwrap();
    Sensor::open(
        file,
        16384,
        stream(),
        mode,
        SigningKey::from_bytes(&[7; 32]).verifying_key().to_bytes(),
    )
    .unwrap()
}

fn receipt(
    stream: StreamIdentity,
    seq: u64,
    tier: CustodyTier,
    copies: u16,
    signer: u8,
) -> Vec<u8> {
    let payload = CustodyReceiptPayload {
        protocol_version: EDGE_SYNC_PROTOCOL_VERSION,
        custody_tier: tier,
        authority_id: "node-a".into(),
        key_id: "key-a".into(),
        stream,
        contiguous_seq: seq,
        durable_replica_count: copies,
        issued_at_ms: 100,
    };
    let signature = SigningKey::from_bytes(&[signer; 32])
        .sign(&payload.canonical_signing_bytes().unwrap())
        .to_bytes()
        .to_vec();
    encode_custody_receipt_json(&CustodyReceipt::new(payload, signature).unwrap()).unwrap()
}

fn answer(bytes: &[u8], target: &mut [u8]) -> io::Result<(u16, usize)> {
    target[..bytes.len()].copy_from_slice(bytes);
    Ok((200, bytes.len()))
}

#[test]
fn reboots_after_lost_ack_and_only_reclaims_sent_segments() {
    let dir = tempfile::tempdir().unwrap();
    let mut leaf = open(&dir, Destination::ReplicatedCloud);
    for i in 1..=5 {
        leaf.append(i, &[i as u8]).unwrap();
    }
    let mut scratch = [0; MAX_REPLY_BYTES];
    assert_eq!(
        leaf.tick(0, false, &mut scratch, |_, _, _| panic!())
            .unwrap(),
        Progress::Offline
    );
    let mut first = Vec::new();
    let failed = leaf
        .tick(1, true, &mut scratch, |path, body, _| {
            assert_eq!(
                path,
                "/v1/edge/streams/pump-1/telemetry/batches?receipt=required"
            );
            first.extend_from_slice(body);
            Err(io::ErrorKind::TimedOut.into())
        })
        .unwrap();
    assert_eq!(
        failed,
        Progress::Retry {
            reason: RetryReason::Transport,
            after_ms: 500
        }
    );
    assert_eq!(
        leaf.tick(500, true, &mut scratch, |_, _, _| panic!())
            .unwrap(),
        Progress::Waiting
    );
    drop(leaf);
    let mut leaf = open(&dir, Destination::ReplicatedCloud);
    assert_eq!(leaf.stats().unacked_sample_count, 5);
    let ack = receipt(stream(), 5, CustodyTier::Cloud, 2, 7);
    let sent = leaf
        .tick(0, true, &mut scratch, |_, body, target| {
            assert_eq!(body, first);
            assert_eq!(decode_sync_batch_json(body).unwrap().records.len(), 4);
            answer(&ack, target)
        })
        .unwrap();
    assert!(
        matches!(sent, Progress::Confirmed(r) if r.durable_receipt_seq == 4 && r.reclaimed_segments == 0)
    );
    assert_eq!(leaf.stats().unacked_sample_count, 1);
    leaf.tick(1, true, &mut scratch, |_, body, target| {
        assert_eq!(decode_sync_batch_json(body).unwrap().records[0].sequence, 5);
        answer(&ack, target)
    })
    .unwrap();
    assert_eq!(leaf.stats().active_segments, 0);
    drop(leaf);
    let mut leaf = open(&dir, Destination::ReplicatedCloud);
    assert_eq!(
        leaf.tick(0, true, &mut scratch, |_, _, _| panic!())
            .unwrap(),
        Progress::Idle
    );
    assert_eq!(leaf.append(6, b"after reboot").unwrap(), 6);
}

#[test]
fn untrusted_stale_wrong_tier_and_buffered_responses_keep_every_sample() {
    let dir = tempfile::tempdir().unwrap();
    let mut leaf = open(&dir, Destination::ReplicatedCloud);
    leaf.append(123, b"12.3 C").unwrap();
    let mut scratch = [0; MAX_REPLY_BYTES];
    let mut next = 0;
    let mut other = stream();
    other.device = "pump-2".into();
    let mut newer = stream();
    newer.generation += 1;
    for (status, ack) in [
        (202, receipt(stream(), 1, CustodyTier::Cloud, 2, 7)),
        (200, receipt(stream(), 1, CustodyTier::Cloud, 1, 7)),
        (
            200,
            receipt(stream(), 1, CustodyTier::RedundantGateway, 2, 7),
        ),
        (200, receipt(other, 1, CustodyTier::Cloud, 2, 7)),
        (200, receipt(newer, 1, CustodyTier::Cloud, 2, 7)),
        (200, receipt(stream(), 1, CustodyTier::Cloud, 2, 8)),
        (200, receipt(stream(), 0, CustodyTier::Cloud, 2, 7)),
        (200, vec![0]),
    ] {
        let result = leaf
            .tick(next, true, &mut scratch, |_, _, target| {
                answer(&ack, target)?;
                Ok((status, ack.len()))
            })
            .unwrap();
        let Progress::Retry { after_ms, .. } = result else {
            panic!("{result:?}")
        };
        assert!(after_ms <= 30_000);
        next += after_ms;
        assert_eq!(leaf.stats().durable_receipt_seq, 0);
        assert_eq!(leaf.stats().unacked_sample_count, 1);
    }
    leaf.tick(next - 1, false, &mut scratch, |_, _, _| panic!())
        .unwrap();
    let ack = receipt(stream(), 1, CustodyTier::Cloud, 2, 7);
    let result = leaf
        .tick(next - 1, true, &mut scratch, |_, _, target| {
            answer(&ack, target)
        })
        .unwrap();
    assert!(matches!(result, Progress::Confirmed(r) if r.reclaimed_segments == 1));
}

#[test]
fn full_journal_backpressures_until_matching_custody_then_reuses_space() {
    for (mode, tier, copies) in [
        (Destination::Standalone, CustodyTier::Cloud, 1),
        (
            Destination::RedundantGateway,
            CustodyTier::RedundantGateway,
            2,
        ),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let mut leaf = open(&dir, mode);
        let mut scratch = [0; MAX_REPLY_BYTES];
        let data = [42; 1024];
        while leaf.append(42, &data).is_ok() {}
        assert!(matches!(
            leaf.append(42, &data),
            Err(EdgeJournalError::BufferFull { .. })
        ));
        let end = leaf.stats().next_seq;
        for seq in 1..end {
            let ack = receipt(stream(), seq, tier, copies, 7);
            leaf.tick(seq, true, &mut scratch, |_, body, target| {
                let records = decode_sync_batch_json(body).unwrap().records;
                assert_eq!(records.len(), 1);
                assert_eq!(records[0].sequence, seq);
                assert_eq!(records[0].payload, data);
                answer(&ack, target)
            })
            .unwrap();
        }
        assert_eq!(leaf.stats().active_segments, 0);
        assert_eq!(leaf.append(43, &data).unwrap(), end);
    }
}

fn prepare(sensor: &mut Sensor<impl VfsFile>, now_ms: u64) -> Upload {
    match sensor.prepare_upload(now_ms, true).expect("prepare upload") {
        Preparation::Ready(upload) => upload,
        Preparation::Progress(progress) => panic!("expected an upload, got {progress:?}"),
    }
}

#[test]
fn upload_does_not_confirm_samples_appended_in_flight() -> Result<(), EdgeJournalError> {
    let dir = tempfile::tempdir()?;
    let mut sensor = open(&dir, Destination::Standalone);
    sensor.append(10, b"first")?;
    let upload = prepare(&mut sensor, 0);
    sensor.append(20, b"second")?;
    let batch = decode_sync_batch_json(upload.body()).expect("valid upload");
    assert_eq!(batch.stream, stream());
    assert_eq!(batch.records.len(), 1);
    assert_eq!(batch.records[0].payload.as_slice(), b"first");
    let ack = receipt(stream(), 2, CustodyTier::Cloud, 1, 7);
    let result = sensor.finish_upload(1, upload, Ok((200, &ack)))?;
    assert!(matches!(result, Progress::Confirmed(r) if r.durable_receipt_seq == 1));
    drop(sensor);

    let sensor = open(&dir, Destination::Standalone);
    let pending = sensor.read_pending(0, usize::MAX)?;
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].sequence, 2);
    assert_eq!(pending[0].event_time_ns, 20);
    assert_eq!(pending[0].payload.as_slice(), b"second");
    Ok(())
}

#[test]
fn stale_and_overlapping_uploads_preserve_the_active_request() -> Result<(), EdgeJournalError> {
    let dir = tempfile::tempdir()?;
    let mut sensor = open(&dir, Destination::Standalone);
    sensor.append(1, b"sample")?;
    let stale = prepare(&mut sensor, 0);
    drop(sensor);

    let mut sensor = open(&dir, Destination::Standalone);
    let active = prepare(&mut sensor, 1);
    let ack = receipt(stream(), 1, CustodyTier::Cloud, 1, 7);
    assert!(sensor.finish_upload(2, stale, Ok((200, &ack))).is_err());
    assert!(sensor.prepare_upload(2, true).is_err());
    assert!(sensor
        .tick(2, false, &mut [0; MAX_REPLY_BYTES], |_, _, _| panic!())
        .is_err());
    assert_eq!(sensor.stats().durable_receipt_seq, 0);
    drop(active);
    let retry = prepare(&mut sensor, 3);
    assert!(matches!(
        sensor.finish_upload(4, retry, Ok((200, &ack)))?,
        Progress::Confirmed(_)
    ));
    Ok(())
}

#[test]
fn split_upload_rejects_foreign_and_oversized_receipts() -> Result<(), EdgeJournalError> {
    let dir = tempfile::tempdir()?;
    let mut sensor = open(&dir, Destination::Standalone);
    sensor.append(1, b"sample")?;
    let mut other = stream();
    other.tenant = "other".into();
    let mut oversized = receipt(stream(), 1, CustodyTier::Cloud, 1, 7);
    oversized.resize(MAX_REPLY_BYTES + 1, b' ');
    let mut now = 0;
    for ack in [receipt(other, 1, CustodyTier::Cloud, 1, 7), oversized] {
        let upload = prepare(&mut sensor, now);
        let result = sensor.finish_upload(now, upload, Ok((200, &ack)))?;
        let Progress::Retry {
            reason: RetryReason::InvalidReceipt,
            after_ms,
        } = result
        else {
            panic!("unexpected receipt result {result:?}");
        };
        now += after_ms;
    }
    let ack = receipt(stream(), 1, CustodyTier::Cloud, 1, 7);
    let result = sensor.tick(now, true, &mut [0; MAX_REPLY_BYTES], |_, _, reply| {
        answer(&ack, reply)?;
        Ok((200, usize::MAX))
    })?;
    assert!(matches!(
        result,
        Progress::Retry {
            reason: RetryReason::InvalidReceipt,
            ..
        }
    ));
    assert_eq!(sensor.stats().durable_receipt_seq, 0);
    assert_eq!(sensor.stats().unacked_sample_count, 1);
    Ok(())
}

#[test]
fn pending_reads_are_bounded_and_exclude_replay_history() -> Result<(), EdgeJournalError> {
    let dir = tempfile::tempdir()?;
    let mut sensor = open(&dir, Destination::Standalone);
    for i in 1..=6 {
        sensor.append(i, b"small")?;
    }
    sensor.append(7, &[7; MAX_BATCH_BYTES])?;
    sensor.append(8, &[8; MAX_BATCH_BYTES])?;
    assert!(sensor.read_pending(0, 0)?.is_empty());
    assert!(sensor.read_pending(u64::MAX, 1)?.is_empty());
    assert_eq!(sensor.read_pending(0, usize::MAX)?.len(), MAX_BATCH_RECORDS);
    let page = sensor.read_pending(6, usize::MAX)?;
    assert_eq!(page.len(), 1);
    assert_eq!(page[0].sequence, 7);
    assert_eq!(page[0].payload.len(), MAX_BATCH_BYTES);

    for seq in [2, 0] {
        let upload = prepare(&mut sensor, 0);
        let ack = receipt(stream(), seq, CustodyTier::Cloud, 1, 7);
        let result = sensor.finish_upload(0, upload, Ok((200, &ack)))?;
        if seq == 0 {
            assert_eq!(result, Progress::Replaying { after_seq: 0 });
        }
    }
    let replay = prepare(&mut sensor, 0);
    assert_eq!(
        decode_sync_batch_json(replay.body())
            .expect("valid replay")
            .records[0]
            .sequence,
        1
    );
    let page = sensor.read_pending(0, 2)?;
    assert_eq!(page.len(), 2);
    assert_eq!(page[0].sequence, 3);
    assert_eq!(page[1].sequence, 4);
    assert_eq!(sensor.read_pending(4, 1)?[0].sequence, 5);
    assert_eq!(sensor.stats().durable_receipt_seq, 2);
    Ok(())
}
