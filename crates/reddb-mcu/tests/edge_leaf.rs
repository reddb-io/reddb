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

mod datagrams {
    use super::*;
    use reddb_mcu::transport::{Radio, Transport, UdpLink};
    use std::collections::VecDeque;
    use std::net::UdpSocket;
    use std::time::Duration;
    const KEY: [u8; 32] = [42; 32];
    const WAIT: Duration = Duration::from_secs(5);
    type Packets = VecDeque<Vec<u8>>;

    fn exchange<F: VfsFile>(
        leaf: &mut Sensor<F>,
        mtu: usize,
        now: u64,
        bridge: impl FnOnce(Packets) -> Packets,
    ) -> Progress {
        let mut frames = Packets::new();
        let mut incoming = Packets::new();
        let mut bridge = Some(bridge);
        let pending = std::cell::RefCell::new(&mut frames);
        let link = Radio::new(
            |p, _| {
                assert!(p.len() <= mtu);
                pending.borrow_mut().push_back(p.to_vec());
                Ok(())
            },
            |out, _| {
                if let Some(serve) = bridge.take() {
                    incoming = serve(std::mem::take(*pending.borrow_mut()));
                }
                take(&mut incoming, out)
            },
        );
        Transport::new(link, KEY, mtu, WAIT)
            .expect("radio transport")
            .sync(leaf, now, true, &mut [0; MAX_REPLY_BYTES])
            .expect("sensor sync")
    }

    fn take(frames: &mut Packets, out: &mut [u8]) -> io::Result<usize> {
        let packet = frames.pop_front().ok_or(io::ErrorKind::TimedOut)?;
        let n = packet.len();
        out[..n].copy_from_slice(&packet);
        Ok(n)
    }

    fn serve(
        mut frames: Packets,
        mtu: usize,
        key: [u8; 32],
        expected: StreamIdentity,
        post: impl FnOnce(&str, &[u8], &mut [u8]) -> io::Result<(u16, usize)>,
    ) -> io::Result<Packets> {
        let mut replies = Packets::new();
        let radio = Radio::new(
            |packet, _| {
                assert!(packet.len() <= mtu);
                replies.push_back(packet.to_vec());
                Ok(())
            },
            |out, _| take(&mut frames, out),
        );
        Transport::new(radio, key, mtu, WAIT)?.serve_once(&expected, post)?;
        Ok(replies)
    }

    #[test]
    fn radio_limits_allow_reordered_duplicate_fragments_and_durable_receipts() {
        for mtu in [20, 51, 72, 244, 255, 1200] {
            let dir = tempfile::tempdir().expect("journal directory");
            let mut leaf = open(&dir, Destination::ReplicatedCloud);
            for t in 0u8..4 {
                leaf.append(i64::from(t), &[t; 256])
                    .expect("persist test sample");
            }
            let progress = exchange(&mut leaf, mtu, 0, |mut frames| {
                assert!(frames.len() > 1);
                frames.make_contiguous().reverse();
                frames.push_front(frames[0].clone());
                let mut replies = serve(frames, mtu, KEY, stream(), |path, body, out| {
                    assert_eq!(
                        path,
                        "/v1/edge/streams/pump-1/telemetry/batches?receipt=required"
                    );
                    let batch = decode_sync_batch_json(body).expect("gateway batch");
                    assert_eq!(batch.records.len(), 4);
                    for (i, r) in (0u8..4).zip(&batch.records) {
                        assert_eq!(r.payload, [i; 256]);
                    }
                    answer(&receipt(stream(), 4, CustodyTier::Cloud, 2, 7), out)
                })
                .expect("gateway exchange");
                replies.make_contiguous().reverse();
                replies
            });
            assert!(matches!(progress, Progress::Confirmed(_)));
            drop(leaf);
            assert_eq!(
                open(&dir, Destination::ReplicatedCloud)
                    .stats()
                    .durable_receipt_seq,
                4
            );
        }
    }

    #[test]
    fn invalid_or_incomplete_frames_never_reach_ingestion() {
        let dir = tempfile::tempdir().expect("journal directory");
        let mut leaf = open(&dir, Destination::Standalone);
        leaf.append(1, b"keep").expect("persist test sample");
        let result = exchange(&mut leaf, 20, 0, |frames| {
            let reject = |frames, key, id| {
                assert!(serve(frames, 20, key, id, |_, _, _| panic!(
                    "forwarded invalid data"
                ))
                .is_err());
            };
            let mut missing = frames.clone();
            missing.remove(1);
            reject(missing, KEY, stream());
            let mut altered = frames.clone();
            altered[1][10] ^= 1;
            reject(altered, KEY, stream());
            let mut conflict = frames.clone();
            conflict.push_front(conflict[0].clone());
            conflict[1][10] ^= 1;
            reject(conflict, KEY, stream());
            for field in [0, 5, 7] {
                let mut invalid = frames.clone();
                invalid[0][field] = 255;
                reject(invalid, KEY, stream());
            }
            reject(frames.clone(), [43; 32], stream());
            let mut other = stream();
            other.generation += 1;
            reject(frames, KEY, other);
            Packets::new()
        });
        assert!(matches!(
            result,
            Progress::Retry {
                reason: RetryReason::Transport,
                ..
            }
        ));
        assert_eq!(leaf.stats().unacked_sample_count, 1);
    }

    #[test]
    fn lost_stale_partial_and_weak_receipts_preserve_the_journal() {
        let dir = tempfile::tempdir().expect("journal directory");
        let mut sensor = open(&dir, Destination::ReplicatedCloud);
        sensor.append(11, b"keep").expect("persist test sample");
        let mut previous = Packets::new();
        for round in 0..6 {
            let progress = exchange(&mut sensor, 51, round * 60_000, |frames| {
                let mut replies = serve(frames, 51, KEY, stream(), |_, body, out| {
                    assert_eq!(
                        decode_sync_batch_json(body).expect("gateway batch").records[0].sequence,
                        1
                    );
                    let copies = if round == 3 { 1 } else { 2 };
                    let signer = if round == 4 { 8 } else { 7 };
                    answer(
                        &receipt(stream(), 1, CustodyTier::Cloud, copies, signer),
                        out,
                    )
                })
                .expect("gateway exchange");
                match round {
                    0 => {
                        previous = replies;
                        Packets::new()
                    }
                    1 => previous.clone(),
                    2 => {
                        replies.pop_back();
                        replies
                    }
                    _ => replies,
                }
            });
            if round < 5 {
                assert!(matches!(progress, Progress::Retry { .. }));
                assert_eq!(sensor.stats().durable_receipt_seq, 0);
                assert_eq!(sensor.stats().unacked_sample_count, 1);
            } else {
                assert!(matches!(progress, Progress::Confirmed(_)));
                assert_eq!(sensor.stats().durable_receipt_seq, 1);
            }
        }
    }

    #[test]
    fn provisional_success_and_bad_queued_messages_never_grant_custody() {
        let dir = tempfile::tempdir().expect("journal directory");
        let mut sensor = open(&dir, Destination::Standalone);
        sensor.append(21, b"keep").expect("persist test sample");
        for (index, body) in [
            br#"{"status":"queued","authorizes_eviction":false}"#.as_slice(),
            br#"{"status":"queued","authorizes_eviction":true}"#,
            b"",
        ]
        .into_iter()
        .enumerate()
        {
            let result = exchange(&mut sensor, 64, index as u64 * 60_000, |frames| {
                let replies = serve(frames, 64, KEY, stream(), |_, _, out| {
                    out[..body.len()].copy_from_slice(body);
                    Ok((202, body.len()))
                });
                assert_eq!(replies.is_ok(), index == 0);
                replies.unwrap_or_default()
            });
            assert!(!matches!(result, Progress::Confirmed(_)));
            assert_eq!(sensor.stats().durable_receipt_seq, 0);
            assert_eq!(sensor.stats().unacked_sample_count, 1);
        }
    }

    #[test]
    fn stale_request_fragments_do_not_block_the_next_batch() {
        let dir = tempfile::tempdir().expect("journal directory");
        let mut leaf = open(&dir, Destination::Standalone);
        let outgoing = std::cell::RefCell::new(Packets::new());
        let delayed = std::cell::RefCell::new(Packets::new());
        let mut gateway = Transport::new(
            Radio::new(
                |p, _| {
                    outgoing.borrow_mut().push_back(p.to_vec());
                    Ok(())
                },
                |out, _| take(&mut delayed.borrow_mut(), out),
            ),
            KEY,
            51,
            WAIT,
        )
        .expect("gateway exchange");
        let mut old = Packets::new();
        for seq in 1..=2 {
            leaf.append(seq, b"new").expect("persist test sample");
            let result = exchange(&mut leaf, 51, 0, |mut frames| {
                if seq == 1 {
                    old = frames.iter().take(2).cloned().collect();
                } else {
                    frames.push_front(old.pop_front().expect("delayed packet"));
                    frames.insert(2, old.pop_front().expect("delayed packet"));
                }
                delayed.borrow_mut().extend(frames);
                gateway
                    .serve_once(&stream(), |_, body, out| {
                        let batch = decode_sync_batch_json(body).expect("gateway batch");
                        assert_eq!(batch.records[0].sequence, seq as u64);
                        answer(
                            &receipt(stream(), seq as u64, CustodyTier::Cloud, 1, 7),
                            out,
                        )
                    })
                    .expect("gateway exchange");
                outgoing.take()
            });
            assert!(matches!(result, Progress::Confirmed(_)));
        }
    }

    #[test]
    fn queued_radio_batches_advance_delivery_only_until_signed() {
        let dir = tempfile::tempdir().expect("journal directory");
        let mut sensor = open(&dir, Destination::ReplicatedCloud);
        for seq in 1..=9 {
            sensor.append(seq, b"keep").expect("persist test sample");
        }
        let mut now = 0;
        for (i, first) in [1, 5, 9, 1, 5, 9].into_iter().enumerate() {
            let progress = exchange(&mut sensor, 72, now, |frames| {
                serve(frames, 72, KEY, stream(), |_, body, out| {
                    let batch = decode_sync_batch_json(body).expect("gateway batch");
                    assert_eq!(batch.records[0].sequence, first);
                    if i < 3 {
                        let queued = br#"{"status":"queued","authorizes_eviction":false}"#;
                        out[..queued.len()].copy_from_slice(queued);
                        Ok((202, queued.len()))
                    } else {
                        answer(&receipt(stream(), 9, CustodyTier::Cloud, 2, 7), out)
                    }
                })
                .expect("gateway exchange")
            });
            if i < 3 {
                let Progress::Retry {
                    reason: RetryReason::Http(202),
                    after_ms,
                } = progress
                else {
                    panic!("expected a provisional response, got {progress:?}");
                };
                assert_eq!(after_ms == 0, i < 2);
                now += after_ms;
                assert_eq!(sensor.stats().unacked_sample_count, 9);
            } else {
                assert!(matches!(progress, Progress::Confirmed(_)));
            }
        }
        assert_eq!(sensor.stats().durable_receipt_seq, 9);
    }

    #[test]
    fn connected_udp_ipv4() {
        udp_round_trip(UdpSocket::bind("127.0.0.1:0").expect("bind IPv4 socket"));
    }

    #[test]
    fn connected_udp_ipv6_when_loopback_is_available() {
        match UdpSocket::bind("[::1]:0") {
            Ok(client) => udp_round_trip(client),
            Err(e)
                if matches!(
                    e.kind(),
                    io::ErrorKind::AddrNotAvailable | io::ErrorKind::Unsupported
                ) =>
            {
                eprintln!("IPv6 loopback unavailable on this host: {e}");
            }
            Err(e) => panic!("failed to bind IPv6 loopback: {e}"),
        }
    }

    fn udp_round_trip(client: UdpSocket) {
        let server = UdpSocket::bind((client.local_addr().expect("bound UDP address").ip(), 0))
            .expect("bind gateway");
        client
            .connect(server.local_addr().expect("bound UDP address"))
            .expect("connect UDP socket");
        server
            .connect(client.local_addr().expect("bound UDP address"))
            .expect("connect UDP socket");
        let mut gateway = Transport::new(
            UdpLink::new(server).expect("connected gateway"),
            KEY,
            512,
            WAIT,
        )
        .expect("paired transport");
        let mut transport = Transport::new(
            UdpLink::new(client).expect("connected sensor"),
            KEY,
            512,
            WAIT,
        )
        .expect("paired transport");
        let dir = tempfile::tempdir().expect("journal directory");
        let mut leaf = open(&dir, Destination::ReplicatedCloud);
        leaf.append(33, &[7; 1024]).expect("persist test sample");
        let mut reply = [0; MAX_REPLY_BYTES];
        assert_eq!(
            transport
                .sync(&mut leaf, 0, false, &mut reply)
                .expect("sensor sync"),
            Progress::Offline
        );
        let task = std::thread::spawn(move || {
            gateway.serve_once(&stream(), |_, body, out| {
                let batch = decode_sync_batch_json(body).expect("gateway batch");
                assert_eq!(batch.records[0].payload, [7; 1024]);
                answer(&receipt(stream(), 1, CustodyTier::Cloud, 2, 7), out)
            })
        });
        let progress = transport
            .sync(&mut leaf, 1, true, &mut reply)
            .expect("sensor sync");
        task.join()
            .expect("gateway task")
            .expect("gateway exchange");
        assert!(matches!(progress, Progress::Confirmed(_)));
    }

    #[test]
    fn rejects_unpaired_socket_invalid_mtu_and_oversized_length_report() {
        assert!(UdpLink::new(UdpSocket::bind("127.0.0.1:0").expect("bind IPv4 socket")).is_err());
        let link = || Radio::new(|_, _| Ok(()), |_, _| Ok(usize::MAX));
        assert!(Transport::new(link(), KEY, 19, WAIT).is_err());
        assert!(Transport::new(link(), KEY, 1201, WAIT).is_err());
        assert!(Transport::new(link(), [0; 32], 51, WAIT).is_err());
        let mut gateway = Transport::new(link(), KEY, 20, WAIT).expect("test transport");
        assert!(gateway.serve_once(&stream(), |_, _, _| panic!()).is_err());
    }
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

const QUEUED: &[u8] = br#"{"status":"queued","authorizes_eviction":false}"#;

fn prepare_from(sensor: &mut Sensor<impl VfsFile>, now: u64, first: u64) -> Upload {
    let upload = prepare(sensor, now);
    let batch = decode_sync_batch_json(upload.body()).unwrap();
    assert_eq!(batch.records[0].sequence, first);
    upload
}

#[test]
fn queued_batches_revisit_the_prefix_during_appends() -> Result<(), EdgeJournalError> {
    let dir = tempfile::tempdir()?;
    let mut sensor = open(&dir, Destination::ReplicatedCloud);
    for i in 1..=10 {
        sensor.append(i, b"offline")?;
    }
    let mut now = 0;
    for (first, delay) in [
        (1, 0),
        (5, 0),
        (9, 500),
        (1, 500),
        (1, 0),
        (5, 0),
        (9, 0),
        (13, 1000),
    ] {
        let upload = prepare_from(&mut sensor, now, first);
        if first == 9 && now == 0 {
            for i in 11..=14 {
                sensor.append(i, b"in flight")?;
            }
        }
        assert_eq!(
            sensor.finish_upload(now, upload, Ok((202, QUEUED)))?,
            Progress::Retry {
                reason: RetryReason::Http(202),
                after_ms: delay
            }
        );
        assert_eq!(sensor.stats().durable_receipt_seq, 0);
        if delay > 0 {
            now += delay;
            assert!(matches!(
                sensor.prepare_upload(now - 1, true)?,
                Preparation::Progress(Progress::Waiting)
            ));
        }
    }
    assert_eq!(sensor.stats().unacked_sample_count, 14);
    let ack = receipt(stream(), 14, CustodyTier::Cloud, 2, 7);
    for first in [1, 5, 9, 13] {
        let upload = prepare_from(&mut sensor, now, first);
        assert!(matches!(
            sensor.finish_upload(now, upload, Ok((200, &ack)))?,
            Progress::Confirmed(_)
        ));
    }
    assert_eq!(sensor.stats().durable_receipt_seq, 14);
    assert_eq!(sensor.stats().unacked_sample_count, 0);
    Ok(())
}

#[test]
fn one_slot_relay_can_return_custody_before_the_next_batch() -> Result<(), EdgeJournalError> {
    for count in [8, 11] {
        let dir = tempfile::tempdir()?;
        let mut sensor = open(&dir, Destination::Standalone);
        for _ in 0..count {
            sensor.append(1, b"offline")?;
        }
        let mut now = 0;
        let mut cached = None;
        let mut lose_receipt = count == 11;
        for _ in 0..24 {
            let durable = sensor.stats().durable_receipt_seq;
            let upload = prepare(&mut sensor, now);
            let batch = decode_sync_batch_json(upload.body()).unwrap();
            let last = batch.records.last().unwrap().sequence;
            let result = if cached != Some(last) {
                cached = Some(last);
                sensor.finish_upload(now, upload, Ok((202, QUEUED)))?
            } else if lose_receipt {
                lose_receipt = false;
                cached = None;
                sensor.finish_upload(now, upload, Err(io::ErrorKind::TimedOut.into()))?
            } else {
                let ack = receipt(stream(), last, CustodyTier::Cloud, 1, 7);
                sensor.finish_upload(now, upload, Ok((200, &ack)))?
            };
            match result {
                Progress::Retry { after_ms, .. } => {
                    assert_eq!(sensor.stats().durable_receipt_seq, durable);
                    now += after_ms;
                }
                Progress::Confirmed(outcome) => {
                    assert_eq!(outcome.durable_receipt_seq, last);
                    if last == count {
                        break;
                    }
                }
                other => panic!("unexpected relay progress {other:?}"),
            }
        }
        assert!(!lose_receipt);
        assert_eq!(sensor.stats().durable_receipt_seq, count);
        assert_eq!(sensor.stats().unacked_sample_count, 0);
    }
    Ok(())
}

#[test]
fn only_explicit_queue_acks_advance_and_lost_replies_rewind() -> Result<(), EdgeJournalError> {
    let dir = tempfile::tempdir()?;
    let mut sensor = open(&dir, Destination::Standalone);
    for i in 1..=9 {
        sensor.append(i, b"offline")?;
    }
    let mut oversized = QUEUED.to_vec();
    oversized.resize(MAX_REPLY_BYTES + 1, b' ');
    let mut now = 0;
    for reply in [
        oversized.as_slice(),
        br#"{"status":"queued"}"#,
        br#"{"status":"queued","authorizes_eviction":true}"#,
        br#"{"status":"buffered","authorizes_eviction":false}"#,
        b"",
    ] {
        let upload = prepare_from(&mut sensor, now, 1);
        let Progress::Retry {
            reason: RetryReason::Http(202),
            after_ms,
        } = sensor.finish_upload(now, upload, Ok((202, reply)))?
        else {
            panic!("expected HTTP retry");
        };
        assert!(after_ms > 0);
        now += after_ms;
    }
    let upload = prepare_from(&mut sensor, now, 1);
    sensor.finish_upload(now, upload, Ok((202, QUEUED)))?;
    let upload = prepare_from(&mut sensor, now, 5);
    let Progress::Retry {
        reason: RetryReason::Transport,
        after_ms,
    } = sensor.finish_upload(now, upload, Err(io::ErrorKind::TimedOut.into()))?
    else {
        panic!("expected transport retry");
    };
    now += after_ms;
    let upload = prepare_from(&mut sensor, now, 1);
    sensor.finish_upload(now, upload, Ok((202, QUEUED)))?;
    drop(sensor);
    let mut sensor = open(&dir, Destination::Standalone);
    assert_eq!(sensor.stats().unacked_sample_count, 9);
    drop(prepare_from(&mut sensor, 0, 1));
    Ok(())
}

#[test]
fn signed_watermarks_supersede_the_provisional_cursor() -> Result<(), EdgeJournalError> {
    for watermark in [0, 2, 4, 6, 8] {
        let dir = tempfile::tempdir()?;
        let mut sensor = open(&dir, Destination::Standalone);
        for i in 1..=9 {
            sensor.append(i, b"offline")?;
        }
        let upload = prepare_from(&mut sensor, 0, 1);
        sensor.finish_upload(0, upload, Ok((202, QUEUED)))?;
        let upload = prepare_from(&mut sensor, 0, 5);
        let ack = receipt(stream(), watermark, CustodyTier::Cloud, 1, 7);
        let result = sensor.finish_upload(0, upload, Ok((200, &ack)))?;
        let now = if watermark == 0 {
            assert_eq!(
                result,
                Progress::Retry {
                    reason: RetryReason::Gap,
                    after_ms: 500
                }
            );
            500
        } else {
            assert!(matches!(result, Progress::Confirmed(_)));
            0
        };
        assert_eq!(sensor.stats().durable_receipt_seq, watermark);
        drop(prepare_from(&mut sensor, now, watermark + 1));
    }
    Ok(())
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

mod relay_receipts {
    use super::*;
    use reddb_mcu::edge::{authentic_relay_watermark, verifies_relay_receipt};
    use reddb_wire::edge_sync::{decode_custody_receipt_json, SampleRecord, SyncBatch};

    fn batch() -> SyncBatch {
        let records = (41..=42)
            .map(|seq| SampleRecord::new(seq, 10, vec![1]).expect("valid sample"))
            .collect();
        SyncBatch::new(stream(), records).expect("valid batch")
    }

    fn pin() -> [u8; 32] {
        SigningKey::from_bytes(&[7; 32]).verifying_key().to_bytes()
    }

    fn decode(bytes: &[u8]) -> CustodyReceipt {
        decode_custody_receipt_json(bytes).expect("valid receipt fixture")
    }

    fn replicated(id: StreamIdentity, seq: u64, signer: u8) -> CustodyReceipt {
        decode(&receipt(id, seq, CustodyTier::Cloud, 2, signer))
    }

    #[test]
    fn requires_the_pinned_signer_and_exact_stream_identity() {
        let batch = batch();
        let verifies = |ack: &CustodyReceipt| {
            verifies_relay_receipt(Destination::ReplicatedCloud, pin(), &batch, ack)
        };
        let mut ack = replicated(stream(), 42, 7);
        assert!(verifies(&ack));
        for other in [
            StreamIdentity {
                tenant: "other".into(),
                ..stream()
            },
            StreamIdentity {
                device: "pump-2".into(),
                ..stream()
            },
            StreamIdentity {
                stream: "other".into(),
                ..stream()
            },
            StreamIdentity {
                generation: 2,
                ..stream()
            },
        ] {
            assert!(!verifies(&replicated(other, 42, 7)));
        }
        assert!(!verifies(&replicated(stream(), 42, 8)));
        ack.payload.issued_at_ms += 1;
        assert!(!verifies(&ack));
        ack.payload.issued_at_ms -= 1;
        ack.signature.truncate(63);
        assert!(!verifies(&ack));
    }

    #[test]
    fn authenticates_partial_watermarks_without_granting_full_coverage() {
        let mut batch = batch();
        let authentic = |batch: &SyncBatch, ack: &CustodyReceipt| {
            authentic_relay_watermark(Destination::ReplicatedCloud, pin(), batch, ack)
        };
        let ack = replicated(stream(), 41, 7);
        assert!(authentic(&batch, &ack));
        assert!(authentic(&batch, &replicated(stream(), 0, 7)));
        assert!(!authentic(&batch, &replicated(stream(), 41, 8)));
        assert!(!authentic(
            &batch,
            &decode(&receipt(stream(), 41, CustodyTier::Cloud, 1, 7))
        ));
        batch.records.reverse();
        assert!(!authentic(&batch, &ack));
    }

    #[test]
    fn requires_full_coverage_of_a_valid_batch() {
        let mut batch = batch();
        let verifies = |batch: &SyncBatch, seq| {
            verifies_relay_receipt(
                Destination::ReplicatedCloud,
                pin(),
                batch,
                &replicated(stream(), seq, 7),
            )
        };
        assert!(verifies(&batch, 42));
        assert!(verifies(&batch, 43));
        assert!(!verifies(&batch, 41));
        batch.records.reverse();
        assert!(!verifies(&batch, 41));
        batch.records.clear();
        assert!(!verifies(&batch, 42));
    }

    #[test]
    fn honors_explicit_standalone_and_redundant_gateway_policy() {
        let batch = batch();
        let verifies = |destination, ack: &CustodyReceipt| {
            verifies_relay_receipt(destination, pin(), &batch, ack)
        };
        let mut single = decode(&receipt(stream(), 42, CustodyTier::Cloud, 1, 7));
        let mut gateway = decode(&receipt(stream(), 42, CustodyTier::RedundantGateway, 2, 7));
        assert!(verifies(Destination::Standalone, &single));
        assert!(!verifies(Destination::ReplicatedCloud, &single));
        assert!(!verifies(
            Destination::RedundantGateway,
            &replicated(stream(), 42, 7)
        ));
        assert!(verifies(Destination::RedundantGateway, &gateway));
        assert!(!verifies(Destination::Standalone, &gateway));
        assert!(!verifies(Destination::ReplicatedCloud, &gateway));
        single.payload.durable_replica_count = 0;
        gateway.payload.durable_replica_count = 1;
        assert!(!verifies(Destination::Standalone, &single));
        assert!(!verifies(Destination::RedundantGateway, &gateway));
    }

    #[test]
    fn leaf_preserves_retry_reasons_and_accepts_a_partial_ack() -> Result<(), EdgeJournalError> {
        let dir = tempfile::tempdir()?;
        let mut sensor = open(&dir, Destination::ReplicatedCloud);
        sensor.append(1, b"first")?;
        sensor.append(2, b"second")?;
        let mut now = 0;
        for (seq, copies, signer, expected) in [
            (2, 1, 8, RetryReason::InvalidReceipt),
            (2, 1, 7, RetryReason::InsufficientCustody),
            (0, 2, 7, RetryReason::Gap),
        ] {
            let upload = prepare(&mut sensor, now);
            let ack = receipt(stream(), seq, CustodyTier::Cloud, copies, signer);
            let result = sensor.finish_upload(now, upload, Ok((200, &ack)))?;
            let Progress::Retry { reason, after_ms } = result else {
                panic!("expected retry, got {result:?}");
            };
            assert_eq!(reason, expected);
            assert_eq!(sensor.stats().unacked_sample_count, 2);
            now += after_ms;
        }
        let upload = prepare(&mut sensor, now);
        let batch = decode_sync_batch_json(upload.body()).expect("valid upload");
        let ack = receipt(stream(), 1, CustodyTier::Cloud, 2, 7);
        assert!(!verifies_relay_receipt(
            Destination::ReplicatedCloud,
            pin(),
            &batch,
            &decode(&ack)
        ));
        let result = sensor.finish_upload(now, upload, Ok((200, &ack)))?;
        assert!(matches!(result, Progress::Confirmed(r) if r.durable_receipt_seq == 1));
        assert_eq!(sensor.stats().unacked_sample_count, 1);
        Ok(())
    }
}

#[test]
#[ignore = "local storage measurement with 10 ms sample intervals"]
fn capture_at_100_hz_and_reopen() {
    use std::time::{Duration, Instant};
    let dir = tempfile::tempdir().unwrap();
    let open_journal = || {
        let file = StdVfs
            .open(&dir.path().join("capture"), OpenMode::create_keep())
            .unwrap();
        Sensor::open(
            file,
            1024 * 1024,
            stream(),
            Destination::ReplicatedCloud,
            SigningKey::from_bytes(&[7; 32]).verifying_key().to_bytes(),
        )
        .unwrap()
    };
    let mut sensor = open_journal();
    let mut times = Vec::with_capacity(1000);
    let mut late = 0;
    let start = Instant::now();
    for i in 0..1000u64 {
        let scheduled = start + Duration::from_millis(i * 10);
        std::thread::sleep(scheduled.saturating_duration_since(Instant::now()));
        let begin = Instant::now();
        let seq = sensor.append(i as i64 * 10_000_000, &[42; 32]).unwrap();
        let end = Instant::now();
        assert_eq!(seq, i + 1);
        times.push((end - begin).as_micros());
        late += usize::from(end > scheduled + Duration::from_millis(10));
    }
    times.sort_unstable();
    eprintln!(
        "1000 durable 32-byte samples in {:?}, p50={}us p99={}us max={}us late={late}",
        start.elapsed(),
        times[499],
        times[989],
        times[999]
    );
    drop(sensor);
    let reopened = open_journal();
    assert_eq!(reopened.stats().unacked_sample_count, 1000);
    assert_eq!(reopened.stats().durable_receipt_seq, 0);
    let mut after = 0;
    while after < 1000 {
        let samples = reopened.read_pending(after, 4).unwrap();
        assert!(!samples.is_empty());
        for sample in samples {
            assert_eq!(sample.sequence, after + 1);
            assert_eq!(sample.event_time_ns, after as i64 * 10_000_000);
            assert_eq!(sample.payload, [42; 32]);
            after += 1;
        }
    }
    assert_eq!(after, 1000);
}
