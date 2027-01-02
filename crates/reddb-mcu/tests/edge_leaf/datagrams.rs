use super::*;

#[path = "../../examples/esp32_ble/link.rs"]
mod ble_link;
#[path = "../../examples/lora/link.rs"]
mod lora_link;
#[path = "../../examples/esp32_wifi/link.rs"]
mod wifi_link;
#[path = "../../examples/esp32_zigbee/link.rs"]
mod zigbee_link;

#[path = "radio_abi.rs"]
mod radio_abi;
#[path = "radio_profiles.rs"]
mod radio_profiles;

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
fn ble_handoff_limits_frames_and_discards_stale_sessions() {
    use reddb_mcu::transport::Datagram;
    let (host, mut link) = ble_link::pair(12, 20).expect("paired BLE session");
    assert!(!host.receive(11, &[5]));
    assert!(!host.receive(12, &[6; 21]));
    for seq in 0..4 {
        assert!(host.receive(12, &[seq; 20]));
    }
    assert!(!host.receive(12, &[4; 20]));
    let mut out = [0; 21];
    for seq in 0..4 {
        assert_eq!(link.receive(&mut out, WAIT).expect("one frame"), 20);
        assert_eq!(&out[..20], &[seq; 20]);
    }
    let worker = std::thread::spawn(move || link.send(&[9; 20], WAIT));
    let deadline = std::time::Instant::now() + WAIT;
    while !host.pump(|session, packet| {
        assert_eq!(session, 12);
        assert_eq!(packet, &[9; 20]);
        Ok(())
    }) {
        assert!(std::time::Instant::now() < deadline);
        std::thread::sleep(Duration::from_millis(1));
    }
    worker.join().expect("worker").expect("notification");
}

#[test]
fn connected_udp_ipv4() {
    udp_round_trip(UdpSocket::bind("127.0.0.1:0").expect("bind IPv4 socket"));
}

#[test]
fn connected_udp_ipv6_when_loopback_is_available() {
    if let Some(client) = ipv6_loopback() {
        udp_round_trip(client);
    }
}

fn ipv6_loopback() -> Option<UdpSocket> {
    match UdpSocket::bind("[::1]:0") {
        Ok(client) => Some(client),
        Err(e)
            if matches!(
                e.kind(),
                io::ErrorKind::AddrNotAvailable | io::ErrorKind::Unsupported
            ) =>
        {
            eprintln!("IPv6 loopback unavailable on this host: {e}");
            None
        }
        Err(e) => panic!("failed to bind IPv6 loopback: {e}"),
    }
}

fn udp_pair(client: UdpSocket) -> (UdpSocket, UdpSocket) {
    let server = UdpSocket::bind((client.local_addr().expect("bound UDP address").ip(), 0))
        .expect("bind gateway");
    client
        .connect(server.local_addr().expect("bound UDP address"))
        .expect("connect UDP socket");
    server
        .connect(client.local_addr().expect("bound UDP address"))
        .expect("connect UDP socket");
    (client, server)
}

fn udp_round_trip(client: UdpSocket) {
    let (client, server) = udp_pair(client);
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
