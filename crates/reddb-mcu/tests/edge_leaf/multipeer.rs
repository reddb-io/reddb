use super::*;
use reddb_mcu::transport::{Radio, Transport, UdpGateway, UdpLink, UdpPeer, MAX_UDP_PEERS};
use std::net::{SocketAddr, UdpSocket};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{mpsc, Mutex};
use std::thread;
use std::time::Duration;

const WAIT: Duration = Duration::from_secs(5);
const A: [u8; 32] = [1; 32];
const B: [u8; 32] = [2; 32];

fn local(port: u16) -> SocketAddr {
    ([127, 0, 0, 1], port).into()
}

fn second() -> StreamIdentity {
    StreamIdentity::new("other", "pump-2", "pressure", 3).expect("second stream")
}

fn peer(source: SocketAddr, id: StreamIdentity, key: [u8; 32], mtu: usize) -> UdpPeer {
    UdpPeer::new(source, id, key, mtu).expect("valid peer")
}

#[test]
fn checks_all_bindings_before_opening_the_socket() {
    let first = || peer(local(1001), stream(), A, 512);
    for bad in [
        vec![],
        vec![first(), peer(local(1001), second(), B, 512)],
        vec![first(), peer(local(1002), second(), A, 512)],
        vec![first(), peer(local(1002), stream(), B, 128)],
        vec![peer("[::1]:1001".parse().expect("IPv6"), stream(), A, 512)],
    ] {
        assert!(
            matches!(UdpGateway::bind(local(0), bad, WAIT), Err(e) if e.kind() == io::ErrorKind::InvalidInput)
        );
    }
    assert!(UdpGateway::bind(local(0), vec![first()], Duration::ZERO).is_err());
    let peers = (1..=MAX_UDP_PEERS + 1)
        .map(|n| {
            let mut id = stream();
            id.device = format!("pump-{n}");
            peer(
                local(u16::try_from(n).expect("port")),
                id,
                [u8::try_from(n).expect("key"); 32],
                512,
            )
        })
        .collect();
    assert!(UdpGateway::bind(local(0), peers, WAIT).is_err());
    assert!(UdpPeer::new(local(0), stream(), A, 512).is_err());
    assert!(UdpPeer::new(local(1), stream(), [0; 32], 512).is_err());
    for mtu in [19, 1201] {
        assert!(UdpPeer::new(local(1), stream(), A, mtu).is_err());
    }
    let mut bad = stream();
    bad.device = "../other".into();
    assert!(UdpPeer::new(local(1), bad, A, 512).is_err());
}

struct StopOnDrop<'a>(&'a AtomicBool);

impl Drop for StopOnDrop<'_> {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Release);
    }
}

fn with_gateway(
    mtus: [usize; 2],
    post: impl Fn(&StreamIdentity, &str, &[u8], &mut [u8]) -> io::Result<(u16, usize)> + Sync,
    run: impl FnOnce(UdpSocket, UdpSocket),
) {
    let a = UdpSocket::bind(local(0)).expect("sensor A");
    let b = UdpSocket::bind(local(0)).expect("sensor B");
    let peers = vec![
        peer(a.local_addr().expect("A"), stream(), A, mtus[0]),
        peer(b.local_addr().expect("B"), second(), B, mtus[1]),
    ];
    let gateway = UdpGateway::bind(local(0), peers, WAIT).expect("gateway");
    let addr = gateway.local_addr().expect("one UDP endpoint");
    a.connect(addr).expect("connect A");
    b.connect(addr).expect("connect B");
    let stop = AtomicBool::new(false);
    thread::scope(|scope| {
        let server = scope.spawn(|| gateway.serve_until(&stop, &post));
        let guard = StopOnDrop(&stop);
        run(a, b);
        drop(guard);
        server.join().expect("gateway thread").expect("shutdown");
    });
    UdpSocket::bind(addr).expect("shutdown released the endpoint and joined all workers");
}

fn sensor(dir: &tempfile::TempDir, id: StreamIdentity) -> Sensor<impl VfsFile> {
    let file = StdVfs
        .open(&dir.path().join("samples"), OpenMode::create_keep())
        .expect("journal");
    let mut sensor = Sensor::open(
        file,
        16384,
        id,
        Destination::ReplicatedCloud,
        SigningKey::from_bytes(&[7; 32]).verifying_key().to_bytes(),
    )
    .expect("sensor");
    sensor.append(1, &[5; 256]).expect("sample");
    sensor
}

fn capture(id: StreamIdentity, key: [u8; 32], mtu: usize) -> Vec<Vec<u8>> {
    let dir = tempfile::tempdir().expect("capture directory");
    let mut sensor = sensor(&dir, id);
    let mut packets = Vec::new();
    let link = Radio::new(
        |packet, _| {
            packets.push(packet.to_vec());
            Ok(())
        },
        |_, _| Err(io::ErrorKind::TimedOut.into()),
    );
    Transport::new(link, key, mtu, WAIT)
        .expect("capture")
        .sync(&mut sensor, 0, true, &mut [0; MAX_REPLY_BYTES])
        .expect("prepared request");
    assert!(!packets.is_empty());
    packets
}

#[track_caller]
fn confirm(client: UdpSocket, id: StreamIdentity, key: [u8; 32], mtu: usize) {
    let dir = tempfile::tempdir().expect("sensor directory");
    let mut sensor = sensor(&dir, id);
    let mut transport =
        Transport::new(UdpLink::new(client).expect("client"), key, mtu, WAIT).expect("transport");
    let mut result = transport
        .sync(&mut sensor, 0, true, &mut [0; MAX_REPLY_BYTES])
        .expect("sync");
    if let Progress::Retry {
        reason: RetryReason::Transport,
        after_ms,
    } = result
    {
        assert_eq!(sensor.stats().unacked_sample_count, 1);
        assert_eq!(sensor.stats().durable_receipt_seq, 0);
        result = transport
            .sync(&mut sensor, after_ms, true, &mut [0; MAX_REPLY_BYTES])
            .expect("retry pending sample after datagram loss");
    }
    assert!(matches!(result, Progress::Confirmed(_)), "{result:?}");
    assert_eq!(sensor.stats().durable_receipt_seq, 1);
    assert_eq!(sensor.stats().unacked_sample_count, 0);
}

#[test]
fn a_saturated_peer_and_failed_post_do_not_block_a_second_sensor() {
    let (entered, waiting) = mpsc::channel();
    let (resume, paused) = mpsc::channel();
    let paused = Mutex::new(paused);
    let slow = capture(stream(), A, 128);
    let partial = capture(stream(), A, 128);
    with_gateway(
        [128, 96],
        |id, path, body, out| {
            let batch = decode_sync_batch_json(body).expect("batch");
            assert_eq!(&batch.stream, id);
            if id == &stream() {
                entered.send(()).expect("signal slow post");
                paused
                    .lock()
                    .expect("slow peer")
                    .recv_timeout(WAIT * 2)
                    .expect("release slow post");
                return Err(io::ErrorKind::TimedOut.into());
            }
            assert_eq!(id, &second());
            assert_eq!(
                path,
                "/v1/edge/streams/pump-2/pressure/batches?receipt=required"
            );
            answer(&receipt(id.clone(), 1, CustodyTier::Cloud, 2, 7), out)
        },
        |a, b| {
            for packet in slow {
                a.send(&packet).expect("slow upload");
            }
            waiting
                .recv_timeout(WAIT)
                .expect("first peer reached upstream");
            for _ in 0..64 {
                a.send(&partial[0]).expect("saturate A");
            }
            confirm(b, second(), B, 96);
            resume.send(()).expect("release A");
        },
    );
}

#[test]
fn rejects_unprovisioned_mixed_truncated_and_wrong_stream_requests_then_recovers() {
    let posts = AtomicUsize::new(0);
    let mtu = 128;
    let packets = capture(stream(), A, mtu);
    assert!(packets.len() > 1);
    let overlong = capture(stream(), A, mtu);
    let truncated = capture(stream(), A, mtu);
    let relabeled = capture(second(), A, mtu);
    with_gateway(
        [mtu, mtu],
        |id, _, body, out| {
            posts.fetch_add(1, Ordering::SeqCst);
            assert_eq!(&decode_sync_batch_json(body).expect("batch").stream, id);
            answer(&receipt(id.clone(), 1, CustodyTier::Cloud, 2, 7), out)
        },
        |a, b| {
            let unknown = UdpSocket::bind(local(0)).expect("unregistered source");
            let addr = a.peer_addr().expect("gateway address");
            for packet in &packets {
                unknown.send_to(packet, addr).expect("unregistered packet");
                b.send(packet).expect("wrong key");
            }
            confirm(b.try_clone().unwrap(), second(), B, mtu);
            assert_eq!(posts.load(Ordering::SeqCst), 1);
            for (index, packet) in packets.iter().enumerate() {
                let client = if index % 2 == 0 { &a } else { &b };
                client.send(packet).expect("split across sources");
            }
            confirm(b, second(), B, mtu);
            assert_eq!(posts.load(Ordering::SeqCst), 2);
            let mut oversized = overlong[0].clone();
            oversized.resize(1500, 0);
            a.send(&oversized).expect("oversized prefix");
            for packet in &overlong[1..] {
                a.send(packet).expect("remaining fragments");
            }
            confirm(a.try_clone().unwrap(), stream(), A, mtu);
            assert_eq!(posts.load(Ordering::SeqCst), 3);
            a.send(&truncated[0][..mtu - 1]).expect("truncated prefix");
            for packet in truncated[1..].iter().chain(&relabeled) {
                a.send(packet).expect("invalid request");
            }
            confirm(a, stream(), A, mtu);
        },
    );
    assert_eq!(posts.load(Ordering::SeqCst), 4);
}

#[test]
fn queued_and_untrusted_receipts_keep_the_sample_until_signed() {
    let requests = AtomicUsize::new(0);
    let initial = capture(stream(), A, 512);
    with_gateway(
        [512, 512],
        |id, _, _, out| {
            let round = requests.fetch_add(1, Ordering::SeqCst);
            if round == 0 {
                return Err(io::ErrorKind::ConnectionRefused.into());
            }
            if round == 1 {
                let queued = br#"{"status":"queued","authorizes_eviction":false}"#;
                out[..queued.len()].copy_from_slice(queued);
                return Ok((202, queued.len()));
            }
            let signer = if round == 2 { 8 } else { 7 };
            answer(&receipt(id.clone(), 1, CustodyTier::Cloud, 2, signer), out)
        },
        |a, _| {
            for packet in initial {
                a.send(&packet).expect("first failed upload");
            }
            let dir = tempfile::tempdir().expect("journal directory");
            let mut sensor = sensor(&dir, stream());
            let mut transport =
                Transport::new(UdpLink::new(a).expect("client"), A, 512, WAIT).expect("transport");
            for round in 0..3 {
                let progress = transport
                    .sync(&mut sensor, round * 60_000, true, &mut [0; MAX_REPLY_BYTES])
                    .expect("sync");
                assert_eq!(matches!(progress, Progress::Confirmed(_)), round == 2);
                assert_eq!(sensor.stats().durable_receipt_seq, u64::from(round == 2));
            }
        },
    );
    assert_eq!(requests.load(Ordering::SeqCst), 4);
}
