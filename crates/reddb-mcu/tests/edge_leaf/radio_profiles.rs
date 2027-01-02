use super::*;
use reddb_mcu::transport::Datagram;
use std::cell::RefCell;
use std::io::ErrorKind;
use std::ptr::NonNull;
use std::thread;
use std::time::Instant;
use tempfile::TempDir;

fn verify_restart(mut attempt: impl FnMut(&TempDir, bool) -> Progress) {
    let dir = tempfile::tempdir().expect("journal directory");
    let interrupted = attempt(&dir, true);
    assert!(matches!(
        interrupted,
        Progress::Retry {
            reason: RetryReason::Transport,
            ..
        }
    ));
    let sensor = open(&dir, Destination::ReplicatedCloud);
    assert_eq!(sensor.stats().durable_receipt_seq, 0);
    assert_eq!(sensor.stats().unacked_sample_count, 2);
    drop(sensor);

    let retried = attempt(&dir, false);
    assert!(matches!(retried, Progress::Confirmed(_)));
    let sensor = open(&dir, Destination::ReplicatedCloud);
    assert_eq!(sensor.stats().durable_receipt_seq, 2);
    assert_eq!(sensor.stats().unacked_sample_count, 0);
}

fn exchange(
    dir: &TempDir,
    interrupt: bool,
    mtu: usize,
    device: impl Datagram,
    peer: impl Datagram + Send + 'static,
) -> Progress {
    let mut sensor = open(dir, Destination::ReplicatedCloud);
    if interrupt {
        sensor.append(10, &[0; 256]).expect("first sample");
        sensor.append(20, &[0xff; 256]).expect("second sample");
    }
    let gateway = thread::spawn(move || serve_batch(peer, mtu, interrupt));
    let mut transport = Transport::new(device, KEY, mtu, WAIT).expect("sensor transport");
    let progress = transport
        .sync(&mut sensor, 0, true, &mut [0; MAX_REPLY_BYTES])
        .expect("sensor sync");
    gateway.join().expect("gateway task");
    progress
}

fn serve_batch(peer: impl Datagram, mtu: usize, interrupt: bool) {
    let peer = RefCell::new(peer);
    let mut received = 0;
    let mut replies = 0;
    let link = Radio::new(
        |packet, wait| {
            assert!(packet.len() <= mtu);
            replies += 1;
            if interrupt && replies == 2 {
                return Err(ErrorKind::ConnectionAborted.into());
            }
            peer.borrow_mut().send(packet, wait)
        },
        |out, wait| {
            let n = peer.borrow_mut().receive(out, wait)?;
            assert!(n <= mtu);
            received += 1;
            Ok(n)
        },
    );
    let result = Transport::new(link, KEY, mtu, WAIT)
        .expect("gateway transport")
        .serve_once(&stream(), |_, body, out| {
            let batch = decode_sync_batch_json(body).expect("gateway batch");
            assert_eq!(batch.records.len(), 2);
            assert_eq!(batch.records[0].sequence, 1);
            assert_eq!(batch.records[0].payload, [0; 256]);
            assert_eq!(batch.records[1].sequence, 2);
            assert_eq!(batch.records[1].payload, [0xff; 256]);
            answer(&receipt(stream(), 2, CustodyTier::Cloud, 2, 7), out)
        });
    assert!(received > 1 && replies > 1);
    if interrupt {
        assert_eq!(
            result.expect_err("interrupted reply").kind(),
            ErrorKind::ConnectionAborted
        );
    } else {
        result.expect("complete signed reply");
    }
}

struct Central {
    host: ble_link::Host,
    session: u32,
}

impl Datagram for Central {
    fn send(&mut self, packet: &[u8], wait: Duration) -> io::Result<()> {
        let deadline = Instant::now() + wait;
        while !self.host.receive(self.session, packet) {
            if Instant::now() >= deadline {
                return Err(ErrorKind::TimedOut.into());
            }
            thread::sleep(Duration::from_millis(1));
        }
        Ok(())
    }

    fn receive(&mut self, out: &mut [u8], wait: Duration) -> io::Result<usize> {
        let deadline = Instant::now() + wait;
        let mut n = 0;
        while !self.host.pump(|session, packet| {
            assert_eq!(session, self.session);
            n = packet.len();
            out[..n].copy_from_slice(packet);
            Ok(())
        }) {
            if Instant::now() >= deadline {
                return Err(ErrorKind::TimedOut.into());
            }
            thread::sleep(Duration::from_millis(1));
        }
        Ok(n)
    }
}

#[test]
fn ble_disconnect_replays_on_a_new_subscription() {
    const MTU: usize = 20;
    verify_restart(|dir, interrupt| {
        let session = if interrupt { 1 } else { 2 };
        let (host, link) = ble_link::pair(session, MTU).expect("secure subscription");
        assert!(!host.receive(session - 1, &[1; MTU]));
        exchange(dir, interrupt, MTU, link, Central { host, session })
    });
}

#[test]
fn lora_lost_downlink_replays_after_restart() {
    const MTU: usize = 128;
    verify_restart(|dir, interrupt| {
        let (mut board, peer) = radio_abi::pair(MTU);
        let link = unsafe {
            lora_link::link(
                NonNull::from(&mut board).cast(),
                Duration::from_millis(30),
                Duration::from_millis(5),
            )
        };
        exchange(dir, interrupt, MTU, link, peer)
    });
}

#[test]
fn zigbee_aps_confirmations_do_not_replace_a_lost_receipt() {
    const MTU: usize = 72;
    verify_restart(|dir, interrupt| {
        let (board, peer) = radio_abi::pair(MTU);
        exchange(dir, interrupt, MTU, radio_abi::zigbee(board), peer)
    });
}

#[test]
fn wifi_replays_after_losing_the_route_and_replacing_the_session() {
    const MTU: usize = 112;
    let mut previous = None;
    verify_restart(|dir, interrupt| {
        let (board, peer) = radio_abi::pair(MTU);
        let device = radio_abi::wifi(board);
        if let Some(mut old) = previous.replace(device) {
            assert_eq!(
                old.send(b"stale", WAIT)
                    .expect_err("replaced session")
                    .kind(),
                ErrorKind::NotConnected
            );
        }
        let current = previous.as_mut().expect("active session");
        let link = RefCell::new(current);
        let device = Radio::new(
            |bytes, wait| link.borrow_mut().send(bytes, wait),
            |out, wait| link.borrow_mut().receive(out, wait),
        );
        exchange(dir, interrupt, MTU, device, peer)
    });
}

#[test]
fn thread_ipv6_small_mtu_replays_after_a_partial_receipt() {
    const MTU: usize = 64;
    let Some(device) = ipv6_loopback() else {
        return;
    };
    let (device, gateway) = udp_pair(device);
    verify_restart(|dir, interrupt| {
        let link = |socket: &UdpSocket| {
            UdpLink::new(socket.try_clone().expect("clone socket")).expect("connected UDP")
        };
        let mut tx = link(&device);
        let mut rx = link(&device);
        let mut received = false;
        let sensor = Radio::new(
            |packet, wait| tx.send(packet, wait),
            |out, wait| {
                if interrupt && received {
                    return Err(ErrorKind::NotConnected.into());
                }
                let n = rx.receive(out, wait)?;
                received = true;
                Ok(n)
            },
        );
        let progress = exchange(dir, interrupt, MTU, sensor, link(&gateway));
        assert!(received);
        progress
    });
}
