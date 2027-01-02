#[path = "edge_datagram/journal.rs"]
mod journal;

use reddb_mcu::edge::{Progress, Sensor, StreamIdentity, MAX_BATCH_RECORDS, MAX_REPLY_BYTES};
use reddb_mcu::file::{edge_journal::EdgeJournalError, VfsFile};
use reddb_mcu::transport::{Transport, UdpLink};
use std::net::{SocketAddr, UdpSocket};
use std::sync::{mpsc, Mutex};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
const PERIOD: Duration = Duration::from_millis(10);

struct Reading {
    due: Instant,
    time_ns: i64,
    bytes: [u8; 32],
}

fn capture(start: Instant, count: u32, tx: mpsc::SyncSender<Reading>) -> u32 {
    let mut dropped = 0;
    for i in 0..count {
        let due = start + PERIOD * i;
        thread::sleep(due.saturating_duration_since(Instant::now()));
        let Some(time_ns) = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .ok()
            .and_then(|t| i64::try_from(t.as_nanos()).ok())
        else {
            dropped += 1;
            continue;
        };
        let mut bytes = [0; 32];
        for (channel, part) in (0u32..8).zip(bytes.as_chunks_mut::<4>().0) {
            *part = (i * 8 + channel).to_le_bytes();
        }
        match tx.try_send(Reading {
            due,
            time_ns,
            bytes,
        }) {
            Ok(()) => {}
            Err(mpsc::TrySendError::Full(_)) => dropped += 1,
            Err(mpsc::TrySendError::Disconnected(_)) => return dropped + count - i,
        }
    }
    dropped
}

struct Endpoint {
    bind: SocketAddr,
    peer: SocketAddr,
    key: [u8; 32],
    mtu: usize,
}

impl Endpoint {
    fn connect(&self) -> std::io::Result<Transport<UdpLink>> {
        let socket = UdpSocket::bind(self.bind)?;
        socket.connect(self.peer)?;
        Transport::new(
            UdpLink::new(socket)?,
            self.key,
            self.mtu,
            Duration::from_secs(10),
        )
    }
}

fn upload(
    sensor: &Mutex<Sensor<impl VfsFile>>,
    endpoint: Endpoint,
    start: Instant,
    finished: mpsc::Receiver<Instant>,
) -> Result<u32> {
    let mut reply = [0; MAX_REPLY_BYTES];
    let mut retries = 0;
    let mut deadline = None;
    let mut link = None;
    loop {
        if deadline.is_none() {
            match finished.try_recv() {
                Ok(end) => deadline = Some(end + Duration::from_secs(20)),
                Err(mpsc::TryRecvError::Disconnected) => return Ok(retries),
                Err(mpsc::TryRecvError::Empty) => {}
            }
        }
        let pending = sensor
            .lock()
            .map_err(|_| EdgeJournalError::LockPoisoned)?
            .stats()
            .unacked_sample_count;
        if let Some(limit) = deadline {
            if pending == 0 || Instant::now() >= limit {
                return Ok(retries);
            }
        } else if pending < MAX_BATCH_RECORDS as u64 {
            thread::sleep(Duration::from_millis(2));
            continue;
        }
        let transport = match &mut link {
            Some(transport) => transport,
            None => match endpoint.connect() {
                Ok(transport) => link.insert(transport),
                Err(error) => {
                    retries += 1;
                    eprintln!("link unavailable ({:?}), retrying", error.kind());
                    thread::sleep(Duration::from_millis(500));
                    continue;
                }
            },
        };
        let now = start.elapsed().as_millis().try_into()?;
        match transport.sync_shared(sensor, now, true, &mut reply)? {
            Progress::Waiting => thread::sleep(Duration::from_millis(10)),
            Progress::Retry { after_ms, reason } if after_ms > 0 => {
                retries += 1;
                if reason == reddb_mcu::edge::RetryReason::Transport {
                    link = None;
                }
                eprintln!("retry={reason:?} backoff_ms={after_ms}");
            }
            p @ (Progress::Rejected { .. } | Progress::RepairRequired { .. }) => {
                return Err(format!("upload failed: {p:?}, keep journal").into());
            }
            _ => {}
        }
    }
}

fn main() -> Result<()> {
    let args = std::env::args().skip(1).collect::<Vec<_>>();
    let [bind, peer, mtu, tenant, device, stream, generation, path, mode, count] = args.as_slice()
    else {
        return Err(
            "expected BIND PEER MTU TENANT DEVICE STREAM GENERATION JOURNAL DESTINATION COUNT"
                .into(),
        );
    };
    let count: u32 = count.parse()?;
    if count > 6000 {
        return Err("expected 0 to 6000 readings, use 0 for replay only".into());
    }
    let endpoint = Endpoint {
        bind: bind.parse()?,
        peer: peer.parse()?,
        key: journal::key("REDDB_EDGE_LINK_KEY")?,
        mtu: mtu.parse()?,
    };
    if endpoint.bind.is_ipv4() != endpoint.peer.is_ipv4()
        || endpoint.bind.port() == 0
        || endpoint.peer.port() == 0
        || !(20..=1200).contains(&endpoint.mtu)
        || endpoint.key == [0; 32]
    {
        return Err("invalid UDP endpoints, MTU or link key".into());
    }
    let id = StreamIdentity::new(tenant, device, stream, generation.parse()?)?;
    let (_writer, sensor) = journal::open_sensor(path, mode, id, 1024 * 1024)?;
    let mut peak = sensor.stats().unacked_sample_count;
    let sensor = Mutex::new(sensor);
    let (tx, rx) = mpsc::sync_channel(32);
    let (finished, done) = mpsc::channel();
    let mut latencies = Vec::with_capacity(count as usize);
    let start = Instant::now();
    let (dropped, sent) = thread::scope(|scope| -> Result<_> {
        let sampler = scope.spawn(move || capture(start, count, tx));
        let queue = &sensor;
        let network =
            scope.spawn(move || upload(queue, endpoint, start, done).map_err(|e| e.to_string()));
        let write = (|| -> Result<()> {
            for reading in rx {
                let mut writer = sensor.lock().map_err(|_| EdgeJournalError::LockPoisoned)?;
                writer.append(reading.time_ns, &reading.bytes)?;
                latencies.push(reading.due.elapsed().as_micros());
                peak = peak.max(writer.stats().unacked_sample_count);
            }
            Ok(())
        })();
        if write.is_ok() {
            let _ = finished.send(Instant::now());
        }
        drop(finished);
        let dropped = sampler.join().map_err(|_| "sampler failed")?;
        let sent = network.join().map_err(|_| "network worker failed")?;
        if let Err(error) = write {
            return Err(format!(
                "persisted {} of {count}, keep journal: {error}",
                latencies.len()
            )
            .into());
        }
        Ok((dropped, sent))
    })?;
    let stats = sensor
        .into_inner()
        .map_err(|_| EdgeJournalError::LockPoisoned)?
        .stats();
    println!("requested={count} persisted={} dropped={dropped} peak_pending={peak} pending={} confirmed={} elapsed_ms={}",
        latencies.len(), stats.unacked_sample_count, stats.durable_receipt_seq, start.elapsed().as_millis());
    if !latencies.is_empty() {
        latencies.sort_unstable();
        let quantile =
            |per_mille: usize| latencies[(latencies.len() * per_mille).div_ceil(1000) - 1];
        println!(
            "durable_us p50={} p99={} p999={} max={}",
            quantile(500),
            quantile(990),
            quantile(999),
            quantile(1000)
        );
    }
    println!("retries={}", sent?);
    if dropped != 0 || stats.unacked_sample_count != 0 {
        return Err("incomplete capture or upload, keep journal and retry with COUNT=0".into());
    }
    Ok(())
}
