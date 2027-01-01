use reddb_mcu::edge::{Destination, Leaf, Progress, StreamIdentity, MAX_REPLY_BYTES};
use reddb_mcu::file::{OpenMode, StdVfs, Vfs};
use std::io::{self, Read};
use std::path::Path;
use std::time::{Duration, Instant};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args = std::env::args().skip(1).collect::<Vec<_>>();
    let [url, journal, device, generation, mode, key, count] = args.as_slice() else {
        return Err(
            "expected URL JOURNAL DEVICE GENERATION standalone|cluster|gateway KEY_HEX COUNT"
                .into(),
        );
    };
    let destination = match mode.as_str() {
        "standalone" => Destination::Standalone,
        "cluster" => Destination::ReplicatedCloud,
        "gateway" => Destination::RedundantGateway,
        _ => return Err("unknown destination".into()),
    };
    let mut pin = [0u8; 32];
    reddb_mcu::types::encoding::hex::decode_to_slice(key, &mut pin)?;
    let stream = StreamIdentity::new("default", device.as_str(), "telemetry", generation.parse()?)?;
    let file = StdVfs.open(Path::new(journal), OpenMode::create_keep())?;
    let mut leaf = Leaf::open(file, 64 * 1024, stream, destination, pin)?;
    let count = count.parse::<u32>()?;
    let mut index = 0;
    let agent: ureq::Agent = ureq::Agent::config_builder()
        .http_status_as_error(false)
        .timeout_global(Some(Duration::from_secs(5)))
        .max_redirects(0)
        .build()
        .into();
    let mut reply = [0; MAX_REPLY_BYTES];
    let clock = Instant::now();
    loop {
        while index < count {
            match leaf.append(i64::from(index), format!("temp-{index}").as_bytes()) {
                Ok(_) => index += 1,
                Err(reddb_mcu::file::edge_journal::EdgeJournalError::BufferFull { .. }) => break,
                Err(err) => return Err(err.into()),
            }
        }
        let progress = leaf.tick(
            clock.elapsed().as_millis() as u64,
            true,
            &mut reply,
            |path, body, reply| {
                let mut req = agent
                    .post(format!("{}{path}", url.trim_end_matches('/')))
                    .header("Content-Type", "application/json");
                if let Ok(token) = std::env::var("REDDB_EDGE_TOKEN") {
                    req = req.header("Authorization", format!("Bearer {token}"));
                }
                let mut response = req.send(body).map_err(io::Error::other)?;
                let status = response.status().as_u16();
                let mut reader = response.body_mut().as_reader();
                let mut size = 0;
                while size < reply.len() {
                    let read = reader.read(&mut reply[size..])?;
                    if read == 0 {
                        break;
                    }
                    size += read;
                }
                if size == reply.len() && reader.read(&mut [0])? != 0 {
                    return Err(io::Error::other("oversized response"));
                }
                Ok((status, size))
            },
        )?;
        let stats = leaf.stats();
        println!(
            "{progress:?} pending={} confirmed={} segments={}",
            stats.unacked_sample_count, stats.durable_receipt_seq, stats.active_segments
        );
        match progress {
            Progress::Idle => break,
            Progress::Retry { after_ms, .. } => std::thread::sleep(Duration::from_millis(after_ms)),
            Progress::Waiting | Progress::Offline => std::thread::sleep(Duration::from_millis(10)),
            Progress::RepairRequired { missing_from } => {
                return Err(format!("restore missing prefix from {missing_from}").into())
            }
            Progress::Rejected { status } => {
                return Err(format!(
                    "receiver rejected the batch (HTTP {status}), journal retained"
                )
                .into())
            }
            Progress::Confirmed(_) | Progress::Replaying { .. } => {}
        }
    }
    Ok(())
}
