use reddb_mcu::edge::{Destination, Progress, Sensor, StreamIdentity, MAX_REPLY_BYTES};
use reddb_mcu::file::{OpenMode, StdVfs, Vfs};
use reddb_mcu::transport::{Transport, UdpLink};
use std::io::{self, Read};
use std::net::UdpSocket;
use std::path::Path;
use std::time::{Duration, Instant};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

fn key(name: &str) -> Result<[u8; 32]> {
    let mut key = [0; 32];
    reddb_mcu::types::encoding::hex::decode_to_slice(&std::env::var(name)?, &mut key)?;
    Ok(key)
}

fn main() -> Result<()> {
    let args = std::env::args().skip(1).collect::<Vec<_>>();
    let [role, bind, peer, mtu, tenant, device, stream, generation, rest @ ..] = args.as_slice()
    else {
        return Err("expected ROLE BIND PEER MTU TENANT DEVICE STREAM GENERATION [URL | JOURNAL DESTINATION [SAMPLE]]".into());
    };
    let id = StreamIdentity::new(tenant, device, stream, generation.parse()?)?;
    let socket = UdpSocket::bind(bind)?;
    socket.connect(peer)?;
    let mut transport = Transport::new(
        UdpLink::new(socket)?,
        key("REDDB_EDGE_LINK_KEY")?,
        mtu.parse()?,
        Duration::from_secs(15),
    )?;
    match (role.as_str(), rest) {
        ("gateway", [url]) => gateway(&mut transport, &id, url),
        ("sensor", [journal, mode, samples @ ..]) if samples.len() <= 1 => {
            let destination = match mode.as_str() {
                "standalone" => Destination::Standalone,
                "cluster" => Destination::ReplicatedCloud,
                "gateway" => Destination::RedundantGateway,
                _ => return Err("choose standalone, cluster or gateway".into()),
            };
            let journal = Path::new(journal);
            let mut lock = journal.as_os_str().to_owned();
            lock.push(".lock");
            let writer = std::fs::OpenOptions::new()
                .read(true)
                .write(true)
                .create(true)
                .truncate(false)
                .open(lock)?;
            writer.try_lock()?;
            let file = StdVfs.open(journal, OpenMode::create_keep())?;
            let mut sensor = Sensor::open(
                file,
                64 * 1024,
                id,
                destination,
                key("REDDB_SENSOR_UPSTREAM_KEY")?,
            )?;
            let parent = journal
                .parent()
                .filter(|p| !p.as_os_str().is_empty())
                .unwrap_or_else(|| Path::new("."));
            StdVfs.sync_dir(parent)?;
            if let Some(sample) = samples.first() {
                let time = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH)?;
                sensor.append(time.as_nanos().try_into()?, sample.as_bytes())?;
            }
            let clock = Instant::now();
            let mut buf = [0; MAX_REPLY_BYTES];
            loop {
                let progress = transport.sync(
                    &mut sensor,
                    clock.elapsed().as_millis().try_into()?,
                    true,
                    &mut buf,
                )?;
                println!(
                    "{progress:?} pending={}",
                    sensor.stats().unacked_sample_count
                );
                match progress {
                    Progress::Idle => return Ok(()),
                    Progress::Confirmed(_)
                    | Progress::Replaying { .. }
                    | Progress::Retry { after_ms: 0, .. } => {}
                    _ => {
                        return Err(
                            "journal retained, retry without a new sample after checking the link"
                                .into(),
                        )
                    }
                }
            }
        }
        _ => Err(
            "use gateway URL or sensor JOURNAL DESTINATION [SAMPLE] after the stream arguments"
                .into(),
        ),
    }
}

fn gateway(transport: &mut Transport<UdpLink>, id: &StreamIdentity, url: &str) -> Result<()> {
    let uri = url.parse::<ureq::http::Uri>()?;
    let local = matches!(uri.host(), Some("127.0.0.1" | "[::1]"));
    if !(uri.scheme_str() == Some("https") || local && uri.scheme_str() == Some("http"))
        || uri.host().is_none()
        || uri.authority().is_some_and(|a| a.as_str().contains('@'))
        || uri.query().is_some()
        || uri.path() != "/"
    {
        return Err("expected HTTPS origin or HTTP loopback origin".into());
    }
    let token = std::env::var("REDDB_EDGE_TOKEN").ok();
    if !local && token.as_deref().is_none_or(|s| s.trim().is_empty()) {
        return Err("set REDDB_EDGE_TOKEN for the upstream".into());
    }
    let agent: ureq::Agent = ureq::Agent::config_builder()
        .http_status_as_error(false)
        .max_redirects(0)
        .timeout_global(Some(Duration::from_secs(8)))
        .build()
        .into();
    loop {
        let result = transport.serve_once(id, |path, body, reply| {
            let mut req = agent
                .post(format!("{}{path}", url.trim_end_matches('/')))
                .header("Content-Type", "application/json")
                .header("X-RedDB-Tenant", id.tenant.as_str());
            if let Some(token) = &token {
                req = req.header("Authorization", format!("Bearer {token}"));
            }
            let mut response = req.send(body).map_err(io::Error::other)?;
            let status = response.status().as_u16();
            if status != 200 && status != 202 {
                return Ok((status, 0));
            }
            let mut reader = response.body_mut().as_reader();
            let mut size = 0;
            while size < reply.len() {
                let n = reader.read(&mut reply[size..])?;
                if n == 0 {
                    break;
                }
                size += n;
            }
            if size == reply.len() && reader.read(&mut [0])? != 0 {
                return Err(io::Error::from(io::ErrorKind::InvalidData));
            }
            Ok((status, size))
        });
        if let Err(error) = result {
            if !matches!(
                error.kind(),
                io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut
            ) {
                eprintln!("gateway did not complete the exchange ({:?})", error.kind());
                std::thread::sleep(Duration::from_millis(50));
            }
        }
    }
}
