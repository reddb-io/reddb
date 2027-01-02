#[path = "edge_datagram/journal.rs"]
mod journal;
use journal::key;
use reddb_mcu::edge::{Progress, StreamIdentity, MAX_REPLY_BYTES};

use reddb_mcu::transport::{Transport, UdpLink};
use std::io::{self, Read};
use std::net::UdpSocket;

use std::time::{Duration, Instant};

#[path = "edge_datagram/many.rs"]
mod many;

const EXCHANGE_TIMEOUT: Duration = Duration::from_secs(15);
type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

fn main() -> Result<()> {
    let args = std::env::args().skip(1).collect::<Vec<_>>();
    if args.first().is_some_and(|role| role == "gateway-many") {
        return many::run(&args[1..]);
    }
    let [role, bind, peer, mtu, tenant, device, stream, generation, rest @ ..] = args.as_slice()
    else {
        return Err("expected gateway-many BIND URL PEERS_FILE [--stop-on-stdin] or ROLE BIND PEER MTU TENANT DEVICE STREAM GENERATION [URL | JOURNAL DESTINATION [SAMPLE]]".into());
    };
    let id = StreamIdentity::new(tenant, device, stream, generation.parse()?)?;
    let socket = UdpSocket::bind(bind)?;
    socket.connect(peer)?;
    let mut transport = Transport::new(
        UdpLink::new(socket)?,
        key("REDDB_EDGE_LINK_KEY")?,
        mtu.parse()?,
        EXCHANGE_TIMEOUT,
    )?;
    match (role.as_str(), rest) {
        ("gateway", [url]) => gateway(&mut transport, &id, url),
        ("sensor", [journal, mode, samples @ ..]) if samples.len() <= 1 => {
            let (_writer, mut sensor) = journal::open_sensor(journal, mode, id, 64 * 1024)?;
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

struct Upstream<'a> {
    origin: &'a str,
    token: Option<String>,
    agent: ureq::Agent,
}

impl<'a> Upstream<'a> {
    fn new(url: &'a str) -> Result<Self> {
        let uri = url.parse::<ureq::http::Uri>()?;
        let local = matches!(uri.host(), Some("127.0.0.1" | "[::1]"));
        if !(uri.scheme_str() == Some("https") || local && uri.scheme_str() == Some("http"))
            || uri.host().is_none()
            || uri.authority().is_some_and(|a| a.as_str().contains('@'))
            || uri.query().is_some()
            || url.contains('#')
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
        Ok(Self {
            origin: url.trim_end_matches('/'),
            token,
            agent,
        })
    }

    fn post(
        &self,
        id: &StreamIdentity,
        path: &str,
        body: &[u8],
        reply: &mut [u8],
    ) -> io::Result<(u16, usize)> {
        let mut req = self
            .agent
            .post(format!("{}{path}", self.origin))
            .header("Content-Type", "application/json")
            .header("X-RedDB-Tenant", id.tenant.as_str());
        if let Some(token) = &self.token {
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
    }
}

fn gateway(transport: &mut Transport<UdpLink>, id: &StreamIdentity, url: &str) -> Result<()> {
    let upstream = Upstream::new(url)?;
    loop {
        let result =
            transport.serve_once(id, |path, body, reply| upstream.post(id, path, body, reply));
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
