use std::collections::BTreeMap;
use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4, UdpSocket};
use std::sync::{Arc, Mutex, Weak};
use std::time::{Duration, Instant};

use hmac::{Hmac, KeyInit, Mac};
use reddb_mcu::edge::relay::MAX_RELAY_HOPS;
use reddb_mcu::edge::routes::{Routes, ROUTE_TTL_MS};
use reddb_mcu::edge::Destination;
use reddb_types::encoding::hex;
use serde::{Deserialize, Serialize};
use sha2::Sha256;

use super::Settings;
use crate::edge_sync::http_coordinator::format_bearer_header;
use crate::edge_sync::HttpEdgeClient;

const GROUP: Ipv4Addr = Ipv4Addr::new(239, 255, 82, 68);
const PORT: u16 = 49418;
const INTERVAL: Duration = Duration::from_secs(4);
const PACKET_LIMIT: usize = 1400;

pub(super) struct Config {
    key: [u8; 32],
    addr: Option<SocketAddrV4>,
    http: bool,
    ca: Option<String>,
}

impl Config {
    pub(super) fn parse(
        get: impl Fn(&str) -> Option<String>,
        relay: bool,
    ) -> Result<Option<Self>, String> {
        let addr = get("REDDB_SENSOR_MESH_ADDR");
        let scheme = get("REDDB_SENSOR_MESH_HTTP");
        let ca = get("REDDB_SENSOR_MESH_CA_FILE");
        let Some(secret) = get("REDDB_SENSOR_MESH_KEY") else {
            if addr.is_some() || scheme.is_some() || ca.is_some() {
                return Err("mesh settings require REDDB_SENSOR_MESH_KEY".into());
            }
            return Ok(None);
        };
        let mut key = [0; 32];
        hex::decode_to_slice(&secret, &mut key)
            .map_err(|_| "REDDB_SENSOR_MESH_KEY must be 32 hex-encoded bytes")?;
        if key == [0; 32] {
            return Err("REDDB_SENSOR_MESH_KEY must not be zero".into());
        }
        let http = match scheme.as_deref() {
            None | Some("false" | "0") => false,
            Some("true" | "1") => true,
            _ => return Err("REDDB_SENSOR_MESH_HTTP must be true or false".into()),
        };
        let addr = match (relay, addr) {
            (false, None) => None,
            (false, Some(_)) => return Err("only a relay advertises REDDB_SENSOR_MESH_ADDR".into()),
            (true, Some(raw)) => Some(
                raw.parse::<SocketAddrV4>()
                    .ok()
                    .filter(|a| a.ip().is_private() && a.port() > 0)
                    .ok_or("REDDB_SENSOR_MESH_ADDR requires private IPv4:port")?,
            ),
            (true, None) => return Err("mesh relay requires REDDB_SENSOR_MESH_ADDR".into()),
        };
        if http && ca.is_some() {
            return Err("mesh CA requires HTTPS".into());
        }
        Ok(Some(Self {
            key,
            addr,
            http,
            ca,
        }))
    }
}

#[derive(Serialize, Deserialize)]
enum Message {
    Probe([u8; 16]),
    Offer {
        challenge: [u8; 16],
        addr: SocketAddrV4,
        path: Vec<String>,
        connected: bool,
        load: u8,
    },
}

struct Discovery {
    mac: Hmac<Sha256>,
    addr: Option<SocketAddrV4>,
    device: String,
    challenge: [u8; 16],
    upstream: Option<String>,
    auth: Option<String>,
    pin: String,
    tenant: String,
    client: HttpEdgeClient,
}

struct Table {
    live: Routes,
    delayed: Routes,
    peers: BTreeMap<String, (SocketAddrV4, u64)>,
    direct: bool,
    load: u8,
}

pub(super) struct Mesh {
    table: Mutex<Table>,
    started: Instant,
    scheme: &'static str,
    pub(super) peer_auth: Option<String>,
    pub(super) client: HttpEdgeClient,
}

impl Mesh {
    fn new(settings: &Settings, config: &Config) -> Self {
        let device = &settings.stream.device;
        Self {
            started: Instant::now(),
            client: HttpEdgeClient::new(settings.config.http_timeout_ms),
            scheme: if config.http { "http" } else { "https" },
            peer_auth: settings
                .config
                .peer_token
                .as_deref()
                .map(format_bearer_header),
            table: Mutex::new(Table {
                direct: false,
                load: 0,
                peers: BTreeMap::new(),
                live: Routes::new(device.clone()),
                delayed: Routes::new(device.clone()),
            }),
        }
    }

    pub(super) fn start(settings: &Settings) -> Result<Option<Arc<Self>>, String> {
        let Some(config) = &settings.mesh else {
            return Ok(None);
        };
        let mut configured = Self::new(settings, config);
        if !config.http {
            let file = config
                .ca
                .as_ref()
                .ok_or("mesh HTTPS requires REDDB_SENSOR_MESH_CA_FILE")?;
            let pem = std::fs::read(file).map_err(|e| format!("read peer CA: {e}"))?;
            configured.client =
                HttpEdgeClient::with_peer_ca(settings.config.http_timeout_ms, &pem)?;
        }
        let mesh = Arc::new(configured);
        let discovery = Discovery::new(settings, config);
        let weak = Arc::downgrade(&mesh);
        std::thread::Builder::new()
            .name("sensor-discovery".into())
            .spawn(move || discovery.run(weak))
            .map_err(|e| e.to_string())?;
        Ok(Some(mesh))
    }

    fn now(&self) -> u64 {
        self.started.elapsed().as_millis() as u64
    }

    pub(super) fn set_load(&self, load: u8) {
        if let Ok(mut table) = self.table.lock() {
            table.load = load;
        }
    }

    pub(super) fn failed(&self, device: &str) {
        if let Ok(mut table) = self.table.lock() {
            table.live.failed(self.now(), device);
            table.delayed.failed(self.now(), device);
        }
    }

    pub(super) fn next(&self, exclude: &str, previous: &str, hops: u8) -> Option<(String, String)> {
        let table = self.table.lock().ok()?;
        let now = self.now();
        let remaining = MAX_RELAY_HOPS.checked_sub(hops)?;
        let eligible = |routes: &Routes| {
            routes
                .best_avoiding(now, &[exclude, previous], remaining)
                .map(|p| p[0].clone())
        };
        let peer = eligible(&table.live).or_else(|| eligible(&table.delayed))?;
        let (addr, _) = table.peers.get(&peer)?;
        Some((peer, format!("{}://{addr}", self.scheme)))
    }

    pub(super) fn direct(&self) -> bool {
        self.table.lock().is_ok_and(|t| t.direct)
    }
}

impl Discovery {
    fn new(settings: &Settings, config: &Config) -> Self {
        let mut mac = Hmac::<Sha256>::new_from_slice(&config.key).expect("fixed key length");
        mac.update(b"RedDB-Sensor-Discovery-v1\0");
        mac.update(&settings.pin);
        mac.update(&[
            match settings.destination {
                Destination::Standalone => 1,
                Destination::ReplicatedCloud => 2,
                Destination::RedundantGateway => 3,
            },
            u8::from(config.http),
        ]);
        mac.update(settings.stream.tenant.as_bytes());
        mac.update(&[0]);
        Self {
            mac,
            addr: config.addr,
            device: settings.stream.device.clone(),
            challenge: [0; 16],
            upstream: settings.config.upstream_url.clone(),
            auth: settings
                .config
                .upstream_token
                .as_deref()
                .map(format_bearer_header),
            client: HttpEdgeClient::new(settings.config.http_timeout_ms.min(750)),
            tenant: settings.stream.tenant.clone(),
            pin: hex::encode(settings.pin),
        }
    }

    fn encode(&self, msg: Message) -> Option<Vec<u8>> {
        let mut body = serde_json::to_vec(&msg).ok()?;
        if body.len() + 32 > PACKET_LIMIT {
            return None;
        }
        let mut mac = self.mac.clone();
        mac.update(&body);
        body.extend_from_slice(&mac.finalize().into_bytes());
        Some(body)
    }

    fn receive(&self, mesh: &Mesh, from: SocketAddrV4, bytes: &[u8]) -> Option<Vec<u8>> {
        if from.port() != PORT
            || !from.ip().is_private()
            || !(33..=PACKET_LIMIT).contains(&bytes.len())
        {
            return None;
        }
        let (body, tag) = bytes.split_at(bytes.len() - 32);
        let mut mac = self.mac.clone();
        mac.update(body);
        mac.verify_slice(tag).ok()?;
        let now = mesh.now();
        let mut table = mesh.table.lock().ok()?;
        match serde_json::from_slice(body).ok()? {
            Message::Probe(challenge) => {
                let addr = self.addr?;
                if challenge == self.challenge {
                    return None;
                }
                let route = table.live.best(now, "");
                let connected = table.direct || route.is_some();
                let mut path = vec![self.device.clone()];
                if !table.direct {
                    if let Some(next) = route.or_else(|| table.delayed.best(now, "")) {
                        path.extend_from_slice(next);
                    }
                }
                if path.len() > usize::from(MAX_RELAY_HOPS) {
                    return None;
                }
                self.encode(Message::Offer {
                    addr,
                    challenge,
                    path,
                    connected,
                    load: table.load,
                })
            }
            Message::Offer {
                challenge,
                addr,
                path,
                connected,
                load,
            } => {
                if challenge != self.challenge || addr.ip() != from.ip() || addr.port() == 0 {
                    return None;
                }
                let peer = path.first()?;
                table
                    .peers
                    .retain(|_, (_, at)| now.saturating_sub(*at) < ROUTE_TTL_MS);
                if !table.peers.contains_key(peer) && table.peers.len() >= 16 {
                    return None;
                }
                if load == 100 || path.iter().any(|d| d == &self.device) {
                    table.live.observe(now, peer, &[], 100);
                    table.delayed.observe(now, peer, &[], 100);
                    table.peers.remove(peer);
                    return None;
                }
                let table = &mut *table;
                let (current, old) = if connected {
                    (&mut table.live, &mut table.delayed)
                } else {
                    (&mut table.delayed, &mut table.live)
                };
                if current.observe(now, peer, &path, load) {
                    old.observe(now, peer, &[], 100);
                    table.peers.insert(peer.clone(), (addr, now));
                }
                None
            }
        }
    }

    fn reachable(&self) -> bool {
        let Some(url) = self.upstream.as_ref() else {
            return false;
        };
        self.client
            .get_json(
                &format!("{url}/v1/edge/custody-key"),
                &self.tenant,
                self.auth.as_deref(),
            )
            .is_ok_and(|r| {
                r.status == 200
                    && serde_json::from_slice::<serde_json::Value>(&r.body)
                        .is_ok_and(|v| v["verifying_key_hex"].as_str() == Some(self.pin.as_str()))
            })
    }

    fn bind() -> std::io::Result<UdpSocket> {
        let socket = UdpSocket::bind((Ipv4Addr::UNSPECIFIED, PORT))?;
        socket.set_multicast_ttl_v4(1)?;
        socket.set_read_timeout(Some(Duration::from_millis(250)))?;
        socket.join_multicast_v4(&GROUP, &Ipv4Addr::UNSPECIFIED)?;
        Ok(socket)
    }

    fn run(mut self, weak: Weak<Mesh>) {
        let mut socket = None;
        let mut buf = [0; PACKET_LIMIT + 1];
        let mut next = Instant::now();
        while let Some(mesh) = weak.upgrade() {
            if Instant::now() >= next {
                let direct = self.reachable();
                if let Ok(mut state) = mesh.table.lock() {
                    state.direct = direct;
                }
                self.challenge
                    .copy_from_slice(&crate::auth::store::random_bytes(16));
                if socket.is_none() {
                    socket = Self::bind().ok();
                }
                if let (Some(udp), Some(probe)) =
                    (&socket, self.encode(Message::Probe(self.challenge)))
                {
                    if udp.send_to(&probe, (GROUP, PORT)).is_err() {
                        socket = None;
                    }
                }
                next = Instant::now() + INTERVAL;
            }
            let Some(udp) = &socket else {
                drop(mesh);
                std::thread::sleep(INTERVAL);
                continue;
            };
            match udp.recv_from(&mut buf) {
                Ok((n, SocketAddr::V4(from))) => {
                    if let Some(offer) = self.receive(&mesh, from, &buf[..n]) {
                        let _ = udp.send_to(&offer, from);
                    }
                }
                Err(e)
                    if !matches!(
                        e.kind(),
                        std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                    ) =>
                {
                    socket = None
                }
                _ => {}
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::super::tests::settings;
    use super::*;

    fn node(id: &str, ip: u8) -> (Mesh, Discovery) {
        let key = "42".repeat(32);
        let addr = format!("10.1.0.{ip}:9443");
        let settings = settings(&[
            ("REDDB_SENSOR_MESH_KEY", &key),
            ("REDDB_SENSOR_MESH_ADDR", &addr),
            ("REDDB_SENSOR_RELAY", "true"),
            ("REDDB_SENSOR_DEVICE", id),
            ("REDDB_EDGE_UPSTREAM_URL", ""),
        ])
        .unwrap();
        let config = settings.mesh.as_ref().unwrap();
        let mut discovery = Discovery::new(&settings, config);
        discovery.challenge = [ip; 16];
        (Mesh::new(&settings, config), discovery)
    }

    fn learn(child: &(Mesh, Discovery), parent: &(Mesh, Discovery)) {
        let probe = child.1.encode(Message::Probe(child.1.challenge)).unwrap();
        let addr = |d: &Discovery| SocketAddrV4::new(*d.addr.unwrap().ip(), PORT);
        let offer = parent.1.receive(&parent.0, addr(&child.1), &probe).unwrap();
        child.1.receive(&child.0, addr(&parent.1), &offer);
    }

    #[test]
    fn signed_offers_propagate_withdraw_and_change_exit() {
        let exit = node("s0", 1);
        let a = node("s30", 2);
        let b = node("s60", 3);
        let leaf = node("s90", 4);
        exit.0.table.lock().unwrap().direct = true;
        learn(&a, &exit);
        learn(&b, &a);
        learn(&leaf, &b);
        assert_eq!(
            leaf.0
                .table
                .lock()
                .unwrap()
                .live
                .best(leaf.0.now(), "")
                .unwrap(),
            ["s60", "s30", "s0"]
        );
        assert!(leaf.0.next("s0", "", 0).is_none());
        assert!(leaf.0.next("", "", 6).is_none());
        assert_eq!(leaf.0.next("", "", 0).unwrap().1, "https://10.1.0.3:9443");
        assert!(leaf.0.next("", "s30", 1).is_none());
        learn(&a, &b);
        assert!(a.0.next("s0", "", 0).is_none());
        exit.0.table.lock().unwrap().direct = false;
        learn(&a, &exit);
        learn(&b, &a);
        learn(&leaf, &b);
        assert!(leaf
            .0
            .table
            .lock()
            .unwrap()
            .live
            .best(leaf.0.now(), "")
            .is_none());
        assert!(leaf.0.next("", "", 0).is_some());
        b.0.table.lock().unwrap().direct = true;
        learn(&leaf, &b);
        learn(&a, &b);
        assert_eq!(a.0.next("", "", 0).unwrap().0, "s60");
        assert_eq!(
            leaf.0
                .table
                .lock()
                .unwrap()
                .live
                .best(leaf.0.now(), "")
                .unwrap(),
            ["s60"]
        );
        b.0.set_load(100);
        learn(&leaf, &b);
        assert!(leaf.0.next("", "", 0).is_none());
    }

    #[test]
    fn stale_wrong_origin_wrong_tenant_and_modified_offers_are_ignored() {
        let (mesh, mut receiver) = node("leaf", 1);
        let (_, sender) = node("relay", 2);
        let addr = sender.addr.unwrap();
        let from = SocketAddrV4::new(*addr.ip(), PORT);
        let offer = || Message::Offer {
            challenge: [1; 16],
            addr,
            path: vec!["relay".to_owned()],
            connected: true,
            load: 0,
        };
        let packet = sender.encode(offer()).unwrap();
        receiver.receive(
            &mesh,
            SocketAddrV4::new(Ipv4Addr::new(10, 1, 0, 3), PORT),
            &packet,
        );
        let mut corrupt = packet.clone();
        *corrupt.last_mut().unwrap() ^= 1;
        receiver.receive(&mesh, from, &corrupt);
        let other = settings(&[
            ("REDDB_SENSOR_TENANT", "other"),
            ("REDDB_SENSOR_MESH_KEY", &"42".repeat(32)),
        ])
        .unwrap();
        let foreign = Discovery::new(&other, other.mesh.as_ref().unwrap());
        receiver.receive(&mesh, from, &foreign.encode(offer()).unwrap());
        receiver.challenge = [8; 16];
        receiver.receive(&mesh, from, &packet);
        assert!(mesh.next("", "", 0).is_none());
        receiver.challenge = [1; 16];
        receiver.receive(&mesh, from, &packet);
        assert_eq!(mesh.next("", "", 0).unwrap().0, "relay");
    }

    #[test]
    fn broken_preferred_relay_falls_through_to_another_in_one_attempt() {
        use std::io::{Read, Write};
        use std::net::TcpListener;
        let (mut mesh, _) = node("leaf", 1);
        mesh.scheme = "http";
        mesh.peer_auth = Some("Bearer neighbors".into());
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let SocketAddr::V4(addr) = listener.local_addr().unwrap() else {
            unreachable!()
        };
        let closed = TcpListener::bind("127.0.0.1:0").unwrap();
        let SocketAddr::V4(bad) = closed.local_addr().unwrap() else {
            unreachable!()
        };
        drop(closed);
        {
            let mut table = mesh.table.lock().unwrap();
            for (id, endpoint) in [("a", bad), ("b", addr)] {
                assert!(table.live.observe(0, id, &[id.to_owned()], 0));
                table.peers.insert(id.into(), (endpoint, 0));
            }
        }
        let handle = std::thread::spawn(move || {
            let (mut socket, _) = listener.accept().unwrap();
            socket
                .set_read_timeout(Some(Duration::from_secs(5)))
                .unwrap();
            let mut raw = vec![];
            while !raw.windows(4).any(|b| b == b"\r\n\r\n") {
                let mut buf = [0u8; 1024];
                let n = socket.read(&mut buf).unwrap();
                assert!(n > 0 && raw.len() < 8192);
                raw.extend_from_slice(&buf[..n]);
            }
            let req = String::from_utf8_lossy(&raw).to_lowercase();
            assert!(req.contains("authorization: bearer neighbors"));
            assert!(!req.contains("upstream-only"));
            socket
                .write_all(
                    b"HTTP/1.1 202 Accepted\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                )
                .unwrap();
        });
        let uploader = super::super::Uploader {
            mesh: Some(Arc::new(mesh)),
            client: HttpEdgeClient::new(3000),
            upstream: None,
            auth: Some("Bearer upstream-only".into()),
            tenant: "default".into(),
        };
        assert_eq!(
            uploader
                .send("/batches", b"", "leaf", "", 0)
                .unwrap()
                .status,
            202
        );
        handle.join().unwrap();
    }
}
