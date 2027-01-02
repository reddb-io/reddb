use std::fs::{File, OpenOptions};
use std::path::Path;
use std::sync::{mpsc, Arc, Mutex, Weak};
use std::time::{Duration, Instant};

use reddb_file::edge_journal::{EdgeJournalError, EdgeJournalStats, JournalSample};
use reddb_file::{vfs::StdFile, OpenMode, StdVfs, Vfs};
use reddb_mcu::edge::{Destination, Preparation, Progress, Sensor, StreamIdentity};
use reddb_types::encoding::hex;

use super::http_coordinator::{format_bearer_header, stream_relay_path};
use super::EdgeHttpReply;
use mesh::Mesh;
use outbox::Outbox;
use reddb_wire::edge_sync::{CustodyReceipt, SyncBatch};

mod mesh;
mod outbox;
mod spool;
use super::{EdgeNodeRole, EdgeSyncServerConfig, HttpEdgeClient};
use crate::operational_bootstrap::OperationalNodeRole;
use crate::server::RedDBServer;

#[cfg(test)]
mod tests;

pub(crate) fn configure_listener(
    server: &mut RedDBServer,
    sensor: Option<&SensorServer>,
) -> Result<(), String> {
    let config = match sensor {
        Some(sensor) => sensor.0.config.clone(),
        None => EdgeSyncServerConfig::from_env()?,
    };
    server.set_edge_sync_config(config);
    server.sensor = sensor.cloned();
    Ok(())
}

struct Settings {
    stream: StreamIdentity,
    destination: Destination,
    pin: [u8; 32],
    capacity: u64,
    relay: bool,
    config: EdgeSyncServerConfig,
    mesh: Option<mesh::Config>,
    spool_bytes: Option<u64>,
}

impl Settings {
    fn parse(lookup: impl Fn(&str) -> Option<String>) -> Result<Self, String> {
        let get = |name: &str| {
            lookup(name)
                .map(|v| v.trim().to_owned())
                .filter(|v| !v.is_empty())
        };
        let required = |name: &str| get(name).ok_or_else(|| format!("sensor requires {name}"));
        let number = |name: &str, default: u64| {
            get(name).map_or(Ok(default), |v| {
                v.parse::<u64>().map_err(|_| format!("invalid {name}"))
            })
        };
        let relay = match get("REDDB_SENSOR_RELAY").as_deref() {
            None | Some("false" | "0") => false,
            Some("true" | "1") => true,
            _ => return Err("REDDB_SENSOR_RELAY must be true or false".into()),
        };
        let caps = OperationalNodeRole::Sensor.capabilities(relay);
        if let Some(tier) = get("REDDB_EDGE_CUSTODY_TIER") {
            if !caps.relay || EdgeNodeRole::parse_env(&tier)? != EdgeNodeRole::PeerRelay {
                return Err(
                    "sensor cannot assume a custody tier, use REDDB_SENSOR_RELAY for forwarding"
                        .into(),
                );
            }
        }
        let config = EdgeSyncServerConfig::from_env_lookup(|name| {
            if name == "REDDB_EDGE_CUSTODY_TIER" {
                Some("peer_relay".into())
            } else {
                get(name)
            }
        })?;
        if !config.gateway_peers.is_empty() || !config.upstream_cloud_keys.is_empty() {
            return Err(
                "sensor requires a single pinned destination, not a gateway configuration".into(),
            );
        }
        let mesh = mesh::Config::parse(get, relay)?;
        if mesh.is_none() {
            required("REDDB_EDGE_UPSTREAM_URL")?;
        }
        if mesh.is_some()
            && config.peer_token.is_some()
            && config.peer_token.as_deref().map(format_bearer_header)
                == config.upstream_token.as_deref().map(format_bearer_header)
        {
            return Err("mesh peers require credentials distinct from the upstream token".into());
        }
        let spool_bytes = if get("REDDB_SENSOR_SPOOL_BYTES").is_some() || (mesh.is_some() && relay)
        {
            let size = number("REDDB_SENSOR_SPOOL_BYTES", 1024 * 1024)?;
            if !relay || !(8192..=64 * 1024 * 1024).contains(&size) || size % 4096 != 0 {
                return Err(
                    "sensor spool requires relay and a multiple of 4096 from 8 KiB to 64 MiB"
                        .into(),
                );
            }
            Some(size)
        } else {
            None
        };
        let stream = StreamIdentity::new(
            get("REDDB_SENSOR_TENANT").unwrap_or_else(|| "default".into()),
            required("REDDB_SENSOR_DEVICE")?,
            get("REDDB_SENSOR_STREAM").unwrap_or_else(|| "telemetry".into()),
            number("REDDB_SENSOR_GENERATION", 1)?,
        )
        .map_err(|err| err.to_string())?;
        let destination = match get("REDDB_SENSOR_DESTINATION").as_deref() {
            Some("standalone") => Destination::Standalone,
            Some("redundant_gateway") => Destination::RedundantGateway,
            None | Some("replicated_cloud") => Destination::ReplicatedCloud,
            _ => return Err("REDDB_SENSOR_DESTINATION must be standalone, replicated_cloud or redundant_gateway".into()),
        };
        let mut pin = [0; 32];
        hex::decode_to_slice(&required("REDDB_SENSOR_UPSTREAM_KEY")?, &mut pin)
            .map_err(|_| "REDDB_SENSOR_UPSTREAM_KEY must be a 32-byte hex public key")?;
        let capacity = number("REDDB_SENSOR_CAPACITY_BYTES", 1024 * 1024)?;
        if !(16 * 1024..=1024 * 1024 * 1024).contains(&capacity) || capacity % 4096 != 0 {
            return Err(
                "REDDB_SENSOR_CAPACITY_BYTES must be a multiple of 4096 from 16 KiB to 1 GiB"
                    .into(),
            );
        }
        Ok(Self {
            stream,
            destination,
            pin,
            capacity,
            relay: caps.relay,
            mesh,
            spool_bytes,
            config,
        })
    }
}

#[derive(Clone)]
pub(crate) struct SensorServer(Arc<Inner>);

struct Inner {
    stream: StreamIdentity,
    relay: bool,
    config: EdgeSyncServerConfig,
    state: Mutex<State>,
    wake: mpsc::SyncSender<()>,
    outbox: Option<Arc<Outbox>>,
    _writer: File,
}

struct State {
    journal: Sensor<StdFile>,
    progress: &'static str,
}

impl SensorServer {
    pub(crate) fn from_env(path: &Path) -> Result<Self, String> {
        Self::start(path, Settings::parse(|name| std::env::var(name).ok())?)
    }

    fn start(path: &Path, settings: Settings) -> Result<Self, String> {
        if path.as_os_str().is_empty() || path == Path::new(":memory:") {
            return Err("sensor requires a persistent --path".into());
        }
        let mut journal_path = path.as_os_str().to_owned();
        journal_path.push(".sensor.rdej");
        let mut lock_path = journal_path.clone();
        lock_path.push(".lock");
        let writer = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(lock_path)
            .map_err(|err| format!("open sensor lock: {err}"))?;
        fs2::FileExt::try_lock_exclusive(&writer)
            .map_err(|err| format!("lock sensor journal: {err}"))?;
        let file = StdVfs
            .open(Path::new(&journal_path), OpenMode::create_keep())
            .map_err(|err| format!("open sensor journal: {err}"))?;
        let journal = Sensor::open(
            file,
            settings.capacity,
            settings.stream.clone(),
            settings.destination,
            settings.pin,
        )
        .map_err(|err| format!("initialize sensor journal: {err}"))?;
        let parent = path
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."));
        StdVfs
            .sync_dir(parent)
            .map_err(|err| format!("sync sensor directory: {err}"))?;
        let (wake, incoming) = mpsc::sync_channel(1);
        let worker = Uploader {
            client: HttpEdgeClient::new(settings.config.http_timeout_ms),
            upstream: settings.config.upstream_url.clone(),
            auth: settings
                .config
                .upstream_token
                .as_deref()
                .map(format_bearer_header),
            tenant: settings.stream.tenant.clone(),
            mesh: Mesh::start(&settings)?,
        };
        let outbox = Outbox::open(path, &settings, &worker)?;
        let inner = Arc::new(Inner {
            stream: settings.stream,
            relay: settings.relay,
            config: settings.config,
            state: Mutex::new(State {
                journal,
                progress: "starting",
            }),
            wake,
            outbox,
            _writer: writer,
        });
        let weak = Arc::downgrade(&inner);
        std::thread::Builder::new()
            .name("sensor-upload".into())
            .spawn(move || worker.run(weak, incoming))
            .map_err(|err| format!("start sensor uploader: {err}"))?;
        Ok(Self(inner))
    }

    pub(crate) fn stream(&self) -> &StreamIdentity {
        &self.0.stream
    }
    pub(crate) fn relay_enabled(&self) -> bool {
        self.0.relay
    }
    pub(crate) fn accepts_relay(&self, stream: &StreamIdentity) -> bool {
        self.relay_enabled()
            && self.stream().tenant == stream.tenant
            && self.stream().device != stream.device
    }

    pub(crate) fn queue_relay(
        &self,
        batch: &SyncBatch,
        prior_hops: u8,
        previous: &str,
    ) -> Option<Result<Option<CustodyReceipt>, String>> {
        self.0
            .outbox
            .as_ref()
            .map(|q| q.enqueue(batch, prior_hops, previous))
    }

    pub(crate) fn relay_pending(&self) -> Option<usize> {
        self.0.outbox.as_ref()?.pending()
    }

    pub(crate) fn append(&self, time: i64, payload: &[u8]) -> Result<u64, EdgeJournalError> {
        let seq = self.0.lock()?.journal.append(time, payload)?;
        let _ = self.0.wake.try_send(());
        Ok(seq)
    }

    pub(crate) fn status(&self) -> Result<(EdgeJournalStats, &'static str), EdgeJournalError> {
        let state = self.0.lock()?;
        Ok((state.journal.stats(), state.progress))
    }

    pub(crate) fn pending(
        &self,
        after: u64,
        limit: usize,
    ) -> Result<Vec<JournalSample>, EdgeJournalError> {
        self.0.lock()?.journal.read_pending(after, limit)
    }
}

impl Inner {
    fn lock(&self) -> Result<std::sync::MutexGuard<'_, State>, EdgeJournalError> {
        self.state
            .lock()
            .map_err(|_| EdgeJournalError::InvalidConfig {
                reason: "sensor lock poisoned",
            })
    }
}

#[derive(Clone)]
struct Uploader {
    mesh: Option<Arc<Mesh>>,
    client: HttpEdgeClient,
    upstream: Option<String>,
    auth: Option<String>,
    tenant: String,
}

impl Uploader {
    fn send(
        &self,
        path: &str,
        body: &[u8],
        origin: &str,
        previous: &str,
        hops: u8,
    ) -> Result<EdgeHttpReply, String> {
        let post = |client: &HttpEdgeClient, base: &str, auth: Option<&str>| {
            client.post_bounded(
                &format!("{base}{path}"),
                &self.tenant,
                auth,
                body,
                reddb_mcu::edge::MAX_REPLY_BYTES,
            )
        };
        let direct = || {
            post(
                &self.client,
                self.upstream.as_deref().ok_or("no direct upstream")?,
                self.auth.as_deref(),
            )
        };
        let Some(mesh) = &self.mesh else {
            return direct();
        };
        let try_direct = mesh.direct() && self.upstream.is_some();
        if try_direct {
            if let Ok(reply) = direct() {
                if reply.status < 500 {
                    return Ok(reply);
                }
            }
        }
        for _ in 0..2 {
            let Some((peer, url)) = mesh.next(origin, previous, hops) else {
                break;
            };
            let reply = post(&mesh.client, &url, mesh.peer_auth.as_deref());
            if reply.as_ref().is_ok_and(|r| matches!(r.status, 200 | 202)) {
                return reply;
            }
            mesh.failed(&peer);
        }
        if !try_direct && self.upstream.is_some() {
            return direct();
        }
        Err("mesh relay unavailable".into())
    }

    fn run(self, weak: Weak<Inner>, incoming: mpsc::Receiver<()>) {
        let Some(device) = weak.upgrade().map(|i| i.stream.device.clone()) else {
            return;
        };
        let clock = Instant::now();
        let now = || clock.elapsed().as_millis() as u64;
        while let Some(inner) = weak.upgrade() {
            let prepared = inner.lock().and_then(|mut state| {
                let prepared = state.journal.prepare_upload(now(), true)?;
                if matches!(prepared, Preparation::Ready(_)) {
                    state.progress = "uploading";
                }
                Ok(prepared)
            });
            drop(inner);
            let result = match prepared {
                Ok(Preparation::Ready(upload)) => {
                    let result = self.send(upload.path(), upload.body(), &device, "", 0);
                    let Some(current) = weak.upgrade() else {
                        return;
                    };
                    let response = result
                        .as_ref()
                        .map(|r| (r.status, r.body.as_slice()))
                        .map_err(|_| std::io::Error::other("sensor transport error"));
                    current
                        .lock()
                        .and_then(|mut s| s.journal.finish_upload(now(), upload, response))
                }
                Ok(Preparation::Progress(progress)) => Ok(progress),
                Err(error) => Err(error),
            };
            let (name, delay) = match result {
                Ok(Progress::Idle) => ("idle", None),
                Ok(Progress::Retry { after_ms, .. }) => ("retry", Some(after_ms)),
                Ok(Progress::Waiting | Progress::Offline) => ("retry", Some(100)),
                Ok(Progress::Confirmed(_) | Progress::Replaying { .. }) => continue,
                Ok(Progress::Rejected { .. }) => ("rejected", None),
                Ok(Progress::RepairRequired { .. }) => ("repair_required", None),
                Err(err) => {
                    tracing::error!(error = %err, "sensor journal error");
                    ("journal_error", None)
                }
            };
            {
                let Some(current) = weak.upgrade() else {
                    return;
                };
                let Ok(mut state) = current.lock() else {
                    return;
                };
                state.progress = name;
            }
            match delay {
                Some(ms) => {
                    if matches!(
                        incoming.recv_timeout(Duration::from_millis(ms)),
                        Err(mpsc::RecvTimeoutError::Disconnected)
                    ) {
                        return;
                    }
                }
                None if name == "idle" => {
                    if incoming.recv().is_err() {
                        return;
                    }
                }
                None => return,
            }
        }
    }
}
