#![deny(
    clippy::unwrap_used,
    clippy::too_many_lines,
    clippy::cast_possible_truncation
)]

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use reddb_grpc_proto::topology::red_db_topology_client::RedDbTopologyClient;
use reddb_grpc_proto::topology::red_db_topology_server::{RedDbTopology, RedDbTopologyServer};
use reddb_grpc_proto::topology::{TopologyDeltaEvent, WatchTopologyRequest};
use tokio::sync::{broadcast, mpsc};
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Request, Response, Status};

use crate::cluster::topology_stream::{filter_delta_for_collection, TopologyBroadcaster};
use crate::replication::supervisor::SupervisorNode;

pub const MAX_CONCURRENT_WATCHERS: usize = 64;
const SUBSCRIBER_QUEUE_CAPACITY: usize = 64;
const NODE_ID_METADATA_KEY: &str = "x-reddb-node-id";

const _: () = assert!(MAX_CONCURRENT_WATCHERS > 0);
const _: () = assert!(SUBSCRIBER_QUEUE_CAPACITY > 0);

#[derive(Clone)]
enum TopologyAuth {
    Supervisor(Arc<SupervisorNode>),
    Static {
        shared_secret: Option<String>,
        inventory_id: Option<String>,
    },
}

impl TopologyAuth {
    fn is_stopped(&self) -> bool {
        match self {
            Self::Supervisor(node) => node.is_stopped(),
            Self::Static { .. } => false,
        }
    }

    fn local_node_id(&self) -> &str {
        match self {
            Self::Supervisor(node) => node.node_id(),
            Self::Static { .. } => "topology-service",
        }
    }

    fn verify_metadata(&self, metadata: &tonic::metadata::MetadataMap) -> Result<(), Status> {
        match self {
            Self::Supervisor(node) => node
                .verify_inbound_auth(metadata)
                .map_err(Status::permission_denied),
            Self::Static {
                shared_secret,
                inventory_id,
            } => verify_static_auth(metadata, shared_secret.as_deref(), inventory_id.as_deref()),
        }
    }
}

struct WatcherPermit {
    active_watchers: Arc<AtomicUsize>,
}

impl Drop for WatcherPermit {
    fn drop(&mut self) {
        self.active_watchers.fetch_sub(1, Ordering::AcqRel);
    }
}

#[derive(Clone)]
pub struct GrpcTopologyService {
    broadcaster: Arc<TopologyBroadcaster>,
    auth: TopologyAuth,
    active_watchers: Arc<AtomicUsize>,
}

impl GrpcTopologyService {
    pub fn new(broadcaster: Arc<TopologyBroadcaster>) -> Self {
        Self {
            broadcaster,
            auth: TopologyAuth::Static {
                shared_secret: None,
                inventory_id: None,
            },
            active_watchers: Arc::new(AtomicUsize::new(0)),
        }
    }

    pub fn with_supervisor(
        broadcaster: Arc<TopologyBroadcaster>,
        supervisor: Arc<SupervisorNode>,
    ) -> Self {
        Self {
            broadcaster,
            auth: TopologyAuth::Supervisor(supervisor),
            active_watchers: Arc::new(AtomicUsize::new(0)),
        }
    }

    pub fn with_shared_secret(
        broadcaster: Arc<TopologyBroadcaster>,
        shared_secret: impl Into<String>,
        inventory_id: Option<String>,
    ) -> Self {
        let secret = shared_secret.into();
        let shared_secret = (!secret.trim().is_empty()).then_some(secret);
        let inventory_id = inventory_id.filter(|id| !id.trim().is_empty());
        Self {
            broadcaster,
            auth: TopologyAuth::Static {
                shared_secret,
                inventory_id,
            },
            active_watchers: Arc::new(AtomicUsize::new(0)),
        }
    }

    pub fn into_server(self) -> RedDbTopologyServer<Self> {
        let max_message = crate::transport::grpc_max_message_bytes();
        RedDbTopologyServer::new(self)
            .max_decoding_message_size(max_message)
            .max_encoding_message_size(max_message)
    }

    pub fn active_watchers(&self) -> usize {
        self.active_watchers.load(Ordering::Acquire)
    }

    fn ensure_running(&self) -> Result<(), Status> {
        if self.auth.is_stopped() {
            return Err(Status::unavailable("supervisor node stopped"));
        }
        Ok(())
    }

    fn verify_auth<T>(&self, request: &Request<T>) -> Result<(), Status> {
        self.auth.verify_metadata(request.metadata())?;
        if let Some(certs) = request.peer_certs() {
            if let Some(leaf) = certs.first() {
                verify_mtls_peer_identity(
                    leaf.as_ref(),
                    request.metadata(),
                    self.auth.local_node_id(),
                )?;
            }
        }
        Ok(())
    }

    fn try_acquire_watcher(&self) -> Result<WatcherPermit, Status> {
        let mut current = self.active_watchers.load(Ordering::Acquire);
        loop {
            if current >= MAX_CONCURRENT_WATCHERS {
                return Err(Status::resource_exhausted(format!(
                    "topology watcher limit reached ({MAX_CONCURRENT_WATCHERS})"
                )));
            }
            match self.active_watchers.compare_exchange_weak(
                current,
                current + 1,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => {
                    return Ok(WatcherPermit {
                        active_watchers: Arc::clone(&self.active_watchers),
                    });
                }
                Err(observed) => current = observed,
            }
        }
    }
}

pub fn topology_client<T>(channel: T) -> RedDbTopologyClient<T>
where
    T: tonic::client::GrpcService<tonic::body::Body>,
    T::Error: Into<tonic::codegen::StdError>,
    T::ResponseBody: tonic::codegen::Body<Data = tonic::codegen::Bytes> + Send + 'static,
    <T::ResponseBody as tonic::codegen::Body>::Error: Into<tonic::codegen::StdError> + Send,
{
    let max_message = crate::transport::grpc_max_message_bytes();
    RedDbTopologyClient::new(channel)
        .max_decoding_message_size(max_message)
        .max_encoding_message_size(max_message)
}

fn verify_static_auth(
    metadata: &tonic::metadata::MetadataMap,
    shared_secret: Option<&str>,
    inventory_id: Option<&str>,
) -> Result<(), Status> {
    let presented_inventory = metadata.get("x-reddb-inventory").map(|v| v.as_bytes());
    if presented_inventory != inventory_id.map(str::as_bytes) {
        return Err(Status::permission_denied("cluster inventory mismatch"));
    }
    let Some(expected) = shared_secret else {
        return Ok(());
    };
    let Some(header) = metadata
        .get("authorization")
        .and_then(|value| value.to_str().ok())
    else {
        return Err(Status::permission_denied(
            "missing supervisor authorization header",
        ));
    };
    let Some((scheme, token)) = header.split_once(' ') else {
        return Err(Status::permission_denied("invalid supervisor bearer token"));
    };
    if !scheme.eq_ignore_ascii_case("bearer")
        || !crate::crypto::constant_time_eq(token.as_bytes(), expected.as_bytes())
    {
        return Err(Status::permission_denied("invalid supervisor bearer token"));
    }
    Ok(())
}

fn verify_mtls_peer_identity(
    leaf_cert_der: &[u8],
    metadata: &tonic::metadata::MetadataMap,
    local_node_id: &str,
) -> Result<(), Status> {
    let claimed_node_id = match metadata.get(NODE_ID_METADATA_KEY) {
        Some(raw) => match raw.to_str() {
            Ok(value) if !value.trim().is_empty() => value.trim(),
            _ => {
                return Err(Status::permission_denied(
                    "mTLS RedDbTopology RPC requires a valid non-empty x-reddb-node-id header",
                ));
            }
        },
        None => {
            return Err(Status::permission_denied(
                "mTLS RedDbTopology RPC requires x-reddb-node-id metadata matching peer certificate",
            ));
        }
    };
    if let Err(err) = crate::server::tls_reload::verify_peer_cert_matches_node_id(
        leaf_cert_der,
        claimed_node_id,
        None,
    ) {
        tracing::warn!(
            target: "reddb::grpc::topology",
            local_node_id = %local_node_id,
            claimed_node_id = %claimed_node_id,
            error = %err,
            "rejecting mTLS RedDbTopology RPC: peer certificate identity mismatch"
        );
        return Err(Status::permission_denied(format!(
            "mTLS peer certificate identity binding failed for node '{claimed_node_id}': {err}"
        )));
    }
    Ok(())
}

#[tonic::async_trait]
impl RedDbTopology for GrpcTopologyService {
    type WatchTopologyStream = ReceiverStream<Result<TopologyDeltaEvent, Status>>;

    async fn watch_topology(
        &self,
        request: Request<WatchTopologyRequest>,
    ) -> Result<Response<Self::WatchTopologyStream>, Status> {
        self.ensure_running()?;
        self.verify_auth(&request)?;
        let permit = self.try_acquire_watcher()?;
        let req = request.into_inner();
        let filter = (!req.filter_collection.trim().is_empty())
            .then(|| req.filter_collection.trim().to_string());
        let (catchup, rx) = self
            .broadcaster
            .subscribe(req.since_catalog_version, filter.as_deref());
        let (tx, mpsc_rx) = mpsc::channel(SUBSCRIBER_QUEUE_CAPACITY);
        let task = WatchStreamTask {
            _permit: permit,
            broadcaster: Arc::clone(&self.broadcaster),
            auth: self.auth.clone(),
            subscriber_id: req.subscriber_id,
            filter,
            initial_version: req.since_catalog_version,
            catchup,
            rx,
            tx,
        };
        tokio::spawn(async move {
            forward_watch_stream(task).await;
        });
        Ok(Response::new(ReceiverStream::new(mpsc_rx)))
    }
}

struct WatchStreamTask {
    _permit: WatcherPermit,
    broadcaster: Arc<TopologyBroadcaster>,
    auth: TopologyAuth,
    subscriber_id: String,
    filter: Option<String>,
    initial_version: u64,
    catchup: Vec<Arc<TopologyDeltaEvent>>,
    rx: broadcast::Receiver<Arc<TopologyDeltaEvent>>,
    tx: mpsc::Sender<Result<TopologyDeltaEvent, Status>>,
}

async fn forward_watch_stream(mut task: WatchStreamTask) {
    let mut last_sent_version = task.initial_version;
    for event in task.catchup {
        if task.tx.send(Ok((*event).clone())).await.is_err() {
            return;
        }
        last_sent_version = last_sent_version.max(event.catalog_version);
    }
    loop {
        if task.auth.is_stopped() {
            let _ = task
                .tx
                .send(Err(Status::unavailable("supervisor node stopped")))
                .await;
            return;
        }
        let recv_result = tokio::select! {
            biased;
            () = task.tx.closed() => return,
            res = task.rx.recv() => res,
        };
        match recv_result {
            Ok(event) => {
                if event.catalog_version <= last_sent_version {
                    continue;
                }
                let filtered = filter_delta_for_collection(&event, task.filter.as_deref());
                if task.tx.send(Ok((*filtered).clone())).await.is_err() {
                    return;
                }
                last_sent_version = event.catalog_version;
            }
            Err(broadcast::error::RecvError::Lagged(skipped)) => {
                tracing::warn!(
                    target: "reddb::grpc::topology",
                    subscriber_id = %task.subscriber_id,
                    skipped_events = skipped,
                    "topology watcher lagged behind broadcast buffer; resyncing full snapshot"
                );
                let (resync_events, fresh_rx) =
                    task.broadcaster.subscribe(0, task.filter.as_deref());
                task.rx = fresh_rx;
                for event in resync_events {
                    if task.tx.send(Ok((*event).clone())).await.is_err() {
                        return;
                    }
                    last_sent_version = last_sent_version.max(event.catalog_version);
                }
            }
            Err(broadcast::error::RecvError::Closed) => return,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::time::Duration;

    use super::*;
    use crate::cluster::topology_stream::{TopologySnapshotState, CHANNEL_CAPACITY};
    use reddb_grpc_proto::topology::{
        TopologyListPartitionMap, TopologyPeerEntry, TopologyRangeEntry,
    };
    use tokio_stream::wrappers::TcpListenerStream;
    use tonic::metadata::MetadataValue;
    use tonic::transport::Endpoint;
    use tonic::Code;

    fn test_snapshot(version: u64, owner_id: &str) -> TopologySnapshotState {
        let mut state = TopologySnapshotState {
            catalog_version: version,
            cluster_id: "topo-svc-test".to_string(),
            inventory_id: "inv-test".to_string(),
            supervisor_term: 1,
            supervisor_leader_id: "node-1".to_string(),
            ..Default::default()
        };
        state.peers.insert(
            owner_id.to_string(),
            TopologyPeerEntry {
                node_id: owner_id.to_string(),
                grpc_addr: format!("http://{owner_id}:55055"),
                http_addr: String::new(),
                redwire_addr: String::new(),
                is_witness: false,
                region: "eu".to_string(),
                draining: false,
            },
        );
        state.ranges.insert(
            ("geo_users".to_string(), 1),
            TopologyRangeEntry {
                collection: "geo_users".to_string(),
                range_id: 1,
                shard_key_mode: "list".to_string(),
                shard_column: "region".to_string(),
                slot_start: 0,
                slot_end: 16_384,
                has_lower_bound: false,
                lower_bound: Vec::new(),
                has_upper_bound: false,
                upper_bound: Vec::new(),
                logical_partition_id: "eu".to_string(),
                owner_id: owner_id.to_string(),
                owner_grpc_addr: format!("http://{owner_id}:55055"),
                hot_mirror_replicas: Vec::new(),
                ownership_epoch: version,
                catalog_version: version,
            },
        );
        let mut map = HashMap::new();
        map.insert("eu-west".to_string(), "eu".to_string());
        state.list_partitions.insert(
            "geo_users".to_string(),
            TopologyListPartitionMap {
                collection: "geo_users".to_string(),
                column: "region".to_string(),
                value_to_partition: map,
                default_partition: String::new(),
            },
        );
        state
    }

    fn watch_request(
        since: u64,
        secret: Option<&str>,
        inventory: Option<&str>,
    ) -> Request<WatchTopologyRequest> {
        let mut req = Request::new(WatchTopologyRequest {
            since_catalog_version: since,
            subscriber_id: "router-test".to_string(),
            filter_collection: String::new(),
        });
        if let Some(secret) = secret {
            req.metadata_mut().insert(
                "authorization",
                MetadataValue::try_from(format!("Bearer {secret}")).expect("bearer metadata"),
            );
        }
        if let Some(inv) = inventory {
            req.metadata_mut().insert(
                "x-reddb-inventory",
                MetadataValue::try_from(inv).expect("inventory metadata"),
            );
        }
        req
    }

    async fn spawn_topology_server(
        service: GrpcTopologyService,
    ) -> (String, tokio::task::JoinHandle<()>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind loopback topology server");
        let addr = format!("http://{}", listener.local_addr().expect("local addr"));
        let handle = tokio::spawn(async move {
            let _ = tonic::transport::Server::builder()
                .add_service(service.into_server())
                .serve_with_incoming(TcpListenerStream::new(listener))
                .await;
        });
        (addr, handle)
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn watch_topology_streams_snapshot_live_delta_and_rejects_bad_auth() {
        let secret = "topo-stream-secret";
        let inventory = "inv-test";
        let broadcaster = Arc::new(TopologyBroadcaster::new());
        broadcaster.publish_snapshot(test_snapshot(1, "node-1"));
        let service = GrpcTopologyService::with_shared_secret(
            Arc::clone(&broadcaster),
            secret,
            Some(inventory.to_string()),
        );
        let (addr, server_task) = spawn_topology_server(service.clone()).await;
        let channel = Endpoint::from_shared(addr)
            .expect("valid loopback endpoint")
            .connect()
            .await
            .expect("connect topology server");
        let mut client = topology_client(channel);

        let missing_auth = client
            .watch_topology(watch_request(0, None, Some(inventory)))
            .await
            .expect_err("missing auth must fail");
        assert_eq!(missing_auth.code(), Code::PermissionDenied);

        let wrong_secret = client
            .watch_topology(watch_request(0, Some("wrong"), Some(inventory)))
            .await
            .expect_err("wrong secret must fail");
        assert_eq!(wrong_secret.code(), Code::PermissionDenied);

        let wrong_inv = client
            .watch_topology(watch_request(0, Some(secret), Some("other-inv")))
            .await
            .expect_err("wrong inventory must fail");
        assert_eq!(wrong_inv.code(), Code::PermissionDenied);

        let mut stream = client
            .watch_topology(watch_request(0, Some(secret), Some(inventory)))
            .await
            .expect("authorized watch_topology must open stream")
            .into_inner();
        let snap = tokio::time::timeout(Duration::from_secs(3), stream.message())
            .await
            .expect("snapshot timeout")
            .expect("snapshot status")
            .expect("snapshot event");
        assert!(snap.is_full_snapshot);
        assert_eq!(snap.catalog_version, 1);
        assert_eq!(snap.upserted_ranges[0].owner_id, "node-1");
        assert_eq!(snap.list_partitions.len(), 1);

        broadcaster.publish_snapshot(test_snapshot(2, "node-2"));
        let delta = tokio::time::timeout(Duration::from_secs(3), stream.message())
            .await
            .expect("delta timeout")
            .expect("delta status")
            .expect("delta event");
        assert!(!delta.is_full_snapshot);
        assert_eq!(delta.catalog_version, 2);
        assert_eq!(delta.removed_peer_ids, vec!["node-1".to_string()]);
        assert_eq!(delta.upserted_ranges[0].owner_id, "node-2");

        let mut incremental = client
            .watch_topology(watch_request(1, Some(secret), Some(inventory)))
            .await
            .expect("incremental catchup stream")
            .into_inner();
        let caught_up = tokio::time::timeout(Duration::from_secs(3), incremental.message())
            .await
            .expect("catchup timeout")
            .expect("catchup status")
            .expect("catchup delta");
        assert!(!caught_up.is_full_snapshot);
        assert_eq!(caught_up.catalog_version, 2);

        drop(stream);
        drop(incremental);
        tokio::time::timeout(Duration::from_secs(3), async {
            while service.active_watchers() != 0 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("dropped watchers must release permits");
        server_task.abort();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn watch_topology_enforces_watcher_cap_and_resyncs_on_lag_kill() {
        let broadcaster = Arc::new(TopologyBroadcaster::new());
        broadcaster.publish_snapshot(test_snapshot(1, "node-1"));
        let service = GrpcTopologyService::new(Arc::clone(&broadcaster));

        let mut held_permits = Vec::with_capacity(MAX_CONCURRENT_WATCHERS);
        for _ in 0..MAX_CONCURRENT_WATCHERS {
            held_permits.push(service.try_acquire_watcher().expect("within watcher cap"));
        }
        let exhausted = service
            .try_acquire_watcher()
            .err()
            .expect("exceeding MAX_CONCURRENT_WATCHERS must fail");
        assert_eq!(exhausted.code(), Code::ResourceExhausted);
        drop(held_permits);
        assert_eq!(service.active_watchers(), 0);

        // Overflow the broadcast buffer before forwarding starts so rx.recv() deterministically
        // returns RecvError::Lagged and triggers a full-snapshot resync.
        let permit = service.try_acquire_watcher().expect("acquire lag permit");
        let (catchup, rx) = broadcaster.subscribe(0, None);
        let burst = u64::try_from(CHANNEL_CAPACITY + 16).expect("burst fits u64");
        for offset in 1..=burst {
            broadcaster.publish_snapshot(test_snapshot(1 + offset, "node-2"));
        }
        let final_version = 1 + burst;

        let (tx, mut mpsc_rx) = mpsc::channel(4);
        let task = WatchStreamTask {
            _permit: permit,
            broadcaster: Arc::clone(&broadcaster),
            auth: service.auth.clone(),
            subscriber_id: "slow-router".to_string(),
            filter: None,
            initial_version: 0,
            catchup,
            rx,
            tx,
        };
        tokio::spawn(async move {
            forward_watch_stream(task).await;
        });

        let initial = tokio::time::timeout(Duration::from_secs(3), mpsc_rx.recv())
            .await
            .expect("initial timeout")
            .expect("initial item")
            .expect("initial ok");
        assert!(initial.is_full_snapshot);
        assert_eq!(initial.catalog_version, 1);

        let resync = tokio::time::timeout(Duration::from_secs(3), mpsc_rx.recv())
            .await
            .expect("resync timeout")
            .expect("resync item")
            .expect("resync ok");
        assert!(resync.is_full_snapshot);
        assert_eq!(resync.catalog_version, final_version);

        let next_version = final_version + 1;
        broadcaster.publish_snapshot(test_snapshot(next_version, "node-3"));
        let resumed = tokio::time::timeout(Duration::from_secs(3), mpsc_rx.recv())
            .await
            .expect("resumed delta timeout")
            .expect("resumed delta item")
            .expect("resumed delta ok");
        assert!(!resumed.is_full_snapshot);
        assert_eq!(resumed.catalog_version, next_version);
        assert_eq!(resumed.upserted_ranges[0].owner_id, "node-3");

        drop(mpsc_rx);
        tokio::time::timeout(Duration::from_secs(3), async {
            while service.active_watchers() != 0 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("killed client must release watcher slot");
    }
}
