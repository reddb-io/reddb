#![deny(
    clippy::unwrap_used,
    clippy::too_many_lines,
    clippy::cast_possible_truncation
)]

use std::collections::HashMap;
use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use parking_lot::Mutex;
use reddb_engine::hlc::{HlcError, HybridLogicalClock};
use reddb_grpc_proto::dist_txn::red_db_dist_txn_client::RedDbDistTxnClient;
use reddb_grpc_proto::dist_txn::{
    AbortRangeReply, AbortRangeRequest, CommitRangeReply, CommitRangeRequest, HeartbeatTxnReply,
    HeartbeatTxnRequest, HlcTimestampProto, PrepareRangeReply, PrepareRangeRequest,
    QueryTxnStatusReply, QueryTxnStatusRequest,
};
use tonic::metadata::MetadataValue;
use tonic::transport::{Channel, Endpoint};
use tonic::Request;

use super::dist_txn_participant::{hlc_from_proto, hlc_to_proto};
use crate::replication::request_auth::ReplicaRequestAuth;
use crate::replication::supervisor::SupervisorNode;

pub const DEFAULT_DIST_TXN_RPC_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DistTxnClientError {
    InvalidEndpoint(String),
    Connect(String),
    Timeout(String),
    Rpc(String),
    Clock(HlcError),
}

impl fmt::Display for DistTxnClientError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidEndpoint(msg) => write!(f, "invalid dist txn peer endpoint: {msg}"),
            Self::Connect(msg) => write!(f, "dist txn peer connect failed: {msg}"),
            Self::Timeout(msg) => write!(f, "dist txn RPC timed out: {msg}"),
            Self::Rpc(msg) => write!(f, "dist txn RPC error: {msg}"),
            Self::Clock(err) => write!(f, "dist txn HLC error: {err}"),
        }
    }
}

impl std::error::Error for DistTxnClientError {}

#[derive(Clone)]
pub struct DistTxnRpcClient {
    node_id: String,
    shared_secret: Option<String>,
    inventory_id: Option<String>,
    fallback_auth: ReplicaRequestAuth,
    hlc: Arc<HybridLogicalClock>,
    default_timeout: Duration,
    channels: Arc<Mutex<HashMap<String, Channel>>>,
}

impl DistTxnRpcClient {
    pub fn from_supervisor(supervisor: &SupervisorNode, hlc: Arc<HybridLogicalClock>) -> Self {
        Self::new(
            supervisor.node_id().to_string(),
            supervisor.config().shared_secret.clone(),
            supervisor.inventory_id().map(ToOwned::to_owned),
            hlc,
        )
    }

    pub fn new(
        node_id: impl Into<String>,
        shared_secret: Option<String>,
        inventory_id: Option<String>,
        hlc: Arc<HybridLogicalClock>,
    ) -> Self {
        Self {
            node_id: node_id.into(),
            shared_secret,
            inventory_id,
            fallback_auth: ReplicaRequestAuth::from_env().unwrap_or_default(),
            hlc,
            default_timeout: DEFAULT_DIST_TXN_RPC_TIMEOUT,
            channels: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.default_timeout = timeout;
        self
    }

    pub fn hlc(&self) -> &Arc<HybridLogicalClock> {
        &self.hlc
    }

    pub fn evict_peer_channel(&self, addr: &str) {
        if let Ok(normalized) = normalize_peer_endpoint(addr) {
            self.channels.lock().remove(&normalized);
        }
    }

    pub fn cached_channel_count(&self) -> usize {
        self.channels.lock().len()
    }

    pub fn decorate_outbound<T>(&self, message: T) -> Request<T> {
        let mut req = self.fallback_auth.request(message);
        if let Some(val) = self
            .inventory_id
            .as_deref()
            .and_then(|id| MetadataValue::try_from(id).ok())
        {
            req.metadata_mut().insert("x-reddb-inventory", val);
        }
        if let Some(mut value) = self
            .shared_secret
            .as_deref()
            .and_then(|secret| MetadataValue::try_from(format!("Bearer {secret}")).ok())
        {
            value.set_sensitive(true);
            req.metadata_mut().insert("authorization", value);
        }
        if let Ok(node_val) = MetadataValue::try_from(self.node_id.as_str()) {
            req.metadata_mut().insert("x-reddb-node-id", node_val);
        }
        req
    }

    pub async fn prepare_range(
        &self,
        peer_addr: &str,
        mut req: PrepareRangeRequest,
    ) -> Result<PrepareRangeReply, DistTxnClientError> {
        req.sender_hlc = Some(self.stamp_outbound_hlc()?);
        let channel = self.peer_channel(peer_addr, self.default_timeout).await?;
        let mut client = Self::build_client(channel);
        let reply = self
            .execute_rpc(
                peer_addr,
                "prepare_range",
                client.prepare_range(self.decorate_outbound(req)),
            )
            .await?;
        self.observe_reply_hlc(reply.responder_hlc.as_ref())?;
        Ok(reply)
    }

    pub async fn commit_range(
        &self,
        peer_addr: &str,
        mut req: CommitRangeRequest,
    ) -> Result<CommitRangeReply, DistTxnClientError> {
        req.sender_hlc = Some(self.stamp_outbound_hlc()?);
        let channel = self.peer_channel(peer_addr, self.default_timeout).await?;
        let mut client = Self::build_client(channel);
        let reply = self
            .execute_rpc(
                peer_addr,
                "commit_range",
                client.commit_range(self.decorate_outbound(req)),
            )
            .await?;
        self.observe_reply_hlc(reply.responder_hlc.as_ref())?;
        Ok(reply)
    }

    pub async fn abort_range(
        &self,
        peer_addr: &str,
        mut req: AbortRangeRequest,
    ) -> Result<AbortRangeReply, DistTxnClientError> {
        req.sender_hlc = Some(self.stamp_outbound_hlc()?);
        let channel = self.peer_channel(peer_addr, self.default_timeout).await?;
        let mut client = Self::build_client(channel);
        let reply = self
            .execute_rpc(
                peer_addr,
                "abort_range",
                client.abort_range(self.decorate_outbound(req)),
            )
            .await?;
        self.observe_reply_hlc(reply.responder_hlc.as_ref())?;
        Ok(reply)
    }

    pub async fn query_txn_status(
        &self,
        peer_addr: &str,
        mut req: QueryTxnStatusRequest,
    ) -> Result<QueryTxnStatusReply, DistTxnClientError> {
        req.sender_hlc = Some(self.stamp_outbound_hlc()?);
        let channel = self.peer_channel(peer_addr, self.default_timeout).await?;
        let mut client = Self::build_client(channel);
        let reply = self
            .execute_rpc(
                peer_addr,
                "query_txn_status",
                client.query_txn_status(self.decorate_outbound(req)),
            )
            .await?;
        self.observe_reply_hlc(reply.responder_hlc.as_ref())?;
        Ok(reply)
    }

    pub async fn heartbeat_txn(
        &self,
        peer_addr: &str,
        mut req: HeartbeatTxnRequest,
    ) -> Result<HeartbeatTxnReply, DistTxnClientError> {
        req.sender_hlc = Some(self.stamp_outbound_hlc()?);
        let channel = self.peer_channel(peer_addr, self.default_timeout).await?;
        let mut client = Self::build_client(channel);
        let reply = self
            .execute_rpc(
                peer_addr,
                "heartbeat_txn",
                client.heartbeat_txn(self.decorate_outbound(req)),
            )
            .await?;
        self.observe_reply_hlc(reply.responder_hlc.as_ref())?;
        Ok(reply)
    }

    fn stamp_outbound_hlc(&self) -> Result<HlcTimestampProto, DistTxnClientError> {
        let ts = self.hlc.now().map_err(DistTxnClientError::Clock)?;
        Ok(hlc_to_proto(ts))
    }

    fn observe_reply_hlc(
        &self,
        responder_hlc: Option<&HlcTimestampProto>,
    ) -> Result<(), DistTxnClientError> {
        let ts = hlc_from_proto(responder_hlc);
        if !ts.is_zero() {
            self.hlc.observe(ts).map_err(DistTxnClientError::Clock)?;
        }
        Ok(())
    }

    async fn peer_channel(
        &self,
        addr: &str,
        timeout: Duration,
    ) -> Result<Channel, DistTxnClientError> {
        let normalized = normalize_peer_endpoint(addr)?;
        if let Some(existing) = self.channels.lock().get(&normalized).cloned() {
            return Ok(existing);
        }
        let endpoint = Endpoint::from_shared(normalized.clone())
            .map_err(|err| DistTxnClientError::InvalidEndpoint(err.to_string()))?
            .connect_timeout(timeout)
            .initial_connection_window_size(Some(16 * 1024 * 1024))
            .initial_stream_window_size(Some(4 * 1024 * 1024))
            .tcp_nodelay(true);
        let endpoint = crate::server::tls_reload::configure_peer_endpoint(endpoint)
            .await
            .map_err(DistTxnClientError::Connect)?;
        let channel = tokio::time::timeout(timeout, endpoint.connect())
            .await
            .map_err(|_| DistTxnClientError::Timeout(format!("connect timeout to {normalized}")))?
            .map_err(|err| DistTxnClientError::Connect(err.to_string()))?;
        self.channels.lock().insert(normalized, channel.clone());
        Ok(channel)
    }

    fn build_client(channel: Channel) -> RedDbDistTxnClient<Channel> {
        let max_message = crate::transport::grpc_max_message_bytes();
        RedDbDistTxnClient::new(channel)
            .max_decoding_message_size(max_message)
            .max_encoding_message_size(max_message)
    }

    async fn execute_rpc<T, F>(
        &self,
        peer_addr: &str,
        rpc_name: &str,
        fut: F,
    ) -> Result<T, DistTxnClientError>
    where
        F: std::future::Future<Output = Result<tonic::Response<T>, tonic::Status>>,
    {
        match tokio::time::timeout(self.default_timeout, fut).await {
            Ok(Ok(response)) => Ok(response.into_inner()),
            Ok(Err(status)) => {
                self.evict_peer_channel(peer_addr);
                Err(DistTxnClientError::Rpc(status.to_string()))
            }
            Err(_) => {
                self.evict_peer_channel(peer_addr);
                Err(DistTxnClientError::Timeout(format!(
                    "{rpc_name} timeout to {peer_addr}"
                )))
            }
        }
    }
}

pub fn normalize_peer_endpoint(raw: &str) -> Result<String, DistTxnClientError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(DistTxnClientError::InvalidEndpoint(
            "peer gRPC endpoint must not be empty".to_string(),
        ));
    }
    if trimmed.starts_with("http://") || trimmed.starts_with("https://") {
        Ok(trimmed.to_string())
    } else {
        Ok(format!("http://{trimmed}"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cluster::dist_txn::{
        DistTxnId, DistTxnRecord, DistTxnStatus, IntentOpKind, ParticipantRange,
    };
    use crate::cluster::live_coordinator::dist_txn_participant::{
        RangeReplicationStamp, STATUS_PENDING,
    };
    use crate::cluster::live_coordinator::{
        ClusterConfig, LiveClusterCoordinator, WireRangeOwnership,
    };
    use crate::cluster::slot::PRODUCTION_HASH_SLOT_COUNT;
    use crate::grpc::GrpcDistTxnService;
    use crate::replication::supervisor::{SupervisorConfig, SupervisorMode};
    use crate::replication::FailoverProfile;
    use crate::runtime::RedDBRuntime;
    use reddb_grpc_proto::dist_txn::WriteIntentProto;

    #[test]
    fn decorate_outbound_stamps_inventory_auth_and_node_headers() {
        let hlc = Arc::new(HybridLogicalClock::new());
        let client = DistTxnRpcClient::new(
            "node-7",
            Some("cluster-secret-42".to_string()),
            Some("0123456789abcdef".to_string()),
            hlc,
        );
        let req = client.decorate_outbound(());
        let metadata = req.metadata();
        assert_eq!(
            metadata
                .get("x-reddb-inventory")
                .expect("inventory header")
                .to_str()
                .expect("ascii"),
            "0123456789abcdef"
        );
        let auth = metadata.get("authorization").expect("authorization header");
        assert!(auth.is_sensitive());
        assert_eq!(auth.to_str().expect("ascii"), "Bearer cluster-secret-42");
        assert_eq!(
            metadata
                .get("x-reddb-node-id")
                .expect("node id header")
                .to_str()
                .expect("ascii"),
            "node-7"
        );
    }

    #[test]
    fn normalize_peer_endpoint_adds_http_scheme_and_rejects_empty() {
        assert_eq!(
            normalize_peer_endpoint("127.0.0.1:5050").expect("bare host:port"),
            "http://127.0.0.1:5050"
        );
        assert_eq!(
            normalize_peer_endpoint("https://node-2:5050").expect("https scheme"),
            "https://node-2:5050"
        );
        assert!(matches!(
            normalize_peer_endpoint("   "),
            Err(DistTxnClientError::InvalidEndpoint(_))
        ));
    }

    async fn spawn_loopback_dist_txn_server() -> (
        String,
        Arc<SupervisorNode>,
        Arc<LiveClusterCoordinator>,
        tokio::task::JoinHandle<()>,
    ) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind loopback listener");
        let local_addr = listener.local_addr().expect("listener local addr");
        let endpoint = format!("http://{local_addr}");

        let runtime = RedDBRuntime::in_memory().expect("in-memory runtime");
        let mut sup_cfg = SupervisorConfig::from_failover_profile(
            "node-1",
            &endpoint,
            Vec::new(),
            FailoverProfile::AGGRESSIVE,
        );
        sup_cfg.mode = SupervisorMode::ShardedCluster;
        sup_cfg.shared_secret = Some("w2a-loopback-secret".to_string());
        let supervisor = SupervisorNode::new_data(runtime, sup_cfg);
        let cluster_cfg =
            ClusterConfig::new("dist-txn-loopback", "node-1", &endpoint, "", "", Vec::new());
        let coord = LiveClusterCoordinator::new(cluster_cfg, Arc::clone(&supervisor));

        let owned_range = WireRangeOwnership {
            collection: "accounts".to_string(),
            range_id: 7,
            shard_key_mode: "hash".to_string(),
            slot_start: 0,
            slot_end: PRODUCTION_HASH_SLOT_COUNT,
            owner_id: "node-1".to_string(),
            hot_mirror_replicas: Vec::new(),
            replication_factor: 1,
            ownership_epoch: 3,
            catalog_version: 1,
        }
        .to_range_ownership()
        .expect("build owned range");
        coord
            .catalog
            .write()
            .apply_update(owned_range)
            .expect("register range in catalog");

        let server_supervisor = Arc::clone(&supervisor);
        let server_task = tokio::spawn(async move {
            let _ = tonic::transport::Server::builder()
                .add_service(GrpcDistTxnService::new(server_supervisor).into_server())
                .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener))
                .await;
        });
        (endpoint, supervisor, coord, server_task)
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn dist_txn_grpc_service_and_client_loopback_round_trip() {
        let (endpoint, supervisor, coord, server_task) = spawn_loopback_dist_txn_server().await;

        // Rogue client with wrong shared secret is rejected with permission denied.
        let rogue_client = DistTxnRpcClient::new(
            "rogue",
            Some("wrong-secret".to_string()),
            None,
            Arc::new(HybridLogicalClock::new()),
        );
        let txn_id = DistTxnId::from_u128(0x1122_3344);
        let start_hlc = coord.hlc().now().expect("start hlc");
        let intent = WriteIntentProto {
            txn_id: txn_id.as_bytes().to_vec(),
            collection: "accounts".to_string(),
            range_id: 7,
            key: b"acct:1".to_vec(),
            op_kind: u32::from(IntentOpKind::Put.to_wire_byte()),
            payload: b"balance=100".to_vec(),
            txn_start_hlc: Some(hlc_to_proto(start_hlc)),
            txn_priority: 10,
            anchor_collection: "accounts".to_string(),
            anchor_range_id: 7,
            expected_epoch: 3,
            expires_at_ms: u64::MAX,
        };
        let prep_req = PrepareRangeRequest {
            txn_id: txn_id.as_bytes().to_vec(),
            collection: "accounts".to_string(),
            range_id: 7,
            expected_epoch: 3,
            start_hlc: Some(hlc_to_proto(start_hlc)),
            txn_priority: 10,
            anchor_collection: "accounts".to_string(),
            anchor_range_id: 7,
            expires_at_ms: u64::MAX,
            intents: vec![intent],
            sender_hlc: None,
        };
        let rogue_err = rogue_client
            .prepare_range(&endpoint, prep_req.clone())
            .await
            .expect_err("rogue secret must be rejected");
        assert!(matches!(rogue_err, DistTxnClientError::Rpc(_)));

        // Authenticated client succeeds and advances HLC across Prepare -> Commit -> Query -> Heartbeat.
        let client_hlc = Arc::new(HybridLogicalClock::new());
        let client = DistTxnRpcClient::from_supervisor(&supervisor, Arc::clone(&client_hlc));

        let prep_reply = client
            .prepare_range(&endpoint, prep_req)
            .await
            .expect("prepare succeeds");
        assert!(prep_reply.prepared);
        assert_eq!(prep_reply.current_epoch, 3);
        let prep_responder = hlc_from_proto(prep_reply.responder_hlc.as_ref());
        assert!(client_hlc.current() > prep_responder);

        let commit_ts = client_hlc.now().expect("commit hlc");
        let commit_reply = client
            .commit_range(
                &endpoint,
                CommitRangeRequest {
                    txn_id: txn_id.as_bytes().to_vec(),
                    collection: "accounts".to_string(),
                    range_id: 7,
                    commit_hlc: Some(hlc_to_proto(commit_ts)),
                    sender_hlc: None,
                },
            )
            .await
            .expect("commit succeeds");
        assert!(commit_reply.committed);
        assert!(!commit_reply.already_committed);

        // Anchor record query and heartbeat round-trip.
        let anchor_txn = DistTxnId::from_u128(0x5566_7788);
        let _ = coord
            .dist_txn_participant()
            .upsert_anchor_record(
                DistTxnRecord {
                    txn_id: anchor_txn,
                    coordinator_node_id: "node-1".to_string(),
                    anchor_collection: "accounts".to_string(),
                    anchor_range_id: 7,
                    start_hlc,
                    priority: 10,
                    status: DistTxnStatus::Pending,
                    participants: vec![ParticipantRange {
                        collection: "accounts".to_string(),
                        range_id: 7,
                        expected_epoch: 3,
                    }],
                    heartbeat_expires_at_ms: 50_000,
                    updated_at_ms: 10_000,
                },
                RangeReplicationStamp {
                    term: 1,
                    lsn: 1,
                    epoch: 3,
                },
            )
            .expect("upsert anchor");

        let status = client
            .query_txn_status(
                &endpoint,
                QueryTxnStatusRequest {
                    txn_id: anchor_txn.as_bytes().to_vec(),
                    anchor_collection: "accounts".to_string(),
                    anchor_range_id: 7,
                    sender_hlc: None,
                },
            )
            .await
            .expect("query status succeeds");
        assert!(status.found);
        assert_eq!(status.status, STATUS_PENDING);

        let hb = client
            .heartbeat_txn(
                &endpoint,
                HeartbeatTxnRequest {
                    txn_id: anchor_txn.as_bytes().to_vec(),
                    anchor_collection: "accounts".to_string(),
                    anchor_range_id: 7,
                    new_expires_at_ms: 90_000,
                    sender_hlc: None,
                },
            )
            .await
            .expect("heartbeat succeeds");
        assert!(hb.extended);
        assert_eq!(hb.status, STATUS_PENDING);

        let abort_reply = client
            .abort_range(
                &endpoint,
                AbortRangeRequest {
                    txn_id: anchor_txn.as_bytes().to_vec(),
                    collection: "accounts".to_string(),
                    range_id: 7,
                    reason: "client cancelled".to_string(),
                    sender_hlc: None,
                },
            )
            .await
            .expect("abort succeeds");
        assert!(abort_reply.aborted);
        assert_eq!(client.cached_channel_count(), 1);

        server_task.abort();
    }
}
