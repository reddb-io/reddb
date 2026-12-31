use std::sync::Arc;

use reddb_grpc_proto::supervisor::red_db_supervisor_server::{
    RedDbSupervisor, RedDbSupervisorServer,
};
use reddb_grpc_proto::supervisor::{
    ClusterArchiveShardDeleteReply, ClusterArchiveShardDeleteRequest,
    ClusterArchiveShardFetchReply, ClusterArchiveShardFetchRequest, ClusterArchiveShardStoreReply,
    ClusterArchiveShardStoreRequest, ClusterBackfillRangeReply, ClusterBackfillRangeRequest,
    ClusterBulkForwardReply, ClusterBulkForwardRequest, ClusterDdlSyncReply, ClusterDdlSyncRequest,
    ClusterExportRangeArchiveReply, ClusterExportRangeArchiveRequest,
    ClusterFetchRangeWalTailReply, ClusterFetchRangeWalTailRequest, ClusterForwardReply,
    ClusterForwardRequest, ClusterRangeBatchReply, ClusterRangeBatchRequest,
    ClusterRangeCursorProbeReply, ClusterRangeCursorProbeRequest, ClusterRangeStreamAck,
    ClusterRangeStreamFrame, ClusterRangeWalReply, ClusterRangeWalRequest, ClusterTopologyReply,
    ClusterTopologyRequest, SupervisorControlPlaneProposal, SupervisorControlPlaneReply,
    SupervisorHeartbeatReply, SupervisorHeartbeatRequest, SupervisorSignalFrame,
    SupervisorSignalReply, SupervisorStatusReply, SupervisorStatusRequest,
    SupervisorSwitchoverReply, SupervisorSwitchoverRequest, SupervisorVoteReply,
    SupervisorVoteRequest,
};
use tokio_stream::wrappers::{ReceiverStream, TcpListenerStream};
use tonic::{Request, Response, Status};

use crate::grpc::{configured_transport_builder, log_grpc_tls_identity, GrpcServerOptions};
use crate::replication::supervisor::SupervisorNode;

#[derive(Clone)]
pub struct GrpcSupervisorService {
    node: Arc<SupervisorNode>,
}

impl GrpcSupervisorService {
    pub fn new(node: Arc<SupervisorNode>) -> Self {
        Self { node }
    }
    pub fn into_server(self) -> RedDbSupervisorServer<Self> {
        let max_message = crate::transport::grpc_max_message_bytes();
        RedDbSupervisorServer::new(self)
            .max_decoding_message_size(max_message)
            .max_encoding_message_size(max_message)
    }
    fn ensure_running(&self) -> Result<(), Status> {
        if self.node.is_stopped() {
            return Err(Status::unavailable("supervisor node stopped"));
        }
        Ok(())
    }
    fn verify_router_discovery_secret(
        &self,
        metadata: &tonic::metadata::MetadataMap,
    ) -> Result<(), Status> {
        let Some(expected) = self
            .node
            .config()
            .shared_secret
            .as_deref()
            .filter(|secret| !secret.trim().is_empty())
        else {
            return Err(Status::permission_denied(
                "router inventory discovery requires supervisor shared secret",
            ));
        };
        assert!(
            !expected.is_empty(),
            "invariant: router discovery shared secret must be non-empty"
        );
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
    fn minimal_inventory_status_reply(&self) -> SupervisorStatusReply {
        SupervisorStatusReply {
            node_id: self.node.node_id().to_owned(),
            profile: if self.node.boots_data_plane() {
                "data"
            } else {
                "witness"
            }
            .into(),
            ..Default::default()
        }
    }
}

#[tonic::async_trait]
impl RedDbSupervisor for GrpcSupervisorService {
    async fn request_vote(
        &self,
        request: Request<SupervisorVoteRequest>,
    ) -> Result<Response<SupervisorVoteReply>, Status> {
        self.ensure_running()?;
        if let Err(err) = self.node.verify_inbound_auth(request.metadata()) {
            return Err(Status::permission_denied(err));
        }
        let node = Arc::clone(&self.node);
        let reply = tokio::task::spawn_blocking(move || node.handle_vote_rpc(request))
            .await
            .map_err(|err| Status::internal(format!("request_vote task failed: {err}")))?;
        Ok(Response::new(reply))
    }
    async fn heartbeat(
        &self,
        request: Request<SupervisorHeartbeatRequest>,
    ) -> Result<Response<SupervisorHeartbeatReply>, Status> {
        self.ensure_running()?;
        if let Err(err) = self.node.verify_inbound_auth(request.metadata()) {
            return Err(Status::permission_denied(err));
        }
        let node = Arc::clone(&self.node);
        let req = request.into_inner();
        let reply = tokio::task::spawn_blocking(move || node.handle_heartbeat(req))
            .await
            .map_err(|err| Status::internal(format!("heartbeat task failed: {err}")))?;
        Ok(Response::new(reply))
    }
    async fn exchange_signals(
        &self,
        request: Request<SupervisorSignalFrame>,
    ) -> Result<Response<SupervisorSignalReply>, Status> {
        if let Err(err) = self.node.verify_inbound_auth(request.metadata()) {
            return Err(Status::permission_denied(err));
        }
        let reply = self.node.handle_exchange_signals(request.into_inner());
        Ok(Response::new(reply))
    }
    async fn propose_control_plane_entry(
        &self,
        request: Request<SupervisorControlPlaneProposal>,
    ) -> Result<Response<SupervisorControlPlaneReply>, Status> {
        self.ensure_running()?;
        if let Err(err) = self.node.verify_inbound_auth(request.metadata()) {
            return Err(Status::permission_denied(err));
        }
        let reply = self
            .node
            .handle_propose_control_plane_entry(request.into_inner())
            .await;
        Ok(Response::new(reply))
    }
    async fn coordinated_switchover(
        &self,
        request: Request<SupervisorSwitchoverRequest>,
    ) -> Result<Response<SupervisorSwitchoverReply>, Status> {
        if let Err(err) = self.node.verify_inbound_auth(request.metadata()) {
            return Err(Status::permission_denied(err));
        }
        let reply = self
            .node
            .handle_coordinated_switchover(request.into_inner())
            .await;
        Ok(Response::new(reply))
    }
    async fn supervisor_status(
        &self,
        request: Request<SupervisorStatusRequest>,
    ) -> Result<Response<SupervisorStatusReply>, Status> {
        let inventory_id = self.node.inventory_id();
        let metadata = request.metadata();
        let inventory_only = metadata
            .get("x-reddb-inventory-only")
            .is_some_and(|v| v.as_bytes() == b"1");
        let router_discover = inventory_id.is_some()
            && metadata.get("x-reddb-inventory").is_none()
            && inventory_only
            && metadata
                .get("x-reddb-router-discover")
                .is_some_and(|v| v.as_bytes() == b"1");
        let status = if router_discover {
            assert!(
                inventory_id.is_some(),
                "invariant: router discovery only runs on managed clusters"
            );
            self.verify_router_discovery_secret(metadata)?;
            self.ensure_running()?;
            self.minimal_inventory_status_reply()
        } else {
            if let Err(err) = self.node.verify_inbound_auth(metadata) {
                return Err(Status::permission_denied(err));
            }
            let observe = metadata.get("x-reddb-observe").is_some() && inventory_id.is_some();
            if !observe && inventory_id.is_some() && inventory_only {
                self.ensure_running()?;
                self.minimal_inventory_status_reply()
            } else {
                let node = Arc::clone(&self.node);
                tokio::task::spawn_blocking(move || {
                    let mut status = node.handle_status();
                    if observe {
                        if let Some(coord) = node.cluster_coordinator() {
                            coord.describe_health(&mut status);
                        }
                    }
                    status
                })
                .await
                .map_err(|_| Status::internal("supervisor status unavailable"))?
            }
        };
        let mut response = Response::new(status);
        if let Some(id) = inventory_id {
            response
                .metadata_mut()
                .insert("x-reddb-inventory", id.parse().expect("hex digest"));
        }
        Ok(response)
    }
    async fn get_cluster_topology(
        &self,
        request: Request<ClusterTopologyRequest>,
    ) -> Result<Response<ClusterTopologyReply>, Status> {
        if let Err(err) = self.node.verify_inbound_auth(request.metadata()) {
            return Err(Status::permission_denied(err));
        }
        let Some(coord) = self.node.cluster_coordinator() else {
            return Err(Status::unimplemented(
                "sharded cluster coordinator not active on this node",
            ));
        };
        let req = request.into_inner();
        Ok(Response::new(coord.build_topology_reply(&req.collection)))
    }
    async fn forward_query(
        &self,
        request: Request<ClusterForwardRequest>,
    ) -> Result<Response<ClusterForwardReply>, Status> {
        self.ensure_running()?;
        if let Err(err) = self.node.verify_inbound_auth(request.metadata()) {
            return Err(Status::permission_denied(err));
        }
        let Some(coord) = self.node.cluster_coordinator() else {
            return Err(Status::unimplemented(
                "sharded cluster coordinator not active on this node",
            ));
        };
        let has_shared_secret = self.node.config().shared_secret.is_some();
        let has_mtls_peer_cert = request
            .extensions()
            .get::<tonic::transport::server::TlsConnectInfo<
                tonic::transport::server::TcpConnectInfo,
            >>()
            .and_then(tonic::transport::server::TlsConnectInfo::peer_certs)
            .is_some_and(|certs| !certs.is_empty());
        let peer_authenticated = has_shared_secret || has_mtls_peer_cert;
        let req = request.into_inner();
        let reply = tokio::task::spawn_blocking(move || {
            coord.handle_forward_query_with_auth(req, peer_authenticated)
        })
        .await
        .map_err(|err| Status::internal(format!("forward_query task failed: {err}")))?;
        Ok(Response::new(reply))
    }
    async fn forward_bulk_insert(
        &self,
        request: Request<ClusterBulkForwardRequest>,
    ) -> Result<Response<ClusterBulkForwardReply>, Status> {
        self.ensure_running()?;
        if let Err(err) = self.node.verify_inbound_auth(request.metadata()) {
            return Err(Status::permission_denied(err));
        }
        let Some(coord) = self.node.cluster_coordinator() else {
            return Err(Status::unimplemented(
                "sharded cluster coordinator not active on this node",
            ));
        };
        let req = request.into_inner();
        let reply = tokio::task::spawn_blocking(move || coord.handle_forward_bulk_insert(req))
            .await
            .map_err(|err| Status::internal(format!("forward_bulk_insert task failed: {err}")))?;
        Ok(Response::new(reply))
    }
    type ReplicateRangeStreamStream = ReceiverStream<Result<ClusterRangeStreamAck, Status>>;
    async fn replicate_range_batch(
        &self,
        request: Request<ClusterRangeBatchRequest>,
    ) -> Result<Response<ClusterRangeBatchReply>, Status> {
        self.ensure_running()?;
        if let Err(err) = self.node.verify_inbound_auth(request.metadata()) {
            return Err(Status::permission_denied(err));
        }
        let Some(coord) = self.node.cluster_coordinator() else {
            return Err(Status::unimplemented(
                "sharded cluster coordinator not active on this node",
            ));
        };
        let req = request.into_inner();
        if req.is_range_snapshot {
            coord
                .yield_background_repair(&req.collection, req.range_id)
                .await;
        }
        let reply = tokio::task::spawn_blocking(move || coord.handle_replicate_range_batch(req))
            .await
            .map_err(|err| Status::internal(format!("replicate_range_batch task failed: {err}")))?;
        Ok(Response::new(reply))
    }
    async fn replicate_range_stream(
        &self,
        request: Request<tonic::Streaming<ClusterRangeStreamFrame>>,
    ) -> Result<Response<Self::ReplicateRangeStreamStream>, Status> {
        self.ensure_running()?;
        if let Err(err) = self.node.verify_inbound_auth(request.metadata()) {
            return Err(Status::permission_denied(err));
        }
        let Some(coord) = self.node.cluster_coordinator() else {
            return Err(Status::unimplemented(
                "sharded cluster coordinator not active on this node",
            ));
        };
        let node = Arc::clone(&self.node);
        let mut inbound = request.into_inner();
        let (ack_tx, ack_rx) = tokio::sync::mpsc::channel(256);
        tokio::spawn(async move {
            const MAX_DRAIN_FRAMES: usize = 64;
            loop {
                if node.is_stopped() {
                    let _ = ack_tx
                        .send(Err(Status::unavailable("supervisor node stopped")))
                        .await;
                    break;
                }
                let first = match inbound.message().await {
                    Ok(Some(frame)) => frame,
                    Ok(None) => break,
                    Err(status) => {
                        let _ = ack_tx.send(Err(status)).await;
                        break;
                    }
                };
                let mut frames = Vec::with_capacity(8);
                frames.push(first);
                let mut stream_err: Option<Status> = None;
                let mut stream_eof = false;
                while frames.len() < MAX_DRAIN_FRAMES {
                    tokio::select! {
                        biased;
                        res = inbound.message() => match res {
                            Ok(Some(frame)) => frames.push(frame),
                            Ok(None) => {
                                stream_eof = true;
                                break;
                            }
                            Err(status) => {
                                stream_err = Some(status);
                                break;
                            }
                        },
                        _ = std::future::ready(()) => break,
                    }
                }
                let coord_clone = Arc::clone(&coord);
                let batch_res = tokio::task::spawn_blocking(move || {
                    coord_clone.handle_replicate_range_stream_batch(frames)
                })
                .await;
                let acks = match batch_res {
                    Ok(res) => res,
                    Err(err) => {
                        let _ = ack_tx
                            .send(Err(Status::internal(format!(
                                "replicate_range_stream task failed: {err}"
                            ))))
                            .await;
                        break;
                    }
                };
                let mut send_failed = false;
                for ack in acks {
                    if ack_tx.send(Ok(ack)).await.is_err() {
                        send_failed = true;
                        break;
                    }
                }
                if send_failed {
                    break;
                }
                if let Some(status) = stream_err {
                    let _ = ack_tx.send(Err(status)).await;
                    break;
                }
                if stream_eof {
                    break;
                }
            }
        });
        Ok(Response::new(ReceiverStream::new(ack_rx)))
    }
    async fn recover_range_wal(
        &self,
        request: Request<ClusterRangeWalRequest>,
    ) -> Result<Response<ClusterRangeWalReply>, Status> {
        self.ensure_running()?;
        if let Err(err) = self.node.verify_inbound_auth(request.metadata()) {
            return Err(Status::permission_denied(err));
        }
        let Some(coord) = self.node.cluster_coordinator() else {
            return Err(Status::unimplemented(
                "sharded cluster coordinator not active on this node",
            ));
        };
        let req = request.into_inner();
        coord
            .yield_background_repair(&req.collection, req.range_id)
            .await;
        let reply = tokio::task::spawn_blocking(move || coord.handle_recover_range_wal(req))
            .await
            .map_err(|err| Status::internal(format!("recover_range_wal task failed: {err}")))?;
        Ok(Response::new(reply))
    }
    async fn probe_range_cursor(
        &self,
        request: Request<ClusterRangeCursorProbeRequest>,
    ) -> Result<Response<ClusterRangeCursorProbeReply>, Status> {
        self.ensure_running()?;
        if let Err(err) = self.node.verify_inbound_auth(request.metadata()) {
            return Err(Status::permission_denied(err));
        }
        let Some(coord) = self.node.cluster_coordinator() else {
            if !self.node.boots_data_plane() {
                return Ok(Response::new(ClusterRangeCursorProbeReply {
                    ok: true,
                    node_id: self.node.node_id().to_string(),
                    region: self
                        .node
                        .config()
                        .failure_domains
                        .get("region")
                        .cloned()
                        .unwrap_or_default(),
                    durability_class: "witness".to_string(),
                    ..Default::default()
                }));
            }
            return Err(Status::unimplemented(
                "sharded cluster coordinator not active on this node",
            ));
        };
        let req = request.into_inner();
        let reply = tokio::task::spawn_blocking(move || coord.handle_probe_range_cursor(req))
            .await
            .map_err(|err| Status::internal(format!("probe_range_cursor task failed: {err}")))?;
        Ok(Response::new(reply))
    }
    async fn fetch_range_wal_tail(
        &self,
        request: Request<ClusterFetchRangeWalTailRequest>,
    ) -> Result<Response<ClusterFetchRangeWalTailReply>, Status> {
        self.ensure_running()?;
        if let Err(err) = self.node.verify_inbound_auth(request.metadata()) {
            return Err(Status::permission_denied(err));
        }
        let Some(coord) = self.node.cluster_coordinator() else {
            return Err(Status::unimplemented(
                "sharded cluster coordinator not active on this node",
            ));
        };
        let req = request.into_inner();
        let reply = tokio::task::spawn_blocking(move || coord.handle_fetch_range_wal_tail(req))
            .await
            .map_err(|err| Status::internal(format!("fetch_range_wal_tail task failed: {err}")))?;
        Ok(Response::new(reply))
    }
    async fn replicate_range_ddl(
        &self,
        request: Request<ClusterDdlSyncRequest>,
    ) -> Result<Response<ClusterDdlSyncReply>, Status> {
        if let Err(err) = self.node.verify_inbound_auth(request.metadata()) {
            return Err(Status::permission_denied(err));
        }
        let Some(coord) = self.node.cluster_coordinator() else {
            return Err(Status::unimplemented(
                "sharded cluster coordinator not active on this node",
            ));
        };
        let req = request.into_inner();
        let reply = tokio::task::spawn_blocking(move || coord.handle_replicate_range_ddl(req))
            .await
            .map_err(|err| Status::internal(format!("replicate_range_ddl task failed: {err}")))?;
        Ok(Response::new(reply))
    }
    async fn backfill_range(
        &self,
        request: Request<ClusterBackfillRangeRequest>,
    ) -> Result<Response<ClusterBackfillRangeReply>, Status> {
        self.ensure_running()?;
        if let Err(err) = self.node.verify_inbound_auth(request.metadata()) {
            return Err(Status::permission_denied(err));
        }
        let Some(coord) = self.node.cluster_coordinator() else {
            return Err(Status::unimplemented(
                "sharded cluster coordinator not active on this node",
            ));
        };
        let req = request.into_inner();
        let reply = coord.handle_backfill_range(req).await;
        Ok(Response::new(reply))
    }
    async fn transfer_range(
        &self,
        request: Request<ClusterBackfillRangeRequest>,
    ) -> Result<Response<ClusterBackfillRangeReply>, Status> {
        self.ensure_running()?;
        if let Err(err) = self.node.verify_inbound_auth(request.metadata()) {
            return Err(Status::permission_denied(err));
        }
        let Some(coord) = self.node.cluster_coordinator() else {
            return Err(Status::unimplemented(
                "sharded cluster coordinator not active",
            ));
        };
        let req = request.into_inner();
        coord
            .transfer_range_as_owner(
                &req.collection,
                req.range_id,
                &req.target_node_id,
                req.expected_catalog_version,
            )
            .await
            .map_err(|err| Status::failed_precondition(err.to_string()))?;
        Ok(Response::new(ClusterBackfillRangeReply {
            ok: true,
            ..Default::default()
        }))
    }
    async fn store_archive_shard(
        &self,
        request: Request<ClusterArchiveShardStoreRequest>,
    ) -> Result<Response<ClusterArchiveShardStoreReply>, Status> {
        self.ensure_running()?;
        if let Err(err) = self.node.verify_inbound_auth(request.metadata()) {
            return Err(Status::permission_denied(err));
        }
        let Some(coord) = self.node.cluster_coordinator() else {
            return Err(Status::unimplemented(
                "sharded cluster coordinator not active on this node",
            ));
        };
        let req = request.into_inner();
        let reply = tokio::task::spawn_blocking(move || coord.handle_store_archive_shard(req))
            .await
            .map_err(|err| Status::internal(format!("store_archive_shard task failed: {err}")))?;
        Ok(Response::new(reply))
    }
    async fn fetch_archive_shard(
        &self,
        request: Request<ClusterArchiveShardFetchRequest>,
    ) -> Result<Response<ClusterArchiveShardFetchReply>, Status> {
        self.ensure_running()?;
        if let Err(err) = self.node.verify_inbound_auth(request.metadata()) {
            return Err(Status::permission_denied(err));
        }
        let Some(coord) = self.node.cluster_coordinator() else {
            return Err(Status::unimplemented(
                "sharded cluster coordinator not active on this node",
            ));
        };
        let req = request.into_inner();
        let reply = tokio::task::spawn_blocking(move || coord.handle_fetch_archive_shard(req))
            .await
            .map_err(|err| Status::internal(format!("fetch_archive_shard task failed: {err}")))?;
        Ok(Response::new(reply))
    }
    async fn delete_archive_shard(
        &self,
        request: Request<ClusterArchiveShardDeleteRequest>,
    ) -> Result<Response<ClusterArchiveShardDeleteReply>, Status> {
        self.ensure_running()?;
        if let Err(err) = self.node.verify_inbound_auth(request.metadata()) {
            return Err(Status::permission_denied(err));
        }
        let Some(coord) = self.node.cluster_coordinator() else {
            return Err(Status::unimplemented(
                "sharded cluster coordinator not active on this node",
            ));
        };
        let req = request.into_inner();
        let reply = tokio::task::spawn_blocking(move || coord.handle_delete_archive_shard(req))
            .await
            .map_err(|err| Status::internal(format!("delete_archive_shard task failed: {err}")))?;
        Ok(Response::new(reply))
    }
    async fn export_range_archive(
        &self,
        request: Request<ClusterExportRangeArchiveRequest>,
    ) -> Result<Response<ClusterExportRangeArchiveReply>, Status> {
        self.ensure_running()?;
        if let Err(err) = self.node.verify_inbound_auth(request.metadata()) {
            return Err(Status::permission_denied(err));
        }
        let Some(coord) = self.node.cluster_coordinator() else {
            return Err(Status::unimplemented(
                "sharded cluster coordinator not active on this node",
            ));
        };
        let req = request.into_inner();
        let reply = tokio::task::spawn_blocking(move || coord.handle_export_range_archive(req))
            .await
            .map_err(|err| Status::internal(format!("export_range_archive task failed: {err}")))?;
        Ok(Response::new(reply))
    }
}

#[derive(Clone)]
pub struct WitnessGrpcServer {
    supervisor: Arc<SupervisorNode>,
    options: GrpcServerOptions,
}

impl WitnessGrpcServer {
    pub fn new(supervisor: Arc<SupervisorNode>, options: GrpcServerOptions) -> Self {
        debug_assert!(
            !supervisor.boots_data_plane(),
            "WitnessGrpcServer must only wrap a witness SupervisorNode"
        );
        Self {
            supervisor,
            options,
        }
    }
    pub fn supervisor(&self) -> &Arc<SupervisorNode> {
        &self.supervisor
    }
    pub async fn serve(&self) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let addr = self.options.bind_addr.parse()?;
        let incoming = tonic::transport::server::TcpIncoming::bind(addr)?.with_nodelay(Some(true));
        self.serve_incoming(incoming).await
    }
    pub async fn serve_on(
        &self,
        listener: std::net::TcpListener,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        listener.set_nonblocking(true)?;
        let listener = tokio::net::TcpListener::from_std(listener)?;
        self.serve_incoming(TcpListenerStream::new(listener)).await
    }
    async fn serve_incoming<IO, IE>(
        &self,
        incoming: impl tokio_stream::Stream<Item = Result<IO, IE>> + Send,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>>
    where
        IO: tokio::io::AsyncRead
            + tokio::io::AsyncWrite
            + tonic::transport::server::Connected
            + Unpin
            + Send
            + 'static,
        IE: Into<Box<dyn std::error::Error + Send + Sync>>,
    {
        let mut builder = configured_transport_builder();
        if let Some(tls) = &self.options.tls {
            log_grpc_tls_identity(tls);
            builder = builder.tls_config(tls.to_tonic_config().map_err(|e| e.to_string())?)?;
        }
        builder
            .add_service(GrpcSupervisorService::new(Arc::clone(&self.supervisor)).into_server())
            .serve_with_incoming(incoming)
            .await?;
        Ok(())
    }
}
