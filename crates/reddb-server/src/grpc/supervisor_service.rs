//! Tonic gRPC service implementation for [`reddb_grpc_proto::supervisor::red_db_supervisor_server::RedDbSupervisor`]
//! plus the standalone [`WitnessGrpcServer`] that mounts ONLY the supervisor
//! service (structurally excluding `RedDbServer` and `RedDBRuntime`).

use std::sync::Arc;

use reddb_grpc_proto::supervisor::red_db_supervisor_server::{
    RedDbSupervisor, RedDbSupervisorServer,
};
use reddb_grpc_proto::supervisor::{
    SupervisorControlPlaneProposal, SupervisorControlPlaneReply, SupervisorHeartbeatReply,
    SupervisorHeartbeatRequest, SupervisorSignalFrame, SupervisorSignalReply,
    SupervisorStatusReply, SupervisorStatusRequest, SupervisorSwitchoverReply,
    SupervisorSwitchoverRequest, SupervisorVoteReply, SupervisorVoteRequest,
};
use tokio_stream::wrappers::TcpListenerStream;
use tonic::{Request, Response, Status};

use crate::grpc::{configured_transport_builder, log_grpc_tls_identity, GrpcServerOptions};
use crate::replication::supervisor::SupervisorNode;

/// Tonic handler delegating every `RedDbSupervisor` RPC to a live [`SupervisorNode`].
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
}

#[tonic::async_trait]
impl RedDbSupervisor for GrpcSupervisorService {
    async fn request_vote(
        &self,
        request: Request<SupervisorVoteRequest>,
    ) -> Result<Response<SupervisorVoteReply>, Status> {
        if let Err(err) = self.node.verify_inbound_auth(request.metadata()) {
            return Err(Status::permission_denied(err));
        }
        let node = Arc::clone(&self.node);
        let req = request.into_inner();
        let reply = tokio::task::spawn_blocking(move || node.handle_request_vote(req))
            .await
            .map_err(|err| Status::internal(format!("request_vote task failed: {err}")))?;
        Ok(Response::new(reply))
    }

    async fn heartbeat(
        &self,
        request: Request<SupervisorHeartbeatRequest>,
    ) -> Result<Response<SupervisorHeartbeatReply>, Status> {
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
        if let Err(err) = self.node.verify_inbound_auth(request.metadata()) {
            return Err(Status::permission_denied(err));
        }
        Ok(Response::new(self.node.handle_status()))
    }
}

/// Standalone gRPC server for Witness nodes (`--role witness`, ADR 0030).
///
/// Mounts ONLY [`RedDbSupervisorServer`] — structurally holds NO `RedDBRuntime`
/// and NO `RedDbServer`, so any data-plane RPC receives gRPC `UNIMPLEMENTED`.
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
