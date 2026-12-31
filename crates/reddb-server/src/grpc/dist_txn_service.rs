#![deny(
    clippy::unwrap_used,
    clippy::too_many_lines,
    clippy::cast_possible_truncation
)]

use std::sync::Arc;

use reddb_grpc_proto::dist_txn::red_db_dist_txn_server::{RedDbDistTxn, RedDbDistTxnServer};
use reddb_grpc_proto::dist_txn::{
    AbortRangeReply, AbortRangeRequest, CommitRangeReply, CommitRangeRequest, HeartbeatTxnReply,
    HeartbeatTxnRequest, PrepareRangeReply, PrepareRangeRequest, QueryTxnStatusReply,
    QueryTxnStatusRequest,
};
use tonic::{Request, Response, Status};

use crate::cluster::LiveClusterCoordinator;
use crate::replication::supervisor::SupervisorNode;

#[derive(Clone)]
pub struct GrpcDistTxnService {
    node: Arc<SupervisorNode>,
}

impl GrpcDistTxnService {
    pub fn new(node: Arc<SupervisorNode>) -> Self {
        Self { node }
    }

    pub fn into_server(self) -> RedDbDistTxnServer<Self> {
        let max_message = crate::transport::grpc_max_message_bytes();
        RedDbDistTxnServer::new(self)
            .max_decoding_message_size(max_message)
            .max_encoding_message_size(max_message)
    }

    fn ensure_running(&self) -> Result<(), Status> {
        if self.node.is_stopped() {
            return Err(Status::unavailable("supervisor node stopped"));
        }
        Ok(())
    }

    fn authorize_and_coordinator(
        &self,
        metadata: &tonic::metadata::MetadataMap,
    ) -> Result<Arc<LiveClusterCoordinator>, Status> {
        self.ensure_running()?;
        if let Err(err) = self.node.verify_inbound_auth(metadata) {
            return Err(Status::permission_denied(err));
        }
        self.node.cluster_coordinator().ok_or_else(|| {
            Status::unimplemented("sharded cluster coordinator not active on this node")
        })
    }
}

#[tonic::async_trait]
impl RedDbDistTxn for GrpcDistTxnService {
    async fn prepare_range(
        &self,
        request: Request<PrepareRangeRequest>,
    ) -> Result<Response<PrepareRangeReply>, Status> {
        let coord = self.authorize_and_coordinator(request.metadata())?;
        let req = request.into_inner();
        if let Err(err) = coord.observe_inbound_hlc(req.sender_hlc.as_ref()) {
            return Err(Status::failed_precondition(format!(
                "distributed txn HLC skew rejected: {err}"
            )));
        }
        let reply = tokio::task::spawn_blocking(move || coord.dist_txn_prepare_range(req))
            .await
            .map_err(|err| Status::internal(format!("prepare_range task failed: {err}")))?;
        Ok(Response::new(reply))
    }

    async fn commit_range(
        &self,
        request: Request<CommitRangeRequest>,
    ) -> Result<Response<CommitRangeReply>, Status> {
        let coord = self.authorize_and_coordinator(request.metadata())?;
        let req = request.into_inner();
        if let Err(err) = coord.observe_inbound_hlc(req.sender_hlc.as_ref()) {
            return Err(Status::failed_precondition(format!(
                "distributed txn HLC skew rejected: {err}"
            )));
        }
        let reply = tokio::task::spawn_blocking(move || coord.dist_txn_commit_range(req))
            .await
            .map_err(|err| Status::internal(format!("commit_range task failed: {err}")))?;
        Ok(Response::new(reply))
    }

    async fn abort_range(
        &self,
        request: Request<AbortRangeRequest>,
    ) -> Result<Response<AbortRangeReply>, Status> {
        let coord = self.authorize_and_coordinator(request.metadata())?;
        let req = request.into_inner();
        if let Err(err) = coord.observe_inbound_hlc(req.sender_hlc.as_ref()) {
            return Err(Status::failed_precondition(format!(
                "distributed txn HLC skew rejected: {err}"
            )));
        }
        let reply = tokio::task::spawn_blocking(move || coord.dist_txn_abort_range(req))
            .await
            .map_err(|err| Status::internal(format!("abort_range task failed: {err}")))?;
        Ok(Response::new(reply))
    }

    async fn query_txn_status(
        &self,
        request: Request<QueryTxnStatusRequest>,
    ) -> Result<Response<QueryTxnStatusReply>, Status> {
        let coord = self.authorize_and_coordinator(request.metadata())?;
        let req = request.into_inner();
        if let Err(err) = coord.observe_inbound_hlc(req.sender_hlc.as_ref()) {
            return Err(Status::failed_precondition(format!(
                "distributed txn HLC skew rejected: {err}"
            )));
        }
        let reply = tokio::task::spawn_blocking(move || coord.dist_txn_query_txn_status(req))
            .await
            .map_err(|err| Status::internal(format!("query_txn_status task failed: {err}")))?;
        Ok(Response::new(reply))
    }

    async fn heartbeat_txn(
        &self,
        request: Request<HeartbeatTxnRequest>,
    ) -> Result<Response<HeartbeatTxnReply>, Status> {
        let coord = self.authorize_and_coordinator(request.metadata())?;
        let req = request.into_inner();
        if let Err(err) = coord.observe_inbound_hlc(req.sender_hlc.as_ref()) {
            return Err(Status::failed_precondition(format!(
                "distributed txn HLC skew rejected: {err}"
            )));
        }
        let reply = tokio::task::spawn_blocking(move || coord.dist_txn_heartbeat_txn(req))
            .await
            .map_err(|err| Status::internal(format!("heartbeat_txn task failed: {err}")))?;
        Ok(Response::new(reply))
    }
}
