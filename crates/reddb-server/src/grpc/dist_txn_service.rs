#![deny(
    clippy::unwrap_used,
    clippy::too_many_lines,
    clippy::cast_possible_truncation
)]

use crate::server_ports::RedDBRuntimeServerExt;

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

const NODE_ID_METADATA_KEY: &str = "x-reddb-node-id";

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

    fn verify_auth<T>(&self, request: &Request<T>) -> Result<(), Status> {
        if let Err(err) = self.node.verify_inbound_auth(request.metadata()) {
            return Err(Status::permission_denied(err));
        }
        if let Some(certs) = request.peer_certs() {
            if let Some(leaf) = certs.first() {
                verify_mtls_peer_identity(leaf.as_ref(), request.metadata(), self.node.node_id())?;
            }
        }
        Ok(())
    }

    fn authorize_and_coordinator<T>(
        &self,
        request: &Request<T>,
    ) -> Result<Arc<LiveClusterCoordinator>, Status> {
        self.ensure_running()?;
        self.verify_auth(request)?;
        self.node.cluster_coordinator().ok_or_else(|| {
            Status::unimplemented("sharded cluster coordinator not active on this node")
        })
    }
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
                tracing::warn!(
                    target: "reddb::grpc::dist_txn",
                    local_node_id = %local_node_id,
                    "rejecting mTLS RedDbDistTxn RPC: empty or non-ASCII x-reddb-node-id header"
                );
                return Err(Status::permission_denied(
                    "mTLS RedDbDistTxn RPC requires a valid non-empty x-reddb-node-id header",
                ));
            }
        },
        None => {
            tracing::warn!(
                target: "reddb::grpc::dist_txn",
                local_node_id = %local_node_id,
                "rejecting mTLS RedDbDistTxn RPC: missing x-reddb-node-id metadata header"
            );
            return Err(Status::permission_denied(
                "mTLS RedDbDistTxn RPC requires x-reddb-node-id metadata matching peer certificate",
            ));
        }
    };

    if let Err(err) = crate::server::tls_reload::verify_peer_cert_matches_node_id(
        leaf_cert_der,
        claimed_node_id,
        None,
    ) {
        tracing::warn!(
            target: "reddb::grpc::dist_txn",
            local_node_id = %local_node_id,
            claimed_node_id = %claimed_node_id,
            error = %err,
            "rejecting mTLS RedDbDistTxn RPC: peer certificate identity mismatch"
        );
        return Err(Status::permission_denied(format!(
            "mTLS peer certificate identity binding failed for node '{claimed_node_id}': {err}"
        )));
    }
    Ok(())
}

#[tonic::async_trait]
impl RedDbDistTxn for GrpcDistTxnService {
    async fn prepare_range(
        &self,
        request: Request<PrepareRangeRequest>,
    ) -> Result<Response<PrepareRangeReply>, Status> {
        let coord = self.authorize_and_coordinator(&request)?;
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
        let coord = self.authorize_and_coordinator(&request)?;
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
        let coord = self.authorize_and_coordinator(&request)?;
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
        let coord = self.authorize_and_coordinator(&request)?;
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
        let coord = self.authorize_and_coordinator(&request)?;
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cluster::live_coordinator::ClusterConfig;
    use crate::replication::supervisor::{SupervisorConfig, SupervisorMode};
    use crate::replication::FailoverProfile;
    use crate::runtime::RedDBRuntime;
    use reddb_grpc_proto::dist_txn::red_db_dist_txn_client::RedDbDistTxnClient;
    use tonic::metadata::{MetadataMap, MetadataValue};
    use tonic::transport::{Certificate, ClientTlsConfig, Endpoint, Identity, ServerTlsConfig};
    use tonic::Code;

    struct DistTxnTestPki {
        ca_pem: String,
        server_cert_pem: String,
        server_key_pem: String,
        issuer: rcgen::Issuer<'static, rcgen::KeyPair>,
    }

    impl DistTxnTestPki {
        fn generate() -> Self {
            let mut ca_params = rcgen::CertificateParams::new(Vec::new()).expect("ca params");
            ca_params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
            ca_params.key_usages = vec![
                rcgen::KeyUsagePurpose::KeyCertSign,
                rcgen::KeyUsagePurpose::CrlSign,
            ];
            ca_params.distinguished_name = rcgen::DistinguishedName::new();
            ca_params.distinguished_name.push(
                rcgen::DnType::CommonName,
                rcgen::DnValue::Utf8String("reddb-dist-txn-test-ca".to_string()),
            );
            let ca_key = rcgen::KeyPair::generate().expect("ca key");
            let ca_cert = ca_params.self_signed(&ca_key).expect("self-sign ca");
            let ca_pem = ca_cert.pem();
            let issuer = rcgen::Issuer::new(ca_params, ca_key);

            let mut server_params =
                rcgen::CertificateParams::new(vec!["localhost".to_string(), "127.0.0.1".into()])
                    .expect("server params");
            server_params.key_usages = vec![rcgen::KeyUsagePurpose::DigitalSignature];
            server_params.extended_key_usages = vec![rcgen::ExtendedKeyUsagePurpose::ServerAuth];
            let server_key = rcgen::KeyPair::generate().expect("server key");
            let server_cert = server_params
                .signed_by(&server_key, &issuer)
                .expect("sign server cert");

            Self {
                ca_pem,
                server_cert_pem: server_cert.pem(),
                server_key_pem: server_key.serialize_pem(),
                issuer,
            }
        }

        fn issue_client(
            &self,
            cn: Option<&str>,
            dns_sans: &[&str],
            uri_sans: &[&str],
        ) -> (String, String, Vec<u8>) {
            let mut params = rcgen::CertificateParams::new(Vec::new()).expect("client params");
            params.distinguished_name = rcgen::DistinguishedName::new();
            if let Some(cn) = cn {
                params.distinguished_name.push(
                    rcgen::DnType::CommonName,
                    rcgen::DnValue::Utf8String(cn.to_string()),
                );
            }
            for dns in dns_sans {
                params.subject_alt_names.push(rcgen::SanType::DnsName(
                    (*dns).try_into().expect("valid DNS SAN"),
                ));
            }
            for uri in uri_sans {
                params.subject_alt_names.push(rcgen::SanType::URI(
                    (*uri).try_into().expect("valid URI SAN"),
                ));
            }
            params.key_usages = vec![rcgen::KeyUsagePurpose::DigitalSignature];
            params.extended_key_usages = vec![rcgen::ExtendedKeyUsagePurpose::ClientAuth];
            let key = rcgen::KeyPair::generate().expect("client key");
            let cert = params
                .signed_by(&key, &self.issuer)
                .expect("sign client cert");
            (
                cert.pem(),
                key.serialize_pem(),
                cert.der().as_ref().to_vec(),
            )
        }
    }

    fn build_query_request(secret: &str, node_id: Option<&str>) -> Request<QueryTxnStatusRequest> {
        let mut req = Request::new(QueryTxnStatusRequest {
            txn_id: vec![0x42; 16],
            anchor_collection: "accounts".to_string(),
            anchor_range_id: 1,
            sender_hlc: None,
        });
        req.metadata_mut().insert(
            "authorization",
            MetadataValue::try_from(format!("Bearer {secret}")).expect("bearer header"),
        );
        if let Some(id) = node_id {
            req.metadata_mut().insert(
                NODE_ID_METADATA_KEY,
                MetadataValue::try_from(id).expect("node id header"),
            );
        }
        req
    }

    async fn spawn_dist_txn_server(
        secret: &str,
        tls_pki: Option<&DistTxnTestPki>,
    ) -> (
        String,
        Arc<LiveClusterCoordinator>,
        tokio::task::JoinHandle<()>,
    ) {
        let _ = rustls::crypto::ring::default_provider().install_default();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind dist_txn test listener");
        let local_addr = listener.local_addr().expect("listener local addr");
        let scheme = if tls_pki.is_some() { "https" } else { "http" };
        let endpoint = format!("{scheme}://{local_addr}");

        let runtime = RedDBRuntime::in_memory().expect("in-memory runtime");
        let mut sup_cfg = SupervisorConfig::from_failover_profile(
            "node-1",
            &endpoint,
            Vec::new(),
            FailoverProfile::AGGRESSIVE,
        );
        sup_cfg.mode = SupervisorMode::ShardedCluster;
        sup_cfg.shared_secret = Some(secret.to_string());
        let supervisor = SupervisorNode::new_data(runtime, sup_cfg);
        let cluster_cfg = ClusterConfig::new(
            "dist-txn-mtls-test",
            "node-1",
            &endpoint,
            "",
            "",
            Vec::new(),
        );
        let coord = LiveClusterCoordinator::new(cluster_cfg, Arc::clone(&supervisor));

        let mut builder = tonic::transport::Server::builder();
        if let Some(pki) = tls_pki {
            let server_tls = ServerTlsConfig::new()
                .identity(Identity::from_pem(
                    &pki.server_cert_pem,
                    &pki.server_key_pem,
                ))
                .client_ca_root(Certificate::from_pem(&pki.ca_pem));
            builder = builder
                .tls_config(server_tls)
                .expect("configure server tls");
        }
        let server_task = tokio::spawn(async move {
            let _ = builder
                .add_service(GrpcDistTxnService::new(supervisor).into_server())
                .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener))
                .await;
        });
        (endpoint, coord, server_task)
    }

    async fn connect_mtls_dist_txn_client(
        endpoint: &str,
        ca_pem: &str,
        client_cert_pem: &str,
        client_key_pem: &str,
    ) -> RedDbDistTxnClient<tonic::transport::Channel> {
        let tls = ClientTlsConfig::new()
            .ca_certificate(Certificate::from_pem(ca_pem))
            .domain_name("localhost")
            .identity(Identity::from_pem(client_cert_pem, client_key_pem));
        let channel = Endpoint::from_shared(endpoint.to_string())
            .expect("valid https endpoint")
            .tls_config(tls)
            .expect("valid client tls config")
            .connect()
            .await
            .expect("connect mTLS dist_txn server");
        RedDbDistTxnClient::new(channel)
    }

    #[test]
    fn mtls_peer_identity_accepts_matching_cn_and_san() {
        let pki = DistTxnTestPki::generate();

        let (_, _, cn_der) = pki.issue_client(Some("node-2"), &[], &[]);
        let mut cn_meta = MetadataMap::new();
        cn_meta.insert(NODE_ID_METADATA_KEY, MetadataValue::from_static("node-2"));
        assert!(verify_mtls_peer_identity(&cn_der, &cn_meta, "node-1").is_ok());

        let (_, _, dns_der) = pki.issue_client(
            Some("cluster-member"),
            &["node-3.reddb.svc.cluster.local"],
            &[],
        );
        let mut dns_meta = MetadataMap::new();
        dns_meta.insert(NODE_ID_METADATA_KEY, MetadataValue::from_static("node-3"));
        assert!(verify_mtls_peer_identity(&dns_der, &dns_meta, "node-1").is_ok());

        let (_, _, uri_der) =
            pki.issue_client(None, &[], &["spiffe://cluster.local/ns/reddb/sa/node-4"]);
        let mut uri_meta = MetadataMap::new();
        uri_meta.insert(NODE_ID_METADATA_KEY, MetadataValue::from_static("node-4"));
        assert!(verify_mtls_peer_identity(&uri_der, &uri_meta, "node-1").is_ok());
    }

    #[test]
    fn mtls_peer_identity_rejects_mismatched_and_missing_node_id_fail_closed() {
        let pki = DistTxnTestPki::generate();
        let (_, _, cert_der) = pki.issue_client(Some("node-2"), &["node-2.reddb.internal"], &[]);

        // Mismatched claimed node_id -> PermissionDenied.
        let mut spoofed_meta = MetadataMap::new();
        spoofed_meta.insert(NODE_ID_METADATA_KEY, MetadataValue::from_static("node-3"));
        let mismatch_err = verify_mtls_peer_identity(&cert_der, &spoofed_meta, "node-1")
            .expect_err("spoofed node_id must be rejected");
        assert_eq!(mismatch_err.code(), Code::PermissionDenied);

        // Missing x-reddb-node-id -> PermissionDenied (fail-closed).
        let empty_meta = MetadataMap::new();
        let missing_err = verify_mtls_peer_identity(&cert_der, &empty_meta, "node-1")
            .expect_err("missing x-reddb-node-id must be rejected under mTLS");
        assert_eq!(missing_err.code(), Code::PermissionDenied);

        // Whitespace-only x-reddb-node-id -> PermissionDenied.
        let mut blank_meta = MetadataMap::new();
        blank_meta.insert(NODE_ID_METADATA_KEY, MetadataValue::from_static("   "));
        let blank_err = verify_mtls_peer_identity(&cert_der, &blank_meta, "node-1")
            .expect_err("blank x-reddb-node-id must be rejected");
        assert_eq!(blank_err.code(), Code::PermissionDenied);

        // Malformed DER -> PermissionDenied.
        let mut ok_meta = MetadataMap::new();
        ok_meta.insert(NODE_ID_METADATA_KEY, MetadataValue::from_static("node-2"));
        let malformed_err = verify_mtls_peer_identity(b"not-valid-der", &ok_meta, "node-1")
            .expect_err("malformed cert DER must be rejected");
        assert_eq!(malformed_err.code(), Code::PermissionDenied);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn grpc_dist_txn_service_binds_mtls_peer_cert_identity_and_preserves_plaintext() {
        let secret = "dist-txn-mtls-binding-secret";
        let pki = DistTxnTestPki::generate();
        let (mtls_endpoint, _mtls_coord, mtls_task) =
            spawn_dist_txn_server(secret, Some(&pki)).await;

        // 1. Matching CN client cert passes with matching x-reddb-node-id.
        let (cn_cert, cn_key, _) = pki.issue_client(Some("node-2"), &[], &[]);
        let mut cn_client =
            connect_mtls_dist_txn_client(&mtls_endpoint, &pki.ca_pem, &cn_cert, &cn_key).await;
        cn_client
            .query_txn_status(build_query_request(secret, Some("node-2")))
            .await
            .expect("matching peer cert CN must succeed");

        // 2. Spoofed x-reddb-node-id with valid CA-signed cert is rejected with PermissionDenied.
        let spoofed_err = cn_client
            .query_txn_status(build_query_request(secret, Some("node-3")))
            .await
            .expect_err("mismatched x-reddb-node-id must be rejected");
        assert_eq!(spoofed_err.code(), Code::PermissionDenied);

        // 3. Missing x-reddb-node-id under mTLS is rejected fail-closed with PermissionDenied.
        let missing_err = cn_client
            .query_txn_status(build_query_request(secret, None))
            .await
            .expect_err("missing x-reddb-node-id under mTLS must be rejected");
        assert_eq!(missing_err.code(), Code::PermissionDenied);

        // 4. Matching DNS SAN passes even when CN differs; mismatched header still fails.
        let (san_cert, san_key, _) =
            pki.issue_client(Some("unrelated-cn"), &["node-san.reddb.internal"], &[]);
        let mut san_client =
            connect_mtls_dist_txn_client(&mtls_endpoint, &pki.ca_pem, &san_cert, &san_key).await;
        san_client
            .query_txn_status(build_query_request(secret, Some("node-san")))
            .await
            .expect("matching peer cert DNS SAN must succeed");
        let san_mismatch = san_client
            .query_txn_status(build_query_request(secret, Some("node-other")))
            .await
            .expect_err("mismatched DNS SAN must be rejected");
        assert_eq!(san_mismatch.code(), Code::PermissionDenied);

        mtls_task.abort();

        // 5. Plaintext local/dev cluster without peer certs preserves shared-secret auth unchanged.
        let (plain_endpoint, _plain_coord, plain_task) = spawn_dist_txn_server(secret, None).await;
        let plain_channel = Endpoint::from_shared(plain_endpoint)
            .expect("valid plaintext endpoint")
            .connect()
            .await
            .expect("connect plaintext dist_txn server");
        let mut plain_client = RedDbDistTxnClient::new(plain_channel);
        plain_client
            .query_txn_status(build_query_request(secret, None))
            .await
            .expect("plaintext RPC with valid shared secret succeeds without peer certs");
        let bad_secret_err = plain_client
            .query_txn_status(build_query_request("wrong-secret", Some("node-2")))
            .await
            .expect_err("plaintext RPC with wrong shared secret must still fail");
        assert_eq!(bad_secret_err.code(), Code::PermissionDenied);

        plain_task.abort();
    }
}
