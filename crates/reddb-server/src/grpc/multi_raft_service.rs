#![deny(
    clippy::unwrap_used,
    clippy::too_many_lines,
    clippy::cast_possible_truncation
)]

use std::sync::Arc;

use reddb_grpc_proto::multi_raft::red_db_multi_raft_server::{
    RedDbMultiRaft, RedDbMultiRaftServer,
};
use reddb_grpc_proto::multi_raft::{
    QueryRangeGroupStatusReply, QueryRangeGroupStatusRequest, RangeRaftBatchReply,
    RangeRaftBatchRequest, TransferRangeLeadershipReply, TransferRangeLeadershipRequest,
};
use reddb_topology::multi_raft::{RangeGroupId, RangeRaftMessage};
use tonic::{Request, Response, Status};

use crate::cluster::multi_raft_runtime::{
    MultiRaftEngine, RangeGroupStatusSnapshot, MAX_RAFT_BATCH_MESSAGES,
};
use crate::replication::supervisor::SupervisorNode;

const NODE_ID_METADATA_KEY: &str = "x-reddb-node-id";

#[derive(Clone)]
pub struct GrpcMultiRaftService {
    node: Arc<SupervisorNode>,
    engine: Arc<MultiRaftEngine>,
}

impl GrpcMultiRaftService {
    pub fn new(node: Arc<SupervisorNode>, engine: Arc<MultiRaftEngine>) -> Self {
        Self { node, engine }
    }

    pub fn engine(&self) -> &Arc<MultiRaftEngine> {
        &self.engine
    }

    pub fn into_server(self) -> RedDbMultiRaftServer<Self> {
        let max_message = crate::transport::grpc_max_message_bytes();
        RedDbMultiRaftServer::new(self)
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

    fn authorize<T>(&self, request: &Request<T>) -> Result<(), Status> {
        self.ensure_running()?;
        self.verify_auth(request)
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
                    target: "reddb::grpc::multi_raft",
                    local_node_id = %local_node_id,
                    "rejecting mTLS RedDbMultiRaft RPC: empty or non-ASCII x-reddb-node-id header"
                );
                return Err(Status::permission_denied(
                    "mTLS RedDbMultiRaft RPC requires a valid non-empty x-reddb-node-id header",
                ));
            }
        },
        None => {
            tracing::warn!(
                target: "reddb::grpc::multi_raft",
                local_node_id = %local_node_id,
                "rejecting mTLS RedDbMultiRaft RPC: missing x-reddb-node-id metadata header"
            );
            return Err(Status::permission_denied(
                "mTLS RedDbMultiRaft RPC requires x-reddb-node-id metadata matching peer certificate",
            ));
        }
    };

    if let Err(err) = crate::server::tls_reload::verify_peer_cert_matches_node_id(
        leaf_cert_der,
        claimed_node_id,
        None,
    ) {
        tracing::warn!(
            target: "reddb::grpc::multi_raft",
            local_node_id = %local_node_id,
            claimed_node_id = %claimed_node_id,
            error = %err,
            "rejecting mTLS RedDbMultiRaft RPC: peer certificate identity mismatch"
        );
        return Err(Status::permission_denied(format!(
            "mTLS peer certificate identity binding failed for node '{claimed_node_id}': {err}"
        )));
    }
    Ok(())
}

#[tonic::async_trait]
impl RedDbMultiRaft for GrpcMultiRaftService {
    async fn send_range_raft_batch(
        &self,
        request: Request<RangeRaftBatchRequest>,
    ) -> Result<Response<RangeRaftBatchReply>, Status> {
        self.authorize(&request)?;
        let req = request.into_inner();
        if req.messages_json.len() > MAX_RAFT_BATCH_MESSAGES {
            return Err(Status::invalid_argument(format!(
                "multi-raft batch size {} exceeds maximum {}",
                req.messages_json.len(),
                MAX_RAFT_BATCH_MESSAGES
            )));
        }
        if req.messages_json.is_empty() {
            return Ok(Response::new(RangeRaftBatchReply {
                ok: true,
                error: String::new(),
                processed: 0,
            }));
        }

        let mut decoded = Vec::with_capacity(req.messages_json.len());
        for (idx, raw) in req.messages_json.iter().enumerate() {
            let msg: RangeRaftMessage = serde_json::from_slice(raw).map_err(|err| {
                Status::invalid_argument(format!(
                    "failed to decode RangeRaftMessage at batch index {idx}: {err}"
                ))
            })?;
            decoded.push(msg);
        }

        let engine = Arc::clone(&self.engine);
        let processed = tokio::task::spawn_blocking(move || engine.handle_inbound_batch(decoded))
            .await
            .map_err(|err| Status::internal(format!("send_range_raft_batch task failed: {err}")))?;
        let processed_u64 = u64::try_from(processed).unwrap_or(u64::MAX);
        Ok(Response::new(RangeRaftBatchReply {
            ok: true,
            error: String::new(),
            processed: processed_u64,
        }))
    }

    async fn transfer_range_leadership(
        &self,
        request: Request<TransferRangeLeadershipRequest>,
    ) -> Result<Response<TransferRangeLeadershipReply>, Status> {
        self.authorize(&request)?;
        let req = request.into_inner();
        let collection = req.collection.trim();
        if collection.is_empty() {
            return Err(Status::invalid_argument(
                "transfer_range_leadership requires non-empty collection",
            ));
        }
        let target = req.target_node_id.trim();
        if target.is_empty() {
            return Err(Status::invalid_argument(
                "transfer_range_leadership requires non-empty target_node_id",
            ));
        }

        let group_id = RangeGroupId::new(collection.to_owned(), req.range_id);
        let target_node_id = target.to_owned();
        let engine = Arc::clone(&self.engine);
        let result = tokio::task::spawn_blocking(move || {
            engine.transfer_leadership(&group_id, &target_node_id)
        })
        .await
        .map_err(|err| Status::internal(format!("transfer_range_leadership task failed: {err}")))?;

        let reply = match result {
            Ok(term) => TransferRangeLeadershipReply {
                ok: true,
                error: String::new(),
                term,
            },
            Err(err) => TransferRangeLeadershipReply {
                ok: false,
                error: err.to_string(),
                term: 0,
            },
        };
        Ok(Response::new(reply))
    }

    async fn query_range_group_status(
        &self,
        request: Request<QueryRangeGroupStatusRequest>,
    ) -> Result<Response<QueryRangeGroupStatusReply>, Status> {
        self.authorize(&request)?;
        let req = request.into_inner();
        let collection_filter =
            (!req.collection.trim().is_empty()).then(|| req.collection.trim().to_owned());
        let range_id_filter = req.range_id;
        let engine = Arc::clone(&self.engine);

        let groups = tokio::task::spawn_blocking(move || {
            let mut statuses = engine.group_statuses(collection_filter.as_deref());
            if range_id_filter != 0 {
                statuses.retain(|status| status.range_id == range_id_filter);
            }
            statuses
                .iter()
                .map(RangeGroupStatusSnapshot::to_proto)
                .collect()
        })
        .await
        .map_err(|err| Status::internal(format!("query_range_group_status task failed: {err}")))?;

        Ok(Response::new(QueryRangeGroupStatusReply {
            ok: true,
            error: String::new(),
            groups,
        }))
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;
    use std::time::Duration;

    use super::*;
    use crate::cluster::multi_raft_runtime::{
        GrpcMultiRaftTransport, InMemoryMultiRaftTransport, InMemoryRangeRaftStore,
        MultiRaftRuntimeConfig, NoopRangeRaftApplySink,
    };
    use crate::replication::supervisor::{SupervisorConfig, SupervisorMode};
    use crate::replication::FailoverProfile;
    use crate::runtime::RedDBRuntime;
    use reddb_grpc_proto::multi_raft::red_db_multi_raft_client::RedDbMultiRaftClient;
    use reddb_topology::multi_raft::{JointVoterSet, RangeRaftReplica};
    use tokio_stream::wrappers::TcpListenerStream;
    use tonic::metadata::{MetadataMap, MetadataValue};
    use tonic::transport::{Certificate, ClientTlsConfig, Endpoint, Identity, ServerTlsConfig};
    use tonic::Code;

    struct MultiRaftTestPki {
        ca_pem: String,
        server_cert_pem: String,
        server_key_pem: String,
        issuer: rcgen::Issuer<'static, rcgen::KeyPair>,
    }

    impl MultiRaftTestPki {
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
                rcgen::DnValue::Utf8String("reddb-multi-raft-test-ca".to_owned()),
            );
            let ca_key = rcgen::KeyPair::generate().expect("ca key");
            let ca_cert = ca_params.self_signed(&ca_key).expect("self-sign ca");
            let ca_pem = ca_cert.pem();
            let issuer = rcgen::Issuer::new(ca_params, ca_key);

            let mut server_params =
                rcgen::CertificateParams::new(vec!["localhost".to_owned(), "127.0.0.1".into()])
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
                    rcgen::DnValue::Utf8String(cn.to_owned()),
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

    fn test_engine(node_id: &str) -> Arc<MultiRaftEngine> {
        let engine = Arc::new(MultiRaftEngine::new(
            node_id,
            MultiRaftRuntimeConfig {
                enabled: true,
                tick_interval_ms: 25,
                election_timeout_ms: 150,
                heartbeat_interval_ms: 40,
                proposal_timeout_ms: 2_000,
                max_batch_messages: MAX_RAFT_BATCH_MESSAGES,
            },
            Arc::new(InMemoryRangeRaftStore::new()),
            Arc::new(InMemoryMultiRaftTransport::new(node_id)),
            Arc::new(NoopRangeRaftApplySink),
        ));
        let three_voters: BTreeSet<String> = ["node-1", "node-2", "node-3"]
            .into_iter()
            .map(ToOwned::to_owned)
            .collect();
        engine
            .ensure_group(RangeRaftReplica::new(
                RangeGroupId::new("orders", 1),
                node_id,
                JointVoterSet::single(three_voters),
                None,
                None,
                1,
                150,
                40,
            ))
            .expect("register orders/1");
        let single_voter: BTreeSet<String> = [node_id.to_owned()].into_iter().collect();
        engine
            .ensure_group(RangeRaftReplica::new(
                RangeGroupId::new("accounts", 2),
                node_id,
                JointVoterSet::single(single_voter),
                None,
                None,
                1,
                150,
                40,
            ))
            .expect("register accounts/2");
        engine
    }

    async fn spawn_multi_raft_server(
        secret: &str,
        tls_pki: Option<&MultiRaftTestPki>,
    ) -> (
        String,
        Arc<SupervisorNode>,
        Arc<MultiRaftEngine>,
        tokio::task::JoinHandle<()>,
    ) {
        let _ = rustls::crypto::ring::default_provider().install_default();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind multi_raft test listener");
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
        sup_cfg.shared_secret = Some(secret.to_owned());
        let supervisor = SupervisorNode::new_data(runtime, sup_cfg);
        let engine = test_engine("node-1");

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
        let svc_node = Arc::clone(&supervisor);
        let svc_engine = Arc::clone(&engine);
        let server_task = tokio::spawn(async move {
            let _ = builder
                .add_service(GrpcMultiRaftService::new(svc_node, svc_engine).into_server())
                .serve_with_incoming(TcpListenerStream::new(listener))
                .await;
        });
        (endpoint, supervisor, engine, server_task)
    }

    fn decorate_req<T>(msg: T, secret: &str, node_id: Option<&str>) -> Request<T> {
        let mut req = Request::new(msg);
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

    #[test]
    fn mtls_peer_identity_accepts_cn_san_and_rejects_mismatch_or_missing() {
        let pki = MultiRaftTestPki::generate();

        let (_, _, cn_der) = pki.issue_client(Some("node-2"), &[], &[]);
        let mut cn_meta = MetadataMap::new();
        cn_meta.insert(NODE_ID_METADATA_KEY, MetadataValue::from_static("node-2"));
        assert!(verify_mtls_peer_identity(&cn_der, &cn_meta, "node-1").is_ok());

        let (_, _, dns_der) =
            pki.issue_client(Some("member"), &["node-3.reddb.svc.cluster.local"], &[]);
        let mut dns_meta = MetadataMap::new();
        dns_meta.insert(NODE_ID_METADATA_KEY, MetadataValue::from_static("node-3"));
        assert!(verify_mtls_peer_identity(&dns_der, &dns_meta, "node-1").is_ok());

        let mut spoofed = MetadataMap::new();
        spoofed.insert(NODE_ID_METADATA_KEY, MetadataValue::from_static("node-9"));
        let err = verify_mtls_peer_identity(&cn_der, &spoofed, "node-1")
            .expect_err("spoofed node_id must fail");
        assert_eq!(err.code(), Code::PermissionDenied);

        let missing = verify_mtls_peer_identity(&cn_der, &MetadataMap::new(), "node-1")
            .expect_err("missing x-reddb-node-id must fail");
        assert_eq!(missing.code(), Code::PermissionDenied);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn grpc_multi_raft_service_round_trip_batch_query_transfer_and_bounds() {
        let secret = "multi-raft-g1-secret";
        let (endpoint, supervisor, engine, server_task) =
            spawn_multi_raft_server(secret, None).await;

        // Wrong shared secret is rejected.
        let rogue = GrpcMultiRaftTransport::new("rogue", Some("wrong".to_owned()), None)
            .with_peer_addrs([("node-1".to_owned(), endpoint.clone())])
            .with_timeout(Duration::from_secs(2));
        assert!(rogue
            .query_group_status_async("node-1", None, 0)
            .await
            .is_err());

        // Authenticated GrpcMultiRaftTransport queries status and sends a real Raft message batch.
        let client = GrpcMultiRaftTransport::from_supervisor(&supervisor, None)
            .with_peer_addrs([("node-1".to_owned(), endpoint.clone())])
            .with_timeout(Duration::from_secs(2));

        let all = client
            .query_group_status_async("node-1", None, 0)
            .await
            .expect("query all groups");
        assert!(all.ok);
        assert_eq!(all.groups.len(), 2);

        let orders_only = client
            .query_group_status_async("node-1", Some("orders"), 1)
            .await
            .expect("query orders/1");
        assert!(orders_only.ok);
        assert_eq!(orders_only.groups.len(), 1);
        assert_eq!(orders_only.groups[0].collection, "orders");
        assert_eq!(orders_only.groups[0].range_id, 1);

        let vote_msg = RangeRaftMessage::RequestVote {
            group: RangeGroupId::new("orders", 1),
            term: 1,
            candidate_id: "node-2".to_owned(),
            last_log_index: 0,
            last_log_term: 0,
            pre_vote: false,
        };
        let batch_reply = client
            .send_batch_async("node-1", vec![vote_msg])
            .await
            .expect("send valid batch");
        assert!(batch_reply.ok);
        assert_eq!(batch_reply.processed, 1);
        assert_eq!(engine.metrics_snapshot().messages_received_total, 1);
        assert_eq!(client.cached_channel_count(), 1);

        // Follower rejects TransferRangeLeadership with ok=false and descriptive error.
        let transfer_reply = client
            .transfer_leadership_async("node-1", "orders", 1, "node-2")
            .await
            .expect("transfer RPC returns domain reply");
        assert!(!transfer_reply.ok);
        assert!(transfer_reply.error.contains("not Leader"));

        // Elect node-1 via RPC vote grant, then verify TransferRangeLeadership succeeds.
        let orders_gid = RangeGroupId::new("orders", 1);
        let election_term = engine
            .start_election_now(&orders_gid)
            .expect("start election");
        let grant_msg = RangeRaftMessage::RequestVoteResponse {
            group: orders_gid,
            term: election_term,
            voter_id: "node-2".to_owned(),
            vote_granted: true,
            pre_vote: false,
        };
        let grant_reply = client
            .send_batch_async("node-1", vec![grant_msg])
            .await
            .expect("deliver vote grant");
        assert!(grant_reply.ok);
        let ok_transfer = client
            .transfer_leadership_async("node-1", "orders", 1, "node-2")
            .await
            .expect("leader transfer RPC succeeds");
        assert!(ok_transfer.ok);
        assert_eq!(ok_transfer.term, election_term);

        // Raw client verifies batch cap and malformed JSON rejection.
        let channel = Endpoint::from_shared(endpoint)
            .expect("valid endpoint")
            .connect()
            .await
            .expect("connect raw client");
        let mut raw_client = RedDbMultiRaftClient::new(channel);
        let oversized = RangeRaftBatchRequest {
            from_node_id: "node-2".to_owned(),
            messages_json: vec![b"{}".to_vec(); MAX_RAFT_BATCH_MESSAGES + 1],
        };
        let cap_err = raw_client
            .send_range_raft_batch(decorate_req(oversized, secret, Some("node-2")))
            .await
            .expect_err("oversized batch must be rejected");
        assert_eq!(cap_err.code(), Code::InvalidArgument);

        let malformed = RangeRaftBatchRequest {
            from_node_id: "node-2".to_owned(),
            messages_json: vec![b"not-json".to_vec()],
        };
        let json_err = raw_client
            .send_range_raft_batch(decorate_req(malformed, secret, Some("node-2")))
            .await
            .expect_err("malformed JSON must be rejected");
        assert_eq!(json_err.code(), Code::InvalidArgument);

        server_task.abort();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn grpc_multi_raft_service_binds_mtls_peer_cert_identity_fail_closed() {
        let secret = "multi-raft-mtls-secret";
        let pki = MultiRaftTestPki::generate();
        let (endpoint, _supervisor, _engine, server_task) =
            spawn_multi_raft_server(secret, Some(&pki)).await;

        let (cert_pem, key_pem, _) = pki.issue_client(Some("node-2"), &[], &[]);
        let tls = ClientTlsConfig::new()
            .ca_certificate(Certificate::from_pem(&pki.ca_pem))
            .domain_name("localhost")
            .identity(Identity::from_pem(&cert_pem, &key_pem));
        let channel = Endpoint::from_shared(endpoint)
            .expect("valid https endpoint")
            .tls_config(tls)
            .expect("valid client tls")
            .connect()
            .await
            .expect("connect mTLS multi_raft server");
        let mut client = RedDbMultiRaftClient::new(channel);

        let ok_reply = client
            .query_range_group_status(decorate_req(
                QueryRangeGroupStatusRequest {
                    collection: String::new(),
                    range_id: 0,
                },
                secret,
                Some("node-2"),
            ))
            .await
            .expect("matching CN peer cert must succeed")
            .into_inner();
        assert!(ok_reply.ok);
        assert_eq!(ok_reply.groups.len(), 2);

        let spoofed_err = client
            .query_range_group_status(decorate_req(
                QueryRangeGroupStatusRequest {
                    collection: String::new(),
                    range_id: 0,
                },
                secret,
                Some("node-3"),
            ))
            .await
            .expect_err("spoofed x-reddb-node-id under mTLS must be rejected");
        assert_eq!(spoofed_err.code(), Code::PermissionDenied);

        let missing_err = client
            .query_range_group_status(decorate_req(
                QueryRangeGroupStatusRequest {
                    collection: String::new(),
                    range_id: 0,
                },
                secret,
                None,
            ))
            .await
            .expect_err("missing x-reddb-node-id under mTLS must be rejected");
        assert_eq!(missing_err.code(), Code::PermissionDenied);

        server_task.abort();
    }
}
