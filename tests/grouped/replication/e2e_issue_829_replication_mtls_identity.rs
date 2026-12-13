//! Issue #829 — replication mTLS peer identity and ack attribution.

use std::time::Duration;

use rcgen::{
    BasicConstraints, Certificate, CertificateParams, DnType, ExtendedKeyUsagePurpose, IsCa,
    Issuer, KeyPair, KeyUsagePurpose,
};
use reddb::auth::Role;
use reddb::grpc::proto::red_db_client::RedDbClient;
use reddb::grpc::proto::Empty;
use reddb::replication::ReplicationConfig;
use reddb::runtime::RedDBRuntime;
use reddb::{GrpcServerOptions, GrpcTlsOptions, RedDBGrpcServer, RedDBOptions};
use rustls::pki_types::CertificateDer;
use tonic::transport::{Certificate as TonicCertificate, ClientTlsConfig, Endpoint, Identity};
use tonic::Code;

use crate::repl_helpers::{ack_request, auth_store, install_policy, pull_request};
use crate::support::{pick_port, wait_for_port};

struct TestCa {
    cert: Certificate,
    issuer: Issuer<'static, KeyPair>,
}

struct TestCert {
    cert_pem: String,
    key_pem: String,
    der: Vec<u8>,
}

fn test_ca() -> TestCa {
    let mut params = CertificateParams::new(Vec::<String>::new()).expect("ca params");
    params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    params
        .distinguished_name
        .push(DnType::CommonName, "reddb-test-ca");
    params.key_usages.extend([
        KeyUsagePurpose::DigitalSignature,
        KeyUsagePurpose::KeyCertSign,
        KeyUsagePurpose::CrlSign,
    ]);
    let key_pair = KeyPair::generate().expect("ca key");
    let cert = params.self_signed(&key_pair).expect("self-sign");
    TestCa {
        cert,
        issuer: Issuer::new(params, key_pair),
    }
}

fn signed_cert(ca: &Issuer<'static, KeyPair>, common_name: &str, server: bool) -> TestCert {
    let sans = if server {
        vec!["localhost".to_string()]
    } else {
        Vec::new()
    };
    let mut params = CertificateParams::new(sans).expect("cert params");
    params
        .distinguished_name
        .push(DnType::CommonName, common_name);
    params.use_authority_key_identifier_extension = true;
    params.key_usages.push(KeyUsagePurpose::DigitalSignature);
    params.extended_key_usages.push(if server {
        ExtendedKeyUsagePurpose::ServerAuth
    } else {
        ExtendedKeyUsagePurpose::ClientAuth
    });
    let key_pair = KeyPair::generate().expect("key");
    let cert = params.signed_by(&key_pair, ca).expect("sign cert");
    TestCert {
        cert_pem: cert.pem(),
        key_pem: key_pair.serialize_pem(),
        der: cert.der().to_vec(),
    }
}

async fn connect_mtls_client(
    port: u16,
    ca_pem: &str,
    client: Option<&TestCert>,
) -> RedDbClient<tonic::transport::Channel> {
    let mut tls = ClientTlsConfig::new()
        .domain_name("localhost")
        .ca_certificate(TonicCertificate::from_pem(ca_pem.as_bytes()));
    if let Some(c) = client {
        tls = tls.identity(Identity::from_pem(
            c.cert_pem.as_bytes(),
            c.key_pem.as_bytes(),
        ));
    }
    let endpoint = Endpoint::from_shared(format!("https://localhost:{port}"))
        .expect("endpoint")
        .timeout(Duration::from_secs(5))
        .connect_timeout(Duration::from_secs(5))
        .tls_config(tls)
        .expect("tls config");
    RedDbClient::new(endpoint.connect().await.expect("mTLS connect"))
}

#[tokio::test]
async fn replication_mtls_subject_identity_binds_ack_attribution() {
    let ca = test_ca();
    let server_cert = signed_cert(&ca.issuer, "primary", true);
    let replica_cert = signed_cert(&ca.issuer, "replica_a", false);
    let peer_identity = reddb::cluster::NodeIdentity::from_peer_certificate_der(
        &CertificateDer::from(replica_cert.der.clone()),
    )
    .expect("client cert subject becomes node identity");
    let voter_identity =
        reddb::cluster::ClusterVoterIdentity::from_certificate_subject(peer_identity.as_str())
            .expect("witness voting uses the same node identity model");
    assert_eq!(voter_identity, peer_identity);
    assert_eq!(peer_identity.as_str(), "CN=replica_a");

    let runtime = RedDBRuntime::with_options(
        RedDBOptions::in_memory().with_replication(ReplicationConfig::primary()),
    )
    .expect("runtime");

    let store = auth_store(true);
    store
        .create_user(peer_identity.as_str(), "unused", Role::Read)
        .expect("user");
    install_policy(
        &store,
        peer_identity.as_str(),
        "p_replica_a_cert",
        &["cluster:replication:stream", "cluster:replication:ack"],
        "cluster:replication",
    );

    let port = pick_port();
    let server = RedDBGrpcServer::with_options(
        runtime.clone(),
        GrpcServerOptions {
            bind_addr: format!("127.0.0.1:{port}"),
            tls: Some(GrpcTlsOptions {
                cert_pem: server_cert.cert_pem.into_bytes(),
                key_pem: server_cert.key_pem.into_bytes(),
                client_ca_pem: Some(ca.cert.pem().into_bytes()),
            }),
        },
        store,
    );
    let server_handle = tokio::spawn(async move {
        let _ = server.serve().await;
    });
    wait_for_port(port, 5000).await;

    let mut no_cert_client = connect_mtls_client(port, &ca.cert.pem(), None).await;
    let no_cert = no_cert_client
        .health(tonic::Request::new(Empty {}))
        .await
        .expect_err("mTLS-required replication listener rejects clients without certs");
    assert_ne!(no_cert.code(), Code::Ok);

    let mut client = connect_mtls_client(port, &ca.cert.pem(), Some(&replica_cert)).await;
    client
        .pull_wal_records(pull_request(peer_identity.as_str(), 0, 10, None, None))
        .await
        .expect("cert-identified replica can stream WAL records");

    let forged = client
        .ack_replica_lsn(ack_request("CN=replica_b", 25, 25, None))
        .await
        .expect_err("client cert subject cannot ack as another replica");
    assert_eq!(forged.code(), Code::PermissionDenied);

    let ack = client
        .ack_replica_lsn(ack_request(peer_identity.as_str(), 25, 25, None))
        .await
        .expect("client cert subject can ack as itself")
        .into_inner();
    let body: serde_json::Value = serde_json::from_str(&ack.payload).expect("ack reply JSON");
    assert_eq!(body["replica_id"], peer_identity.as_str());

    let replica = runtime
        .primary_replica_snapshots()
        .into_iter()
        .find(|r| r.id == peer_identity.as_str())
        .expect("replica registered by cert identity");
    assert_eq!(replica.last_acked_lsn, 25);
    server_handle.abort();
}
