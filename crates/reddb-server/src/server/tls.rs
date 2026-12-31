use std::fmt;
use std::io::{self, BufReader, Write};
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use parking_lot::RwLock;
use rustls::crypto::CryptoProvider;
use rustls::pki_types::CertificateDer;
use rustls::server::{ClientHello, ResolvesServerCert, WebPkiClientVerifier};
use rustls::sign::CertifiedKey;
use rustls::{RootCertStore, ServerConfig, ServerConnection, StreamOwned};

#[derive(Debug, Clone)]
pub struct HttpTlsConfig {
    pub cert_path: PathBuf,
    pub key_path: PathBuf,
    pub client_ca_path: Option<PathBuf>,
}

const HTTP_TLS_PROFILE_ENV: &str = "REDDB_HTTP_TLS_PROFILE";
const PQ_BUILD_REQUIRED: &str = "REDDB_HTTP_TLS_PROFILE needs a build with the http-tls-pq feature";

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum HttpTlsProfile {
    Default,
    Hybrid,
    HybridRequired,
}

impl HttpTlsProfile {
    pub(crate) fn from_env() -> Result<Self, String> {
        match std::env::var(HTTP_TLS_PROFILE_ENV) {
            Ok(value) => Self::parse(&value),
            Err(std::env::VarError::NotPresent) => Ok(Self::Default),
            Err(std::env::VarError::NotUnicode(_)) => {
                Err(format!("{HTTP_TLS_PROFILE_ENV} must be valid UTF-8"))
            }
        }
    }
    fn parse(value: &str) -> Result<Self, String> {
        let profile = match value {
            "default" => Self::Default,
            "hybrid" => Self::Hybrid,
            "hybrid-required" => Self::HybridRequired,
            _ => {
                return Err(format!(
                    "{HTTP_TLS_PROFILE_ENV} must be default, hybrid, or hybrid-required"
                ));
            }
        };
        crate::bail_if!(
            profile != Self::Default && !cfg!(feature = "http-tls-pq"),
            PQ_BUILD_REQUIRED.to_string()
        );
        Ok(profile)
    }
}

pub struct ReloadableCertResolver {
    current: Arc<RwLock<Arc<CertifiedKey>>>,
    provider: Arc<CryptoProvider>,
    cert_path: PathBuf,
    key_path: PathBuf,
    generation: AtomicU64,
    reload_failures_total: AtomicU64,
}

impl fmt::Debug for ReloadableCertResolver {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ReloadableCertResolver")
            .field("cert_path", &self.cert_path)
            .field("key_path", &self.key_path)
            .field("generation", &self.generation())
            .field("reload_failures_total", &self.reload_failures_total())
            .finish_non_exhaustive()
    }
}

impl ReloadableCertResolver {
    pub fn from_files(
        cert_path: impl Into<PathBuf>,
        key_path: impl Into<PathBuf>,
    ) -> Result<Self, String> {
        let _ = rustls::crypto::ring::default_provider().install_default();
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        Self::from_files_with_provider(cert_path, key_path, provider)
    }

    pub fn from_files_with_provider(
        cert_path: impl Into<PathBuf>,
        key_path: impl Into<PathBuf>,
        provider: Arc<CryptoProvider>,
    ) -> Result<Self, String> {
        let cert_path = cert_path.into();
        let key_path = key_path.into();
        let (certified_key, _fingerprint) =
            load_certified_key_from_files(&cert_path, &key_path, &provider)?;
        Ok(Self::from_certified_key(
            certified_key,
            provider,
            cert_path,
            key_path,
        ))
    }

    fn from_certified_key(
        certified_key: Arc<CertifiedKey>,
        provider: Arc<CryptoProvider>,
        cert_path: PathBuf,
        key_path: PathBuf,
    ) -> Self {
        Self {
            current: Arc::new(RwLock::new(certified_key)),
            provider,
            cert_path,
            key_path,
            generation: AtomicU64::new(1),
            reload_failures_total: AtomicU64::new(0),
        }
    }

    pub fn reload(&self) -> Result<u64, String> {
        self.reload_from_files(&self.cert_path, &self.key_path)?;
        Ok(self.generation())
    }

    pub fn reload_from_files(&self, cert_path: &Path, key_path: &Path) -> Result<(), String> {
        match load_certified_key_from_files(cert_path, key_path, &self.provider) {
            Ok((certified_key, fingerprint)) => {
                {
                    let mut guard = self.current.write();
                    *guard = certified_key;
                }
                let generation = self.generation.fetch_add(1, Ordering::AcqRel) + 1;
                tracing::info!(
                    target: "reddb::http_tls",
                    cert = %cert_path.display(),
                    sha256 = %fingerprint,
                    generation,
                    "TLS server certificate reloaded"
                );
                Ok(())
            }
            Err(err) => {
                let failures = self.reload_failures_total.fetch_add(1, Ordering::Relaxed) + 1;
                tracing::error!(
                    target: "reddb::http_tls",
                    cert = %cert_path.display(),
                    reload_failures_total = failures,
                    error = %err,
                    "TLS server certificate reload failed; preserving active certificate"
                );
                Err(err)
            }
        }
    }

    pub fn current_cert_key(&self) -> Arc<CertifiedKey> {
        Arc::clone(&self.current.read())
    }

    pub fn generation(&self) -> u64 {
        self.generation.load(Ordering::Acquire)
    }

    pub fn reload_failures_total(&self) -> u64 {
        self.reload_failures_total.load(Ordering::Relaxed)
    }

    pub fn cert_path(&self) -> &Path {
        &self.cert_path
    }

    pub fn key_path(&self) -> &Path {
        &self.key_path
    }

    pub fn register_reload_hook(
        self: &Arc<Self>,
        name: impl Into<String>,
    ) -> crate::server::tls_reload::TlsReloadGuard {
        let resolver = Arc::clone(self);
        crate::server::tls_reload::register_tls_reload_hook(name, move || {
            resolver.reload().map(|_| ())
        })
    }
}

impl ResolvesServerCert for ReloadableCertResolver {
    fn resolve(&self, _client_hello: ClientHello<'_>) -> Option<Arc<CertifiedKey>> {
        Some(Arc::clone(&self.current.read()))
    }
}

fn load_certified_key_from_files(
    cert_path: &Path,
    key_path: &Path,
    provider: &CryptoProvider,
) -> Result<(Arc<CertifiedKey>, String), String> {
    let cert_pem = std::fs::read(cert_path)
        .map_err(|err| format!("read TLS cert {}: {err}", cert_path.display()))?;
    let key_pem = std::fs::read(key_path)
        .map_err(|err| format!("read TLS key {}: {err}", key_path.display()))?;
    let certs = rustls_pemfile::certs(&mut BufReader::new(&cert_pem[..]))
        .collect::<Result<Vec<_>, _>>()
        .map_err(|err| format!("decode cert PEM: {err}"))?;
    crate::bail_if!(
        certs.is_empty(),
        "TLS cert PEM contained no certificates".to_string()
    );
    let key = rustls_pemfile::private_key(&mut BufReader::new(&key_pem[..]))
        .map_err(|err| format!("decode key PEM: {err}"))?
        .ok_or_else(|| "TLS key PEM contained no private key".to_string())?;
    let fingerprint = sha256_fingerprint_hex(&certs[0]);
    let certified_key = CertifiedKey::from_der(certs, key, provider)
        .map_err(|err| format!("install TLS cert/key: {err}"))?;
    Ok((Arc::new(certified_key), fingerprint))
}

pub fn build_server_config(
    config: &HttpTlsConfig,
) -> Result<Arc<ServerConfig>, Box<dyn std::error::Error>> {
    build_server_config_with_profile(config, HttpTlsProfile::Default)
}

pub fn build_reloadable_server_config(
    config: &HttpTlsConfig,
) -> Result<(Arc<ServerConfig>, Arc<ReloadableCertResolver>), Box<dyn std::error::Error>> {
    build_reloadable_server_config_with_profile(config, HttpTlsProfile::Default)
}

pub(crate) fn build_server_config_with_profile(
    config: &HttpTlsConfig,
    profile: HttpTlsProfile,
) -> Result<Arc<ServerConfig>, Box<dyn std::error::Error>> {
    build_reloadable_server_config_with_profile(config, profile)
        .map(|(server_config, _)| server_config)
}

pub(crate) fn build_reloadable_server_config_with_profile(
    config: &HttpTlsConfig,
    profile: HttpTlsProfile,
) -> Result<(Arc<ServerConfig>, Arc<ReloadableCertResolver>), Box<dyn std::error::Error>> {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let builder = match profile {
        HttpTlsProfile::Default => ServerConfig::builder(),
        #[cfg(feature = "http-tls-pq")]
        HttpTlsProfile::Hybrid | HttpTlsProfile::HybridRequired => {
            use rustls::crypto::aws_lc_rs::kx_group::X25519MLKEM768;
            use rustls::version::TLS13;
            let mut provider = rustls::crypto::ring::default_provider();
            if profile == HttpTlsProfile::HybridRequired {
                provider.kx_groups.clear();
            }
            provider.kx_groups.insert(0, X25519MLKEM768);
            provider
                .cipher_suites
                .retain(|suite| suite.version() == &TLS13);
            ServerConfig::builder_with_provider(Arc::new(provider))
                .with_protocol_versions(&[&TLS13])?
        }
        #[cfg(not(feature = "http-tls-pq"))]
        HttpTlsProfile::Hybrid | HttpTlsProfile::HybridRequired => {
            return Err(PQ_BUILD_REQUIRED.into());
        }
    };
    let provider = Arc::clone(builder.crypto_provider());
    let (certified_key, fingerprint) =
        load_certified_key_from_files(&config.cert_path, &config.key_path, &provider)?;
    tracing::info!(
        target: "reddb::http_tls",
        cert = %config.cert_path.display(),
        sha256 = %fingerprint,
        profile = ?profile,
        "HTTP TLS certificate loaded"
    );
    let resolver = Arc::new(ReloadableCertResolver::from_certified_key(
        certified_key,
        provider,
        config.cert_path.clone(),
        config.key_path.clone(),
    ));
    let resolver_handle = Arc::clone(&resolver);
    let cert_resolver: Arc<dyn ResolvesServerCert> = resolver_handle;
    let mut server_config = if let Some(ca_path) = &config.client_ca_path {
        let ca_pem = std::fs::read(ca_path)
            .map_err(|err| format!("read mTLS client CA {}: {err}", ca_path.display()))?;
        let mut roots = RootCertStore::empty();
        let ca_certs: Vec<CertificateDer<'static>> =
            rustls_pemfile::certs(&mut BufReader::new(&ca_pem[..]))
                .collect::<Result<Vec<_>, _>>()
                .map_err(|err| format!("decode mTLS client CA PEM: {err}"))?;
        crate::bail_if!(
            ca_certs.is_empty(),
            "mTLS client CA PEM contained no certificates".into()
        );
        for cert in ca_certs {
            roots.add(cert)?;
        }
        let verifier = WebPkiClientVerifier::builder_with_provider(
            Arc::new(roots),
            builder.crypto_provider().clone(),
        )
        .build()
        .map_err(|err| format!("build mTLS client verifier: {err}"))?;
        tracing::info!(
            target: "reddb::http_tls",
            ca = %ca_path.display(),
            "HTTP mTLS enabled — clients must present a cert chaining to this CA"
        );
        builder
            .with_client_cert_verifier(verifier)
            .with_cert_resolver(cert_resolver)
    } else {
        builder
            .with_no_client_auth()
            .with_cert_resolver(cert_resolver)
    };
    server_config.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
    Ok((Arc::new(server_config), resolver))
}

pub fn auto_generate_dev_cert(dir: &Path) -> Result<HttpTlsConfig, Box<dyn std::error::Error>> {
    let dev_flag = std::env::var("RED_HTTP_TLS_DEV").unwrap_or_default();
    crate::bail_if!(!matches!(dev_flag.as_str(), "1" | "true" | "yes" | "on"), "refusing to auto-generate HTTP TLS cert: set RED_HTTP_TLS_DEV=1 to opt into self-signed dev certs"
                .into());
    let cert_path = dir.join("http-tls-cert.pem");
    let key_path = dir.join("http-tls-key.pem");
    if crate::wire::tls::ensure_dev_tls_cert_pair(&cert_path, &key_path, "RedDB HTTP", None)? {
        tracing::warn!(
            target: "reddb::http_tls",
            cert = %cert_path.display(),
            "HTTP TLS dev: generated SELF-SIGNED cert (NOT FOR PRODUCTION)"
        );
    } else {
        tracing::info!(
            target: "reddb::http_tls",
            cert = %cert_path.display(),
            "HTTP TLS dev: reusing existing self-signed cert"
        );
    }
    Ok(HttpTlsConfig {
        cert_path,
        key_path,
        client_ca_path: None,
    })
}

pub(crate) fn sha256_fingerprint_hex(cert: &CertificateDer<'_>) -> String {
    let digest = crate::crypto::sha256(cert.as_ref());
    let mut out = String::with_capacity(64 + 31);
    for (i, byte) in digest.iter().enumerate() {
        if i > 0 {
            out.push(':');
        }
        let _ = std::fmt::Write::write_fmt(&mut out, format_args!("{:02x}", byte));
    }
    out
}

pub fn accept_tls(
    config: Arc<ServerConfig>,
    tcp: TcpStream,
) -> io::Result<StreamOwned<ServerConnection, TcpStream>> {
    let conn = ServerConnection::new(config)
        .map_err(|err| io::Error::other(format!("rustls server: {err}")))?;
    let mut stream = StreamOwned::new(conn, tcp);
    let _ = stream.flush();
    Ok(stream)
}

#[cfg(test)]
mod tests {
    use super::*;
    fn env_lock() -> &'static std::sync::Mutex<()> {
        static LOCK: std::sync::OnceLock<std::sync::Mutex<()>> = std::sync::OnceLock::new();
        LOCK.get_or_init(|| std::sync::Mutex::new(()))
    }
    #[test]
    fn http_tls_profile_requires_a_known_value_and_a_capable_build() {
        assert_eq!(
            HttpTlsProfile::parse("default"),
            Ok(HttpTlsProfile::Default)
        );
        assert!(HttpTlsProfile::parse("").is_err());
        assert!(HttpTlsProfile::parse("hybird").is_err());
        let hybrid = HttpTlsProfile::parse("hybrid");
        let strict = HttpTlsProfile::parse("hybrid-required");
        if cfg!(feature = "http-tls-pq") {
            assert_eq!(hybrid, Ok(HttpTlsProfile::Hybrid));
            assert_eq!(strict, Ok(HttpTlsProfile::HybridRequired));
        } else {
            assert_eq!(hybrid, Err(PQ_BUILD_REQUIRED.to_string()));
            assert_eq!(strict, Err(PQ_BUILD_REQUIRED.to_string()));
        }
    }
    fn tls_fixture() -> (tempfile::TempDir, HttpTlsConfig, CertificateDer<'static>) {
        let directory = tempfile::tempdir().expect("");
        let rcgen::CertifiedKey { cert, signing_key } =
            rcgen::generate_simple_self_signed(vec!["localhost".into()]).expect("");
        let config = HttpTlsConfig {
            cert_path: directory.path().join("server.crt"),
            key_path: directory.path().join("server.key"),
            client_ca_path: None,
        };
        std::fs::write(&config.cert_path, cert.pem()).expect("");
        std::fs::write(&config.key_path, signing_key.serialize_pem()).expect("");
        (directory, config, cert.der().clone())
    }
    #[tokio::test]
    async fn wss_upgrade_keeps_the_redwire_session_and_https_connection_alive() {
        use crate::server::{HttpTransport, RedDBServer};
        use crate::RedDBRuntime;
        use futures_util::{SinkExt, StreamExt};
        use reddb_wire::redwire::{
            build_client_hello_frame, drain_next_frame, frame_to_bytes, MessageKind,
            MAX_KNOWN_MINOR_VERSION, REDWIRE_MAGIC, REDWIRE_WS_PATH, REDWIRE_WS_SUBPROTOCOL,
        };
        use tokio::net::{TcpListener, TcpStream};
        use tokio_tungstenite::tungstenite::{client::IntoClientRequest, Message};
        const ORIGIN: &str = "https://app.example.com";
        let (_directory, config, certificate) = tls_fixture();
        let acceptor = tokio_rustls::TlsAcceptor::from(build_server_config(&config).expect(""));
        let mut roots = RootCertStore::empty();
        roots.add(certificate).expect("");
        let client = rustls::ClientConfig::builder()
            .with_root_certificates(roots)
            .with_no_client_auth();
        let connector = tokio_rustls::TlsConnector::from(Arc::new(client));
        let runtime = RedDBRuntime::mem();
        let telemetry = Arc::clone(runtime.node_load_telemetry());
        let server = RedDBServer::new(runtime).with_websocket_allowed_origins(vec![ORIGIN.into()]);
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("");
        let addr = listener.local_addr().expect("");
        let edge = tokio::spawn(server.serve_edge_tls(listener, acceptor, HttpTransport::Https));
        tokio::time::timeout(std::time::Duration::from_secs(20), async {
            let tcp = TcpStream::connect(addr).await.expect("");
            let name = "localhost".try_into().expect("");
            let tls = connector.connect(name, tcp).await.expect("");
            let mut request = format!("wss://localhost:{}{REDWIRE_WS_PATH}", addr.port())
                .into_client_request()
                .expect("");
            let headers = request.headers_mut();
            headers.insert("Origin", ORIGIN.parse().expect(""));
            headers.insert(
                "Sec-WebSocket-Protocol",
                REDWIRE_WS_SUBPROTOCOL.parse().expect(""),
            );
            let (mut ws, response) = tokio_tungstenite::client_async(request, tls)
                .await
                .expect("");
            assert_eq!(
                response.headers()["Sec-WebSocket-Protocol"],
                REDWIRE_WS_SUBPROTOCOL
            );
            let hello = build_client_hello_frame(1, ["anonymous"], 0, Some("wss-test")).expect("");
            let mut bytes = vec![REDWIRE_MAGIC, MAX_KNOWN_MINOR_VERSION];
            bytes.extend(frame_to_bytes(&hello));
            ws.send(Message::Binary(bytes.into())).await.expect("");
            let mut received = Vec::new();
            let ack = loop {
                let message = ws.next().await.expect("").expect("");
                let Message::Binary(bytes) = message else {
                    panic!()
                };
                received.extend_from_slice(&bytes);
                if let Some(frame) = drain_next_frame(&mut received).expect("") {
                    break frame;
                }
            };
            assert_eq!(ack.kind, MessageKind::HelloAck);
            assert_eq!(ack.correlation_id, hello.correlation_id);
            let metrics = || {
                let mut text = String::new();
                telemetry.render_ingress_metrics(&mut text);
                text
            };
            assert!(metrics().contains(r#"reddb_connections_active{transport="https"} 1"#));
            ws.close(None).await.expect("");
            while !metrics().contains(r#"reddb_connections_active{transport="https"} 0"#) {
                tokio::task::yield_now().await;
            }
            assert!(metrics().contains(r#"reddb_connections_accepted_total{transport="https"} 1"#));
        })
        .await
        .expect("");
        edge.abort();
    }
    fn fixture_client(
        provider: rustls::crypto::CryptoProvider,
        version: &'static rustls::SupportedProtocolVersion,
        server_cert: CertificateDer<'static>,
        identity: Option<(&rcgen::Certificate, &rcgen::KeyPair)>,
    ) -> rustls::ClientConnection {
        let mut roots = RootCertStore::empty();
        roots.add(server_cert).expect("");
        let builder = rustls::ClientConfig::builder_with_provider(Arc::new(provider))
            .with_protocol_versions(&[version])
            .expect("")
            .with_root_certificates(roots);
        let mut client = match identity {
            Some((cert, key)) => builder
                .with_client_auth_cert(
                    vec![cert.der().clone()],
                    key.serialize_der().try_into().expect(""),
                )
                .expect(""),
            None => builder.with_no_client_auth(),
        };
        client.alpn_protocols = vec![b"h2".to_vec()];
        rustls::ClientConnection::new(
            Arc::new(client),
            rustls::pki_types::ServerName::try_from("localhost").expect(""),
        )
        .expect("")
    }
    fn transfer_tls(
        from: &mut rustls::Connection,
        to: &mut rustls::Connection,
    ) -> Result<(), rustls::Error> {
        let mut wire = Vec::new();
        from.write_tls(&mut wire).expect("");
        let mut records = wire.as_slice();
        while !records.is_empty() {
            assert!(to.read_tls(&mut records).expect("") > 0);
            to.process_new_packets()?;
        }
        Ok(())
    }
    fn handshake(
        server_config: Arc<ServerConfig>,
        client: rustls::ClientConnection,
    ) -> Result<(rustls::ProtocolVersion, rustls::NamedGroup), rustls::Error> {
        let mut server = rustls::Connection::Server(ServerConnection::new(server_config)?);
        let mut client = rustls::Connection::Client(client);
        for _ in 0..8 {
            transfer_tls(&mut client, &mut server)?;
            transfer_tls(&mut server, &mut client)?;
            if !client.is_handshaking() && !server.is_handshaking() {
                let version = server.protocol_version().expect("");
                let group = server.negotiated_key_exchange_group().expect("").name();
                assert_eq!(client.protocol_version(), Some(version));
                assert_eq!(
                    client
                        .negotiated_key_exchange_group()
                        .map(|group| group.name()),
                    Some(group)
                );
                assert_eq!(server.alpn_protocol(), Some(b"h2".as_slice()));
                return Ok((version, group));
            }
        }
        panic!();
    }
    #[test]
    fn http_tls_default_keeps_tls12_and_classical_tls13() {
        let (_directory, config, certificate) = tls_fixture();
        let server = build_server_config(&config).expect("");
        for version in [&rustls::version::TLS12, &rustls::version::TLS13] {
            let client = fixture_client(
                rustls::crypto::ring::default_provider(),
                version,
                certificate.clone(),
                None,
            );
            let (negotiated, group) = handshake(server.clone(), client).expect("");
            assert_eq!(negotiated, version.version);
            assert_eq!(group, rustls::NamedGroup::X25519);
        }
    }
    #[cfg(feature = "http-tls-pq")]
    #[test]
    fn http_tls_hybrid_profiles_negotiate_or_refuse_classical_clients() {
        use rustls::{crypto::aws_lc_rs::kx_group::X25519MLKEM768, NamedGroup, ProtocolVersion};
        let (_directory, config, certificate) = tls_fixture();
        for profile in [HttpTlsProfile::Hybrid, HttpTlsProfile::HybridRequired] {
            let server = build_server_config_with_profile(&config, profile).expect("");
            assert_eq!(server.max_early_data_size, 0);
            let mut hybrid = rustls::crypto::ring::default_provider();
            hybrid.kx_groups.insert(0, X25519MLKEM768);
            let client = fixture_client(hybrid, &rustls::version::TLS13, certificate.clone(), None);
            assert_eq!(
                handshake(server.clone(), client).expect(""),
                (ProtocolVersion::TLSv1_3, NamedGroup::X25519MLKEM768)
            );
            let client = fixture_client(
                rustls::crypto::ring::default_provider(),
                &rustls::version::TLS13,
                certificate.clone(),
                None,
            );
            let result = handshake(server.clone(), client);
            if profile == HttpTlsProfile::HybridRequired {
                assert_eq!(
                    result,
                    Err(rustls::Error::PeerIncompatible(
                        rustls::PeerIncompatible::NoKxGroupsInCommon
                    ))
                );
            } else {
                assert_eq!(
                    result.expect(""),
                    (ProtocolVersion::TLSv1_3, NamedGroup::X25519)
                );
            }
            let client = fixture_client(
                rustls::crypto::ring::default_provider(),
                &rustls::version::TLS12,
                certificate.clone(),
                None,
            );
            assert!(handshake(server, client).is_err());
        }
    }
    #[cfg(feature = "http-tls-pq")]
    #[test]
    fn http_tls_hybrid_required_preserves_mtls() {
        let (directory, mut config, certificate) = tls_fixture();
        let mut ca_params = rcgen::CertificateParams::new(Vec::new()).expect("");
        ca_params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
        let ca_key = rcgen::KeyPair::generate().expect("");
        let ca = ca_params.self_signed(&ca_key).expect("");
        let issuer = rcgen::Issuer::new(ca_params, ca_key);
        let mut client_params = rcgen::CertificateParams::new(Vec::new()).expect("");
        client_params
            .extended_key_usages
            .push(rcgen::ExtendedKeyUsagePurpose::ClientAuth);
        let client_key = rcgen::KeyPair::generate().expect("");
        let client_cert = client_params.signed_by(&client_key, &issuer).expect("");
        let ca_path = directory.path().join("clients-ca.crt");
        std::fs::write(&ca_path, ca.pem()).expect("");
        config.client_ca_path = Some(ca_path);
        let server =
            build_server_config_with_profile(&config, HttpTlsProfile::HybridRequired).expect("");
        let mut provider = rustls::crypto::ring::default_provider();
        provider.kx_groups = vec![rustls::crypto::aws_lc_rs::kx_group::X25519MLKEM768];
        let client = fixture_client(
            provider.clone(),
            &rustls::version::TLS13,
            certificate.clone(),
            Some((&client_cert, &client_key)),
        );
        assert_eq!(
            handshake(server.clone(), client).expect(""),
            (
                rustls::ProtocolVersion::TLSv1_3,
                rustls::NamedGroup::X25519MLKEM768
            )
        );
        let client = fixture_client(provider, &rustls::version::TLS13, certificate, None);
        assert_eq!(
            handshake(server, client),
            Err(rustls::Error::NoCertificatesPresented)
        );
    }
    #[test]
    fn fingerprint_format() {
        let cert = CertificateDer::from(vec![0u8; 8]);
        let fp = sha256_fingerprint_hex(&cert);
        assert_eq!(fp.len(), 64 + 31);
        assert!(fp.chars().all(|c| c == ':' || c.is_ascii_hexdigit()));
    }
    #[test]
    fn auto_generate_refuses_without_dev_flag() {
        let _g = env_lock().lock();
        let dir = std::env::temp_dir().join(format!(
            "reddb-http-tls-test-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        unsafe {
            std::env::remove_var("RED_HTTP_TLS_DEV");
        }
        let err = auto_generate_dev_cert(&dir).unwrap_err();
        assert!(err.to_string().contains("RED_HTTP_TLS_DEV"));
    }
    #[test]
    fn auto_generate_with_dev_flag_writes_cert() {
        let _g = env_lock().lock();
        let dir = std::env::temp_dir().join(format!(
            "reddb-http-tls-dev-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        unsafe {
            std::env::set_var("RED_HTTP_TLS_DEV", "1");
        }
        let cfg = auto_generate_dev_cert(&dir).expect("");
        assert!(cfg.cert_path.exists());
        assert!(cfg.key_path.exists());
        let server_config = build_server_config(&cfg).expect("");
        assert_eq!(
            server_config.alpn_protocols,
            vec![b"h2".to_vec(), b"http/1.1".to_vec()]
        );
        unsafe {
            std::env::remove_var("RED_HTTP_TLS_DEV");
        }
        let _ = std::fs::remove_dir_all(&dir);
    }
    #[test]
    fn reloadable_cert_resolver_rotates_on_disk_and_rolls_back_on_corrupted_pem() {
        let (directory, config, cert1_der) = tls_fixture();
        let (server_config, resolver) =
            build_reloadable_server_config(&config).expect("initial reloadable server config");
        assert_eq!(resolver.generation(), 1);
        assert_eq!(resolver.reload_failures_total(), 0);
        assert_eq!(resolver.cert_path(), config.cert_path.as_path());
        assert_eq!(resolver.key_path(), config.key_path.as_path());

        // Handshake succeeds against cert 1 before rotation.
        let client_cert1 = fixture_client(
            rustls::crypto::ring::default_provider(),
            &rustls::version::TLS13,
            cert1_der.clone(),
            None,
        );
        assert!(handshake(Arc::clone(&server_config), client_cert1).is_ok());

        // Write rotated cert 2 + key 2 to disk and reload live.
        let rcgen::CertifiedKey {
            cert: cert2,
            signing_key: key2,
        } = rcgen::generate_simple_self_signed(vec!["localhost".into()]).expect("cert2");
        let cert2_der = cert2.der().clone();
        std::fs::write(&config.cert_path, cert2.pem()).expect("write cert2");
        std::fs::write(&config.key_path, key2.serialize_pem()).expect("write key2");

        resolver
            .reload_from_files(&config.cert_path, &config.key_path)
            .expect("reload to cert2");
        assert_eq!(resolver.generation(), 2);
        assert_eq!(resolver.reload_failures_total(), 0);
        assert_eq!(
            resolver.current_cert_key().cert[0].as_ref(),
            cert2_der.as_ref()
        );

        // New connections now receive cert 2; clients trusting only cert 1 fail verification.
        let client_cert2 = fixture_client(
            rustls::crypto::ring::default_provider(),
            &rustls::version::TLS13,
            cert2_der.clone(),
            None,
        );
        assert!(handshake(Arc::clone(&server_config), client_cert2).is_ok());
        let stale_client = fixture_client(
            rustls::crypto::ring::default_provider(),
            &rustls::version::TLS13,
            cert1_der,
            None,
        );
        assert!(handshake(Arc::clone(&server_config), stale_client).is_err());

        // Corrupt PEM on disk: reload must fail atomically and preserve cert 2.
        std::fs::write(&config.cert_path, b"corrupted pem bytes").expect("corrupt cert");
        let err = resolver
            .reload_from_files(&config.cert_path, &config.key_path)
            .expect_err("corrupted cert must fail reload");
        assert!(err.contains("no certificates"), "{err}");
        assert_eq!(resolver.generation(), 2);
        assert_eq!(resolver.reload_failures_total(), 1);
        assert_eq!(
            resolver.current_cert_key().cert[0].as_ref(),
            cert2_der.as_ref()
        );

        // Missing file must also fail atomically and preserve cert 2.
        let missing = directory.path().join("does-not-exist.crt");
        assert!(resolver
            .reload_from_files(&missing, &config.key_path)
            .is_err());
        assert_eq!(resolver.generation(), 2);
        assert_eq!(resolver.reload_failures_total(), 2);

        // Handshake with cert 2 still succeeds after both failed reloads.
        let client_cert2_after = fixture_client(
            rustls::crypto::ring::default_provider(),
            &rustls::version::TLS13,
            cert2_der,
            None,
        );
        assert!(handshake(server_config, client_cert2_after).is_ok());
    }
    #[test]
    fn reloadable_cert_resolver_rejects_mismatched_key_pair_without_swapping() {
        let (_directory, config, cert1_der) = tls_fixture();
        let (_server_config, resolver) =
            build_reloadable_server_config(&config).expect("initial reloadable server config");

        let rcgen::CertifiedKey { cert: cert2, .. } =
            rcgen::generate_simple_self_signed(vec!["localhost".into()]).expect("cert2");
        // Write cert2 while leaving key1 in place -> SPKI mismatch.
        std::fs::write(&config.cert_path, cert2.pem()).expect("write mismatched cert2");

        let err = resolver
            .reload()
            .expect_err("mismatched cert and key must fail reload");
        assert!(err.contains("install TLS cert/key"), "{err}");
        assert_eq!(resolver.generation(), 1);
        assert_eq!(resolver.reload_failures_total(), 1);
        assert_eq!(
            resolver.current_cert_key().cert[0].as_ref(),
            cert1_der.as_ref()
        );
    }
}
