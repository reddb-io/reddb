use std::io;
use std::sync::Arc;

use tokio::io::AsyncReadExt;
use tokio::net::{TcpListener, TcpStream};

use crate::auth::store::AuthStore;
use crate::runtime::node_load_telemetry::ConnectionTransport;
use crate::runtime::RedDBRuntime;

use super::session::{handle_session_stream, RedWireStream};
use super::validate_startup_magic;

#[derive(Clone)]
pub struct RedWireConfig {
    pub bind_addr: String,
    pub auth_store: Option<Arc<AuthStore>>,
    pub oauth: Option<Arc<crate::auth::oauth::OAuthValidator>>,
}

impl std::fmt::Debug for RedWireConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RedWireConfig")
            .field("bind_addr", &self.bind_addr)
            .field("auth_store_present", &self.auth_store.is_some())
            .field("oauth_present", &self.oauth.is_some())
            .finish()
    }
}

pub async fn start_redwire_listener(
    config: RedWireConfig,
    runtime: Arc<RedDBRuntime>,
) -> Result<(), Box<dyn std::error::Error>> {
    let auth_store = resolve_listener_auth(config.auth_store, runtime.auth_store())?;
    let listener = TcpListener::bind(&config.bind_addr).await?;
    tracing::info!(transport = "redwire", bind = %config.bind_addr, "listener online");
    serve_redwire_tcp(listener, runtime, auth_store, config.oauth).await
}

fn resolve_listener_auth(
    configured: Option<Arc<AuthStore>>,
    runtime: Option<Arc<AuthStore>>,
) -> io::Result<Option<Arc<AuthStore>>> {
    if let Some(active) = runtime.as_ref().filter(|store| store.is_enabled()) {
        if configured
            .as_ref()
            .is_some_and(|store| !Arc::ptr_eq(store, active))
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "RedWire authentication authority conflicts with the runtime",
            ));
        }
        return Ok(Some(Arc::clone(active)));
    }
    Ok(configured.or(runtime))
}

pub async fn start_redwire_listener_on(
    listener: TcpListener,
    runtime: Arc<RedDBRuntime>,
) -> Result<(), Box<dyn std::error::Error>> {
    let auth_store = runtime.auth_store();
    serve_redwire_tcp(listener, runtime, auth_store, None).await
}

async fn serve_redwire_tcp(
    listener: TcpListener,
    runtime: Arc<RedDBRuntime>,
    auth_store: Option<Arc<AuthStore>>,
    oauth: Option<Arc<crate::auth::oauth::OAuthValidator>>,
) -> Result<(), Box<dyn std::error::Error>> {
    let admission = crate::wire::admission::ConnectionAdmission::new("redwire");
    let telemetry = runtime.node_load_telemetry();
    let transport = ConnectionTransport::RedWire;
    telemetry.listen_with_rejections(transport);
    loop {
        let (stream, peer) = listener.accept().await?;
        let _ = stream.set_nodelay(true);
        let connection = telemetry.accept(transport);
        let Some(_permit) = admission.try_admit() else {
            telemetry.reject(transport);
            continue;
        };
        let rt = runtime.clone();
        let auth = auth_store.clone();
        let oauth = oauth.clone();
        let peer_str = peer.to_string();
        tokio::spawn(async move {
            let _connection = connection;
            let _permit = _permit;
            let session = handle_standalone(stream, rt, auth, oauth);
            let peer_ip = Some(peer.ip());
            if let Err(err) = crate::wire::admission::with_connection_peer(peer_ip, session).await {
                tracing::warn!(
                    transport = "redwire",
                    peer = %peer_str,
                    err = %err,
                    "session ended with error"
                );
            }
        });
    }
}

#[cfg(unix)]
pub async fn start_redwire_unix_listener(
    socket_path: &str,
    runtime: Arc<RedDBRuntime>,
) -> Result<(), Box<dyn std::error::Error>> {
    use tokio::net::UnixListener;
    let path: &str = socket_path.strip_prefix("unix://").unwrap_or(socket_path);
    let _ = std::fs::remove_file(path);
    let listener = UnixListener::bind(path)?;
    tracing::info!(transport = "redwire-unix", bind = %path, "listener online");
    let admission = crate::wire::admission::ConnectionAdmission::new("redwire-unix");
    let telemetry = runtime.node_load_telemetry();
    let transport = ConnectionTransport::RedWireUnix;
    telemetry.listen_with_rejections(transport);
    loop {
        let (stream, _addr) = listener.accept().await?;
        let connection = telemetry.accept(transport);
        let Some(_permit) = admission.try_admit() else {
            telemetry.reject(transport);
            continue;
        };
        let rt = runtime.clone();
        tokio::spawn(async move {
            let _connection = connection;
            let _permit = _permit;
            if let Err(err) = handle_standalone_unix(stream, rt).await {
                tracing::warn!(transport = "redwire-unix", err = %err, "connection failed");
            }
        });
    }
}

pub async fn start_redwire_tls_listener(
    bind_addr: &str,
    runtime: Arc<RedDBRuntime>,
    tls_config: &crate::wire::tls::WireTlsConfig,
) -> Result<(), Box<dyn std::error::Error>> {
    let acceptor = crate::wire::tls::build_tls_acceptor(tls_config)?;
    let listener = TcpListener::bind(bind_addr).await?;
    tracing::info!(transport = "redwire+tls", bind = %bind_addr, "listener online");
    serve_redwire_tls(listener, acceptor, runtime).await
}

pub async fn start_redwire_tls_listener_on(
    listener: TcpListener,
    runtime: Arc<RedDBRuntime>,
    tls_config: &crate::wire::tls::WireTlsConfig,
) -> Result<(), Box<dyn std::error::Error>> {
    let acceptor = crate::wire::tls::build_tls_acceptor(tls_config)?;
    serve_redwire_tls(listener, acceptor, runtime).await
}

async fn serve_redwire_tls(
    listener: TcpListener,
    acceptor: tokio_rustls::TlsAcceptor,
    runtime: Arc<RedDBRuntime>,
) -> Result<(), Box<dyn std::error::Error>> {
    let admission = crate::wire::admission::ConnectionAdmission::new("redwire+tls");
    let telemetry = runtime.node_load_telemetry();
    let transport = ConnectionTransport::RedWireTls;
    telemetry.listen_with_rejections(transport);
    loop {
        let (tcp_stream, peer) = listener.accept().await?;
        let connection = telemetry.accept(transport);
        let Some(_permit) = admission.try_admit() else {
            telemetry.reject(transport);
            continue;
        };
        let acceptor = acceptor.clone();
        let telemetry = Arc::clone(telemetry);
        let rt = runtime.clone();
        let peer_str = peer.to_string();
        tokio::spawn(async move {
            let _connection = connection;
            let _permit = _permit;
            let accepted =
                crate::wire::admission::with_handshake_deadline(acceptor.accept(tcp_stream)).await;
            let accepted = match accepted {
                Ok(result) => result,
                Err(err) => {
                    telemetry.reject(transport);
                    tracing::warn!(
                        transport = "redwire+tls",
                        peer = %peer_str,
                        err = %err,
                        "TLS handshake timed out"
                    );
                    return;
                }
            };
            match accepted {
                Ok(tls_stream) => {
                    let session = handle_standalone_tls(tls_stream, rt);
                    let peer_ip = Some(peer.ip());
                    if let Err(err) =
                        crate::wire::admission::with_connection_peer(peer_ip, session).await
                    {
                        tracing::warn!(
                            transport = "redwire+tls",
                            peer = %peer_str,
                            err = %err,
                            "session ended with error"
                        );
                    }
                }
                Err(err) => {
                    telemetry.reject(transport);
                    tracing::warn!(
                        transport = "redwire+tls",
                        peer = %peer_str,
                        err = %err,
                        "TLS handshake failed"
                    );
                }
            }
        });
    }
}

pub async fn handle_router_connection(
    stream: TcpStream,
    runtime: Arc<RedDBRuntime>,
) -> io::Result<()> {
    let _connection = runtime
        .node_load_telemetry()
        .accept(ConnectionTransport::RedWire);
    let auth_store = runtime.auth_store();
    let peer = stream.peer_addr().ok().map(|addr| addr.ip());
    let session = handle_standalone(stream, runtime, auth_store, None);
    crate::wire::admission::with_connection_peer(peer, session).await
}

pub(crate) async fn handle_session_consume_magic<S>(
    stream: S,
    runtime: Arc<RedDBRuntime>,
    auth_store: Option<Arc<AuthStore>>,
    oauth: Option<Arc<crate::auth::oauth::OAuthValidator>>,
) -> io::Result<()>
where
    S: Into<RedWireStream>,
{
    handle_session_consume_magic_stream(stream.into(), runtime, auth_store, oauth).await
}

async fn handle_session_consume_magic_stream(
    mut stream: RedWireStream,
    runtime: Arc<RedDBRuntime>,
    auth_store: Option<Arc<AuthStore>>,
    oauth: Option<Arc<crate::auth::oauth::OAuthValidator>>,
) -> io::Result<()> {
    let mut magic = [0u8; 1];
    stream.read_exact(&mut magic).await?;
    validate_startup_magic(magic[0]).map_err(io::Error::other)?;
    handle_session_stream(stream, runtime, auth_store, oauth).await
}

async fn handle_standalone(
    stream: TcpStream,
    runtime: Arc<RedDBRuntime>,
    auth_store: Option<Arc<AuthStore>>,
    oauth: Option<Arc<crate::auth::oauth::OAuthValidator>>,
) -> io::Result<()> {
    handle_session_consume_magic(stream, runtime, auth_store, oauth).await
}

async fn handle_standalone_with_deadline(
    mut stream: RedWireStream,
    runtime: Arc<RedDBRuntime>,
) -> io::Result<()> {
    let mut magic = [0u8; 1];
    crate::wire::admission::with_handshake_deadline(stream.read_exact(&mut magic)).await??;
    validate_startup_magic(magic[0]).map_err(io::Error::other)?;
    let auth_store = runtime.auth_store();
    handle_session_stream(stream, runtime, auth_store, None).await
}

#[cfg(unix)]
async fn handle_standalone_unix(
    stream: tokio::net::UnixStream,
    runtime: Arc<RedDBRuntime>,
) -> io::Result<()> {
    handle_standalone_with_deadline(RedWireStream::Unix(stream), runtime).await
}

async fn handle_standalone_tls(
    stream: tokio_rustls::server::TlsStream<TcpStream>,
    runtime: Arc<RedDBRuntime>,
) -> io::Result<()> {
    handle_standalone_with_deadline(RedWireStream::Tls(Box::new(stream)), runtime).await
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn configured_listener_accepts_the_same_runtime_authority() {
        let config = crate::auth::AuthConfig {
            enabled: true,
            ..Default::default()
        };
        let store = Arc::new(AuthStore::new(config));
        let resolved = resolve_listener_auth(Some(Arc::clone(&store)), Some(Arc::clone(&store)))
            .expect("")
            .expect("");
        assert!(Arc::ptr_eq(&store, &resolved));
    }
}
