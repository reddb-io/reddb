use std::io::BufReader;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use reddb_server::wire::postgres::{start_pg_wire_listener_on, PgWireConfig};
use reddb_server::wire::tls::generate_self_signed_cert;
use reddb_server::wire::WireTlsConfig;
use reddb_server::{RedDBOptions, RedDBRuntime};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpStream;

const PG_SSL_REQUEST_CODE: u32 = 80_877_103;

struct TlsServer {
    addr: SocketAddr,
    cert_pem: String,
    _dir: tempfile::TempDir,
    _join: tokio::task::JoinHandle<()>,
}

async fn start_server(with_tls: bool) -> TlsServer {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    let dir = tempfile::tempdir().unwrap();
    let (cert_pem, key_pem) = generate_self_signed_cert("localhost").unwrap();
    let cert_path = dir.path().join("pg-tls-cert.pem");
    let key_path = dir.path().join("pg-tls-key.pem");
    std::fs::write(&cert_path, &cert_pem).unwrap();
    std::fs::write(&key_path, &key_pem).unwrap();

    let tls = with_tls.then(|| WireTlsConfig {
        cert_path,
        key_path,
    });

    let runtime = Arc::new(RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap());
    let cfg = PgWireConfig {
        bind_addr: addr.to_string(),
        tls,
        ..PgWireConfig::default()
    };
    let join = tokio::spawn(async move {
        start_pg_wire_listener_on(listener, cfg, runtime)
            .await
            .expect("PG wire server");
    });

    TlsServer {
        addr,
        cert_pem,
        _dir: dir,
        _join: join,
    }
}

fn client_connector(cert_pem: &str) -> tokio_rustls::TlsConnector {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let mut roots = rustls::RootCertStore::empty();
    for cert in rustls_pemfile::certs(&mut BufReader::new(cert_pem.as_bytes())) {
        roots.add(cert.unwrap()).unwrap();
    }
    let config = rustls::ClientConfig::builder()
        .with_root_certificates(roots)
        .with_no_client_auth();
    tokio_rustls::TlsConnector::from(Arc::new(config))
}

async fn send_ssl_request<S>(stream: &mut S) -> u8
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    stream.write_all(&8u32.to_be_bytes()).await.unwrap();
    stream
        .write_all(&PG_SSL_REQUEST_CODE.to_be_bytes())
        .await
        .unwrap();
    let mut verdict = [0u8; 1];
    stream.read_exact(&mut verdict).await.unwrap();
    verdict[0]
}

async fn write_startup<W: AsyncWrite + Unpin>(stream: &mut W) {
    let mut payload = Vec::new();
    payload.extend_from_slice(&((3u32) << 16).to_be_bytes());
    payload.extend_from_slice(b"user\0reddb\0");
    payload.push(0);
    let len = (payload.len() + 4) as u32;
    stream.write_all(&len.to_be_bytes()).await.unwrap();
    stream.write_all(&payload).await.unwrap();
}

async fn write_query<W: AsyncWrite + Unpin>(stream: &mut W, sql: &str) {
    let mut payload = Vec::new();
    payload.extend_from_slice(sql.as_bytes());
    payload.push(0);
    stream.write_all(&[b'Q']).await.unwrap();
    stream
        .write_all(&((payload.len() + 4) as u32).to_be_bytes())
        .await
        .unwrap();
    stream.write_all(&payload).await.unwrap();
}

async fn read_backend_frame<R: AsyncRead + Unpin>(stream: &mut R) -> (u8, Vec<u8>) {
    let mut tag = [0u8; 1];
    stream.read_exact(&mut tag).await.unwrap();
    let mut len = [0u8; 4];
    stream.read_exact(&mut len).await.unwrap();
    let len = u32::from_be_bytes(len) as usize;
    let mut body = vec![0u8; len - 4];
    stream.read_exact(&mut body).await.unwrap();
    (tag[0], body)
}

async fn read_until_ready<R: AsyncRead + Unpin>(stream: &mut R) -> Vec<(u8, Vec<u8>)> {
    let mut frames = Vec::new();
    loop {
        let frame = read_backend_frame(stream).await;
        let done = frame.0 == b'Z';
        frames.push(frame);
        if done {
            return frames;
        }
    }
}

fn frame_tags(frames: &[(u8, Vec<u8>)]) -> Vec<char> {
    frames.iter().map(|(tag, _)| *tag as char).collect()
}

fn error_message(frames: &[(u8, Vec<u8>)]) -> Option<String> {
    let (_, body) = frames.iter().find(|(tag, _)| *tag == b'E')?;
    let mut pos = 0;
    while pos < body.len() {
        let field = body[pos];
        pos += 1;
        if field == 0 {
            break;
        }
        let end = body[pos..].iter().position(|&b| b == 0)? + pos;
        let value = std::str::from_utf8(&body[pos..end]).ok()?.to_string();
        pos = end + 1;
        if field == b'M' {
            return Some(value);
        }
    }
    None
}

fn command_tag(frames: &[(u8, Vec<u8>)]) -> Option<String> {
    let (_, body) = frames.iter().find(|(tag, _)| *tag == b'C')?;
    let nul = body.iter().position(|&b| b == 0).unwrap_or(body.len());
    Some(std::str::from_utf8(&body[..nul]).ok()?.to_string())
}

async fn assert_full_session<S>(stream: &mut S)
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    write_query(stream, "CREATE TABLE pg_tls_items (id INT)").await;
    let frames = read_until_ready(stream).await;
    assert!(
        error_message(&frames).is_none(),
        "CREATE failed: {:?}",
        error_message(&frames)
    );

    write_query(stream, "INSERT INTO pg_tls_items (id) VALUES (1), (2), (3)").await;
    let frames = read_until_ready(stream).await;
    assert!(
        error_message(&frames).is_none(),
        "INSERT failed: {:?}",
        error_message(&frames)
    );

    write_query(stream, "SELECT id FROM pg_tls_items").await;
    let frames = read_until_ready(stream).await;
    assert!(
        error_message(&frames).is_none(),
        "SELECT failed: {:?}",
        error_message(&frames)
    );
    let data_rows = frames.iter().filter(|(tag, _)| *tag == b'D').count();
    assert_eq!(
        data_rows,
        3,
        "SELECT should stream 3 rows over the transport, frames={:?}",
        frame_tags(&frames)
    );
    assert_eq!(command_tag(&frames).as_deref(), Some("SELECT 3"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sslmode_require_negotiates_tls_and_runs_full_session() {
    let server = start_server(true).await;
    let mut tcp = TcpStream::connect(server.addr).await.unwrap();

    let verdict = send_ssl_request(&mut tcp).await;
    assert_eq!(
        verdict, b'S',
        "TLS listener must accept SSLRequest with 'S'"
    );

    let connector = client_connector(&server.cert_pem);
    let server_name = rustls::pki_types::ServerName::try_from("localhost").unwrap();
    let mut tls = connector
        .connect(server_name, tcp)
        .await
        .expect("tls handshake");

    write_startup(&mut tls).await;
    let ready = read_until_ready(&mut tls).await;
    assert!(
        ready.iter().any(|(tag, _)| *tag == b'Z'),
        "startup should reach ReadyForQuery over TLS, frames={:?}",
        frame_tags(&ready)
    );

    assert_full_session(&mut tls).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn plaintext_still_works_on_loopback_when_tls_configured() {
    let server = start_server(true).await;
    let mut tcp = TcpStream::connect(server.addr).await.unwrap();

    write_startup(&mut tcp).await;
    let ready = read_until_ready(&mut tcp).await;
    assert!(
        ready.iter().any(|(tag, _)| *tag == b'Z'),
        "loopback plaintext startup should reach ReadyForQuery, frames={:?}",
        frame_tags(&ready)
    );

    assert_full_session(&mut tcp).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ssl_request_declined_when_no_tls_configured() {
    let server = start_server(false).await;
    let mut tcp = TcpStream::connect(server.addr).await.unwrap();

    let verdict = send_ssl_request(&mut tcp).await;
    assert_eq!(
        verdict, b'N',
        "listener without TLS must decline SSLRequest with 'N'"
    );

    write_startup(&mut tcp).await;
    let ready = read_until_ready(&mut tcp).await;
    assert!(
        ready.iter().any(|(tag, _)| *tag == b'Z'),
        "plaintext startup after 'N' should reach ReadyForQuery, frames={:?}",
        frame_tags(&ready)
    );
    assert_full_session(&mut tcp).await;
}
