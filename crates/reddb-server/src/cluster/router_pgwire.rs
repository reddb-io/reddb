use std::collections::{HashMap, HashSet};
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use ::serde_json::{self, Value as JsonValue};
use reddb_rql::ast::{QueryExpr, TxnControl};
use reddb_rql::{Lexer, Token};
use reddb_types::Value;
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncWrite, AsyncWriteExt, BufReader, BufWriter};
use tokio::net::{TcpListener, TcpStream};
use tokio_rustls::TlsAcceptor;

use crate::cluster::stateless_router::{
    Caller, RouterForwardResult, StatelessRouterError, StatelessRouterNode,
};
use crate::runtime::query_request::ParamValue;
use crate::wire::admission::{with_handshake_deadline, ConnectionAdmission};
use crate::wire::postgres::protocol::{
    read_frame, read_startup, write_frame, write_raw_byte, BackendMessage, BindMessage,
    CloseMessage, ColumnDescriptor, DescribeMessage, DescribeTarget, ExecuteMessage,
    FrontendMessage, ParseMessage, PgWireError, StartupParams, TransactionStatus, PG_PROTOCOL_V3_2,
};
use crate::wire::postgres::server::{
    classify_sqlstate, infer_pg_cast_param_type_oids, is_reddb_set, is_row_returning_query,
    parse_pg_bool_setting, password_from_message, pg_prepared_body, pg_query_body,
    pg_query_statements, pg_session_compat_command_tag, rewrite_pg_parameter_casts,
};
use crate::wire::postgres::types::{pg_param_to_param_value, PgOid};
use crate::wire::WireTlsConfig;

const ROUTER_PG_SERVER_VERSION: &str = "15.0 (RedDB 3.1)";
const ROUTER_CONN_ID_BIT: u64 = 1u64 << 62;
const ROUTER_CONN_SEQ_MASK: u64 = (1u64 << 46) - 1;
const LOCAL_PGWIRE_CONN_PREFIX: u64 = 0x5047;
const MAX_PREPARED_STATEMENTS: usize = 512;
const MAX_PORTALS: usize = 256;
const DISCONNECT_ROLLBACK_TIMEOUT: Duration = Duration::from_secs(2);
const FAILED_TRANSACTION_MSG: &str =
    "current transaction is aborted, commands ignored until end of transaction block";
const READ_ONLY_REJECT_MSG: &str =
    "read-only violation: session is in read-only mode; write statement rejected";

const _: () = assert!((ROUTER_CONN_ID_BIT >> 63) == 0);
const _: () = assert!((ROUTER_CONN_ID_BIT >> 62) == 1);
const _: () = assert!(ROUTER_CONN_SEQ_MASK < (1u64 << 46));

static NEXT_ROUTER_PG_CONN_SEQ: AtomicU64 = AtomicU64::new(1);
static NEXT_ROUTER_PG_BACKEND_PID: AtomicU32 = AtomicU32::new(1);

pub(crate) fn encode_router_remote_conn_id(router_node_id: &str, seq: u64) -> u64 {
    let digest = blake3::hash(router_node_id.as_bytes());
    let bytes = digest.as_bytes();
    let mut router_tag = u64::from(u16::from_be_bytes([bytes[0], bytes[1]]));
    // Avoid overlapping the local PGWire 0x5047_xxxx_xxxx_xxxx prefix (bit 62 is set in 0x5047).
    if ((ROUTER_CONN_ID_BIT | (router_tag << 46)) >> 48) == LOCAL_PGWIRE_CONN_PREFIX {
        router_tag ^= 0x0004;
    }
    let masked_seq = (seq & ROUTER_CONN_SEQ_MASK).max(1);
    let conn_id = ROUTER_CONN_ID_BIT | (router_tag << 46) | masked_seq;
    assert_eq!(
        conn_id >> 63,
        0,
        "invariant: router remote_conn_id never sets data-node bit 63"
    );
    assert_eq!(
        (conn_id >> 62) & 1,
        1,
        "invariant: router remote_conn_id sets bit 62"
    );
    assert_ne!(
        conn_id >> 48,
        LOCAL_PGWIRE_CONN_PREFIX,
        "invariant: router remote_conn_id never collides with local PGWire prefix 0x5047"
    );
    assert!(conn_id > 0, "invariant: remote_conn_id is non-zero");
    conn_id
}

fn allocate_router_remote_conn_id(router_node_id: &str) -> u64 {
    let seq = NEXT_ROUTER_PG_CONN_SEQ.fetch_add(1, Ordering::Relaxed);
    encode_router_remote_conn_id(router_node_id, seq)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PinnedTxnPeer {
    pub(crate) node_id: String,
    pub(crate) grpc_addr: String,
    pub(crate) remote_conn_id: u64,
    pub(crate) read_only: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum RouterTxnState {
    Idle,
    InTransaction(PinnedTxnPeer),
    Failed(PinnedTxnPeer),
}

impl RouterTxnState {
    pub(crate) fn status(&self) -> TransactionStatus {
        match self {
            Self::Idle => TransactionStatus::Idle,
            Self::InTransaction(_) => TransactionStatus::InTransaction,
            Self::Failed(_) => TransactionStatus::Failed,
        }
    }

    pub(crate) fn pinned(&self) -> Option<&PinnedTxnPeer> {
        match self {
            Self::Idle => None,
            Self::InTransaction(peer) | Self::Failed(peer) => Some(peer),
        }
    }

    pub(crate) fn enter_transaction(&mut self, peer: PinnedTxnPeer) {
        assert!(
            matches!(self, Self::Idle),
            "invariant: enter_transaction requires Idle state"
        );
        *self = Self::InTransaction(peer);
    }

    pub(crate) fn mark_failed(&mut self) {
        if let Self::InTransaction(peer) = std::mem::replace(self, Self::Idle) {
            *self = Self::Failed(peer);
        }
    }

    pub(crate) fn recover_to_active(&mut self) {
        if let Self::Failed(peer) = std::mem::replace(self, Self::Idle) {
            *self = Self::InTransaction(peer);
        }
    }

    pub(crate) fn finish_transaction(&mut self) -> Option<PinnedTxnPeer> {
        match std::mem::replace(self, Self::Idle) {
            Self::Idle => None,
            Self::InTransaction(peer) | Self::Failed(peer) => Some(peer),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TxnSqlKind {
    Begin { read_only: bool, read_write: bool },
    Commit,
    Rollback,
    Savepoint,
    ReleaseSavepoint,
    RollbackToSavepoint,
    Regular,
}

pub(crate) fn classify_txn_sql(sql: &str) -> TxnSqlKind {
    let body = pg_query_body(sql).unwrap_or(sql);
    let first = body
        .trim_start()
        .split(|c: char| !c.is_ascii_alphanumeric() && c != '_')
        .next()
        .unwrap_or("");
    if !(first.eq_ignore_ascii_case("BEGIN")
        || first.eq_ignore_ascii_case("START")
        || first.eq_ignore_ascii_case("COMMIT")
        || first.eq_ignore_ascii_case("END")
        || first.eq_ignore_ascii_case("ROLLBACK")
        || first.eq_ignore_ascii_case("ABORT")
        || first.eq_ignore_ascii_case("SAVEPOINT")
        || first.eq_ignore_ascii_case("RELEASE"))
    {
        return TxnSqlKind::Regular;
    }
    if let Ok(QueryExpr::TransactionControl(ctrl)) = reddb_rql::modes::parse_multi(sql) {
        return match ctrl {
            TxnControl::Begin(_) => TxnSqlKind::Begin {
                read_only: false,
                read_write: contains_read_write_clause(sql),
            },
            TxnControl::BeginReadOnly(_) => TxnSqlKind::Begin {
                read_only: true,
                read_write: false,
            },
            TxnControl::Commit => TxnSqlKind::Commit,
            TxnControl::Rollback => TxnSqlKind::Rollback,
            TxnControl::Savepoint(_) => TxnSqlKind::Savepoint,
            TxnControl::ReleaseSavepoint(_) => TxnSqlKind::ReleaseSavepoint,
            TxnControl::RollbackToSavepoint(_) => TxnSqlKind::RollbackToSavepoint,
        };
    }
    let words: Vec<String> = sql
        .trim()
        .trim_end_matches(';')
        .split_ascii_whitespace()
        .take(6)
        .map(|word| word.to_ascii_uppercase())
        .collect();
    match words.first().map(String::as_str) {
        Some("BEGIN") => TxnSqlKind::Begin {
            read_only: contains_read_only_clause(sql),
            read_write: contains_read_write_clause(sql),
        },
        Some("START") if words.get(1).map(String::as_str) == Some("TRANSACTION") => {
            TxnSqlKind::Begin {
                read_only: contains_read_only_clause(sql),
                read_write: contains_read_write_clause(sql),
            }
        }
        Some("COMMIT" | "END") => TxnSqlKind::Commit,
        Some("ROLLBACK" | "ABORT") => {
            if words.iter().skip(1).any(|w| w == "TO") {
                TxnSqlKind::RollbackToSavepoint
            } else {
                TxnSqlKind::Rollback
            }
        }
        Some("SAVEPOINT") => TxnSqlKind::Savepoint,
        Some("RELEASE") => TxnSqlKind::ReleaseSavepoint,
        _ => TxnSqlKind::Regular,
    }
}

fn contains_read_only_clause(sql: &str) -> bool {
    let words: Vec<String> = sql
        .split_ascii_whitespace()
        .map(|w| w.trim_matches(';').to_ascii_uppercase())
        .collect();
    words
        .windows(2)
        .any(|pair| pair[0] == "READ" && pair[1] == "ONLY")
}

fn contains_read_write_clause(sql: &str) -> bool {
    let words: Vec<String> = sql
        .split_ascii_whitespace()
        .map(|w| w.trim_matches(';').to_ascii_uppercase())
        .collect();
    words
        .windows(2)
        .any(|pair| pair[0] == "READ" && pair[1] == "WRITE")
}

enum RouterPgStream {
    Plain(TcpStream),
    Buffered(BufReader<TcpStream>),
    Tls(Box<tokio_rustls::server::TlsStream<BufReader<TcpStream>>>),
}

impl AsyncRead for RouterPgStream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        match &mut *self {
            Self::Plain(s) => Pin::new(s).poll_read(cx, buf),
            Self::Buffered(s) => Pin::new(s).poll_read(cx, buf),
            Self::Tls(s) => Pin::new(s.as_mut()).poll_read(cx, buf),
        }
    }
}

impl AsyncWrite for RouterPgStream {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<Result<usize, std::io::Error>> {
        match &mut *self {
            Self::Plain(s) => Pin::new(s).poll_write(cx, buf),
            Self::Buffered(s) => Pin::new(s).poll_write(cx, buf),
            Self::Tls(s) => Pin::new(s.as_mut()).poll_write(cx, buf),
        }
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        match &mut *self {
            Self::Plain(s) => Pin::new(s).poll_flush(cx),
            Self::Buffered(s) => Pin::new(s).poll_flush(cx),
            Self::Tls(s) => Pin::new(s.as_mut()).poll_flush(cx),
        }
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        match &mut *self {
            Self::Plain(s) => Pin::new(s).poll_shutdown(cx),
            Self::Buffered(s) => Pin::new(s).poll_shutdown(cx),
            Self::Tls(s) => Pin::new(s.as_mut()).poll_shutdown(cx),
        }
    }
}

type BufferedPgStream = BufWriter<BufReader<RouterPgStream>>;

struct PgwireConnectionGuard {
    router: Arc<StatelessRouterNode>,
}

impl PgwireConnectionGuard {
    fn new(router: Arc<StatelessRouterNode>) -> Self {
        router.record_pgwire_connection_open();
        Self { router }
    }
}

impl Drop for PgwireConnectionGuard {
    fn drop(&mut self) {
        self.router.record_pgwire_connection_close();
    }
}

#[derive(Debug, Clone)]
struct RouterPreparedStatement {
    sql: String,
    param_type_oids: Vec<u32>,
}

#[derive(Debug, Clone)]
struct RouterPortal {
    sql: String,
    params_json: Option<String>,
    result: Option<RouterForwardResult>,
    row_offset: usize,
    row_description_sent: bool,
    completed_tag: Option<String>,
}

pub async fn serve_pgwire(
    router: Arc<StatelessRouterNode>,
    listener: TcpListener,
    tls: Option<WireTlsConfig>,
) -> Result<(), String> {
    let local_addr = listener
        .local_addr()
        .map_err(|err| format!("stateless router PGWire local_addr: {err}"))?;
    let local_is_loopback = local_addr.ip().is_loopback();
    let tls_acceptor = match tls.as_ref() {
        Some(tls_cfg) => {
            let (mut server_cfg, _leaf) = crate::wire::tls::build_server_config(tls_cfg)
                .map_err(|err| format!("stateless router PGWire TLS config: {err}"))?;
            server_cfg.alpn_protocols.push(b"postgresql".to_vec());
            Some(TlsAcceptor::from(Arc::new(server_cfg)))
        }
        None => None,
    };
    let admission = ConnectionAdmission::new("router-pgwire");
    loop {
        let (socket, peer) = listener
            .accept()
            .await
            .map_err(|err| format!("stateless router PGWire accept: {err}"))?;
        let Some(permit) = admission.try_admit() else {
            continue;
        };
        if let Err(err) = socket.set_nodelay(true) {
            tracing::warn!(
                target: "reddb::cluster::router_pgwire",
                peer = %peer,
                error = %err,
                "failed to set TCP_NODELAY on router PGWire socket"
            );
            continue;
        }
        let router_clone = Arc::clone(&router);
        let acceptor = tls_acceptor.clone();
        tokio::spawn(async move {
            let _permit = permit;
            let _conn_guard = PgwireConnectionGuard::new(Arc::clone(&router_clone));
            match handle_pgwire_connection(router_clone, socket, peer, local_is_loopback, acceptor)
                .await
            {
                Ok(()) | Err(PgWireError::Eof) => {}
                Err(err) => {
                    tracing::debug!(
                        target: "reddb::cluster::router_pgwire",
                        peer = %peer,
                        error = %err,
                        "stateless router PGWire session closed with error"
                    );
                }
            }
        });
    }
}

async fn handle_pgwire_connection(
    router: Arc<StatelessRouterNode>,
    socket: TcpStream,
    peer: SocketAddr,
    local_is_loopback: bool,
    tls_acceptor: Option<TlsAcceptor>,
) -> Result<(), PgWireError> {
    let mut reader = BufReader::with_capacity(1, socket);
    if with_handshake_deadline(reader.fill_buf()).await??.first() == Some(&0x16) {
        let acceptor =
            tls_acceptor.ok_or_else(|| PgWireError::Protocol("TLS is disabled".into()))?;
        let tls_stream = with_handshake_deadline(acceptor.accept(reader)).await??;
        crate::bail_if!(
            tls_stream.get_ref().1.alpn_protocol() != Some(b"postgresql"),
            PgWireError::Protocol("direct TLS requires postgresql ALPN".into())
        );
        let mut stream = RouterPgStream::Tls(Box::new(tls_stream));
        if let Some(FrontendMessage::Startup(params)) =
            read_startup_handshake(&mut stream, false).await?
        {
            return run_router_pg_session(router, stream, peer, true, local_is_loopback, params)
                .await;
        }
        return Ok(());
    }
    let mut stream = RouterPgStream::Buffered(reader);
    match read_startup_handshake(&mut stream, tls_acceptor.is_some()).await? {
        Some(FrontendMessage::SslRequest) => {
            let acceptor = tls_acceptor
                .as_ref()
                .expect("invariant: SslRequest only accepted when TLS acceptor is present");
            write_raw_byte(&mut stream, b'S').await?;
            stream.flush().await?;
            let RouterPgStream::Buffered(buf_stream) = stream else {
                unreachable!("invariant: stream was RouterPgStream::Buffered");
            };
            let tls_stream = with_handshake_deadline(acceptor.accept(buf_stream)).await??;
            let mut tls_pg = RouterPgStream::Tls(Box::new(tls_stream));
            if let Some(FrontendMessage::Startup(params)) =
                read_startup_handshake(&mut tls_pg, false).await?
            {
                return run_router_pg_session(
                    router,
                    tls_pg,
                    peer,
                    true,
                    local_is_loopback,
                    params,
                )
                .await;
            }
            Ok(())
        }
        Some(FrontendMessage::Startup(params)) => {
            let plain = match stream {
                RouterPgStream::Buffered(buf_stream) if buf_stream.buffer().is_empty() => {
                    RouterPgStream::Plain(buf_stream.into_inner())
                }
                other => other,
            };
            run_router_pg_session(router, plain, peer, false, local_is_loopback, params).await
        }
        None => Ok(()),
        Some(other) => Err(PgWireError::Protocol(format!(
            "unexpected startup message: {other:?}"
        ))),
    }
}

async fn read_startup_handshake(
    stream: &mut RouterPgStream,
    allow_ssl: bool,
) -> Result<Option<FrontendMessage>, PgWireError> {
    loop {
        match with_handshake_deadline(read_startup(stream)).await?? {
            FrontendMessage::SslRequest if allow_ssl => {
                return Ok(Some(FrontendMessage::SslRequest));
            }
            FrontendMessage::SslRequest | FrontendMessage::GssEncRequest => {
                write_raw_byte(stream, b'N').await?;
                stream.flush().await?;
            }
            frame @ FrontendMessage::Startup(_) => return Ok(Some(frame)),
            FrontendMessage::CancelRequest { .. } => return Ok(None),
            FrontendMessage::UnsupportedVersion(version) => {
                send_fatal(
                    stream,
                    "0A000",
                    format!(
                        "unsupported frontend protocol {}.{}: server supports 3.0 to 3.2",
                        version >> 16,
                        version & 0xffff
                    ),
                )
                .await?;
                stream.flush().await?;
                return Ok(None);
            }
            other => {
                return Err(PgWireError::Protocol(format!(
                    "unexpected startup frame: {other:?}"
                )));
            }
        }
    }
}

async fn authenticate_router_pg_startup(
    router: &StatelessRouterNode,
    stream: &mut RouterPgStream,
    peer: SocketAddr,
    is_tls: bool,
    local_is_loopback: bool,
    params: &StartupParams,
) -> Result<Option<Caller>, PgWireError> {
    match router.authenticate(None).await {
        Ok(mut caller) => {
            caller.client_ip = Some(peer.ip());
            return Ok(Some(caller));
        }
        Err(StatelessRouterError::Unauthorized) => {}
        Err(err) => {
            send_fatal(stream, router_error_sqlstate(&err), err.to_string()).await?;
            stream.flush().await?;
            return Ok(None);
        }
    }
    if !is_tls && !local_is_loopback {
        send_fatal(
            stream,
            "28000",
            "cleartext password authentication requires TLS on non-loopback binds",
        )
        .await?;
        stream.flush().await?;
        return Ok(None);
    }
    write_frame(stream, &BackendMessage::AuthenticationCleartextPassword).await?;
    stream.flush().await?;
    let password = match with_handshake_deadline(read_frame(stream)).await?? {
        FrontendMessage::PasswordMessage(payload) => password_from_message(&payload),
        _ => None,
    };
    let Some(password) = password else {
        send_fatal(stream, "28P01", "password authentication failed").await?;
        stream.flush().await?;
        return Ok(None);
    };
    let username = params.get("user").unwrap_or("");
    let tenant = params.get("tenant");
    match router
        .authenticate_pg_password(username, &password, tenant)
        .await
    {
        Ok(mut caller) => {
            caller.client_ip = Some(peer.ip());
            Ok(Some(caller))
        }
        Err(StatelessRouterError::Unauthorized) => {
            send_fatal(stream, "28P01", "password authentication failed").await?;
            stream.flush().await?;
            Ok(None)
        }
        Err(err) => {
            send_fatal(stream, router_error_sqlstate(&err), err.to_string()).await?;
            stream.flush().await?;
            Ok(None)
        }
    }
}

async fn emit_startup_ready(
    stream: &mut RouterPgStream,
    params: &StartupParams,
    session_read_only: bool,
    pid: u32,
) -> Result<(), PgWireError> {
    write_frame(stream, &BackendMessage::AuthenticationOk).await?;
    for (name, value) in [
        ("server_version", ROUTER_PG_SERVER_VERSION),
        ("server_encoding", "UTF8"),
        ("client_encoding", "UTF8"),
        ("DateStyle", "ISO, MDY"),
        ("TimeZone", "UTC"),
        ("integer_datetimes", "on"),
        ("standard_conforming_strings", "on"),
        (
            "default_transaction_read_only",
            if session_read_only { "on" } else { "off" },
        ),
        (
            "application_name",
            params.get("application_name").unwrap_or(""),
        ),
    ] {
        write_frame(
            stream,
            &BackendMessage::ParameterStatus {
                name: name.to_string(),
                value: value.to_string(),
            },
        )
        .await?;
    }
    let key = blake3::hash(&pid.to_be_bytes()).as_bytes()[..4].to_vec();
    write_frame(stream, &BackendMessage::BackendKeyData { pid, key }).await?;
    write_frame(
        stream,
        &BackendMessage::ReadyForQuery(TransactionStatus::Idle),
    )
    .await?;
    stream.flush().await?;
    Ok(())
}

async fn run_router_pg_session(
    router: Arc<StatelessRouterNode>,
    mut stream: RouterPgStream,
    peer: SocketAddr,
    is_tls: bool,
    local_is_loopback: bool,
    params: StartupParams,
) -> Result<(), PgWireError> {
    let version = params.version.min(PG_PROTOCOL_V3_2);
    let options: Vec<String> = params
        .params
        .iter()
        .filter(|(key, _)| key.starts_with("_pq_."))
        .map(|(key, _)| key.clone())
        .collect();
    if version != params.version || !options.is_empty() {
        write_frame(
            &mut stream,
            &BackendMessage::NegotiateProtocolVersion { version, options },
        )
        .await?;
    }
    let Some(caller) = authenticate_router_pg_startup(
        &router,
        &mut stream,
        peer,
        is_tls,
        local_is_loopback,
        &params,
    )
    .await?
    else {
        return Ok(());
    };
    let initial_read_only = parse_pg_bool_setting(params.get("default_transaction_read_only"))
        || caller.role.is_some_and(|role| !role.can_write());
    let pid = NEXT_ROUTER_PG_BACKEND_PID.fetch_add(1, Ordering::Relaxed);
    emit_startup_ready(&mut stream, &params, initial_read_only, pid).await?;
    let mut buffered = BufWriter::new(BufReader::new(stream));
    let mut session = RouterPgSession {
        router,
        caller,
        txn: RouterTxnState::Idle,
        initial_read_only,
        session_read_only: initial_read_only,
        application_name: params.get("application_name").unwrap_or("").to_string(),
        database: params
            .get("database")
            .filter(|db| !db.trim().is_empty())
            .unwrap_or("reddb")
            .to_string(),
        stmts: HashMap::new(),
        portals: HashMap::new(),
        discard_until_sync: false,
    };
    let loop_result = session.run_command_loop(&mut buffered).await;
    session.cleanup_pinned_txn_on_disconnect().await;
    loop_result
}

struct RouterPgSession {
    router: Arc<StatelessRouterNode>,
    caller: Caller,
    txn: RouterTxnState,
    initial_read_only: bool,
    session_read_only: bool,
    application_name: String,
    database: String,
    stmts: HashMap<String, RouterPreparedStatement>,
    portals: HashMap<String, RouterPortal>,
    discard_until_sync: bool,
}

impl RouterPgSession {
    fn effective_read_only(&self) -> bool {
        self.session_read_only || self.txn.pinned().is_some_and(|p| p.read_only)
    }

    async fn run_command_loop(&mut self, stream: &mut BufferedPgStream) -> Result<(), PgWireError> {
        loop {
            stream.flush().await?;
            let frame = match read_frame(stream).await {
                Ok(frame) => frame,
                Err(PgWireError::Eof) => return Ok(()),
                Err(err) => return Err(err),
            };
            if self.discard_until_sync {
                match frame {
                    FrontendMessage::Sync => {
                        self.discard_until_sync = false;
                        self.clear_idle_portals();
                        write_frame(stream, &BackendMessage::ReadyForQuery(self.txn.status()))
                            .await?;
                        continue;
                    }
                    FrontendMessage::Terminate => return Ok(()),
                    FrontendMessage::Query(_) => {
                        self.discard_until_sync = false;
                    }
                    _ => continue,
                }
            }
            match frame {
                FrontendMessage::Query(sql) => {
                    self.stmts.remove("");
                    self.portals.remove("");
                    self.handle_simple_query(stream, &sql).await?;
                }
                FrontendMessage::Parse(msg) => {
                    self.discard_until_sync = !self.handle_parse(stream, msg).await?;
                }
                FrontendMessage::Bind(msg) => {
                    self.discard_until_sync = !self.handle_bind(stream, msg).await?;
                }
                FrontendMessage::Describe(msg) => {
                    self.discard_until_sync = !self.handle_describe(stream, msg).await?;
                }
                FrontendMessage::Execute(msg) => {
                    self.discard_until_sync = !self.handle_execute(stream, msg).await?;
                }
                FrontendMessage::Close(msg) => {
                    self.handle_close(stream, msg).await?;
                }
                FrontendMessage::Flush => {
                    stream.flush().await?;
                }
                FrontendMessage::Sync => {
                    self.discard_until_sync = false;
                    self.clear_idle_portals();
                    write_frame(stream, &BackendMessage::ReadyForQuery(self.txn.status())).await?;
                }
                FrontendMessage::Terminate => {
                    let _ = stream.flush().await;
                    return Ok(());
                }
                FrontendMessage::PasswordMessage(_) => {}
                other => {
                    let msg = match other {
                        FrontendMessage::Unknown { tag, .. } => {
                            format!("unsupported frame tag 0x{tag:02x}")
                        }
                        other => format!("unsupported frame {other:?}"),
                    };
                    self.emit_error(stream, "0A000", &msg).await?;
                    write_frame(stream, &BackendMessage::ReadyForQuery(self.txn.status())).await?;
                }
            }
        }
    }

    fn clear_idle_portals(&mut self) {
        if self.txn.status() == TransactionStatus::Idle {
            self.portals.clear();
        }
    }

    async fn cleanup_pinned_txn_on_disconnect(&mut self) {
        let Some(peer) = self.txn.finish_transaction() else {
            return;
        };
        if let Err(err) = tokio::time::timeout(
            DISCONNECT_ROLLBACK_TIMEOUT,
            self.router.forward_pinned_txn_sql(
                &peer.grpc_addr,
                peer.remote_conn_id,
                &self.caller,
                "ROLLBACK",
                None,
                "",
                peer.read_only,
            ),
        )
        .await
        {
            tracing::warn!(
                target: "reddb::cluster::router_pgwire",
                peer_node_id = %peer.node_id,
                remote_conn_id = peer.remote_conn_id,
                error = %err,
                "disconnect ROLLBACK timed out for sticky PGWire transaction"
            );
        }
    }

    async fn emit_error<S: AsyncWrite + Unpin>(
        &mut self,
        stream: &mut S,
        code: &str,
        message: &str,
    ) -> Result<(), PgWireError> {
        self.txn.mark_failed();
        write_frame(
            stream,
            &BackendMessage::ErrorResponse {
                severity: "ERROR".to_string(),
                code: code.to_string(),
                message: message.to_string(),
            },
        )
        .await
    }

    async fn handle_simple_query(
        &mut self,
        stream: &mut BufferedPgStream,
        sql: &str,
    ) -> Result<(), PgWireError> {
        let trimmed = sql.trim_end().trim_end_matches(';').trim_end();
        match pg_query_body(trimmed) {
            Ok("") => {
                write_frame(stream, &BackendMessage::EmptyQueryResponse).await?;
                write_frame(stream, &BackendMessage::ReadyForQuery(self.txn.status())).await?;
                return Ok(());
            }
            Err(message) => {
                self.emit_error(stream, "42601", message).await?;
                write_frame(stream, &BackendMessage::ReadyForQuery(self.txn.status())).await?;
                return Ok(());
            }
            Ok(_) => {}
        }
        let statements = pg_query_statements(trimmed);
        for statement in statements {
            let ok = self.execute_simple_statement(stream, statement).await?;
            if !ok {
                break;
            }
        }
        write_frame(stream, &BackendMessage::ReadyForQuery(self.txn.status())).await?;
        Ok(())
    }

    async fn execute_simple_statement(
        &mut self,
        stream: &mut BufferedPgStream,
        raw_sql: &str,
    ) -> Result<bool, PgWireError> {
        let sql = match pg_query_body(raw_sql) {
            Ok("") => {
                write_frame(stream, &BackendMessage::EmptyQueryResponse).await?;
                return Ok(true);
            }
            Ok(body) => body,
            Err(message) => {
                self.emit_error(stream, "42601", message).await?;
                return Ok(false);
            }
        };
        match self.execute_sql_statement(stream, sql, None).await? {
            StatementExecution::HandledLocally => Ok(true),
            StatementExecution::Result(result) => {
                emit_forward_result(stream, sql, &result).await?;
                Ok(true)
            }
            StatementExecution::Error { code, message } => {
                self.emit_error(stream, code, &message).await?;
                Ok(false)
            }
        }
    }

    async fn handle_parse(
        &mut self,
        stream: &mut BufferedPgStream,
        msg: ParseMessage,
    ) -> Result<bool, PgWireError> {
        let body = match pg_prepared_body(&msg.query) {
            Ok(body) => body,
            Err(message) => {
                self.emit_error(stream, "42601", message).await?;
                return Ok(false);
            }
        };
        if msg.statement.is_empty() {
            self.stmts.remove("");
        } else if self.stmts.contains_key(&msg.statement) {
            self.emit_error(
                stream,
                "42P05",
                &format!("prepared statement {:?} already exists", msg.statement),
            )
            .await?;
            return Ok(false);
        } else if self.stmts.len() >= MAX_PREPARED_STATEMENTS {
            self.emit_error(stream, "53200", "prepared statement limit exceeded")
                .await?;
            return Ok(false);
        }
        let (cast_oids, rewritten_sql) = if body.contains("::") {
            (
                infer_pg_cast_param_type_oids(body),
                rewrite_pg_parameter_casts(body),
            )
        } else {
            (Vec::new(), body.to_string())
        };
        let param_count = count_sql_params(&rewritten_sql);
        let mut param_type_oids = msg.param_type_oids;
        let unknown = PgOid::Unknown.as_u32();
        if param_type_oids.len() < param_count {
            param_type_oids.resize(param_count, unknown);
        }
        for (idx, oid) in cast_oids {
            if let Some(slot) = param_type_oids
                .get_mut(idx)
                .filter(|slot| **slot == 0 || **slot == unknown)
            {
                *slot = oid;
            }
        }
        self.stmts.insert(
            msg.statement,
            RouterPreparedStatement {
                sql: rewritten_sql,
                param_type_oids,
            },
        );
        write_frame(stream, &BackendMessage::ParseComplete).await?;
        Ok(true)
    }

    async fn handle_bind(
        &mut self,
        stream: &mut BufferedPgStream,
        msg: BindMessage,
    ) -> Result<bool, PgWireError> {
        if msg.portal.is_empty() {
            self.portals.remove("");
        } else if self.portals.contains_key(&msg.portal) {
            self.emit_error(
                stream,
                "42P03",
                &format!("cursor {:?} already exists", msg.portal),
            )
            .await?;
            return Ok(false);
        } else if self.portals.len() >= MAX_PORTALS {
            self.emit_error(stream, "53200", "open portal limit exceeded")
                .await?;
            return Ok(false);
        }
        let Some(stmt) = self.stmts.get(&msg.statement).cloned() else {
            let err = missing_prepared_statement(&msg.statement);
            self.emit_error(stream, "26000", &err).await?;
            return Ok(false);
        };
        if msg.result_format_codes.iter().any(|&code| code != 0) {
            self.emit_error(stream, "0A000", "router PGWire supports text result format")
                .await?;
            return Ok(false);
        }
        if msg.params.len() != stmt.param_type_oids.len() {
            self.emit_error(
                stream,
                "08P01",
                "Bind parameter count differs from prepared statement",
            )
            .await?;
            return Ok(false);
        }
        if !matches!(msg.param_format_codes.len(), 0 | 1)
            && msg.param_format_codes.len() != msg.params.len()
        {
            self.emit_error(
                stream,
                "08P01",
                "Bind format count must be 0, 1, or match parameter count",
            )
            .await?;
            return Ok(false);
        }
        let mut json_params = Vec::with_capacity(msg.params.len());
        for (idx, param) in msg.params.iter().enumerate() {
            let oid = stmt
                .param_type_oids
                .get(idx)
                .copied()
                .unwrap_or_else(|| PgOid::Unknown.as_u32());
            let format_code = match msg.param_format_codes.as_slice() {
                [] => 0,
                [single] => *single,
                many => many[idx],
            };
            match pg_param_to_param_value(oid, format_code, param.as_deref()) {
                Ok(val) => json_params.push(param_value_to_json(&val)),
                Err(err) => {
                    self.emit_error(stream, "22023", &err).await?;
                    return Ok(false);
                }
            }
        }
        let params_json = if json_params.is_empty() {
            None
        } else {
            match serde_json::to_string(&json_params) {
                Ok(encoded) => Some(encoded),
                Err(err) => {
                    self.emit_error(stream, "22023", &err.to_string()).await?;
                    return Ok(false);
                }
            }
        };
        self.portals.insert(
            msg.portal,
            RouterPortal {
                sql: stmt.sql,
                params_json,
                result: None,
                row_offset: 0,
                row_description_sent: false,
                completed_tag: None,
            },
        );
        write_frame(stream, &BackendMessage::BindComplete).await?;
        Ok(true)
    }

    async fn handle_describe(
        &mut self,
        stream: &mut BufferedPgStream,
        msg: DescribeMessage,
    ) -> Result<bool, PgWireError> {
        match msg.target {
            DescribeTarget::Statement => {
                let Some(stmt) = self.stmts.get(&msg.name).cloned() else {
                    let err = missing_prepared_statement(&msg.name);
                    self.emit_error(stream, "26000", &err).await?;
                    return Ok(false);
                };
                write_frame(
                    stream,
                    &BackendMessage::ParameterDescription(stmt.param_type_oids),
                )
                .await?;
                if let Some(local) = self.try_build_local_select_or_show(&stmt.sql) {
                    let desc = build_row_description(&local);
                    write_frame(stream, &BackendMessage::RowDescription(desc)).await?;
                } else {
                    write_frame(stream, &BackendMessage::NoData).await?;
                }
                Ok(true)
            }
            DescribeTarget::Portal => {
                let Some(portal_snapshot) = self.portals.get(&msg.name).cloned() else {
                    self.emit_error(
                        stream,
                        "34000",
                        &format!("portal {:?} does not exist", msg.name),
                    )
                    .await?;
                    return Ok(false);
                };
                if let Some(existing) = portal_snapshot.result.as_ref() {
                    emit_describe_for_result(stream, existing).await?;
                    if let Some(portal) = self.portals.get_mut(&msg.name) {
                        portal.row_description_sent = forward_result_returns_rows(existing);
                    }
                    return Ok(true);
                }
                if is_row_returning_query(&portal_snapshot.sql)
                    && matches!(classify_txn_sql(&portal_snapshot.sql), TxnSqlKind::Regular)
                {
                    match self
                        .execute_sql_statement(
                            stream,
                            &portal_snapshot.sql,
                            portal_snapshot.params_json.as_deref(),
                        )
                        .await?
                    {
                        StatementExecution::Result(result) => {
                            let has_rows = forward_result_returns_rows(&result);
                            emit_describe_for_result(stream, &result).await?;
                            if let Some(portal) = self.portals.get_mut(&msg.name) {
                                portal.result = Some(result);
                                portal.row_offset = 0;
                                portal.row_description_sent = has_rows;
                            }
                            Ok(true)
                        }
                        StatementExecution::HandledLocally => {
                            write_frame(stream, &BackendMessage::NoData).await?;
                            Ok(true)
                        }
                        StatementExecution::Error { code, message } => {
                            self.emit_error(stream, code, &message).await?;
                            Ok(false)
                        }
                    }
                } else {
                    write_frame(stream, &BackendMessage::NoData).await?;
                    Ok(true)
                }
            }
        }
    }

    async fn handle_execute(
        &mut self,
        stream: &mut BufferedPgStream,
        msg: ExecuteMessage,
    ) -> Result<bool, PgWireError> {
        let Some(portal_snapshot) = self.portals.get(&msg.portal).cloned() else {
            self.emit_error(
                stream,
                "34000",
                &format!("portal {:?} does not exist", msg.portal),
            )
            .await?;
            return Ok(false);
        };
        if (portal_snapshot.completed_tag.is_some() || portal_snapshot.result.is_some())
            && self.txn.status() == TransactionStatus::Failed
        {
            self.emit_error(stream, "25P02", FAILED_TRANSACTION_MSG)
                .await?;
            return Ok(false);
        }
        if let Some(tag) = portal_snapshot.completed_tag {
            write_frame(stream, &BackendMessage::CommandComplete(tag)).await?;
            return Ok(true);
        }
        if portal_snapshot.sql.is_empty() {
            write_frame(stream, &BackendMessage::EmptyQueryResponse).await?;
            return Ok(true);
        }
        let result = match portal_snapshot.result {
            Some(existing) => existing,
            None => match self
                .execute_sql_statement(
                    stream,
                    &portal_snapshot.sql,
                    portal_snapshot.params_json.as_deref(),
                )
                .await?
            {
                StatementExecution::HandledLocally => return Ok(true),
                StatementExecution::Result(res) => res,
                StatementExecution::Error { code, message } => {
                    self.emit_error(stream, code, &message).await?;
                    return Ok(false);
                }
            },
        };
        self.emit_portal_result(
            stream,
            &msg.portal,
            &portal_snapshot.sql,
            portal_snapshot.row_offset,
            portal_snapshot.row_description_sent,
            msg.max_rows,
            result,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn emit_portal_result(
        &mut self,
        stream: &mut BufferedPgStream,
        portal_name: &str,
        sql: &str,
        offset: usize,
        row_description_sent: bool,
        max_rows: u32,
        result: RouterForwardResult,
    ) -> Result<bool, PgWireError> {
        if !forward_result_returns_rows(&result) {
            let tag = format_command_complete_tag(
                &result.statement_type,
                result.affected,
                result.rows.len(),
                sql,
            );
            write_frame(stream, &BackendMessage::CommandComplete(tag)).await?;
            if let Some(portal) = self.portals.get_mut(portal_name) {
                portal.result = None;
                portal.row_offset = 0;
                portal.row_description_sent = false;
            }
            return Ok(true);
        }
        if !row_description_sent {
            let desc = build_row_description(&result);
            write_frame(stream, &BackendMessage::RowDescription(desc)).await?;
        }
        let columns = effective_columns(&result);
        let blob_cells = collect_blob_cells(&result);
        let total_rows = result.rows.len();
        let remaining = total_rows.saturating_sub(offset);
        let limit = if max_rows == 0 {
            remaining
        } else {
            remaining.min(usize::try_from(max_rows).unwrap_or(usize::MAX))
        };
        for row_idx in offset..offset.saturating_add(limit) {
            let fields = encode_data_row(&result.rows[row_idx], &columns, row_idx, &blob_cells);
            write_frame(stream, &BackendMessage::DataRow(fields)).await?;
        }
        let next_offset = offset.saturating_add(limit);
        if max_rows > 0 && next_offset < total_rows {
            write_frame(stream, &BackendMessage::PortalSuspended).await?;
            if let Some(portal) = self.portals.get_mut(portal_name) {
                portal.result = Some(result);
                portal.row_offset = next_offset;
                portal.row_description_sent = true;
            }
        } else {
            let tag =
                format_command_complete_tag(&result.statement_type, result.affected, limit, sql);
            write_frame(stream, &BackendMessage::CommandComplete(tag)).await?;
            let zero_tag = format_command_complete_tag(&result.statement_type, 0, 0, sql);
            if let Some(portal) = self.portals.get_mut(portal_name) {
                portal.result = None;
                portal.row_offset = 0;
                portal.row_description_sent = false;
                portal.completed_tag = Some(zero_tag);
            }
        }
        Ok(true)
    }

    async fn handle_close(
        &mut self,
        stream: &mut BufferedPgStream,
        msg: CloseMessage,
    ) -> Result<(), PgWireError> {
        match msg.target {
            DescribeTarget::Statement => {
                self.stmts.remove(&msg.name);
            }
            DescribeTarget::Portal => {
                self.portals.remove(&msg.name);
            }
        }
        write_frame(stream, &BackendMessage::CloseComplete).await
    }

    async fn execute_sql_statement(
        &mut self,
        stream: &mut BufferedPgStream,
        sql: &str,
        params_json: Option<&str>,
    ) -> Result<StatementExecution, PgWireError> {
        let kind = classify_txn_sql(sql);
        if let RouterTxnState::Failed(peer) = self.txn.clone() {
            return self.execute_in_failed_txn(&peer, kind, sql).await;
        }
        if matches!(kind, TxnSqlKind::Regular) {
            if let Some(handled) = self.try_handle_local_compat(stream, sql).await? {
                self.router.record_pgwire_query();
                return Ok(handled);
            }
        }
        self.router.record_pgwire_query();
        match self.txn.clone() {
            RouterTxnState::Idle => {
                self.execute_in_idle_state(stream, kind, sql, params_json)
                    .await
            }
            RouterTxnState::InTransaction(peer) => {
                self.execute_in_active_txn(stream, &peer, kind, sql, params_json)
                    .await
            }
            RouterTxnState::Failed(_) => {
                unreachable!("invariant: Failed state handled before match")
            }
        }
    }

    async fn execute_in_idle_state(
        &mut self,
        stream: &mut BufferedPgStream,
        kind: TxnSqlKind,
        sql: &str,
        params_json: Option<&str>,
    ) -> Result<StatementExecution, PgWireError> {
        match kind {
            TxnSqlKind::Begin {
                read_only,
                read_write,
            } => self.execute_begin(read_only, read_write, sql).await,
            TxnSqlKind::Commit => {
                emit_notice_and_tag(stream, "there is no transaction in progress", "COMMIT")
                    .await?;
                Ok(StatementExecution::HandledLocally)
            }
            TxnSqlKind::Rollback => {
                emit_notice_and_tag(stream, "there is no transaction in progress", "ROLLBACK")
                    .await?;
                Ok(StatementExecution::HandledLocally)
            }
            TxnSqlKind::Savepoint
            | TxnSqlKind::ReleaseSavepoint
            | TxnSqlKind::RollbackToSavepoint => Ok(StatementExecution::Error {
                code: "25P01",
                message: "SAVEPOINT can only be used in transaction blocks".to_string(),
            }),
            TxnSqlKind::Regular => {
                let params_bytes = params_json
                    .filter(|s| !s.is_empty())
                    .map(|s| s.as_bytes().to_vec())
                    .unwrap_or_default();
                match self
                    .router
                    .forward_sql_structured(
                        &self.caller,
                        sql,
                        params_bytes,
                        None,
                        self.session_read_only,
                    )
                    .await
                {
                    Ok(result) => Ok(StatementExecution::Result(result)),
                    Err(err) => Ok(StatementExecution::from_router_error(err)),
                }
            }
        }
    }

    async fn execute_in_active_txn(
        &mut self,
        stream: &mut BufferedPgStream,
        peer: &PinnedTxnPeer,
        kind: TxnSqlKind,
        sql: &str,
        params_json: Option<&str>,
    ) -> Result<StatementExecution, PgWireError> {
        match kind {
            TxnSqlKind::Begin { .. } => {
                emit_notice_and_tag(
                    stream,
                    "there is already a transaction in progress",
                    "BEGIN",
                )
                .await?;
                Ok(StatementExecution::HandledLocally)
            }
            TxnSqlKind::Commit => self.execute_commit(peer, sql).await,
            TxnSqlKind::Rollback => self.execute_rollback(peer, sql).await,
            TxnSqlKind::Savepoint
            | TxnSqlKind::ReleaseSavepoint
            | TxnSqlKind::RollbackToSavepoint
            | TxnSqlKind::Regular => {
                let read_only = self.effective_read_only();
                match self
                    .router
                    .forward_pinned_txn_sql(
                        &peer.grpc_addr,
                        peer.remote_conn_id,
                        &self.caller,
                        sql,
                        params_json,
                        "",
                        read_only,
                    )
                    .await
                {
                    Ok(result) => Ok(StatementExecution::Result(result)),
                    Err(err) => Ok(StatementExecution::from_router_error(err)),
                }
            }
        }
    }

    async fn execute_in_failed_txn(
        &mut self,
        peer: &PinnedTxnPeer,
        kind: TxnSqlKind,
        sql: &str,
    ) -> Result<StatementExecution, PgWireError> {
        match kind {
            TxnSqlKind::Rollback | TxnSqlKind::Commit => {
                self.router.record_pgwire_query();
                let _ = self
                    .router
                    .forward_pinned_txn_sql(
                        &peer.grpc_addr,
                        peer.remote_conn_id,
                        &self.caller,
                        "ROLLBACK",
                        None,
                        "",
                        peer.read_only,
                    )
                    .await;
                self.txn.finish_transaction();
                Ok(StatementExecution::Result(RouterForwardResult {
                    statement_type: "rollback".to_string(),
                    affected: 0,
                    columns: Vec::new(),
                    rows: Vec::new(),
                    unsigned: Vec::new(),
                    blobs: Vec::new(),
                    bookmark: None,
                }))
            }
            TxnSqlKind::RollbackToSavepoint => {
                self.router.record_pgwire_query();
                match self
                    .router
                    .forward_pinned_txn_sql(
                        &peer.grpc_addr,
                        peer.remote_conn_id,
                        &self.caller,
                        sql,
                        None,
                        "",
                        peer.read_only,
                    )
                    .await
                {
                    Ok(result) => {
                        self.txn.recover_to_active();
                        Ok(StatementExecution::Result(result))
                    }
                    Err(err) => Ok(StatementExecution::from_router_error(err)),
                }
            }
            _ => Ok(StatementExecution::Error {
                code: "25P02",
                message: FAILED_TRANSACTION_MSG.to_string(),
            }),
        }
    }

    async fn execute_begin(
        &mut self,
        read_only: bool,
        read_write: bool,
        sql: &str,
    ) -> Result<StatementExecution, PgWireError> {
        if self.session_read_only && read_write {
            return Ok(StatementExecution::Error {
                code: "25006",
                message: READ_ONLY_REJECT_MSG.to_string(),
            });
        }
        if !self.router.is_ready() {
            match self.router.refresh_topology().await {
                Ok(_) => {}
                Err(err) => {
                    return Ok(StatementExecution::from_router_error(
                        StatelessRouterError::Unavailable(err),
                    ));
                }
            }
        }
        let (node_id, grpc_addr) = match self.router.select_sticky_txn_peer() {
            Ok(peer) => peer,
            Err(err) => return Ok(StatementExecution::from_router_error(err)),
        };
        let remote_conn_id = allocate_router_remote_conn_id(&self.router.config().node_id);
        let effective_read_only = self.session_read_only || read_only;
        self.router.record_pgwire_txn_session();
        match self
            .router
            .forward_pinned_txn_sql(
                &grpc_addr,
                remote_conn_id,
                &self.caller,
                sql,
                None,
                "",
                effective_read_only,
            )
            .await
        {
            Ok(result) => {
                self.txn.enter_transaction(PinnedTxnPeer {
                    node_id,
                    grpc_addr,
                    remote_conn_id,
                    read_only: effective_read_only,
                });
                Ok(StatementExecution::Result(result))
            }
            Err(err) => Ok(StatementExecution::from_router_error(err)),
        }
    }

    async fn execute_commit(
        &mut self,
        peer: &PinnedTxnPeer,
        sql: &str,
    ) -> Result<StatementExecution, PgWireError> {
        let outcome = self
            .router
            .forward_pinned_txn_sql(
                &peer.grpc_addr,
                peer.remote_conn_id,
                &self.caller,
                sql,
                None,
                "",
                peer.read_only,
            )
            .await;
        self.txn.finish_transaction();
        match outcome {
            Ok(result) => Ok(StatementExecution::Result(result)),
            Err(err) => {
                let _ = tokio::time::timeout(
                    DISCONNECT_ROLLBACK_TIMEOUT,
                    self.router.forward_pinned_txn_sql(
                        &peer.grpc_addr,
                        peer.remote_conn_id,
                        &self.caller,
                        "ROLLBACK",
                        None,
                        "",
                        peer.read_only,
                    ),
                )
                .await;
                Ok(StatementExecution::from_router_error(err))
            }
        }
    }

    async fn execute_rollback(
        &mut self,
        peer: &PinnedTxnPeer,
        sql: &str,
    ) -> Result<StatementExecution, PgWireError> {
        let outcome = self
            .router
            .forward_pinned_txn_sql(
                &peer.grpc_addr,
                peer.remote_conn_id,
                &self.caller,
                sql,
                None,
                "",
                peer.read_only,
            )
            .await;
        self.txn.finish_transaction();
        match outcome {
            Ok(result) => Ok(StatementExecution::Result(result)),
            Err(err) => Ok(StatementExecution::from_router_error(err)),
        }
    }

    async fn try_handle_local_compat(
        &mut self,
        stream: &mut BufferedPgStream,
        sql: &str,
    ) -> Result<Option<StatementExecution>, PgWireError> {
        if let Some(result) = self.try_build_local_select_or_show(sql) {
            return Ok(Some(StatementExecution::Result(result)));
        }
        let trimmed = sql.trim().trim_end_matches(';').trim();
        let first = trimmed
            .split_ascii_whitespace()
            .next()
            .unwrap_or("")
            .to_ascii_uppercase();
        if first == "RESET" {
            return self.handle_local_reset(stream, trimmed).await.map(Some);
        }
        if first == "SET" && !is_reddb_set(trimmed) {
            return self.handle_local_set(stream, trimmed).await.map(Some);
        }
        if let Some(tag) = pg_session_compat_command_tag(trimmed) {
            write_frame(stream, &BackendMessage::CommandComplete(tag.to_string())).await?;
            return Ok(Some(StatementExecution::HandledLocally));
        }
        Ok(None)
    }

    fn try_build_local_select_or_show(&self, sql: &str) -> Option<RouterForwardResult> {
        let normalized = normalize_compat_sql(sql);
        match normalized.as_str() {
            "select version()" => Some(single_text_result(
                "select",
                "version",
                format!("PostgreSQL {ROUTER_PG_SERVER_VERSION}"),
            )),
            "select current_database()" => Some(single_text_result(
                "select",
                "current_database",
                self.database.clone(),
            )),
            "select current_schema()" => Some(single_text_result(
                "select",
                "current_schema",
                "red".to_string(),
            )),
            "show server_version" => Some(single_text_result(
                "show",
                "server_version",
                ROUTER_PG_SERVER_VERSION.to_string(),
            )),
            "show transaction_isolation" => Some(single_text_result(
                "show",
                "transaction_isolation",
                "repeatable read".to_string(),
            )),
            "show transaction_read_only" => Some(single_text_result(
                "show",
                "transaction_read_only",
                if self.effective_read_only() {
                    "on"
                } else {
                    "off"
                }
                .to_string(),
            )),
            "show default_transaction_read_only" => Some(single_text_result(
                "show",
                "default_transaction_read_only",
                if self.session_read_only { "on" } else { "off" }.to_string(),
            )),
            "show application_name" => Some(single_text_result(
                "show",
                "application_name",
                self.application_name.clone(),
            )),
            _ => None,
        }
    }

    async fn handle_local_set(
        &mut self,
        stream: &mut BufferedPgStream,
        sql: &str,
    ) -> Result<StatementExecution, PgWireError> {
        if let Ok(tokens) = Lexer::new(sql).tokenize() {
            let body = tokens.split_last().map_or(&[][..], |(_, rest)| rest);
            if let [_, rest @ ..] = body {
                let (local, setting_tokens) = match rest {
                    [first, tail @ ..] if token_word(&first.token, "LOCAL") => (true, tail),
                    [first, tail @ ..] if token_word(&first.token, "SESSION") => (false, tail),
                    _ => (false, rest),
                };
                match setting_tokens {
                    [name, sep, value] if matches!(sep.token, Token::Eq | Token::To) => {
                        if token_word(&name.token, "default_transaction_read_only") {
                            return self
                                .apply_read_only_setting(stream, local, Some(&value.token), "SET")
                                .await;
                        }
                        if token_word(&name.token, "application_name") {
                            return self
                                .apply_application_name(stream, local, Some(&value.token), "SET")
                                .await;
                        }
                    }
                    _ => {}
                }
            }
        }
        write_frame(stream, &BackendMessage::CommandComplete("SET".to_string())).await?;
        Ok(StatementExecution::HandledLocally)
    }

    async fn handle_local_reset(
        &mut self,
        stream: &mut BufferedPgStream,
        sql: &str,
    ) -> Result<StatementExecution, PgWireError> {
        let target = sql
            .split_ascii_whitespace()
            .nth(1)
            .unwrap_or("")
            .to_ascii_lowercase();
        if target == "default_transaction_read_only" {
            return self
                .apply_read_only_setting(stream, false, None, "RESET")
                .await;
        }
        if target == "application_name" {
            return self
                .apply_application_name(stream, false, None, "RESET")
                .await;
        }
        if target == "all" && self.txn.status() == TransactionStatus::Idle {
            self.session_read_only = self.initial_read_only;
            self.application_name.clear();
        }
        write_frame(
            stream,
            &BackendMessage::CommandComplete("RESET".to_string()),
        )
        .await?;
        Ok(StatementExecution::HandledLocally)
    }

    async fn apply_read_only_setting(
        &mut self,
        stream: &mut BufferedPgStream,
        local: bool,
        value: Option<&Token>,
        tag: &str,
    ) -> Result<StatementExecution, PgWireError> {
        let target = match value {
            None | Some(Token::Default) => self.initial_read_only,
            Some(Token::On | Token::True | Token::Integer(1)) => true,
            Some(Token::False | Token::Integer(0)) => false,
            Some(Token::String(s) | Token::Ident(s)) => {
                if s.eq_ignore_ascii_case("on")
                    || s.eq_ignore_ascii_case("true")
                    || s == "1"
                    || s.eq_ignore_ascii_case("yes")
                {
                    true
                } else if s.eq_ignore_ascii_case("off")
                    || s.eq_ignore_ascii_case("false")
                    || s == "0"
                    || s.eq_ignore_ascii_case("no")
                {
                    false
                } else {
                    return Ok(StatementExecution::Error {
                        code: "22023",
                        message: "invalid value for parameter \"default_transaction_read_only\""
                            .to_string(),
                    });
                }
            }
            _ => {
                return Ok(StatementExecution::Error {
                    code: "22023",
                    message: "invalid value for parameter \"default_transaction_read_only\""
                        .to_string(),
                });
            }
        };
        if !target && self.initial_read_only {
            return Ok(StatementExecution::Error {
                code: "25006",
                message: "read-only violation: cannot disable default_transaction_read_only on a read-only session".to_string(),
            });
        }
        if local || self.txn.status() != TransactionStatus::Idle {
            return Ok(StatementExecution::Error {
                code: "0A000",
                message: "transactional default_transaction_read_only changes are not supported"
                    .to_string(),
            });
        }
        self.session_read_only = target;
        write_frame(
            stream,
            &BackendMessage::ParameterStatus {
                name: "default_transaction_read_only".to_string(),
                value: if target { "on" } else { "off" }.to_string(),
            },
        )
        .await?;
        write_frame(stream, &BackendMessage::CommandComplete(tag.to_string())).await?;
        Ok(StatementExecution::HandledLocally)
    }

    async fn apply_application_name(
        &mut self,
        stream: &mut BufferedPgStream,
        local: bool,
        value: Option<&Token>,
        tag: &str,
    ) -> Result<StatementExecution, PgWireError> {
        let next = match value {
            None | Some(Token::Default) => String::new(),
            Some(Token::String(s) | Token::Ident(s)) => s.clone(),
            _ => {
                return Ok(StatementExecution::Error {
                    code: "42601",
                    message: "invalid application_name value".to_string(),
                });
            }
        };
        if local || self.txn.status() != TransactionStatus::Idle {
            return Ok(StatementExecution::Error {
                code: "0A000",
                message: "transactional application_name changes are not supported".to_string(),
            });
        }
        self.application_name = next.clone();
        write_frame(
            stream,
            &BackendMessage::ParameterStatus {
                name: "application_name".to_string(),
                value: next,
            },
        )
        .await?;
        write_frame(stream, &BackendMessage::CommandComplete(tag.to_string())).await?;
        Ok(StatementExecution::HandledLocally)
    }
}

enum StatementExecution {
    HandledLocally,
    Result(RouterForwardResult),
    Error { code: &'static str, message: String },
}

impl StatementExecution {
    fn from_router_error(err: StatelessRouterError) -> Self {
        let code = router_error_sqlstate(&err);
        let message = match err {
            StatelessRouterError::Upstream(msg) | StatelessRouterError::InvalidRequest(msg) => msg,
            other => other.to_string(),
        };
        Self::Error { code, message }
    }
}

pub(crate) fn router_error_sqlstate(err: &StatelessRouterError) -> &'static str {
    match err {
        StatelessRouterError::Unauthorized => "28P01",
        StatelessRouterError::ReadOnly(_) => "25006",
        StatelessRouterError::Moved(_) => "40001",
        StatelessRouterError::Unavailable(_) => "53300",
        StatelessRouterError::InvalidRequest(msg) | StatelessRouterError::Upstream(msg) => {
            classify_sqlstate(msg)
        }
    }
}

fn single_text_result(statement_type: &str, col_name: &str, value: String) -> RouterForwardResult {
    let mut row = serde_json::Map::new();
    row.insert(col_name.to_string(), JsonValue::String(value));
    RouterForwardResult {
        statement_type: statement_type.to_string(),
        affected: 0,
        columns: vec![col_name.to_string()],
        rows: vec![row],
        unsigned: Vec::new(),
        blobs: Vec::new(),
        bookmark: None,
    }
}

fn normalize_compat_sql(sql: &str) -> String {
    sql.trim()
        .trim_end_matches(';')
        .split_ascii_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .to_ascii_lowercase()
}

fn token_word(token: &Token, expected: &str) -> bool {
    match token {
        Token::Ident(word) | Token::QuotedIdent(word) => word.eq_ignore_ascii_case(expected),
        other => other.to_string().eq_ignore_ascii_case(expected),
    }
}

fn missing_prepared_statement(name: &str) -> String {
    if name.is_empty() {
        "unnamed prepared statement does not exist".to_string()
    } else {
        format!("prepared statement {name:?} does not exist")
    }
}

async fn emit_notice_and_tag<S: AsyncWrite + Unpin>(
    stream: &mut S,
    notice: &str,
    tag: &str,
) -> Result<(), PgWireError> {
    write_frame(
        stream,
        &BackendMessage::NoticeResponse {
            message: notice.to_string(),
        },
    )
    .await?;
    write_frame(stream, &BackendMessage::CommandComplete(tag.to_string())).await
}

async fn send_fatal<S: AsyncWrite + Unpin>(
    stream: &mut S,
    code: &str,
    message: impl Into<String>,
) -> Result<(), PgWireError> {
    write_frame(
        stream,
        &BackendMessage::ErrorResponse {
            severity: "FATAL".to_string(),
            code: code.to_string(),
            message: message.into(),
        },
    )
    .await
}

pub(crate) fn forward_result_returns_rows(result: &RouterForwardResult) -> bool {
    let st = result.statement_type.to_ascii_lowercase();
    matches!(st.as_str(), "select" | "show" | "explain" | "describe")
        || (!result.columns.is_empty()
            && matches!(st.as_str(), "insert" | "update" | "delete" | "merge"))
}

fn effective_columns(result: &RouterForwardResult) -> Vec<String> {
    if !result.columns.is_empty() {
        return result.columns.clone();
    }
    result
        .rows
        .first()
        .map(|row| row.keys().cloned().collect())
        .unwrap_or_default()
}

fn collect_blob_cells(result: &RouterForwardResult) -> HashSet<(usize, String)> {
    result.blobs.iter().cloned().collect()
}

pub(crate) fn build_row_description(result: &RouterForwardResult) -> Vec<ColumnDescriptor> {
    let columns = effective_columns(result);
    let blob_cols: HashSet<&str> = result.blobs.iter().map(|(_, col)| col.as_str()).collect();
    let unsigned_cols: HashSet<&str> = result
        .unsigned
        .iter()
        .map(|(_, col)| col.as_str())
        .collect();
    columns
        .into_iter()
        .map(|name| {
            let oid = infer_column_oid(&name, &result.rows, &blob_cols, &unsigned_cols);
            ColumnDescriptor {
                name,
                table_oid: 0,
                column_attr: 0,
                type_oid: oid.as_u32(),
                type_size: -1,
                type_mod: -1,
                format: 0,
            }
        })
        .collect()
}

fn infer_column_oid(
    col_name: &str,
    rows: &[serde_json::Map<String, JsonValue>],
    blob_cols: &HashSet<&str>,
    unsigned_cols: &HashSet<&str>,
) -> PgOid {
    if blob_cols.contains(col_name) {
        return PgOid::Bytea;
    }
    if unsigned_cols.contains(col_name) {
        return PgOid::Int8;
    }
    for row in rows {
        let Some(value) = row.get(col_name) else {
            continue;
        };
        match value {
            JsonValue::Null => continue,
            JsonValue::Bool(_) => return PgOid::Bool,
            JsonValue::Number(n) if n.is_i64() || n.is_u64() => return PgOid::Int8,
            JsonValue::Number(_) => return PgOid::Float8,
            JsonValue::String(_) => return PgOid::Text,
            JsonValue::Array(_) | JsonValue::Object(_) => return PgOid::Json,
        }
    }
    PgOid::Text
}

pub(crate) fn encode_data_row(
    row: &serde_json::Map<String, JsonValue>,
    columns: &[String],
    row_idx: usize,
    blob_cells: &HashSet<(usize, String)>,
) -> Vec<Option<Vec<u8>>> {
    let mut fields = Vec::with_capacity(columns.len());
    for col in columns {
        let cell = match row.get(col) {
            None | Some(JsonValue::Null) => None,
            Some(JsonValue::Bool(b)) => Some(if *b { b"t".to_vec() } else { b"f".to_vec() }),
            Some(JsonValue::Number(n)) => Some(n.to_string().into_bytes()),
            Some(JsonValue::String(s)) => {
                if blob_cells.contains(&(row_idx, col.clone())) {
                    if let Some(raw) =
                        reddb_types::encoding::base64::Base64::Standard.decode(s.as_str())
                    {
                        let mut encoded = Vec::with_capacity(2 + raw.len().saturating_mul(2));
                        encoded.extend_from_slice(b"\\x");
                        reddb_types::encoding::hex::append(&raw, &mut encoded);
                        Some(encoded)
                    } else {
                        Some(s.as_bytes().to_vec())
                    }
                } else {
                    Some(s.as_bytes().to_vec())
                }
            }
            Some(other @ (JsonValue::Array(_) | JsonValue::Object(_))) => {
                Some(other.to_string().into_bytes())
            }
        };
        fields.push(cell);
    }
    fields
}

pub(crate) fn format_command_complete_tag(
    statement_type: &str,
    affected: u64,
    row_count: usize,
    sql: &str,
) -> String {
    match statement_type.to_ascii_lowercase().as_str() {
        "select" => format!("SELECT {row_count}"),
        "show" => "SHOW".to_string(),
        "insert" => format!("INSERT 0 {affected}"),
        "update" => format!("UPDATE {affected}"),
        "delete" => format!("DELETE {affected}"),
        "merge" => format!("MERGE {affected}"),
        "begin" => "BEGIN".to_string(),
        "commit" => "COMMIT".to_string(),
        "rollback" | "rollback_to_savepoint" => "ROLLBACK".to_string(),
        "savepoint" => "SAVEPOINT".to_string(),
        "release_savepoint" => "RELEASE".to_string(),
        "create" => ddl_command_tag("CREATE", sql),
        "drop" => ddl_command_tag("DROP", sql),
        "alter" => ddl_command_tag("ALTER", sql),
        "set_local_tenant" | "set_config" | "set_secret" | "set_kv" => "SET".to_string(),
        other if !other.is_empty() => other.to_ascii_uppercase(),
        _ => "OK".to_string(),
    }
}

fn ddl_command_tag(verb: &str, sql: &str) -> String {
    let mut words = sql.split_ascii_whitespace();
    let _ = words.next();
    let Some(second) = words.next() else {
        return verb.to_string();
    };
    let upper = second.to_ascii_uppercase();
    match upper.as_str() {
        "TABLE" | "INDEX" | "VIEW" | "SCHEMA" | "COLLECTION" | "SEQUENCE" | "FUNCTION"
        | "TRIGGER" | "POLICY" => format!("{verb} {upper}"),
        "UNIQUE" | "MATERIALIZED" | "TEMP" | "TEMPORARY" => {
            if let Some(third) = words.next() {
                format!("{verb} {}", third.to_ascii_uppercase())
            } else {
                verb.to_string()
            }
        }
        _ => verb.to_string(),
    }
}

async fn emit_describe_for_result<S: AsyncWrite + Unpin>(
    stream: &mut S,
    result: &RouterForwardResult,
) -> Result<(), PgWireError> {
    if forward_result_returns_rows(result) {
        let desc = build_row_description(result);
        write_frame(stream, &BackendMessage::RowDescription(desc)).await
    } else {
        write_frame(stream, &BackendMessage::NoData).await
    }
}

async fn emit_forward_result<S: AsyncWrite + Unpin>(
    stream: &mut S,
    sql: &str,
    result: &RouterForwardResult,
) -> Result<(), PgWireError> {
    if forward_result_returns_rows(result) {
        let desc = build_row_description(result);
        write_frame(stream, &BackendMessage::RowDescription(desc)).await?;
        let columns = effective_columns(result);
        let blob_cells = collect_blob_cells(result);
        for (row_idx, row) in result.rows.iter().enumerate() {
            let fields = encode_data_row(row, &columns, row_idx, &blob_cells);
            write_frame(stream, &BackendMessage::DataRow(fields)).await?;
        }
    }
    let tag = format_command_complete_tag(
        &result.statement_type,
        result.affected,
        result.rows.len(),
        sql,
    );
    write_frame(stream, &BackendMessage::CommandComplete(tag)).await
}

fn count_sql_params(sql: &str) -> usize {
    if let Ok(expr) = reddb_rql::modes::parse_multi(sql) {
        let indices = crate::storage::query::user_params::collect_indices(&expr);
        return indices.into_iter().max().map_or(0, |idx| idx + 1);
    }
    scan_sql_param_count(sql)
}

fn scan_sql_param_count(sql: &str) -> usize {
    let bytes = sql.as_bytes();
    let mut pos = 0;
    let mut max_param = 0usize;
    while pos < bytes.len() {
        match bytes[pos] {
            b'\'' | b'"' => {
                let quote = bytes[pos];
                pos += 1;
                while pos < bytes.len() {
                    if bytes[pos] == quote {
                        pos += 1;
                        if pos < bytes.len() && bytes[pos] == quote {
                            pos += 1;
                            continue;
                        }
                        break;
                    }
                    pos += 1;
                }
            }
            b'$' => {
                pos += 1;
                let start = pos;
                while pos < bytes.len() && bytes[pos].is_ascii_digit() {
                    pos += 1;
                }
                let parsed = (pos > start)
                    .then(|| sql[start..pos].parse::<usize>().ok())
                    .flatten()
                    .filter(|num| (1..=65_535).contains(num));
                if let Some(num) = parsed {
                    max_param = max_param.max(num);
                }
            }
            _ => pos += 1,
        }
    }
    max_param
}

fn param_value_to_json(param: &ParamValue) -> JsonValue {
    match param {
        ParamValue::Null => JsonValue::Null,
        ParamValue::Bool(b) => JsonValue::Bool(*b),
        ParamValue::Int64(n) => JsonValue::Number((*n).into()),
        ParamValue::UInt64(u) => JsonValue::Number((*u).into()),
        ParamValue::Float64(f) => serde_json::Number::from_f64(*f)
            .map(JsonValue::Number)
            .unwrap_or(JsonValue::Null),
        ParamValue::DecimalText(s) | ParamValue::Text(s) => JsonValue::String(s.clone()),
        ParamValue::Bytes(bytes) => JsonValue::String(reddb_types::encoding::base64_encode(bytes)),
        ParamValue::Vector(floats) => JsonValue::Array(
            floats
                .iter()
                .map(|f| {
                    serde_json::Number::from_f64(f64::from(*f))
                        .map(JsonValue::Number)
                        .unwrap_or(JsonValue::Null)
                })
                .collect(),
        ),
        ParamValue::Array(items) => {
            JsonValue::Array(items.iter().map(reddb_value_to_json).collect())
        }
        ParamValue::Json(raw) => serde_json::from_slice(raw)
            .unwrap_or_else(|_| JsonValue::String(String::from_utf8_lossy(raw).into_owned())),
        ParamValue::Timestamp(ts) | ParamValue::TimestampMs(ts) => JsonValue::Number((*ts).into()),
        ParamValue::Uuid(bytes) => JsonValue::String(format_uuid_bytes(bytes)),
    }
}

fn reddb_value_to_json(val: &Value) -> JsonValue {
    match val {
        Value::Null => JsonValue::Null,
        Value::Boolean(b) => JsonValue::Bool(*b),
        Value::Integer(n) | Value::BigInt(n) | Value::Duration(n) => JsonValue::Number((*n).into()),
        Value::UnsignedInteger(u) => JsonValue::Number((*u).into()),
        Value::Float(f) => serde_json::Number::from_f64(*f)
            .map(JsonValue::Number)
            .unwrap_or(JsonValue::Null),
        Value::Text(s) => JsonValue::String(s.to_string()),
        Value::DecimalText(s) => JsonValue::String(s.clone()),
        Value::Timestamp(ts) | Value::TimestampMs(ts) => JsonValue::Number((*ts).into()),
        Value::Blob(bytes) => JsonValue::String(reddb_types::encoding::base64_encode(bytes)),
        Value::Array(items) => JsonValue::Array(items.iter().map(reddb_value_to_json).collect()),
        Value::Vector(floats) => JsonValue::Array(
            floats
                .iter()
                .map(|f| {
                    serde_json::Number::from_f64(f64::from(*f))
                        .map(JsonValue::Number)
                        .unwrap_or(JsonValue::Null)
                })
                .collect(),
        ),
        Value::Json(raw) => serde_json::from_slice(raw)
            .unwrap_or_else(|_| JsonValue::String(String::from_utf8_lossy(raw).into_owned())),
        other => JsonValue::String(other.to_string()),
    }
}

fn format_uuid_bytes(bytes: &[u8; 16]) -> String {
    let hex = reddb_types::encoding::hex::encode(bytes);
    format!(
        "{}-{}-{}-{}-{}",
        &hex[0..8],
        &hex[8..12],
        &hex[12..16],
        &hex[16..20],
        &hex[20..32]
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::AsyncReadExt;

    #[test]
    fn remote_conn_id_sets_bit_62_and_never_collides_with_data_node_or_local_pgwire() {
        for router_id in [
            "router-0",
            "router-us-east-1",
            "router-eu-west-2",
            "router-collision-probe",
        ] {
            for seq in [0u64, 1, 2, 42, ROUTER_CONN_SEQ_MASK, u64::MAX] {
                let id = encode_router_remote_conn_id(router_id, seq);
                assert_eq!(id >> 63, 0, "must not set data-node bit 63");
                assert_eq!((id >> 62) & 1, 1, "must set router bit 62");
                assert_ne!(
                    id >> 48,
                    LOCAL_PGWIRE_CONN_PREFIX,
                    "must not collide with local PGWire 0x5047 prefix"
                );
                assert!(id > 0);
            }
        }
        let a = encode_router_remote_conn_id("router-a", 1);
        let b = encode_router_remote_conn_id("router-a", 2);
        let c = encode_router_remote_conn_id("router-b", 1);
        assert_ne!(a, b);
        assert_ne!(a, c);
    }

    #[test]
    fn wire_encoding_infers_oids_encodes_rows_and_formats_command_tags() {
        let mut row1 = serde_json::Map::new();
        row1.insert("id".into(), JsonValue::from(42i64));
        row1.insert("price".into(), JsonValue::from(19.5f64));
        row1.insert("active".into(), JsonValue::Bool(true));
        row1.insert("name".into(), JsonValue::String("widget".into()));
        row1.insert(
            "payload".into(),
            JsonValue::String(reddb_types::encoding::base64_encode(b"\xde\xad")),
        );
        row1.insert("meta".into(), serde_json::json!({"k": "v"}));
        row1.insert("note".into(), JsonValue::Null);

        let result = RouterForwardResult {
            statement_type: "select".into(),
            affected: 0,
            columns: vec![
                "id".into(),
                "price".into(),
                "active".into(),
                "name".into(),
                "payload".into(),
                "meta".into(),
                "note".into(),
            ],
            rows: vec![row1],
            unsigned: Vec::new(),
            blobs: vec![(0, "payload".into())],
            bookmark: None,
        };

        let desc = build_row_description(&result);
        assert_eq!(desc.len(), 7);
        assert_eq!(desc[0].type_oid, PgOid::Int8.as_u32());
        assert_eq!(desc[1].type_oid, PgOid::Float8.as_u32());
        assert_eq!(desc[2].type_oid, PgOid::Bool.as_u32());
        assert_eq!(desc[3].type_oid, PgOid::Text.as_u32());
        assert_eq!(desc[4].type_oid, PgOid::Bytea.as_u32());
        assert_eq!(desc[5].type_oid, PgOid::Json.as_u32());
        assert_eq!(desc[6].type_oid, PgOid::Text.as_u32());
        assert!(desc.iter().all(|c| c.format == 0));

        let blobs = collect_blob_cells(&result);
        let encoded = encode_data_row(&result.rows[0], &result.columns, 0, &blobs);
        assert_eq!(encoded[0].as_deref(), Some(b"42".as_slice()));
        assert_eq!(encoded[1].as_deref(), Some(b"19.5".as_slice()));
        assert_eq!(encoded[2].as_deref(), Some(b"t".as_slice()));
        assert_eq!(encoded[3].as_deref(), Some(b"widget".as_slice()));
        assert_eq!(encoded[4].as_deref(), Some(b"\\xdead".as_slice()));
        assert_eq!(encoded[5].as_deref(), Some(br#"{"k":"v"}"#.as_slice()));
        assert_eq!(encoded[6], None);

        assert_eq!(
            format_command_complete_tag("select", 0, 3, "SELECT * FROM t"),
            "SELECT 3"
        );
        assert_eq!(
            format_command_complete_tag("insert", 2, 0, "INSERT INTO t VALUES (1),(2)"),
            "INSERT 0 2"
        );
        assert_eq!(
            format_command_complete_tag("update", 4, 0, "UPDATE t SET x = 1"),
            "UPDATE 4"
        );
        assert_eq!(
            format_command_complete_tag("delete", 1, 0, "DELETE FROM t WHERE id = 1"),
            "DELETE 1"
        );
        assert_eq!(format_command_complete_tag("begin", 0, 0, "BEGIN"), "BEGIN");
        assert_eq!(
            format_command_complete_tag("commit", 0, 0, "COMMIT"),
            "COMMIT"
        );
        assert_eq!(
            format_command_complete_tag("rollback", 0, 0, "ROLLBACK"),
            "ROLLBACK"
        );
        assert_eq!(
            format_command_complete_tag("create", 0, 0, "CREATE TABLE orders (id INT)"),
            "CREATE TABLE"
        );
    }

    #[test]
    fn transaction_state_machine_tracks_idle_active_failed_25p02_and_rollback() {
        let mut state = RouterTxnState::Idle;
        assert_eq!(state.status(), TransactionStatus::Idle);
        assert!(state.pinned().is_none());

        let peer = PinnedTxnPeer {
            node_id: "node-a".into(),
            grpc_addr: "http://127.0.0.1:55055".into(),
            remote_conn_id: encode_router_remote_conn_id("router-1", 1),
            read_only: false,
        };
        state.enter_transaction(peer.clone());
        assert_eq!(state.status(), TransactionStatus::InTransaction);
        assert_eq!(state.pinned(), Some(&peer));

        state.mark_failed();
        assert_eq!(state.status(), TransactionStatus::Failed);
        assert_eq!(state.pinned(), Some(&peer));
        assert_eq!(classify_sqlstate(FAILED_TRANSACTION_MSG), "25P02");

        // ROLLBACK TO SAVEPOINT recovers Failed -> InTransaction.
        state.recover_to_active();
        assert_eq!(state.status(), TransactionStatus::InTransaction);
        assert_eq!(state.pinned(), Some(&peer));

        // Failure followed by ROLLBACK unpins back to Idle.
        state.mark_failed();
        assert_eq!(state.status(), TransactionStatus::Failed);
        let finished = state.finish_transaction();
        assert_eq!(finished, Some(peer));
        assert_eq!(state.status(), TransactionStatus::Idle);
        assert!(state.pinned().is_none());

        assert_eq!(
            classify_txn_sql("BEGIN"),
            TxnSqlKind::Begin {
                read_only: false,
                read_write: false
            }
        );
        assert_eq!(
            classify_txn_sql("BEGIN READ ONLY"),
            TxnSqlKind::Begin {
                read_only: true,
                read_write: false
            }
        );
        assert_eq!(
            classify_txn_sql("START TRANSACTION READ WRITE"),
            TxnSqlKind::Begin {
                read_only: false,
                read_write: true
            }
        );
        assert_eq!(classify_txn_sql("COMMIT"), TxnSqlKind::Commit);
        assert_eq!(classify_txn_sql("ROLLBACK"), TxnSqlKind::Rollback);
        assert_eq!(classify_txn_sql("SAVEPOINT s1"), TxnSqlKind::Savepoint);
        assert_eq!(
            classify_txn_sql("RELEASE SAVEPOINT s1"),
            TxnSqlKind::ReleaseSavepoint
        );
        assert_eq!(
            classify_txn_sql("ROLLBACK TO SAVEPOINT s1"),
            TxnSqlKind::RollbackToSavepoint
        );
        assert_eq!(classify_txn_sql("SELECT 1"), TxnSqlKind::Regular);
    }

    type RawPgFrame = (u8, Vec<u8>);

    struct LivePgClient {
        stream: TcpStream,
    }

    impl LivePgClient {
        async fn connect(addr: SocketAddr) -> (Self, Vec<RawPgFrame>) {
            let mut stream = TcpStream::connect(addr)
                .await
                .expect("connect to router PGWire listener");
            let mut payload = Vec::new();
            payload.extend_from_slice(&(3u32 << 16).to_be_bytes());
            for (k, v) in [
                ("user", "reddb"),
                ("database", "reddb"),
                ("application_name", "router-pgwire-e2e"),
            ] {
                payload.extend_from_slice(k.as_bytes());
                payload.push(0);
                payload.extend_from_slice(v.as_bytes());
                payload.push(0);
            }
            payload.push(0);
            let len = u32::try_from(payload.len() + 4).expect("startup len fits u32");
            stream
                .write_all(&len.to_be_bytes())
                .await
                .expect("write startup len");
            stream
                .write_all(&payload)
                .await
                .expect("write startup body");
            stream.flush().await.expect("flush startup");
            let startup = read_until_ready(&mut stream).await;
            (Self { stream }, startup)
        }

        async fn simple_query(&mut self, sql: &str) -> Vec<RawPgFrame> {
            let mut body = sql.as_bytes().to_vec();
            body.push(0);
            write_frontend(&mut self.stream, b'Q', &body).await;
            self.stream.flush().await.expect("flush query");
            read_until_ready(&mut self.stream).await
        }

        async fn extended_query(
            &mut self,
            stmt: &str,
            portal: &str,
            sql: &str,
            param_oids: &[u32],
            params: &[Option<&[u8]>],
        ) -> Vec<RawPgFrame> {
            let mut parse = Vec::new();
            push_cstr(&mut parse, stmt);
            push_cstr(&mut parse, sql);
            parse
                .extend_from_slice(&(i16::try_from(param_oids.len()).expect("oids")).to_be_bytes());
            for oid in param_oids {
                parse.extend_from_slice(&oid.to_be_bytes());
            }
            write_frontend(&mut self.stream, b'P', &parse).await;

            let mut bind = Vec::new();
            push_cstr(&mut bind, portal);
            push_cstr(&mut bind, stmt);
            bind.extend_from_slice(&0i16.to_be_bytes());
            bind.extend_from_slice(&(i16::try_from(params.len()).expect("params")).to_be_bytes());
            for param in params {
                match param {
                    Some(bytes) => {
                        bind.extend_from_slice(
                            &(i32::try_from(bytes.len()).expect("param len")).to_be_bytes(),
                        );
                        bind.extend_from_slice(bytes);
                    }
                    None => bind.extend_from_slice(&(-1i32).to_be_bytes()),
                }
            }
            bind.extend_from_slice(&0i16.to_be_bytes());
            write_frontend(&mut self.stream, b'B', &bind).await;

            let mut desc = vec![b'P'];
            push_cstr(&mut desc, portal);
            write_frontend(&mut self.stream, b'D', &desc).await;

            let mut exec = Vec::new();
            push_cstr(&mut exec, portal);
            exec.extend_from_slice(&0u32.to_be_bytes());
            write_frontend(&mut self.stream, b'E', &exec).await;

            write_frontend(&mut self.stream, b'S', &[]).await;
            self.stream.flush().await.expect("flush extended");
            read_until_ready(&mut self.stream).await
        }

        async fn terminate(mut self) {
            write_frontend(&mut self.stream, b'X', &[]).await;
            let _ = self.stream.flush().await;
            let _ = self.stream.shutdown().await;
        }
    }

    fn push_cstr(out: &mut Vec<u8>, s: &str) {
        out.extend_from_slice(s.as_bytes());
        out.push(0);
    }

    async fn write_frontend(stream: &mut TcpStream, tag: u8, body: &[u8]) {
        let len = u32::try_from(body.len() + 4).expect("frame len fits u32");
        let mut hdr = [0u8; 5];
        hdr[0] = tag;
        hdr[1..5].copy_from_slice(&len.to_be_bytes());
        stream.write_all(&hdr).await.expect("write frame hdr");
        if !body.is_empty() {
            stream.write_all(body).await.expect("write frame body");
        }
    }

    async fn read_until_ready(stream: &mut TcpStream) -> Vec<RawPgFrame> {
        let mut frames = Vec::new();
        loop {
            let mut hdr = [0u8; 5];
            stream.read_exact(&mut hdr).await.expect("read backend hdr");
            let len = usize::try_from(u32::from_be_bytes([hdr[1], hdr[2], hdr[3], hdr[4]]))
                .expect("len fits usize");
            let mut body = vec![0u8; len.saturating_sub(4)];
            stream
                .read_exact(&mut body)
                .await
                .expect("read backend body");
            let done = hdr[0] == b'Z';
            frames.push((hdr[0], body));
            if done {
                return frames;
            }
        }
    }

    fn ready_status(frames: &[RawPgFrame]) -> Option<u8> {
        frames
            .iter()
            .rev()
            .find(|(tag, _)| *tag == b'Z')
            .and_then(|(_, body)| body.first().copied())
    }

    fn command_tags(frames: &[RawPgFrame]) -> Vec<String> {
        frames
            .iter()
            .filter(|(tag, _)| *tag == b'C')
            .map(|(_, body)| {
                let end = body.iter().position(|&b| b == 0).unwrap_or(body.len());
                String::from_utf8_lossy(&body[..end]).into_owned()
            })
            .collect()
    }

    fn decode_data_rows(frames: &[RawPgFrame]) -> Vec<Vec<Option<String>>> {
        let mut rows = Vec::new();
        for (tag, body) in frames {
            if *tag != b'D' {
                continue;
            }
            let ncols = usize::try_from(i16::from_be_bytes([body[0], body[1]])).expect("ncols");
            let mut pos = 2;
            let mut row = Vec::with_capacity(ncols);
            for _ in 0..ncols {
                let flen =
                    i32::from_be_bytes([body[pos], body[pos + 1], body[pos + 2], body[pos + 3]]);
                pos += 4;
                if flen < 0 {
                    row.push(None);
                } else {
                    let n = usize::try_from(flen).expect("field len");
                    row.push(Some(
                        String::from_utf8_lossy(&body[pos..pos + n]).into_owned(),
                    ));
                    pos += n;
                }
            }
            rows.push(row);
        }
        rows
    }

    fn metric_value(metrics_text: &str, metric_name: &str) -> u64 {
        metrics_text
            .lines()
            .find_map(|line| {
                let rest = line.strip_prefix(metric_name)?;
                let val = rest.strip_prefix(' ')?;
                val.trim().parse::<u64>().ok()
            })
            .unwrap_or(0)
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn live_router_pgwire_autocommit_sticky_txn_and_client_kill_cleanup() {
        use crate::cluster::failure_domain::FailureDomainMap;
        use crate::cluster::ownership::CollectionId;
        use crate::cluster::{
            ClusterConfig, ClusterPeerInfo, LiveClusterCoordinator, StatelessRouterConfig,
        };
        use crate::grpc::{GrpcServerOptions, RedDBGrpcServer};
        use crate::replication::supervisor::{
            SupervisorConfig, SupervisorMode, SupervisorNode, SupervisorPeer,
        };
        use crate::replication::{CommitPolicy, FailoverProfile};
        use crate::runtime::RedDBRuntime;

        let secret = "router-pgwire-e2e-secret";
        // Keep `node_a` lexically lower than `node_b` so `node_a` elects cleanly as seed leader.
        let node_a = "pgwire-e2e-a-us".to_string();
        let node_b = "pgwire-e2e-b-eu".to_string();
        let node_ids = [node_a.clone(), node_b.clone()];
        let listeners: Vec<std::net::TcpListener> = (0..2)
            .map(|_| {
                std::net::TcpListener::bind("127.0.0.1:0")
                    .expect("invariant: bind ephemeral loopback port")
            })
            .collect();
        let addrs: Vec<String> = listeners
            .iter()
            .map(|l| l.local_addr().expect("invariant: local addr").to_string())
            .collect();
        let urls: Vec<String> = addrs.iter().map(|a| format!("http://{a}")).collect();
        let domain_spec =
            format!("{node_a}=region=us-east:host=h1;{node_b}=region=eu-west:host=h2");

        let mut sups = Vec::with_capacity(2);
        let mut coords = Vec::with_capacity(2);
        let mut servers = Vec::with_capacity(2);

        for (idx, listener) in listeners.into_iter().enumerate() {
            let rt = RedDBRuntime::in_memory().expect("invariant: in-memory runtime");
            let mut sup_cfg = SupervisorConfig::from_failover_profile(
                &node_ids[idx],
                &urls[idx],
                vec![
                    SupervisorPeer::data(&node_a, &urls[0]),
                    SupervisorPeer::data(&node_b, &urls[1]),
                ],
                FailoverProfile::AGGRESSIVE,
            )
            .with_mode(SupervisorMode::ShardedCluster)
            .with_shared_secret(secret);
            sup_cfg.lease_window_ms = 30_000;
            sup_cfg.lease_safety_margin_ms = 30_000;
            sup_cfg.heartbeat_interval_ms = 3_600_000;
            sup_cfg.election_timeout_base_ms = 3_600_000;
            let sup = SupervisorNode::new_data(rt.clone(), sup_cfg);
            let domains = FailureDomainMap::parse_cluster_env(&domain_spec)
                .expect("invariant: parse test failure domains");
            let peers = vec![
                ClusterPeerInfo::data(&node_a, &urls[0], "", ""),
                ClusterPeerInfo::data(&node_b, &urls[1], "", ""),
            ];
            let coord = LiveClusterCoordinator::new(
                ClusterConfig::new(
                    "pgwire-e2e-cluster",
                    &node_ids[idx],
                    &urls[idx],
                    "",
                    "",
                    peers,
                )
                .with_failure_domains(domains)
                .with_replication_factor(1)
                .with_default_commit_policy(CommitPolicy::Local)
                .with_failover_unreachable_ms(30_000)
                .with_distributed_txn(true),
                Arc::clone(&sup),
            );
            coord.dist_txn_coordinator().set_parallel_commits(true);
            coord
                .attach_runtime(rt.clone(), tokio::runtime::Handle::current())
                .expect("invariant: attach test runtime");
            let server = RedDBGrpcServer::with_options(
                rt,
                GrpcServerOptions {
                    bind_addr: addrs[idx].clone(),
                    tls: None,
                },
                Arc::new(crate::auth::AuthStore::new(crate::auth::AuthConfig {
                    require_auth: false,
                    ..crate::auth::AuthConfig::default()
                })),
            )
            .with_supervisor(Arc::clone(&sup));
            servers.push(tokio::spawn(async move {
                let _ = server.serve_on(listener).await;
            }));
            sups.push(sup);
            coords.push(coord);
        }

        tokio::task::yield_now().await;
        let _ = sups[0].run_election_round().await;
        assert!(sups[0].is_control_leader());
        for _ in 0..3 {
            sups[0].broadcast_heartbeat_once().await;
        }
        assert!(sups[0].has_valid_cluster_lease());
        assert!(sups[1].has_valid_cluster_lease());

        let pg_listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind router PGWire listener");
        let pg_addr = pg_listener.local_addr().expect("router PGWire local addr");
        let router = StatelessRouterNode::new(StatelessRouterConfig {
            node_id: "router-pgwire-e2e".into(),
            seed_peers: vec![
                ClusterPeerInfo::data(&node_a, &urls[0], "", ""),
                ClusterPeerInfo::data(&node_b, &urls[1], "", ""),
            ],
            shared_secret: Some(secret.to_string()),
            inventory_id: None,
            region: Some("us-east".to_string()),
            http_bind_addr: "127.0.0.1:0".into(),
            wire_bind_addr: "127.0.0.1:0".into(),
            pg_bind_addr: Some(pg_addr.to_string()),
            topology_poll_interval: Duration::from_millis(250),
            rpc_timeout: Duration::from_secs(5),
        })
        .expect("construct router");
        let watcher = router.spawn_topology_watcher();
        tokio::time::timeout(Duration::from_secs(5), async {
            while !router.is_ready()
                || router
                    .topology_snapshot()
                    .is_none_or(|snap| snap.peers.len() < 2)
            {
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
        })
        .await
        .expect("router must learn cluster topology");

        let pg_router = Arc::clone(&router);
        let pg_task = tokio::spawn(async move {
            let _ = pg_router.serve_pgwire(pg_listener, None).await;
        });

        // 1. Connect TCP PGWire v3 client and verify startup + compat commands + CREATE TABLE + 1-hop Simple & Extended queries.
        let (mut client, startup) = LivePgClient::connect(pg_addr).await;
        assert_eq!(ready_status(&startup), Some(b'I'));
        assert!(startup.iter().any(|(tag, _)| *tag == b'R'));

        let ver = client.simple_query("SELECT version()").await;
        assert_eq!(ready_status(&ver), Some(b'I'));
        assert_eq!(decode_data_rows(&ver).len(), 1);

        let ddl = client
            .simple_query(
                "CREATE TABLE router_geo_orders (id INT PRIMARY KEY, region TEXT, amount INT) \
                 PARTITION BY LIST (region) ( \
                   PARTITION us VALUES ('us-east') WITH (PRIMARY_REGION = 'us-east'), \
                   PARTITION eu VALUES ('eu-west') WITH (PRIMARY_REGION = 'eu-west') \
                 )",
            )
            .await;
        assert_eq!(ready_status(&ddl), Some(b'I'));
        assert!(
            !ddl.iter().any(|(tag, _)| *tag == b'E'),
            "CREATE TABLE must succeed: {ddl:?}"
        );
        assert_eq!(command_tags(&ddl), vec!["CREATE TABLE".to_string()]);
        sups[0].broadcast_heartbeat_once().await;

        let coll_id = CollectionId::new("router_geo_orders").expect("valid collection id");
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                coords[1].sync_from_supervisor_log();
                let b_synced = coords[1].catalog_snapshot().ranges_for(&coll_id).count() == 2;
                let eu_owner = router
                    .route_range_for_key("router_geo_orders", b"eu-west")
                    .map(|r| r.owner_id);
                let us_owner = router
                    .route_range_for_key("router_geo_orders", b"us-east")
                    .map(|r| r.owner_id);
                if b_synced
                    && router.resolve_list_partition("router_geo_orders", "eu-west")
                        == Some("eu".to_string())
                    && eu_owner.as_deref() == Some(node_b.as_str())
                    && us_owner.as_deref() == Some(node_a.as_str())
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
        })
        .await
        .expect("cluster and router must sync LIST partitions");

        let ins = client
            .simple_query(
                "INSERT INTO router_geo_orders (id, region, amount) VALUES (1, 'eu-west', 100)",
            )
            .await;
        assert_eq!(ready_status(&ins), Some(b'I'));
        assert_eq!(command_tags(&ins), vec!["INSERT 0 1".to_string()]);

        let sel_simple = client
            .simple_query(
                "SELECT id, region, amount FROM router_geo_orders WHERE region = 'eu-west'",
            )
            .await;
        assert_eq!(ready_status(&sel_simple), Some(b'I'));
        assert_eq!(
            decode_data_rows(&sel_simple),
            vec![vec![
                Some("1".into()),
                Some("eu-west".into()),
                Some("100".into()),
            ]]
        );

        let sel_ext = client
            .extended_query(
                "stmt_eu",
                "portal_eu",
                "SELECT id, region, amount FROM router_geo_orders WHERE region = $1",
                &[PgOid::Text.as_u32()],
                &[Some(b"eu-west")],
            )
            .await;
        assert_eq!(ready_status(&sel_ext), Some(b'I'));
        assert!(sel_ext.iter().any(|(tag, _)| *tag == b'1'));
        assert!(sel_ext.iter().any(|(tag, _)| *tag == b'2'));
        assert!(sel_ext.iter().any(|(tag, _)| *tag == b'T'));
        assert_eq!(
            decode_data_rows(&sel_ext),
            vec![vec![
                Some("1".into()),
                Some("eu-west".into()),
                Some("100".into()),
            ]]
        );

        // 2. Sticky BEGIN + multi-range INSERT across both nodes + COMMIT (2PC / Parallel Commits).
        let begin_f = client.simple_query("BEGIN").await;
        assert_eq!(ready_status(&begin_f), Some(b'T'));
        assert_eq!(command_tags(&begin_f), vec!["BEGIN".to_string()]);

        let tx_ins_us = client
            .simple_query(
                "INSERT INTO router_geo_orders (id, region, amount) VALUES (101, 'us-east', 500)",
            )
            .await;
        assert_eq!(ready_status(&tx_ins_us), Some(b'T'));
        assert!(!tx_ins_us.iter().any(|(tag, _)| *tag == b'E'));

        let tx_ins_eu = client
            .simple_query(
                "INSERT INTO router_geo_orders (id, region, amount) VALUES (102, 'eu-west', 600)",
            )
            .await;
        assert_eq!(ready_status(&tx_ins_eu), Some(b'T'));
        assert!(!tx_ins_eu.iter().any(|(tag, _)| *tag == b'E'));

        let commit_f = client.simple_query("COMMIT").await;
        assert_eq!(ready_status(&commit_f), Some(b'I'));
        assert!(
            !commit_f.iter().any(|(tag, _)| *tag == b'E'),
            "multi-range COMMIT must succeed: {commit_f:?}"
        );
        assert_eq!(command_tags(&commit_f), vec!["COMMIT".to_string()]);

        let verify_us = client
            .simple_query("SELECT id, amount FROM router_geo_orders WHERE region = 'us-east'")
            .await;
        assert_eq!(
            decode_data_rows(&verify_us),
            vec![vec![Some("101".into()), Some("500".into())]]
        );
        let verify_eu = client
            .simple_query(
                "SELECT id, amount FROM router_geo_orders WHERE region = 'eu-west' ORDER BY id",
            )
            .await;
        assert_eq!(
            decode_data_rows(&verify_eu),
            vec![
                vec![Some("1".into()), Some("100".into())],
                vec![Some("102".into()), Some("600".into())],
            ]
        );

        // 3. Sticky BEGIN + INSERT + ROLLBACK leaves zero leaked rows.
        assert_eq!(
            ready_status(&client.simple_query("BEGIN").await),
            Some(b'T')
        );
        assert_eq!(
            ready_status(
                &client
                    .simple_query(
                        "INSERT INTO router_geo_orders (id, region, amount) VALUES (201, 'us-east', 999)"
                    )
                    .await
            ),
            Some(b'T')
        );
        let rb = client.simple_query("ROLLBACK").await;
        assert_eq!(ready_status(&rb), Some(b'I'));
        assert_eq!(command_tags(&rb), vec!["ROLLBACK".to_string()]);

        let after_rb = client
            .simple_query("SELECT id FROM router_geo_orders WHERE region = 'us-east'")
            .await;
        assert_eq!(decode_data_rows(&after_rb), vec![vec![Some("101".into())]]);

        // 4. Sticky BEGIN + INSERT + abrupt TCP drop triggers automatic disconnect ROLLBACK cleanup.
        let (mut dropped_client, dropped_startup) = LivePgClient::connect(pg_addr).await;
        assert_eq!(ready_status(&dropped_startup), Some(b'I'));
        assert_eq!(
            ready_status(&dropped_client.simple_query("BEGIN").await),
            Some(b'T')
        );
        assert_eq!(
            ready_status(
                &dropped_client
                    .simple_query(
                        "INSERT INTO router_geo_orders (id, region, amount) VALUES (301, 'us-east', 888)"
                    )
                    .await
            ),
            Some(b'T')
        );
        drop(dropped_client);

        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let metrics = router.render_prometheus_metrics();
                if metric_value(&metrics, "reddb_router_pgwire_active_connections") == 1 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
        })
        .await
        .expect("dropped client must clean up and decrement active connections");

        let after_drop = client
            .simple_query("SELECT id FROM router_geo_orders WHERE region = 'us-east'")
            .await;
        assert_eq!(
            decode_data_rows(&after_drop),
            vec![vec![Some("101".into())]]
        );

        // Verify no leaked lock/transaction by cleanly inserting id=301 after disconnect rollback.
        let reuse_id = client
            .simple_query(
                "INSERT INTO router_geo_orders (id, region, amount) VALUES (301, 'us-east', 889)",
            )
            .await;
        assert_eq!(ready_status(&reuse_id), Some(b'I'));
        assert_eq!(command_tags(&reuse_id), vec!["INSERT 0 1".to_string()]);

        // 5. Verify router Prometheus PGWire metrics.
        client.terminate().await;
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let metrics = router.render_prometheus_metrics();
                if metric_value(&metrics, "reddb_router_pgwire_active_connections") == 0 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
        })
        .await
        .expect("terminated client must decrement active connections to 0");

        let metrics = router.render_prometheus_metrics();
        assert!(
            metric_value(&metrics, "reddb_router_pgwire_connections_total") >= 2,
            "expected >= 2 connections: {metrics}"
        );
        assert_eq!(
            metric_value(&metrics, "reddb_router_pgwire_active_connections"),
            0,
            "expected 0 active connections: {metrics}"
        );
        assert!(
            metric_value(&metrics, "reddb_router_pgwire_queries_total") >= 4,
            "expected >= 4 queries: {metrics}"
        );
        assert!(
            metric_value(&metrics, "reddb_router_pgwire_txn_sessions_total") >= 3,
            "expected >= 3 sticky txn sessions: {metrics}"
        );

        pg_task.abort();
        let _ = pg_task.await;
        watcher.abort();
        let _ = watcher.await;
        for server in servers {
            server.abort();
            let _ = server.await;
        }
    }

    #[test]
    fn classify_txn_sql_handles_inline_comments_and_fast_regular_queries() {
        assert_eq!(
            classify_txn_sql("BEGIN/*c*/"),
            TxnSqlKind::Begin {
                read_only: false,
                read_write: false,
            }
        );
        assert_eq!(
            classify_txn_sql("/* lead */ BEGIN READ ONLY"),
            TxnSqlKind::Begin {
                read_only: true,
                read_write: false,
            }
        );
        assert_eq!(classify_txn_sql("COMMIT--done"), TxnSqlKind::Commit);
        assert_eq!(classify_txn_sql("ROLLBACK/*c*/"), TxnSqlKind::Rollback);
        assert_eq!(classify_txn_sql("SAVEPOINT/*c*/s1"), TxnSqlKind::Savepoint);
        assert_eq!(
            classify_txn_sql("SELECT id FROM orders WHERE id = 1"),
            TxnSqlKind::Regular
        );
        assert_eq!(
            classify_txn_sql("INSERT INTO orders (id) VALUES (1)"),
            TxnSqlKind::Regular
        );
    }
}
