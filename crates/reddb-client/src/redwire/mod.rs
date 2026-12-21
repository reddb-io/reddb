//! RedWire client.
//!
//! Uses the canonical RedWire contracts from `reddb-wire` so the
//! client does not duplicate the engine-facing frame and payload
//! definitions. The framing is a stable wire contract defined by
//! ADR 0001 (`.red/adr/0001-redwire-tcp-protocol.md`).
//!
//! Public surface:
//!   - [`RedWireClient::connect`][]: TCP + handshake + auth
//!   - [`RedWireClient::query`][]: SQL → server result
//!   - [`RedWireClient::ping`][]: keepalive
//!   - [`RedWireClient::close`][]: clean shutdown via Bye

mod handshake;
mod io;
#[cfg(feature = "redwire")]
pub mod scram;
#[cfg(feature = "redwire-tls")]
mod tls;
#[cfg(feature = "redwire-websocket")]
mod websocket;

pub use reddb_wire::redwire::{Flags, Frame, FrameError, MessageKind};
#[cfg(feature = "redwire-tls")]
pub use tls::TlsConfig;

use std::io as std_io;
use std::pin::Pin;

use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpStream;

use reddb_wire::query_with_params::{
    encode_query_with_params, encode_query_with_params_request, ParamValue as RedWireParamValue,
    QueryWithParamsOptions, FEATURE_BINARY_RESULTS, FEATURE_PARAMS,
};

/// Boxed read+write trait object. Lets `RedWireClient` carry
/// either a plain `TcpStream` or a `tokio_rustls::TlsStream`
/// without leaking the type up.
pub(crate) type Stream = Pin<Box<dyn AsyncReadWrite + Send + Unpin>>;

pub(crate) trait AsyncReadWrite: AsyncRead + AsyncWrite {}
impl<T: AsyncRead + AsyncWrite + ?Sized> AsyncReadWrite for T {}

use crate::error::{ClientError, ErrorCode, Result};
use crate::types::{BulkInsertResult, InsertResult, QueryResult};

use handshake::HandshakeOutcome;
use reddb_wire::legacy::WireValue;
use reddb_wire::redwire::{
    build_bulk_insert_binary_frame, build_bulk_insert_frame, build_bye_frame, build_delete_frame,
    build_get_frame, build_ping_frame, build_query_frame, build_query_with_params_frame,
    decode_bulk_ok_count_payload, decode_bulk_ok_payload, decode_delete_ok_affected,
    decode_get_result_payload, decode_query_result_payload, decode_text_payload,
    encode_bulk_binary_payload, encode_bulk_insert_payload, encode_insert_payload,
    encode_key_payload, expect_bulk_ok_or_error, expect_delete_ok_or_error, expect_pong_reply,
    expect_result_or_error, supported_client_preface, BuildError, OperationReplyError,
    TypedInsertField, TypedInsertRequest, FEATURE_TYPED_MUTATIONS,
};

/// Authentication credentials for the RedWire handshake.
#[derive(Clone)]
pub enum Auth {
    /// Server is configured with `auth.enabled = false`.
    Anonymous,
    /// Bearer token (login-derived session token or API key).
    Bearer(String),
    /// Username/password credentials negotiated through SCRAM-SHA-256.
    Basic { user: String, pass: String },
    /// API key credentials. AuthResponse codec is follow-up work.
    ApiKey(String),
}

impl std::fmt::Debug for Auth {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Anonymous => f.write_str("Anonymous"),
            Self::Bearer(_) => f.debug_tuple("Bearer").field(&"<redacted>").finish(),
            Self::Basic { .. } => f
                .debug_struct("Basic")
                .field("user", &"<redacted>")
                .field("pass", &"<redacted>")
                .finish(),
            Self::ApiKey(_) => f.debug_tuple("ApiKey").field(&"<redacted>").finish(),
        }
    }
}

/// Typed value for the binary bulk-insert fast path. Encoding delegates
/// to `reddb-wire::legacy`, which owns the byte-level value tags.
#[derive(Debug, Clone)]
pub enum BinaryValue {
    I64(i64),
    F64(f64),
    Text(String),
    Bool(bool),
    Null,
}

impl From<&BinaryValue> for WireValue {
    fn from(value: &BinaryValue) -> Self {
        match value {
            BinaryValue::I64(n) => WireValue::I64(*n),
            BinaryValue::F64(n) => WireValue::F64(*n),
            BinaryValue::Text(value) => WireValue::Text(value.clone()),
            BinaryValue::Bool(value) => WireValue::Bool(*value),
            BinaryValue::Null => WireValue::Null,
        }
    }
}

/// Configuration for `RedWireClient::connect`.
pub struct ConnectOptions {
    pub host: String,
    pub port: u16,
    pub auth: Auth,
    pub client_name: Option<String>,
    /// Negotiate a per-connection read-only session (`Hello.read_only = true`,
    /// `FEATURE_READ_ONLY`, `B-118a`/`B-118c`).
    pub read_only: bool,
    #[cfg(feature = "redwire-tls")]
    pub tls: Option<TlsConfig>,
}

impl std::fmt::Debug for ConnectOptions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut s = f.debug_struct("ConnectOptions");
        s.field("host", &self.host)
            .field("port", &self.port)
            .field("auth", &self.auth)
            .field("client_name", &self.client_name)
            .field("read_only", &self.read_only);
        #[cfg(feature = "redwire-tls")]
        s.field("tls", &self.tls.is_some());
        s.finish()
    }
}

impl Clone for ConnectOptions {
    fn clone(&self) -> Self {
        Self {
            host: self.host.clone(),
            port: self.port,
            auth: self.auth.clone(),
            client_name: self.client_name.clone(),
            read_only: self.read_only,
            #[cfg(feature = "redwire-tls")]
            tls: self.tls.clone(),
        }
    }
}

impl ConnectOptions {
    pub fn new(host: impl Into<String>, port: u16) -> Self {
        Self {
            host: host.into(),
            port,
            auth: Auth::Anonymous,
            client_name: Some(format!("reddb-rs/{}", env!("CARGO_PKG_VERSION"))),
            read_only: false,
            #[cfg(feature = "redwire-tls")]
            tls: None,
        }
    }

    pub fn with_auth(mut self, auth: Auth) -> Self {
        self.auth = auth;
        self
    }

    pub fn with_client_name(mut self, name: impl Into<String>) -> Self {
        self.client_name = Some(name.into());
        self
    }

    pub fn with_read_only(mut self, read_only: bool) -> Self {
        self.read_only = read_only;
        self
    }

    /// Wrap the TCP socket in TLS using the supplied config.
    #[cfg(feature = "redwire-tls")]
    pub fn with_tls(mut self, tls: TlsConfig) -> Self {
        self.tls = Some(tls);
        self
    }
}

pub struct RedWireClient {
    stream: Stream,
    next_correlation_id: u64,
    usable: bool,
    #[allow(dead_code)]
    session_id: String,
    #[allow(dead_code)]
    server_features: u32,
}

impl std::fmt::Debug for RedWireClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RedWireClient")
            .field("session_id", &self.session_id)
            .field("server_features", &self.server_features)
            .finish()
    }
}

impl RedWireClient {
    #[cfg(feature = "redwire-websocket")]
    pub(crate) async fn connect_websocket(url: &str, opts: ConnectOptions) -> Result<Self> {
        let mut stream = websocket::connect(url, &opts).await?;
        stream
            .write_all(&supported_client_preface())
            .await
            .map_err(|error| ClientError::new(ErrorCode::Network, error.to_string()))?;
        match handshake::run(&mut stream, &opts).await? {
            HandshakeOutcome::Authenticated {
                session_id,
                server_features,
            } => Ok(Self {
                usable: true,
                stream,
                next_correlation_id: 1,
                session_id,
                server_features,
            }),
            HandshakeOutcome::Refused(reason) => {
                Err(ClientError::new(ErrorCode::AuthRefused, reason))
            }
        }
    }

    pub async fn topology(
        &mut self,
        protocol: &str,
    ) -> Result<Option<crate::topology::ClusterMembership>> {
        if self.server_features & reddb_wire::routing::FEATURE_TOPOLOGY == 0 {
            return Ok(None);
        }
        let request = reddb_wire::redwire::build_request_frame(
            self.next_corr(),
            MessageKind::Topology,
            protocol.as_bytes().to_vec(),
        )
        .map_err(frame_build_err)?;
        let response = self.exchange(&request).await?;
        let payload =
            expect_result_or_error(response.kind, &response.payload).map_err(reply_err)?;
        reddb_wire::decode_topology(payload)
            .map(|topology| {
                topology.map(|topology| crate::topology::TopologyConsumer::consume(topology, None))
            })
            .map_err(|error| ClientError::new(ErrorCode::Protocol, error.to_string()))
    }

    pub async fn connect(opts: ConnectOptions) -> Result<Self> {
        let addr = format!("{}:{}", opts.host, opts.port);
        let tcp = TcpStream::connect(&addr)
            .await
            .map_err(|e| ClientError::new(ErrorCode::Network, format!("{addr}: {e}")))?;
        let _ = tcp.set_nodelay(true);

        let mut stream: Stream = match () {
            #[cfg(feature = "redwire-tls")]
            _ if opts.tls.is_some() => {
                let tls_cfg = opts.tls.as_ref().unwrap();
                let tls_stream = tls::wrap_client(tcp, &opts.host, tls_cfg).await?;
                Box::pin(tls_stream)
            }
            _ => Box::pin(tcp),
        };

        // Discriminator + minor-version byte.
        stream
            .write_all(&supported_client_preface())
            .await
            .map_err(io_err)?;

        let outcome = handshake::run(&mut stream, &opts).await?;
        match outcome {
            HandshakeOutcome::Authenticated {
                session_id,
                server_features,
            } => Ok(Self {
                stream,
                next_correlation_id: 1,
                usable: true,
                session_id,
                server_features,
            }),
            HandshakeOutcome::Refused(reason) => Err(ClientError::new(
                ErrorCode::AuthRefused,
                format!("redwire auth refused: {reason}"),
            )),
        }
    }

    pub async fn query(&mut self, sql: &str) -> Result<QueryResult> {
        // The server answers a bare `Query` (0x01) frame with the pinned
        // *summary* payload — statement type and affected rows, no records;
        // `QueryWithParams` (0x28) is the frame that carries records back.
        // This method used to send `Query` and then decode the reply as a
        // full envelope, so every parameterless `SELECT` over red:// came
        // back with zero rows, and so did every helper built on it
        // (`documents.list`, transactions, ...). Send the envelope-bearing
        // frame — with an empty parameter list — whenever the server can
        // speak it, and keep the summary frame only for servers that cannot,
        // where records are genuinely unavailable on this path.
        if self.server_features & FEATURE_PARAMS != 0 {
            return self.query_envelope(sql, &[]).await;
        }
        let raw = self.query_raw(sql).await?;
        let value = decode_query_result_payload(raw.as_bytes())
            .map_err(|e| ClientError::new(ErrorCode::Protocol, format!("decode result: {e}")))?;
        Ok(QueryResult::from_envelope(value))
    }

    /// Send the legacy `Query` frame and return its raw summary payload.
    /// Call [`Self::query`] when result records are needed.
    pub async fn query_raw(&mut self, sql: &str) -> Result<String> {
        let corr = self.next_corr();
        let req = build_query_frame(corr, sql).map_err(frame_build_err)?;
        let resp = self.exchange(&req).await?;
        let payload = expect_result_or_error(resp.kind, &resp.payload).map_err(reply_err)?;
        Ok(decode_text_payload(payload))
    }

    pub async fn query_with(
        &mut self,
        sql: &str,
        params: &[crate::params::Value],
    ) -> Result<QueryResult> {
        if self.server_features & FEATURE_PARAMS == 0 {
            return Err(ClientError::new(
                ErrorCode::ParamsUnsupported,
                "server did not advertise RedWire parameter support",
            ));
        }

        self.query_envelope(sql, params).await
    }

    /// Execute a query and preserve the server's canonical JSON envelope.
    ///
    /// This is useful for result types such as `ASK`, whose nested evidence
    /// and validation objects cannot be represented losslessly by the generic
    /// row-oriented [`QueryResult`].
    pub async fn query_envelope_json(
        &mut self,
        sql: &str,
        params: &[crate::params::Value],
    ) -> Result<serde_json::Value> {
        if self.server_features & FEATURE_PARAMS == 0 {
            if params.is_empty() {
                let payload = self.query_raw(sql).await?;
                return serde_json::from_str(&payload)
                    .map_err(|error| ClientError::new(ErrorCode::Protocol, error.to_string()));
            }
            return Err(ClientError::new(
                ErrorCode::ParamsUnsupported,
                "server did not advertise RedWire query-envelope support",
            ));
        }

        self.query_envelope_value(sql, params).await
    }

    /// Send `sql` on the `QueryWithParams` frame — the one whose reply is
    /// the full result envelope with records — and decode it. Shared by
    /// [`Self::query`] (empty `params`) and [`Self::query_with`].
    async fn query_envelope(
        &mut self,
        sql: &str,
        params: &[crate::params::Value],
    ) -> Result<QueryResult> {
        Ok(QueryResult::from_envelope(
            self.query_envelope_value(sql, params).await?,
        ))
    }

    async fn query_envelope_value(
        &mut self,
        sql: &str,
        params: &[crate::params::Value],
    ) -> Result<serde_json::Value> {
        let wire_params = params.iter().map(param_to_redwire).collect::<Vec<_>>();
        let payload = encode_query_with_params(sql, &wire_params)
            .map_err(|e| ClientError::new(ErrorCode::Protocol, format!("encode params: {e}")))?;
        let corr = self.next_corr();
        let req = build_query_with_params_frame(corr, payload).map_err(frame_build_err)?;
        let resp = self.exchange(&req).await?;
        let payload = expect_result_or_error(resp.kind, &resp.payload).map_err(reply_err)?;
        decode_query_result_payload(payload)
            .map_err(|e| ClientError::new(ErrorCode::Protocol, format!("decode result: {e}")))
    }

    /// Execute a parameterized query with an optional per-request commit policy
    /// (e.g. `"quorum"`, `"local"`) and surface canonical `MessageKind::MovedRedirect`
    /// (`0x31`) frames directly to smart cluster clients without losing the redirect payload.
    pub async fn query_with_options_or_moved(
        &mut self,
        sql: &str,
        params: &[crate::params::Value],
        commit_policy: Option<&str>,
    ) -> Result<std::result::Result<serde_json::Value, reddb_wire::MovedRedirect>> {
        let wire_params = params.iter().map(param_to_redwire).collect::<Vec<_>>();
        let options = QueryWithParamsOptions {
            commit_policy: commit_policy.map(str::to_string),
            binary_result: false,
        };
        let payload = encode_query_with_params_request(sql, &wire_params, &options)
            .map_err(|e| ClientError::new(ErrorCode::Protocol, format!("encode params: {e}")))?;
        let corr = self.next_corr();
        let req = build_query_with_params_frame(corr, payload).map_err(frame_build_err)?;
        let resp = self.exchange(&req).await?;
        if resp.kind == MessageKind::MovedRedirect {
            let moved = reddb_wire::decode_moved_redirect(&resp.payload).map_err(|e| {
                ClientError::new(ErrorCode::Protocol, format!("decode MOVED redirect: {e}"))
            })?;
            return Ok(Err(moved));
        }
        let payload = expect_result_or_error(resp.kind, &resp.payload).map_err(reply_err)?;
        let value = decode_query_result_payload(payload)
            .map_err(|e| ClientError::new(ErrorCode::Protocol, format!("decode result: {e}")))?;
        Ok(Ok(value))
    }

    /// Execute a parameterized query requesting a zero-JSON binary result
    /// payload (`RQP2`) when the server advertises [`FEATURE_BINARY_RESULTS`].
    pub async fn query_binary_with(
        &mut self,
        sql: &str,
        params: &[crate::params::Value],
    ) -> Result<Vec<u8>> {
        if self.server_features & FEATURE_BINARY_RESULTS == 0 {
            return Err(ClientError::new(
                ErrorCode::ParamsUnsupported,
                "server did not advertise RedWire binary-result support",
            ));
        }
        let wire_params = params.iter().map(param_to_redwire).collect::<Vec<_>>();
        let options = QueryWithParamsOptions::default().with_binary_result(true);
        let payload = encode_query_with_params_request(sql, &wire_params, &options)
            .map_err(|e| ClientError::new(ErrorCode::Protocol, format!("encode params: {e}")))?;
        let corr = self.next_corr();
        let req = build_query_with_params_frame(corr, payload).map_err(frame_build_err)?;
        let resp = self.exchange(&req).await?;
        let payload = expect_result_or_error(resp.kind, &resp.payload).map_err(reply_err)?;
        Ok(payload.to_vec())
    }

    /// Insert a single row. `payload` is a JSON object with column
    /// → value pairs. Returns the engine's affected-rows count.
    pub async fn insert(&mut self, collection: &str, payload: serde_json::Value) -> Result<u64> {
        self.send_insert_frame(encode_insert_payload(collection, payload))
            .await
            .map(|result| result.affected)
    }

    /// Insert one row without SQL or a JSON request body.
    pub async fn typed_insert(
        &mut self,
        collection: &str,
        fields: &[(String, crate::params::Value)],
    ) -> Result<InsertResult> {
        if self.server_features & FEATURE_TYPED_MUTATIONS == 0 {
            return Err(ClientError::new(
                ErrorCode::TypedMutationsUnsupported,
                "server did not advertise RedWire typed mutation support",
            ));
        }
        let request = TypedInsertRequest {
            collection: collection.to_string(),
            fields: fields
                .iter()
                .map(|(name, value)| TypedInsertField {
                    name: name.clone(),
                    value: param_to_redwire(value),
                })
                .collect(),
        };
        let payload = reddb_wire::redwire::encode_typed_insert(&request)
            .map_err(|error| ClientError::new(ErrorCode::InvalidArgument, error.to_string()))?;
        let frame = reddb_wire::redwire::build_request_frame(
            self.next_corr(),
            MessageKind::TypedInsert,
            payload,
        )
        .map_err(frame_build_err)?;
        let response = self.exchange(&frame).await?;
        let payload =
            expect_bulk_ok_or_error(response.kind, &response.payload).map_err(reply_err)?;
        let result = decode_bulk_ok_payload(payload).map_err(|error| {
            ClientError::new(
                ErrorCode::Protocol,
                format!("decode typed insert reply: {error}"),
            )
        })?;
        let rid = result.rids.first().cloned();
        if result.affected != 1 || rid.is_none() {
            return Err(ClientError::new(
                ErrorCode::InvalidResponse,
                "typed insert reply must contain one affected row and its rid",
            ));
        }
        Ok(InsertResult {
            affected: result.affected,
            rid: rid.clone(),
            id: rid,
        })
    }

    /// Bulk insert. Each entry in `payloads` is a JSON object.
    pub async fn bulk_insert(
        &mut self,
        collection: &str,
        payloads: Vec<serde_json::Value>,
    ) -> Result<BulkInsertResult> {
        self.send_insert_frame(encode_bulk_insert_payload(collection, payloads))
            .await
    }

    async fn send_insert_frame(&mut self, bytes: Vec<u8>) -> Result<BulkInsertResult> {
        let corr = self.next_corr();
        let req = build_bulk_insert_frame(corr, bytes).map_err(frame_build_err)?;
        let resp = self.exchange(&req).await?;
        let payload = expect_bulk_ok_or_error(resp.kind, &resp.payload).map_err(reply_err)?;
        let payload = decode_bulk_ok_payload(payload)
            .map_err(|e| ClientError::new(ErrorCode::Protocol, format!("decode bulk_ok: {e}")))?;
        Ok(BulkInsertResult {
            affected: payload.affected,
            rids: payload.rids,
            ids: payload.ids,
        })
    }

    /// Fetch one row by primary id. Returns the JSON envelope the
    /// server emits on a `Get` frame: `{ ok, found, ... }`.
    pub async fn get(&mut self, collection: &str, id: &str) -> Result<serde_json::Value> {
        let corr = self.next_corr();
        let req =
            build_get_frame(corr, encode_key_payload(collection, id)).map_err(frame_build_err)?;
        let resp = self.exchange(&req).await?;
        let payload = expect_result_or_error(resp.kind, &resp.payload).map_err(reply_err)?;
        decode_get_result_payload(payload)
            .map_err(|e| ClientError::new(ErrorCode::Protocol, format!("decode get: {e}")))
    }

    /// Delete by primary id. Returns the affected count.
    pub async fn delete(&mut self, collection: &str, id: &str) -> Result<u64> {
        let corr = self.next_corr();
        let req = build_delete_frame(corr, encode_key_payload(collection, id))
            .map_err(frame_build_err)?;
        let resp = self.exchange(&req).await?;
        let payload = expect_delete_ok_or_error(resp.kind, &resp.payload).map_err(reply_err)?;
        decode_delete_ok_affected(payload)
            .map_err(|e| ClientError::new(ErrorCode::Protocol, format!("decode delete_ok: {e}")))
    }

    /// Bulk-insert via the binary fast path. Same wire shape as
    /// `MSG_BULK_INSERT_BINARY` (0x06): typed values, no JSON
    /// encode/decode. Use this for hot inserts where the column
    /// types are known up front.
    ///
    /// `columns`: column names in fixed order.
    /// `rows`: each inner Vec must have one entry per column, in
    /// column order. Mixed types are encoded by the value writer.
    pub async fn bulk_insert_binary(
        &mut self,
        collection: &str,
        columns: &[&str],
        rows: &[Vec<BinaryValue>],
    ) -> Result<u64> {
        let wire_rows = rows
            .iter()
            .map(|row| row.iter().map(WireValue::from).collect::<Vec<_>>())
            .collect::<Vec<_>>();
        let payload = encode_bulk_binary_payload(collection, columns, &wire_rows)
            .map_err(|e| ClientError::new(ErrorCode::Protocol, e.to_string()))?;

        let corr = self.next_corr();
        let req = build_bulk_insert_binary_frame(corr, payload).map_err(frame_build_err)?;
        let resp = self.exchange(&req).await?;
        let payload = expect_bulk_ok_or_error(resp.kind, &resp.payload).map_err(reply_err)?;
        decode_bulk_ok_count_payload(payload)
            .map_err(|e| ClientError::new(ErrorCode::Protocol, e.to_string()))
    }

    pub async fn ping(&mut self) -> Result<()> {
        let corr = self.next_corr();
        let req = build_ping_frame(corr).map_err(frame_build_err)?;
        let resp = self.exchange(&req).await?;
        expect_pong_reply(resp.kind).map_err(reply_err)
    }

    pub async fn close(mut self) -> Result<()> {
        if !self.usable {
            return Ok(());
        }
        let corr = self.next_corr();
        let bye = build_bye_frame(corr).map_err(frame_build_err)?;
        let _ = io::write_frame(&mut self.stream, &bye).await;
        Ok(())
    }

    fn next_corr(&mut self) -> u64 {
        let c = self.next_correlation_id;
        self.next_correlation_id = self.next_correlation_id.wrapping_add(1);
        c
    }

    async fn exchange(&mut self, request: &Frame) -> Result<Frame> {
        if !self.usable {
            return Err(ClientError::new(ErrorCode::Network, "RedWire connection has an interrupted request; open a new connection without replaying the write"));
        }
        // Cancellation or an I/O error leaves this false, including cancellation
        // halfway through writing/reading a frame. Never reuse that byte stream.
        self.usable = false;
        io::write_frame(&mut self.stream, request).await?;
        let response = io::read_frame(&mut self.stream).await?;
        if response.correlation_id != request.correlation_id
            || response.stream_id != request.stream_id
            || response.flags.contains(Flags::MORE_FRAMES)
        {
            return Err(ClientError::new(
                ErrorCode::Protocol,
                "RedWire response does not complete the expected request",
            ));
        }
        self.usable = true;
        Ok(response)
    }
}

fn param_to_redwire(value: &crate::params::Value) -> RedWireParamValue {
    match value {
        crate::params::Value::Null => RedWireParamValue::Null,
        crate::params::Value::Bool(value) => RedWireParamValue::Bool(*value),
        crate::params::Value::Int(value) => RedWireParamValue::Int(*value),
        crate::params::Value::Float(value) => RedWireParamValue::Float(*value),
        crate::params::Value::Text(value) => RedWireParamValue::Text(value.clone()),
        crate::params::Value::Bytes(value) => RedWireParamValue::Bytes(value.clone()),
        crate::params::Value::Vector(value) => RedWireParamValue::Vector(value.clone()),
        crate::params::Value::Json(value) => {
            RedWireParamValue::Json(value.to_json_string().into_bytes())
        }
        crate::params::Value::Timestamp(value) => RedWireParamValue::Timestamp(*value),
        crate::params::Value::Uuid(value) => RedWireParamValue::Uuid(*value),
    }
}

fn io_err(err: std_io::Error) -> ClientError {
    ClientError::new(ErrorCode::Network, err.to_string())
}

fn frame_build_err(err: BuildError) -> ClientError {
    ClientError::new(ErrorCode::Protocol, format!("build redwire frame: {err}"))
}

fn reply_err(err: OperationReplyError) -> ClientError {
    match err {
        OperationReplyError::Engine(message) => {
            if message.to_ascii_lowercase().contains("read-only") {
                ClientError::new(ErrorCode::ReadOnly, message)
            } else {
                ClientError::new(ErrorCode::Engine, message)
            }
        }
        OperationReplyError::UnexpectedKind { .. } => {
            ClientError::new(ErrorCode::Protocol, err.to_string())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::param_to_redwire;
    use crate::{JsonValue, Value};
    use reddb_wire::query_with_params::ParamValue as ParamWireValue;

    #[tokio::test]
    async fn typed_insert_uses_negotiated_binary_frame() {
        use super::*;
        let (client, server) = tokio::io::duplex(4096);
        let mut client = RedWireClient {
            stream: Box::pin(client),
            next_correlation_id: 1,
            usable: true,
            session_id: String::new(),
            server_features: FEATURE_TYPED_MUTATIONS,
        };
        let peer = tokio::spawn(async move {
            let mut server: Stream = Box::pin(server);
            let request = io::read_frame(&mut server)
                .await
                .expect("typed insert request");
            assert_eq!(request.kind, MessageKind::TypedInsert);
            let decoded = reddb_wire::redwire::decode_typed_insert(&request.payload)
                .expect("typed insert payload");
            assert_eq!(decoded.collection, "users");
            assert_eq!(decoded.fields.len(), 2);
            assert_eq!(decoded.fields[0].name, "name");
            assert_eq!(decoded.fields[0].value, ParamWireValue::Text("Ada".into()));
            assert_eq!(decoded.fields[1].value, ParamWireValue::Int(37));

            let payload = reddb_wire::redwire::encode_bulk_ok_payload_from_json_id_literals(
                1,
                [r#""9007199254740993""#],
            );
            let reply = reddb_wire::redwire::build_reply_frame(
                request.correlation_id,
                MessageKind::BulkOk,
                payload,
            )
            .expect("typed insert reply");
            io::write_frame(&mut server, &reply)
                .await
                .expect("write reply");
        });

        let fields = vec![
            ("name".to_string(), Value::Text("Ada".into())),
            ("age".to_string(), Value::Int(37)),
        ];
        let result = client
            .typed_insert("users", &fields)
            .await
            .expect("typed insert");
        assert_eq!(result.affected, 1);
        assert_eq!(result.rid.as_deref(), Some("9007199254740993"));
        peer.await.expect("peer");
    }

    #[tokio::test]
    async fn typed_insert_without_feature_writes_no_frame() {
        use super::*;
        let (client, server) = tokio::io::duplex(1024);
        let mut client = RedWireClient {
            stream: Box::pin(client),
            next_correlation_id: 1,
            usable: true,
            session_id: String::new(),
            server_features: 0,
        };
        let peer = tokio::spawn(async move {
            let mut server: Stream = Box::pin(server);
            let request = io::read_frame(&mut server).await.expect("next request");
            assert_eq!(request.kind, MessageKind::Ping);
            let reply = reddb_wire::redwire::build_reply_frame(
                request.correlation_id,
                MessageKind::Pong,
                Vec::new(),
            )
            .expect("pong");
            io::write_frame(&mut server, &reply)
                .await
                .expect("write pong");
        });

        let error = client
            .typed_insert("users", &[])
            .await
            .expect_err("feature is required");
        assert_eq!(error.code, ErrorCode::TypedMutationsUnsupported);
        client.ping().await.expect("connection remains usable");
        peer.await.expect("peer");
    }

    #[tokio::test]
    async fn legacy_json_query_allows_no_binds() {
        use super::*;
        let (client, server) = tokio::io::duplex(1024);
        let mut client = RedWireClient {
            stream: Box::pin(client),
            next_correlation_id: 1,
            usable: true,
            session_id: String::new(),
            server_features: 0,
        };
        let peer = tokio::spawn(async move {
            let mut server: Stream = Box::pin(server);
            let request = io::read_frame(&mut server).await.unwrap();
            assert_eq!(request.kind, MessageKind::Query);
            let reply = reddb_wire::redwire::build_reply_frame(
                request.correlation_id,
                MessageKind::Result,
                br#"{"affected":4,"rows":[]}"#.to_vec(),
            )
            .unwrap();
            io::write_frame(&mut server, &reply).await.unwrap();
        });
        let result = client
            .query_envelope_json("UPDATE users SET id=1", &[])
            .await
            .unwrap();
        assert_eq!(result["affected"], 4);
        peer.await.unwrap();
    }

    #[tokio::test]
    async fn mismatched_response_poisoning_prevents_another_request() {
        use super::*;
        let (client, server) = tokio::io::duplex(1024);
        let mut client = RedWireClient {
            stream: Box::pin(client),
            next_correlation_id: 1,
            usable: true,
            session_id: String::new(),
            server_features: 0,
        };
        let mut server: Stream = Box::pin(server);
        let peer = tokio::spawn(async move {
            let request = io::read_frame(&mut server).await.expect("request");
            let reply = reddb_wire::redwire::build_reply_frame(
                request.correlation_id + 1,
                MessageKind::Pong,
                Vec::new(),
            )
            .expect("build mismatched reply");
            io::write_frame(&mut server, &reply)
                .await
                .expect("wrong response");
            let mut byte = [0];
            assert_eq!(
                tokio::io::AsyncReadExt::read(&mut server, &mut byte)
                    .await
                    .expect("closed"),
                0
            );
        });
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            assert_eq!(
                client.ping().await.expect_err("wrong correlation").code,
                ErrorCode::Protocol
            );
            assert_eq!(
                client.ping().await.expect_err("poisoned connection").code,
                ErrorCode::Network
            );
            client
                .close()
                .await
                .expect("drop poisoned connection without another frame");
            peer.await.expect("peer task");
        })
        .await
        .expect("bounded protocol regression");
    }

    #[tokio::test]
    async fn cancellation_during_frame_write_poisoning_prevents_stream_reuse() {
        use super::*;
        // One byte fits; no reader drains it, so the first frame cannot finish.
        let (client, _peer) = tokio::io::duplex(1);
        let mut client = RedWireClient {
            stream: Box::pin(client),
            next_correlation_id: 1,
            usable: true,
            session_id: String::new(),
            server_features: 0,
        };
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(20), client.ping())
                .await
                .is_err()
        );
        assert_eq!(
            client
                .ping()
                .await
                .expect_err("partial frame cannot be reused")
                .code,
            ErrorCode::Network
        );
        client
            .close()
            .await
            .expect("close without appending a Bye frame");
    }

    #[tokio::test]
    async fn query_envelope_json_preserves_nested_ask_fields() {
        use super::*;

        let (client, server) = tokio::io::duplex(4096);
        let mut client = RedWireClient {
            stream: Box::pin(client),
            next_correlation_id: 1,
            usable: true,
            session_id: String::new(),
            server_features: FEATURE_PARAMS,
        };
        let mut server: Stream = Box::pin(server);
        let expected = serde_json::json!({
            "ok": true,
            "statement": "ask",
            "result": {
                "records": [{
                    "answer": "Only permitted rows",
                    "sources_flat": [{"urn": "urn:row:1", "payload": "allowed"}],
                    "validation": {"ok": true, "warnings": [], "errors": []}
                }]
            }
        });
        let response = serde_json::to_vec(&expected).expect("response JSON");
        let peer = tokio::spawn(async move {
            let request = io::read_frame(&mut server).await.expect("query request");
            assert_eq!(request.kind, MessageKind::QueryWithParams);
            let reply = reddb_wire::redwire::build_reply_frame(
                request.correlation_id,
                MessageKind::Result,
                response,
            )
            .expect("query reply frame");
            io::write_frame(&mut server, &reply)
                .await
                .expect("query reply");
        });

        let actual = client
            .query_envelope_json("ASK 'who is allowed?'", &[])
            .await
            .expect("canonical query envelope");

        assert_eq!(actual, expected);
        peer.await.expect("peer task");
    }

    #[test]
    fn param_to_redwire_preserves_all_wire_variants() {
        let uuid = [0x11; 16];
        let cases = vec![
            (Value::Null, ParamWireValue::Null),
            (Value::Bool(true), ParamWireValue::Bool(true)),
            (Value::Int64(42), ParamWireValue::Int(42)),
            (Value::Float(1.5), ParamWireValue::Float(1.5)),
            (
                Value::Text("Ada".into()),
                ParamWireValue::Text("Ada".into()),
            ),
            (
                Value::Bytes(vec![0xde, 0xad]),
                ParamWireValue::Bytes(vec![0xde, 0xad]),
            ),
            (
                Value::Vector(vec![0.25, 0.5]),
                ParamWireValue::Vector(vec![0.25, 0.5]),
            ),
            (
                Value::Json(JsonValue::object([("role", JsonValue::string("admin"))])),
                ParamWireValue::Json(br#"{"role":"admin"}"#.to_vec()),
            ),
            (
                Value::Timestamp(1_700_000_000),
                ParamWireValue::Timestamp(1_700_000_000),
            ),
            (Value::Uuid(uuid), ParamWireValue::Uuid(uuid)),
        ];

        for (input, expected) in cases {
            assert_eq!(param_to_redwire(&input), expected);
        }
    }
}
