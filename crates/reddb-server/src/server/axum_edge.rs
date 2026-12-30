//! Async HTTP edge on axum/hyper (issue #931, PRD #930, ADR 0036).
//!
//! Replaces the thread-per-connection HTTP backend with an async
//! axum/hyper service running on a tokio runtime. The execution engine
//! stays 100% synchronous and disk-backed; the transport edge bridges to
//! it via `spawn_blocking`, exactly as the RedWire session bridges
//! async-transport ↔ sync-engine.
//!
//! What is re-homed here, unchanged in behaviour:
//!   * Routing and handlers — reached through the existing
//!     [`RedDBServer::route`] (buffered) and
//!     [`RedDBServer::try_route_streaming`] (NDJSON/SSE) entry points.
//!   * The single CORS choke point — buffered responses get the
//!     [`super::transport::cors_header_pairs`] set applied here; streaming
//!     heads carry it inline (written by the sync emitters) and are
//!     forwarded verbatim.
//!   * The `HeaderEscapeGuard` — guard-validated `extra_headers` ride
//!     through onto the hyper response.
//!
//! What is retired: the `serve_on` accept loop that spawned one OS thread
//! per connection and the `(2*num_cpus).clamp(8,256)` thread cap. Idle
//! keep-alive connections are now cheap tokio tasks that hold neither a
//! thread nor an admission slot — the connection limiter is applied per
//! in-flight request, not per connection.

use std::io::{self, Write};
use std::sync::Arc;

use axum::body::Body;
use axum::extract::State;
use axum::response::Response;
use bytes::Bytes;
use tokio::sync::{mpsc, oneshot};
use tokio_stream::wrappers::ReceiverStream;

use hyper_util::rt::{TokioExecutor, TokioIo, TokioTimer};
use hyper_util::server::conn::auto::Builder as AutoConnBuilder;
use hyper_util::service::TowerToHyperService;
use std::time::{Duration, Instant};

use super::http_connection_limiter::HttpConnectionPermit;
use super::http_handler_metrics::{HttpRejectReason, HttpTransport};
use super::http_principal_limiter::{PrincipalCapExceeded, PrincipalInflightPermit};
use super::transport::{
    cors_header_pairs, find_header_end, json_error, query_for_path, HttpRequest, HttpResponse,
};
use super::RedDBServer;
use crate::runtime::node_load_telemetry::ConnectionTransport;
use crate::storage::query::nesting::STATEMENT_STACK_BYTES;
use crate::transport::execution_admission::{
    ExecutionAdmissionError, ExecutionPermit, PreAuthPermit, Registration, TransactionPermit,
};
use crate::transport::ingress_connection::IngressConnection;
use crate::transport::overload::{
    problem_json, render_pre_auth_overload_problem, render_transaction_overload_problem,
    OverloadReason, OverloadSnapshot,
};

/// Bounded buffer between the sync streaming producer (running on the
/// `spawn_blocking` pool) and the async hyper body. Small enough to apply
/// backpressure to a slow producer, large enough to avoid ping-ponging
/// the blocking thread on every frame.
const STREAM_CHANNEL_DEPTH: usize = 16;

// Enter on the blocking thread, so the executor event inherits the two
// preceding waits without carrying request text or holding a span across await.
fn query_worker_span(wait: Duration, dispatch: Duration) -> tracing::span::EnteredSpan {
    tracing::trace_span!(
        target: "reddb::http::query",
        "buffered_query",
        admission_us = wait.as_micros() as u64,
        dispatch_us = dispatch.as_micros() as u64,
    )
    .entered()
}

/// The admission gate limits running calls, but a blocking worker can hand its
/// permit to another request before Tokio counts that thread as idle. Bursts of
/// short calls can therefore grow the default pool to hundreds of threads.
///
/// Use only the blocking pool of a driverless runtime. Threads start on demand.
/// Streams can outlive their execution permits and health checks bypass the
/// gate entirely, so neither can take a thread reserved for buffered calls.
#[derive(Default)]
pub(super) struct BufferedPool(std::sync::OnceLock<io::Result<tokio::runtime::Runtime>>);

impl BufferedPool {
    fn runtime(&self, workers: usize) -> &io::Result<tokio::runtime::Runtime> {
        // Direct pulls run on the same worker until the queue drains.
        // No spare handoff thread is needed per execution slot.
        const TOKIO_BLOCKING_CEILING: usize = 512;
        self.0.get_or_init(|| {
            let limit = workers.min(TOKIO_BLOCKING_CEILING);
            tokio::runtime::Builder::new_current_thread()
                .thread_stack_size(STATEMENT_STACK_BYTES)
                .max_blocking_threads(limit)
                .thread_name("red-http-buffer")
                .build()
        })
    }
}

impl Drop for BufferedPool {
    fn drop(&mut self) {
        // The last server clone can be dropped by an async connection task.
        if let Some(Ok(runtime)) = self.0.take() {
            runtime.shutdown_background();
        }
    }
}

/// Build the per-connection hyper server with HTTP/1 half-close support.
///
/// Many RedDB HTTP clients (and the e2e tests) send a request, then
/// `shutdown(Write)` their socket while waiting for the response — the
/// classic `Connection: close` request/response pattern the retired
/// thread-per-connection loop served fine. hyper defaults to aborting a
/// connection with "closed before message completed" the moment it sees
/// EOF on the read half, so `half_close(true)` is required to let the
/// server finish writing the response after the client closes its write
/// side.
fn connection_builder() -> AutoConnBuilder<TokioExecutor> {
    let mut builder = AutoConnBuilder::new(TokioExecutor::new());
    // hyper's own timeouts are inert unless a timer is installed, so
    // `header_read_timeout` below only takes effect with this line present.
    // Without it a client could open a connection and never send a request
    // line, holding the socket (and, on the TLS listener, a handshake slot)
    // for as long as it liked.
    builder.http1().half_close(true).timer(TokioTimer::new());
    builder
        .http1()
        .header_read_timeout(Some(HEADER_READ_TIMEOUT));
    builder
        .http2()
        .timer(TokioTimer::new())
        .keep_alive_interval(Some(HTTP2_KEEPALIVE_INTERVAL))
        .keep_alive_timeout(HTTP2_KEEPALIVE_TIMEOUT)
        .max_concurrent_streams(Some(MAX_CONCURRENT_HTTP2_STREAMS));
    builder
}

/// How long a connection may take to send its complete request head.
const HEADER_READ_TIMEOUT: Duration = Duration::from_secs(30);

/// How long the TLS handshake may take before the connection is dropped.
/// The handshake runs before any request exists, so it is not covered by the
/// per-request handler deadline or by the in-flight caps.
const TLS_HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(15);

/// HTTP/2 keepalive ping cadence and the grace period for a reply. Without
/// these a half-open connection is only reclaimed by the OS.
const HTTP2_KEEPALIVE_INTERVAL: Duration = Duration::from_secs(60);
const HTTP2_KEEPALIVE_TIMEOUT: Duration = Duration::from_secs(20);

/// Per-connection HTTP/2 stream ceiling. Bounds how much concurrent work a
/// single connection can open before the in-flight caps see it.
const MAX_CONCURRENT_HTTP2_STREAMS: u32 = 256;

/// Cancels a buffered engine call if its async request future disappears before
/// observing the blocking worker's completion. Hyper may drop that future when
/// the client disconnects, so relying only on the handler timeout would strand
/// the worker and its admission permits without degrading readiness.
struct BufferedExecutionCancellation {
    cancellation: crate::runtime::query_budget::RequestCancellation,
    ticket: Option<Arc<crate::runtime::execution_watchdog::ExecutionTicket>>,
    queued: Option<Registration>,
    armed: bool,
}

impl BufferedExecutionCancellation {
    fn new(
        cancellation: crate::runtime::query_budget::RequestCancellation,
        ticket: Option<Arc<crate::runtime::execution_watchdog::ExecutionTicket>>,
    ) -> Self {
        Self {
            cancellation,
            ticket,
            queued: None,
            armed: true,
        }
    }

    fn cancel_if_running(&mut self) {
        if !self.armed {
            return;
        }
        self.armed = false;
        if self.cancel_queued() {
            return;
        }
        if let Some(ticket) = self
            .ticket
            .as_ref()
            .filter(|ticket| ticket.mark_timed_out())
        {
            ticket.report_until_settled();
            self.cancellation.cancel();
        }
    }

    fn cancel_queued(&mut self) -> bool {
        self.queued.take().is_some_and(|mut queued| queued.cancel())
    }

    fn disarm(&mut self) {
        if let Some(queued) = &mut self.queued {
            queued.disarm();
        }
        self.armed = false;
    }
}

impl Drop for BufferedExecutionCancellation {
    fn drop(&mut self) {
        self.cancel_if_running();
    }
}

/// State threaded into the axum fallback handler. Carries a cheap clone of
/// the server plus which transport this listener represents (so reject /
/// duration metrics land in the right bucket).
#[derive(Clone)]
pub(super) struct EdgeState {
    pub(super) server: Arc<RedDBServer>,
    pub(super) transport: HttpTransport,
}

/// axum catch-all: every method + path funnels through the existing
/// router. We deliberately do not declare per-route handlers — the
/// canonical routing table lives in [`RedDBServer::route`] and must stay
/// the single source of truth.
async fn edge_fallback(State(state): State<EdgeState>, req: axum::extract::Request) -> Response {
    let response = state.server.handle_edge_request(req, state.transport).await;
    state
        .server
        .http_metrics
        .record_edge_response(state.transport, response.status().as_u16());
    response
}

impl RedDBServer {
    /// Build the axum router for one listener surface.
    ///
    /// The RedWire-over-WSS upgrade route (`/redwire`, issue #935, ADR
    /// 0036) is mounted **only** when an `Origin` allowlist is configured
    /// — default-deny. The handler itself additionally rejects the
    /// upgrade on a non-TLS edge, so even if mounted on the clear-text
    /// listener it will not run a session over `ws://`.
    fn build_edge_router(&self, transport: HttpTransport) -> axum::Router {
        let mut router = axum::Router::new().fallback(edge_fallback);
        if !self.websocket_allowed_origins().is_empty() {
            router = router.route(
                super::ws_edge::REDWIRE_WS_PATH,
                axum::routing::get(super::ws_edge::redwire_ws_upgrade),
            );
        }
        router.with_state(EdgeState {
            server: Arc::new(self.clone()),
            transport,
        })
    }

    /// Disable Nagle's algorithm on accepted HTTP/HTTPS sockets so small
    /// responses never stall behind Linux's 40 ms delayed-ACK floor (matching
    /// gRPC, RedWire, and Postgres listeners).
    fn configure_edge_tcp_stream(stream: &tokio::net::TcpStream) {
        let _ = stream.set_nodelay(true);
    }

    /// Serve the async HTTP edge on an already-bound tokio listener until
    /// the listener errors fatally. One cheap tokio task per accepted
    /// connection; hyper owns keep-alive so an idle connection is a parked
    /// future, not a thread.
    pub(crate) async fn serve_edge(
        self,
        listener: tokio::net::TcpListener,
        transport: HttpTransport,
    ) -> io::Result<()> {
        let router = self.build_edge_router(transport);
        let telemetry = self.runtime.node_load_telemetry();
        telemetry.listen(ConnectionTransport::Http);
        loop {
            let (stream, peer) = match listener.accept().await {
                Ok(pair) => pair,
                Err(err) => {
                    // Transient per-accept errors (e.g. EMFILE) should not
                    // tear the whole listener down; log and keep serving.
                    tracing::warn!(target: "reddb::http", error = %err, "accept failed");
                    continue;
                }
            };
            Self::configure_edge_tcp_stream(&stream);
            let service =
                TowerToHyperService::new(router.clone().layer(axum::Extension(peer.ip())));
            let connection = telemetry.accept(ConnectionTransport::Http);
            tokio::spawn(async move {
                let _connection = connection;
                let io = TokioIo::new(stream);
                if let Err(err) = connection_builder().serve_connection(io, service).await {
                    tracing::debug!(target: "reddb::http", error = %err, "connection closed with error");
                }
            });
        }
    }

    /// TLS variant of [`Self::serve_edge`]. Terminates rustls per
    /// connection on the tokio runtime, then serves the same router.
    pub(crate) async fn serve_edge_tls(
        self,
        listener: tokio::net::TcpListener,
        acceptor: tokio_rustls::TlsAcceptor,
        transport: HttpTransport,
    ) -> io::Result<()> {
        let router = self.build_edge_router(transport);
        let telemetry = self.runtime.node_load_telemetry();
        telemetry.listen_with_rejections(ConnectionTransport::Https);
        loop {
            let (stream, peer) = match listener.accept().await {
                Ok(pair) => pair,
                Err(err) => {
                    tracing::warn!(target: "reddb::http_tls", error = %err, "accept failed");
                    continue;
                }
            };
            Self::configure_edge_tcp_stream(&stream);
            let acceptor = acceptor.clone();
            let service =
                TowerToHyperService::new(router.clone().layer(axum::Extension(peer.ip())));
            let stream = IngressConnection {
                stream,
                _connection: telemetry.accept(ConnectionTransport::Https),
            };
            let telemetry = Arc::clone(telemetry);
            let pre_auth = self.execution_admission.pre_auth().clone();
            tokio::spawn(async move {
                let pre_auth_permit = match tokio::time::timeout(
                    TLS_HANDSHAKE_TIMEOUT,
                    pre_auth.acquire_if_enabled(),
                )
                .await
                {
                    Ok(Ok(permit)) => permit,
                    Ok(Err(_)) => {
                        telemetry.reject(ConnectionTransport::Https);
                        tracing::warn!(
                            target: "reddb::http_tls",
                            "TLS handshake shed by pre-auth admission shield"
                        );
                        return;
                    }
                    Err(_elapsed) => {
                        pre_auth.record_timeout_shed();
                        telemetry.reject(ConnectionTransport::Https);
                        tracing::warn!(
                            target: "reddb::http_tls",
                            timeout_secs = TLS_HANDSHAKE_TIMEOUT.as_secs(),
                            "TLS pre-auth admission timed out"
                        );
                        return;
                    }
                };
                // A peer that opens a socket and then stalls mid-handshake
                // used to pin this task forever: `accept` has no deadline of
                // its own, and nothing downstream had started yet, so no
                // request timeout or in-flight cap applied.
                let accepted =
                    tokio::time::timeout(TLS_HANDSHAKE_TIMEOUT, acceptor.accept(stream)).await;
                // Release pre-auth slot immediately after handshake completes;
                // never hold it across keep-alive requests on the TLS stream.
                drop(pre_auth_permit);
                match accepted {
                    Ok(Ok(tls_stream)) => {
                        let io = TokioIo::new(tls_stream);
                        // Hand the live TLS stream to axum after a successful /redwire upgrade.
                        if let Err(err) = connection_builder()
                            .serve_connection_with_upgrades(io, service)
                            .await
                        {
                            tracing::debug!(target: "reddb::http_tls", error = %err, "connection closed with error");
                        }
                    }
                    Ok(Err(err)) => {
                        telemetry.reject(ConnectionTransport::Https);
                        tracing::warn!(target: "reddb::http_tls", error = %err, "TLS handshake failed");
                    }
                    Err(_elapsed) => {
                        telemetry.reject(ConnectionTransport::Https);
                        tracing::warn!(
                            target: "reddb::http_tls",
                            timeout_secs = TLS_HANDSHAKE_TIMEOUT.as_secs(),
                            "TLS handshake timed out"
                        );
                    }
                }
            });
        }
    }

    /// Adapt a std listener (as the CLI and tests hand us) into a tokio
    /// listener and serve the clear-text edge.
    pub(crate) async fn serve_edge_on_std(
        self,
        listener: std::net::TcpListener,
        transport: HttpTransport,
    ) -> io::Result<()> {
        listener.set_nonblocking(true)?;
        let listener = tokio::net::TcpListener::from_std(listener)?;
        self.serve_edge(listener, transport).await
    }

    /// Serve the clear-text HTTP edge on a std listener until `shutdown`
    /// fires, then drop the listener immediately so tests can restart a new
    /// server on the exact same port and database file.
    pub(crate) async fn serve_edge_until_shutdown_on_std(
        self,
        listener: std::net::TcpListener,
        transport: HttpTransport,
        mut shutdown: oneshot::Receiver<()>,
    ) -> io::Result<()> {
        listener.set_nonblocking(true)?;
        let listener = tokio::net::TcpListener::from_std(listener)?;
        let router = self.build_edge_router(transport);
        let telemetry = self.runtime.node_load_telemetry();
        telemetry.listen(ConnectionTransport::Http);
        loop {
            let accepted = tokio::select! {
                _ = &mut shutdown => return Ok(()),
                result = listener.accept() => result,
            };
            let (stream, peer) = match accepted {
                Ok(pair) => pair,
                Err(err) => {
                    tracing::warn!(target: "reddb::http", error = %err, "accept failed");
                    continue;
                }
            };
            Self::configure_edge_tcp_stream(&stream);
            let service =
                TowerToHyperService::new(router.clone().layer(axum::Extension(peer.ip())));
            let connection = telemetry.accept(ConnectionTransport::Http);
            tokio::spawn(async move {
                let _connection = connection;
                let io = TokioIo::new(stream);
                if let Err(err) = connection_builder().serve_connection(io, service).await {
                    tracing::debug!(target: "reddb::http", error = %err, "connection closed with error");
                }
            });
        }
    }

    /// Adapt a std listener and serve the TLS edge.
    pub(crate) async fn serve_edge_tls_on_std(
        self,
        listener: std::net::TcpListener,
        acceptor: tokio_rustls::TlsAcceptor,
        transport: HttpTransport,
    ) -> io::Result<()> {
        listener.set_nonblocking(true)?;
        let listener = tokio::net::TcpListener::from_std(listener)?;
        self.serve_edge_tls(listener, acceptor, transport).await
    }

    /// Serve a single accepted connection to completion (used by
    /// `serve_one_on`). The connection may carry multiple keep-alive
    /// requests; it returns when the peer closes.
    pub(crate) async fn serve_edge_one(self, stream: tokio::net::TcpStream) {
        Self::configure_edge_tcp_stream(&stream);
        let _connection = self
            .runtime
            .node_load_telemetry()
            .accept(ConnectionTransport::Http);
        let router = self.build_edge_router(HttpTransport::Http);
        let router = match stream.peer_addr() {
            Ok(peer) => router.layer(axum::Extension(peer.ip())),
            Err(_) => router,
        };
        let service = TowerToHyperService::new(router);
        let io = TokioIo::new(stream);
        if let Err(err) = connection_builder().serve_connection(io, service).await {
            tracing::debug!(target: "reddb::http", error = %err, "connection closed with error");
        }
    }

    /// Per-request entry: parse → admit → dispatch (buffered or
    /// streaming) → record duration. Mirrors the cross-cutting concerns
    /// the old `handle_connection` thread carried (limiter, handler
    /// deadline, metrics), minus the per-connection OS thread.
    async fn handle_edge_request(
        self: &Arc<Self>,
        req: axum::extract::Request,
        transport: HttpTransport,
    ) -> Response {
        let started = std::time::Instant::now();
        let peer = req.extensions().get::<std::net::IpAddr>().copied();
        let request = match read_edge_request(req, self.options.max_body_bytes).await {
            Ok(request) => request,
            Err(response) => return response,
        };

        let is_health_request = uses_health_capacity(&request);

        // Admission control is now per in-flight request, not per
        // connection: an idle keep-alive connection holds no slot, so the
        // cap no longer bounds connection count (issue #931 / AC #4).
        //
        // Exact GET health probes use a separate bounded reserve so query
        // saturation cannot evict a healthy process from its EndpointSlice.
        // Every other request passes through two gates, in order:
        //   1. Global query cap — bounds normal in-flight work (async
        //      backpressure). Exhaustion is a server-wide 503 for normal
        //      callers.
        //   2. Per-principal cap (issue #934) — bounds any *single*
        //      caller's share so one abusive principal can't drain the
        //      global cap and starve the rest. Over-cap is a structured
        //      429 carrying the principal's limit/current so it can back
        //      off precisely. Checked second: there is no point telling a
        //      caller "you're over your share" when the server has no room
        //      for anyone.
        let limiter = if is_health_request {
            &self.health_limiter
        } else {
            &self.http_limiter
        };
        let permit = match limiter.try_acquire() {
            Some(permit) => permit,
            None => {
                self.http_metrics
                    .record_reject(transport, HttpRejectReason::CapExhausted);
                let reason = if is_health_request {
                    OverloadReason::HealthReserveExhausted
                } else {
                    OverloadReason::GlobalInflightExhausted
                };
                return self.reject_capacity_response(reason, limiter.cap(), limiter.current());
            }
        };

        let principal_permit = if is_health_request {
            None
        } else {
            let principal = super::routing::principal_for(&request.headers);
            match self.principal_limiter.try_acquire(&principal) {
                Ok(principal_permit) => Some(principal_permit),
                Err(err) => {
                    // Drop the global permit before returning so the slot this
                    // refused caller briefly held is freed immediately.
                    drop(permit);
                    self.http_metrics
                        .record_reject(transport, HttpRejectReason::PrincipalCapExhausted);
                    return self.reject_principal_response(&err);
                }
            }
        };

        let response = if self.is_streaming_request(&request) {
            self.serve_streaming_request(
                request,
                peer,
                permit,
                principal_permit,
                transport,
                started,
            )
            .await
        } else {
            self.serve_buffered_request(
                request,
                peer,
                permit,
                principal_permit,
                transport,
                is_health_request,
                started,
            )
            .await
        };
        if response.extensions().get::<AskStream>().is_none() {
            self.http_metrics
                .record_duration(transport, started.elapsed().as_secs_f64());
        }
        response
    }

    /// Buffered (non-streaming) path: run the synchronous router on the
    /// blocking pool, bounded by the per-handler deadline.
    async fn serve_buffered_request(
        self: &Arc<Self>,
        request: HttpRequest,
        peer: Option<std::net::IpAddr>,
        permit: HttpConnectionPermit,
        principal_permit: Option<PrincipalInflightPermit>,
        transport: HttpTransport,
        is_health_request: bool,
        started: Instant,
    ) -> Response {
        let is_admin_bypass_request = is_health_request
            || request.path == "/metrics"
            || request.path.starts_with("/admin/")
            || request.path.starts_with("/v1/_admin/");
        let is_login_request = super::handlers_auth::is_password_login_path(&request.path);

        // Acquire pre-auth or transaction-grain admission permits *before*
        // taking a blocking execution slot so queued callers wait cheaply on
        // the async FIFO gate instead of pinning engine worker threads.
        let mut pre_auth_permit: Option<PreAuthPermit> = None;
        let mut txn_permit: Option<TransactionPermit> = None;
        if is_admin_bypass_request {
            // Health probes and `/metrics` use the reserved admin bypass pool
            // so saturated tenant queues never starve liveness or scraping.
            txn_permit = self
                .execution_admission
                .transaction_gate()
                .try_acquire_admin_bypass_if_enabled()
                .ok()
                .flatten();
        } else if is_login_request {
            let remaining = self.handler_timeout.saturating_sub(started.elapsed());
            let gate = self.execution_admission.pre_auth();
            match tokio::time::timeout(remaining, gate.acquire_if_enabled()).await {
                Ok(Ok(p)) => pre_auth_permit = p,
                Ok(Err(ExecutionAdmissionError::QueueFull)) => {
                    return self.reject_pre_auth_storm(transport);
                }
                Ok(Err(ExecutionAdmissionError::Closed)) => return internal_error_response(),
                Err(_) => {
                    gate.record_timeout_shed();
                    return self.reject_pre_auth_storm(transport);
                }
            }
        } else {
            let remaining = self.handler_timeout.saturating_sub(started.elapsed());
            let gate = self.execution_admission.transaction_gate();
            match tokio::time::timeout(remaining, gate.acquire_if_enabled()).await {
                Ok(Ok(p)) => txn_permit = p,
                Ok(Err(ExecutionAdmissionError::QueueFull)) => {
                    return self.reject_transaction_gate(transport, false);
                }
                Ok(Err(ExecutionAdmissionError::Closed)) => return internal_error_response(),
                Err(_) => {
                    gate.record_timeout_rejection();
                    return self.reject_transaction_gate(transport, true);
                }
            }
        }

        let latency_sensitive = self.request_uses_latency_reserve(&request);
        let pool = if is_health_request {
            None
        } else {
            match self.buffered_pool.runtime(self.http_execution_workers()) {
                Ok(pool) => Some(pool),
                Err(_) => return internal_error_response(),
            }
        };
        let server = self.clone();
        let execution_ticket =
            (!is_health_request).then(|| self.runtime.execution_watchdog().start());
        if let Some(ticket) = &execution_ticket {
            ticket.set_origin(format!(
                "HTTP {} {}",
                request.method,
                loggable_path(&request.path)
            ));
        }
        let worker_ticket = execution_ticket.clone();
        // Also settle the ticket when the queued closure is discarded before
        // entering the router (disconnect or an elapsed queue deadline).
        let completion = worker_ticket.as_ref().map(|ticket| ticket.completion());
        let cancellation = crate::runtime::query_budget::RequestCancellation::new();
        let worker_cancellation = cancellation.clone();
        let mut execution_cancellation =
            BufferedExecutionCancellation::new(cancellation, execution_ticket);
        let submitted = (request.method == "POST"
            && request.path == "/query"
            && tracing::enabled!(target: "reddb::http::query", tracing::Level::TRACE))
        .then(Instant::now);
        let ask = request.method == "POST"
            && matches!(
                request.path.as_str(),
                "/ai/ask" | "/v1/ai/ask" | "/ai/ask/stream"
            );
        let stream_ask = ask
            && (request.path == "/ai/ask/stream"
                || request.headers.get("accept").is_some_and(|accept| {
                    accept
                        .split(',')
                        .any(|item| item.trim().eq_ignore_ascii_case("text/event-stream"))
                }));
        let (progress, events) = if stream_ask {
            let (tx, rx) = mpsc::channel(STREAM_CHANNEL_DEPTH);
            (Some(tx), Some(rx))
        } else {
            (None, None)
        };
        let execute = move |execution_permit: Option<ExecutionPermit>| {
            let _peer = crate::runtime::execution_context::RequestPeerGuard::install(peer);
            if let Some(permit) = &execution_permit {
                server
                    .http_metrics
                    .record_queue_wait(transport, permit.wait().as_secs_f64());
            }
            let _query_span = submitted
                .zip(execution_permit.as_ref())
                .map(|(at, permit)| {
                    query_worker_span(permit.wait(), at.elapsed().saturating_sub(permit.wait()))
                });
            let _execution_completion = completion;
            let _label_scope = worker_ticket.as_ref().map(|ticket| ticket.label_scope());
            let _cancellation_scope = worker_cancellation.install();
            // Both the global and per-principal permits are held for the
            // duration of the engine call and released when this closure
            // returns — so the per-principal slot is occupied for exactly
            // as long as the request is in flight.
            let _permit = permit;
            let _principal_permit = principal_permit;
            let _txn_permit = txn_permit;
            let _pre_auth_permit = pre_auth_permit;
            let _execution_permit = execution_permit;
            // Test-only hook (shared with the retired sync path): a slow
            // injection keeps the request in flight while it sleeps, so an
            // integration test can saturate the per-principal cap with a
            // handful of concurrent requests instead of racing real load.
            // The atomic is 0 in production, so this is a single relaxed
            // load on the hot path.
            // Finite delays retain the legacy health-deadline test contract.
            // Only the deterministic blocking gate stays query-scoped so a
            // readiness probe can observe the stalled worker.
            if !is_health_request || !server.test_slow_inject_is_blocking_gate() {
                server.apply_test_slow_inject();
            }
            match progress {
                Some(sender) => {
                    let (response, streamed) =
                        crate::runtime::ask_progress::with_events(sender, || {
                            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                                server.route_with_connection(request)
                            }))
                            .unwrap_or_else(|_| json_error(500, "ASK interrupted"))
                        });
                    if streamed {
                        server
                            .http_metrics
                            .record_duration(transport, started.elapsed().as_secs_f64());
                        if response.status != 200 {
                            server.http_metrics.record_ask_stream_error(transport);
                        }
                    } else {
                        server
                            .http_request_metrics()
                            .record("POST", "/ai/ask", response.status);
                    }
                    response
                }
                None => server.route(request),
            }
        };
        let (reply, join) = oneshot::channel();
        if let Some(pool) = pool {
            // Keep nested async operations on the listener's I/O and timer drivers.
            let listener = tokio::runtime::Handle::current();
            let timeout = self.handler_timeout;
            let queued =
                self.execution_admission
                    .submit(latency_sensitive, pool.handle(), move |slot| {
                        let _context = listener.enter();
                        if started.elapsed() >= timeout {
                            drop(slot);
                            let _ = reply.send(None);
                            return;
                        }
                        let _ = reply.send(Some(execute(Some(slot))));
                    });
            match queued {
                Ok(registered) => execution_cancellation.queued = Some(registered),
                Err(err) => {
                    execution_cancellation.disarm();
                    return match err {
                        ExecutionAdmissionError::QueueFull => {
                            self.reject_buffered_queue(transport, false)
                        }
                        ExecutionAdmissionError::Closed => internal_error_response(),
                    };
                }
            }
        } else {
            tokio::task::spawn_blocking(move || {
                let _ = reply.send(Some(execute(None)));
            });
        }
        let remaining = self.handler_timeout.saturating_sub(started.elapsed());
        let result = if let Some(mut events) = events {
            let first = match tokio::time::timeout(remaining, events.recv()).await {
                Ok(event) => event,
                Err(_) if execution_cancellation.cancel_queued() => {
                    execution_cancellation.disarm();
                    return self.reject_buffered_queue(transport, true);
                }
                Err(_) => events.recv().await,
            };
            if let Some(first) = first {
                self.http_request_metrics().record("POST", "/ai/ask", 200);
                return ask_event_stream(first, events, join, execution_cancellation);
            }
            drop(events);
            Ok(join.await)
        } else {
            let mut join = join;
            match tokio::time::timeout(remaining, &mut join).await {
                Err(_) if ask => {
                    if execution_cancellation.cancel_queued() {
                        execution_cancellation.disarm();
                        return self.reject_buffered_queue(transport, true);
                    }
                    Ok(join.await)
                }
                result => result,
            }
        };
        match result {
            Ok(Ok(None)) => {
                execution_cancellation.disarm();
                self.reject_buffered_queue(transport, true)
            }
            Ok(Ok(Some(response))) => {
                execution_cancellation.disarm();
                buffered_response_to_axum(response)
            }
            Ok(Err(_join_err)) => {
                execution_cancellation.disarm();
                internal_error_response()
            }
            Err(_elapsed) => {
                if execution_cancellation.cancel_queued() {
                    execution_cancellation.disarm();
                    return self.reject_buffered_queue(transport, true);
                }
                // Dropping the reply receiver does not stop running work.
                // Signal the transport-neutral query budget so cooperative
                // engine checkpoints unwind the worker and release both
                // admission permits instead of leaving capacity stranded.
                execution_cancellation.cancel_if_running();
                self.http_metrics
                    .record_reject(transport, HttpRejectReason::HandlerTimeout);
                self.reject_capacity_response(
                    OverloadReason::HandlerDeadlineExceeded,
                    self.handler_timeout.as_millis().min(usize::MAX as u128) as usize,
                    started.elapsed().as_millis().min(usize::MAX as u128) as usize,
                )
            }
        }
    }

    fn reject_transaction_gate(&self, transport: HttpTransport, timed_out: bool) -> Response {
        let metric = if timed_out {
            HttpRejectReason::ExecutionQueueTimeout
        } else {
            HttpRejectReason::ExecutionQueueFull
        };
        self.http_metrics.record_reject(transport, metric);
        let body = render_transaction_overload_problem(
            self.execution_admission.transaction_gate().snapshot(),
            self.retry_after_secs,
        );
        self.overload_503_response(body, true)
    }

    fn reject_pre_auth_storm(&self, transport: HttpTransport) -> Response {
        self.http_metrics
            .record_reject(transport, HttpRejectReason::ExecutionQueueFull);
        let body = render_pre_auth_overload_problem(
            self.execution_admission.pre_auth().snapshot(),
            self.retry_after_secs,
        );
        self.overload_503_response(body, true)
    }

    fn overload_503_response(&self, body: String, include_retry_after: bool) -> Response {
        let mut builder = Response::builder()
            .status(503)
            .header(http::header::CONTENT_TYPE, "application/json");
        if include_retry_after {
            builder = builder.header(http::header::RETRY_AFTER, self.retry_after_secs.to_string());
        }
        for (name, value) in cors_header_pairs() {
            builder = builder.header(name, value);
        }
        builder
            .body(Body::from(body))
            .unwrap_or_else(|_| internal_error_response())
    }

    fn reject_buffered_queue(&self, transport: HttpTransport, timed_out: bool) -> Response {
        let (metric, reason) = if timed_out {
            (
                HttpRejectReason::ExecutionQueueTimeout,
                OverloadReason::ExecutionQueueTimeout,
            )
        } else {
            (
                HttpRejectReason::ExecutionQueueFull,
                OverloadReason::ExecutionQueueFull,
            )
        };
        self.http_metrics.record_reject(transport, metric);
        let gate = &self.execution_admission;
        self.reject_capacity_response(
            reason,
            gate.active_max().saturating_add(gate.queued_max()),
            gate.active().saturating_add(gate.queued()),
        )
    }

    /// Streaming path (NDJSON / SSE): the synchronous streaming handler
    /// writes a complete raw HTTP/1.1 response into a [`StreamSink`] on
    /// the blocking pool; the sink parses the head and de-frames the body
    /// into an async stream that hyper re-frames onto the wire. A buffered
    /// refusal (auth/quota/capacity/unsupported-statement) is detected by
    /// its `Content-Length` framing and served as a non-streamed response,
    /// preserving the existing wire contract.
    async fn serve_streaming_request(
        &self,
        request: HttpRequest,
        peer: Option<std::net::IpAddr>,
        permit: HttpConnectionPermit,
        principal_permit: Option<PrincipalInflightPermit>,
        transport: HttpTransport,
        started: Instant,
    ) -> Response {
        let (txn_permit, execution_permit) = if self
            .streaming_request_uses_execution_admission(&request)
        {
            let remaining = self.handler_timeout.saturating_sub(started.elapsed());
            let txn_gate = self.execution_admission.transaction_gate();
            let txn_permit =
                match tokio::time::timeout(remaining, txn_gate.acquire_if_enabled()).await {
                    Ok(Ok(p)) => p,
                    Ok(Err(ExecutionAdmissionError::QueueFull)) => {
                        return self.reject_transaction_gate(transport, false);
                    }
                    Ok(Err(ExecutionAdmissionError::Closed)) => return internal_error_response(),
                    Err(_) => {
                        txn_gate.record_timeout_rejection();
                        return self.reject_transaction_gate(transport, true);
                    }
                };
            let remaining = self.handler_timeout.saturating_sub(started.elapsed());
            let latency_sensitive = self.request_uses_latency_reserve(&request);
            let acquire = self
                .execution_admission
                .acquire_classified(latency_sensitive);
            let permit = match tokio::time::timeout(remaining, acquire).await {
                Ok(Ok(execution_permit)) => {
                    self.http_metrics
                        .record_queue_wait(transport, execution_permit.wait().as_secs_f64());
                    execution_permit
                }
                Ok(Err(ExecutionAdmissionError::QueueFull)) => {
                    drop(txn_permit);
                    self.http_metrics
                        .record_reject(transport, HttpRejectReason::ExecutionQueueFull);
                    let limit = self
                        .execution_admission
                        .active_max()
                        .saturating_add(self.execution_admission.queued_max());
                    let current = self
                        .execution_admission
                        .active()
                        .saturating_add(self.execution_admission.queued());
                    return self.reject_capacity_response(
                        OverloadReason::ExecutionQueueFull,
                        limit,
                        current,
                    );
                }
                Ok(Err(ExecutionAdmissionError::Closed)) => return internal_error_response(),
                Err(_) => {
                    drop(txn_permit);
                    self.http_metrics
                        .record_reject(transport, HttpRejectReason::ExecutionQueueTimeout);
                    let limit = self
                        .execution_admission
                        .active_max()
                        .saturating_add(self.execution_admission.queued_max());
                    let current = self
                        .execution_admission
                        .active()
                        .saturating_add(self.execution_admission.queued());
                    return self.reject_capacity_response(
                        OverloadReason::ExecutionQueueTimeout,
                        limit,
                        current,
                    );
                }
            };
            (txn_permit, Some(permit))
        } else {
            (None, None)
        };
        let (head_tx, head_rx) = oneshot::channel::<EdgeStreamResponse>();
        let server = self.clone();
        tokio::task::spawn_blocking(move || {
            // Connection/principal permits cover the whole stream. The
            // execution and transaction permits are released once engine work
            // finishes, never across idle keep-alive sockets.
            let _permit = permit;
            let _principal_permit = principal_permit;
            let _txn_permit = txn_permit;
            let _peer = crate::runtime::execution_context::RequestPeerGuard::install(peer);
            let mut sink = StreamSink::new(head_tx);
            // Errors here are connection-level (client gone / broken
            // pipe); the sync handler already wrote what it could.
            let _ = server.try_route_streaming_with_execution_permit(
                &request,
                &mut sink,
                execution_permit,
            );
            sink.finish();
        });
        match head_rx.await {
            Ok(response) => stream_response_to_axum(response),
            // The producer dropped the head sender without emitting a
            // complete response head — surface a 500 rather than hang.
            Err(_) => internal_error_response(),
        }
    }

    /// Structured 429 emitted when a principal is over its per-principal
    /// concurrent in-flight cap (issue #934). The body shape is built by
    /// [`super::routing::principal_inflight_refusal_response`] — shared with
    /// the stream-capacity refusal so clients branch on `error.code` — and
    /// converted here, which applies the canonical CORS posture and any
    /// guard-validated headers (the `Retry-After`).
    fn reject_principal_response(&self, err: &PrincipalCapExceeded) -> Response {
        let response =
            super::routing::principal_inflight_refusal_response(err, self.retry_after_secs);
        buffered_response_to_axum(response)
    }

    /// Machine-actionable 503 emitted when a bounded request or execution
    /// resource is exhausted. The legacy `error` string remains present.
    fn reject_capacity_response(
        &self,
        reason: OverloadReason,
        limit: usize,
        current: usize,
    ) -> Response {
        let body = problem_json(
            reason,
            OverloadSnapshot {
                limit,
                current,
                execution_active_limit: self.execution_admission.active_max(),
                execution_active: self.execution_admission.active(),
                execution_queue_limit: self.execution_admission.queued_max(),
                execution_queued: self.execution_admission.queued(),
            },
            self.retry_after_secs,
        );
        let mut builder = Response::builder()
            .status(503)
            .header(http::header::CONTENT_TYPE, "application/json");
        if reason != OverloadReason::HandlerDeadlineExceeded {
            builder = builder.header(http::header::RETRY_AFTER, self.retry_after_secs.to_string());
        }
        for (name, value) in cors_header_pairs() {
            builder = builder.header(name, value);
        }
        builder
            .body(Body::from(body))
            .unwrap_or_else(|_| internal_error_response())
    }
}

/// Health capacity is intentionally narrow: only the exact, read-only
/// endpoints used by process and Kubernetes probes bypass normal query
/// admission. Prefix matches or write methods must never enter the reserve.
fn uses_health_capacity(request: &HttpRequest) -> bool {
    request.method == "GET"
        && matches!(
            request.path.as_str(),
            "/health" | "/health/live" | "/health/ready" | "/health/startup"
        )
}

/// Convert an incoming axum request into the internal [`HttpRequest`] the
/// router understands, enforcing the configured body cap (413 on
/// overflow). Header names are lower-cased and values decoded lossily to
/// match the legacy `HttpRequest::read_from` parser.
async fn read_edge_request(
    req: axum::extract::Request,
    max_body_bytes: usize,
) -> Result<HttpRequest, Response> {
    let (parts, body) = req.into_parts();
    let method = parts.method.as_str().to_string();
    let path = parts.uri.path().to_string();
    let query = parts
        .uri
        .query()
        .map(|raw| query_for_path(&path, raw))
        .unwrap_or_default();

    let mut headers = std::collections::BTreeMap::<String, String>::new();
    for (name, value) in parts.headers.iter() {
        let value = String::from_utf8_lossy(value.as_bytes());
        let value = value.trim();
        if name == http::header::HeaderName::from_static("prefer")
            && super::rest::is_collection_path(&path)
        {
            if let Some(previous) = headers.get_mut("prefer") {
                previous.push(',');
                previous.push_str(value);
                continue;
            }
        }
        headers.insert(name.as_str().to_ascii_lowercase(), value.to_string());
    }
    if super::rest::is_collection_path(&path) && method == "POST" {
        if let Some(peer) = parts.extensions.get::<std::net::IpAddr>() {
            headers.insert(":rest-peer".into(), peer.to_string());
        }
    }
    headers.remove(super::handlers_auth::LOGIN_PEER_HEADER);
    if super::handlers_auth::is_password_login_path(&path)
        || super::handlers_auth::is_bootstrap_path(&path)
    {
        if let Some(peer) = parts.extensions.get::<std::net::IpAddr>() {
            headers.insert(
                super::handlers_auth::LOGIN_PEER_HEADER.into(),
                peer.to_string(),
            );
        }
    }

    let max_body_bytes =
        if super::rest::is_collection_path(&path) || super::rest::is_publication_path(&path) {
            max_body_bytes.min(super::rest::MAX_BODY_BYTES)
        } else {
            max_body_bytes
        };
    let body = match axum::body::to_bytes(body, max_body_bytes).await {
        Ok(bytes) => bytes.to_vec(),
        Err(_) => {
            return Err(buffered_response_to_axum(json_error(
                413,
                "request body exceeds configured limit",
            )))
        }
    };

    Ok(HttpRequest {
        method,
        path,
        query,
        headers,
        body,
    })
}

#[derive(Clone, Copy)]
struct AskStream;

fn ask_event_stream(
    first: crate::runtime::ask_progress::Progress,
    events: mpsc::Receiver<crate::runtime::ask_progress::Progress>,
    reply: oneshot::Receiver<Option<HttpResponse>>,
    cancellation: BufferedExecutionCancellation,
) -> Response {
    use crate::runtime::ask_progress::Progress;
    use axum::response::{
        sse::{Event, KeepAlive},
        IntoResponse, Sse,
    };
    use std::convert::Infallible;
    use tokio_stream::{self as stream, StreamExt};

    let progress = stream::iter([first])
        .chain(ReceiverStream::new(events))
        .map(|item| {
            let event = match item {
                Progress::Stage(stage) => Event::default().event("stage").data(stage),
                Progress::Tool(name) => Event::default().event("tool").data(name),
            };
            Ok::<_, Infallible>(event)
        });
    let terminal =
        stream::once((reply, cancellation)).then(|(reply, mut cancellation)| async move {
            let response = reply.await;
            cancellation.disarm();
            let event = match response {
                Ok(Some(response)) => {
                    let kind = if response.status == 200 {
                        "result"
                    } else {
                        "error"
                    };
                    Event::default()
                        .event(kind)
                        .data(String::from_utf8_lossy(&response.body))
                }
                _ => Event::default()
                    .event("error")
                    .data(r#"{"error":"ASK interrupted"}"#),
            };
            Ok(event)
        });
    let mut response = Sse::new(progress.chain(terminal))
        .keep_alive(KeepAlive::default())
        .into_response();
    for (name, value) in cors_header_pairs() {
        if let Ok(value) = value.parse() {
            response.headers_mut().insert(name, value);
        }
    }
    response.extensions_mut().insert(AskStream);
    response
        .headers_mut()
        .insert("x-accel-buffering", http::HeaderValue::from_static("no"));
    response
}

/// Build a hyper response from a buffered [`HttpResponse`], applying the
/// single CORS choke point plus any guard-validated `extra_headers`.
pub(super) fn buffered_response_to_axum(response: HttpResponse) -> Response {
    let mut builder = Response::builder()
        .status(response.status)
        .header(http::header::CONTENT_TYPE, response.content_type);
    for (name, value) in cors_header_pairs() {
        builder = builder.header(name, value);
    }
    for (name, value) in response.extra_headers {
        builder = builder.header(name, value);
    }
    builder
        .body(Body::from(response.body))
        .unwrap_or_else(|_| internal_error_response())
}

/// Build a hyper response from a parsed streaming/buffered edge response.
fn stream_response_to_axum(response: EdgeStreamResponse) -> Response {
    match response {
        EdgeStreamResponse::Buffered {
            status,
            headers,
            body,
        } => build_response(status, headers, Body::from(body)),
        EdgeStreamResponse::Streaming {
            status,
            headers,
            body,
        } => build_response(
            status,
            headers,
            Body::from_stream(ReceiverStream::new(body)),
        ),
    }
}

/// Assemble a response from a status, a forwarded header set, and a body.
/// The header set already excludes hop-by-hop headers (Connection,
/// Transfer-Encoding, Content-Length) so hyper re-derives framing itself.
fn build_response(status: u16, headers: Vec<(String, String)>, body: Body) -> Response {
    let mut builder = Response::builder().status(status);
    for (name, value) in headers {
        builder = builder.header(name, value);
    }
    builder
        .body(body)
        .unwrap_or_else(|_| internal_error_response())
}

/// The request path as it may appear in logs: an API key being revoked is
/// part of its path.
fn loggable_path(path: &str) -> std::borrow::Cow<'_, str> {
    const API_KEYS: &str = "/auth/api-keys/";
    match path.find(API_KEYS) {
        Some(start) => format!("{}:key", &path[..start + API_KEYS.len()]).into(),
        None => path.into(),
    }
}

fn internal_error_response() -> Response {
    Response::builder()
        .status(500)
        .header(http::header::CONTENT_TYPE, "application/json")
        .body(Body::from("{\"ok\":false,\"error\":\"internal error\"}"))
        .expect("static 500 response is well-formed")
}

/// Outcome the [`StreamSink`] hands back to the async edge once it has
/// parsed the response head produced by the synchronous streaming handler.
enum EdgeStreamResponse {
    /// A `Content-Length`-framed response (refusal / error) collected in
    /// full — served without chunking so a refusal stays a non-streaming
    /// response.
    Buffered {
        status: u16,
        headers: Vec<(String, String)>,
        body: Vec<u8>,
    },
    /// A chunked or close-delimited (SSE) response — head parsed, body
    /// payloads streamed through the channel.
    Streaming {
        status: u16,
        headers: Vec<(String, String)>,
        body: mpsc::Receiver<Result<Bytes, io::Error>>,
    },
}

/// How the synchronous handler framed its response body.
enum BodyFraming {
    /// `Transfer-Encoding: chunked` — de-chunk payloads and stream them.
    Chunked(ChunkDecoder),
    /// No length framing (SSE, `Connection: close` delimited) — forward
    /// raw bytes until the producer finishes.
    CloseDelimited,
}

/// Sink state machine. The synchronous streaming handlers write a complete
/// raw HTTP/1.1 response (status line, headers, body) into this `Write`;
/// the sink parses the head once, then routes the body either into a
/// collected buffer (Content-Length) or an async stream (chunked / SSE).
enum SinkState {
    /// Accumulating the response head until `\r\n\r\n`.
    Head(Vec<u8>),
    /// A `Content-Length` body being collected in full.
    Buffering {
        status: u16,
        headers: Vec<(String, String)>,
        remaining: usize,
        body: Vec<u8>,
    },
    /// A streaming body being forwarded frame-by-frame.
    Streaming {
        sender: mpsc::Sender<Result<Bytes, io::Error>>,
        framing: BodyFraming,
    },
    /// Terminal: response already dispatched, further writes ignored.
    Done,
}

/// A `std::io::Write` bridge from the synchronous streaming engine to the
/// async hyper body. See [`SinkState`] for the protocol.
struct StreamSink {
    head: Option<oneshot::Sender<EdgeStreamResponse>>,
    state: SinkState,
}

impl StreamSink {
    fn new(head: oneshot::Sender<EdgeStreamResponse>) -> Self {
        Self {
            head: Some(head),
            state: SinkState::Head(Vec::with_capacity(512)),
        }
    }

    /// Drive the state machine with a fresh slice of producer bytes.
    fn consume(&mut self, data: &[u8]) -> io::Result<()> {
        // Head phase is handled first so the borrow of `self.state` is
        // released before we transition and recurse into the body phase.
        let (head_bytes, leftover) = match &mut self.state {
            SinkState::Head(buffer) => {
                buffer.extend_from_slice(data);
                match find_header_end(buffer) {
                    Some(pos) => (buffer[..pos].to_vec(), buffer[pos + 4..].to_vec()),
                    None => return Ok(()),
                }
            }
            _ => return self.consume_body(data),
        };
        self.begin_body(&head_bytes)?;
        self.consume_body(&leftover)
    }

    /// Parse the response head and pick the body strategy.
    fn begin_body(&mut self, head_bytes: &[u8]) -> io::Result<()> {
        let (status, headers, framing) = parse_response_head(head_bytes)?;
        match framing {
            HeadFraming::ContentLength(0) => {
                if let Some(head) = self.head.take() {
                    let _ = head.send(EdgeStreamResponse::Buffered {
                        status,
                        headers,
                        body: Vec::new(),
                    });
                }
                self.state = SinkState::Done;
            }
            HeadFraming::ContentLength(remaining) => {
                self.state = SinkState::Buffering {
                    status,
                    headers,
                    remaining,
                    body: Vec::with_capacity(remaining),
                };
            }
            HeadFraming::Chunked => {
                let (sender, body) = mpsc::channel(STREAM_CHANNEL_DEPTH);
                if let Some(head) = self.head.take() {
                    let _ = head.send(EdgeStreamResponse::Streaming {
                        status,
                        headers,
                        body,
                    });
                }
                self.state = SinkState::Streaming {
                    sender,
                    framing: BodyFraming::Chunked(ChunkDecoder::new()),
                };
            }
            HeadFraming::CloseDelimited => {
                let (sender, body) = mpsc::channel(STREAM_CHANNEL_DEPTH);
                if let Some(head) = self.head.take() {
                    let _ = head.send(EdgeStreamResponse::Streaming {
                        status,
                        headers,
                        body,
                    });
                }
                self.state = SinkState::Streaming {
                    sender,
                    framing: BodyFraming::CloseDelimited,
                };
            }
        }
        Ok(())
    }

    /// Feed body bytes according to the active state.
    fn consume_body(&mut self, data: &[u8]) -> io::Result<()> {
        match std::mem::replace(&mut self.state, SinkState::Done) {
            SinkState::Buffering {
                status,
                headers,
                mut remaining,
                mut body,
            } => {
                let take = remaining.min(data.len());
                body.extend_from_slice(&data[..take]);
                remaining -= take;
                if remaining == 0 {
                    if let Some(head) = self.head.take() {
                        let _ = head.send(EdgeStreamResponse::Buffered {
                            status,
                            headers,
                            body,
                        });
                    }
                    // state remains Done
                } else {
                    self.state = SinkState::Buffering {
                        status,
                        headers,
                        remaining,
                        body,
                    };
                }
                Ok(())
            }
            SinkState::Streaming {
                sender,
                mut framing,
            } => {
                let result = forward_stream(&sender, &mut framing, data);
                if result.is_ok() {
                    self.state = SinkState::Streaming { sender, framing };
                }
                // On error the state stays Done so subsequent writes are
                // dropped; the broken-pipe error returned here unwinds the
                // synchronous handler.
                result
            }
            SinkState::Head(buffer) => {
                // Reached only if begin_body left us in Head (it never
                // does); restore and wait for more bytes.
                self.state = SinkState::Head(buffer);
                Ok(())
            }
            SinkState::Done => Ok(()),
        }
    }

    /// Called once the synchronous handler returns. Flushes a partially
    /// collected Content-Length body and drops the streaming sender so the
    /// async body terminates cleanly.
    fn finish(mut self) {
        if let SinkState::Buffering {
            status,
            headers,
            body,
            ..
        } = std::mem::replace(&mut self.state, SinkState::Done)
        {
            if let Some(head) = self.head.take() {
                let _ = head.send(EdgeStreamResponse::Buffered {
                    status,
                    headers,
                    body,
                });
            }
        }
        // Any remaining streaming sender / unsent head drops here: the
        // receiver observes end-of-stream, or (for an unsent head) the
        // oneshot resolves to Err → the edge returns a 500.
    }
}

impl Write for StreamSink {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        self.consume(data)?;
        Ok(data.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// Forward body bytes for a streaming response.
fn forward_stream(
    sender: &mpsc::Sender<Result<Bytes, io::Error>>,
    framing: &mut BodyFraming,
    data: &[u8],
) -> io::Result<()> {
    match framing {
        BodyFraming::CloseDelimited => {
            if !data.is_empty() {
                send_frame(sender, Bytes::copy_from_slice(data))?;
            }
            Ok(())
        }
        BodyFraming::Chunked(decoder) => {
            let mut frames = Vec::new();
            decoder.feed(data, &mut frames);
            for frame in frames {
                send_frame(sender, frame)?;
            }
            Ok(())
        }
    }
}

fn send_frame(sender: &mpsc::Sender<Result<Bytes, io::Error>>, frame: Bytes) -> io::Result<()> {
    sender
        .blocking_send(Ok(frame))
        .map_err(|_| io::Error::new(io::ErrorKind::BrokenPipe, "streaming client disconnected"))
}

/// Framing of a parsed response head.
enum HeadFraming {
    ContentLength(usize),
    Chunked,
    CloseDelimited,
}

/// Parse a raw HTTP/1.1 response head (status line + headers, without the
/// trailing `\r\n\r\n`). Hop-by-hop headers (`Connection`,
/// `Transfer-Encoding`, `Content-Length`) are stripped from the forwarded
/// set — hyper re-derives framing — while their values drive the framing
/// decision returned alongside.
fn parse_response_head(head: &[u8]) -> io::Result<(u16, Vec<(String, String)>, HeadFraming)> {
    let text = String::from_utf8_lossy(head);
    let mut lines = text.split("\r\n");
    let status_line = lines
        .next()
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "missing status line"))?;
    let status: u16 = status_line
        .split_whitespace()
        .nth(1)
        .and_then(|token| token.parse().ok())
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "missing status code"))?;

    let mut headers = Vec::new();
    let mut chunked = false;
    let mut content_length: Option<usize> = None;
    for line in lines {
        if line.is_empty() {
            continue;
        }
        let Some((name, value)) = line.split_once(':') else {
            continue;
        };
        let name = name.trim();
        let value = value.trim();
        match name.to_ascii_lowercase().as_str() {
            "transfer-encoding" => {
                if value.to_ascii_lowercase().contains("chunked") {
                    chunked = true;
                }
            }
            "content-length" => content_length = value.parse().ok(),
            "connection" => {}
            _ => headers.push((name.to_string(), value.to_string())),
        }
    }

    let framing = if chunked {
        HeadFraming::Chunked
    } else if let Some(length) = content_length {
        HeadFraming::ContentLength(length)
    } else {
        HeadFraming::CloseDelimited
    };
    Ok((status, headers, framing))
}

/// Incremental HTTP/1.1 chunked-transfer decoder. The producer writes
/// well-formed chunks (`<hex>\r\n<payload>\r\n` … `0\r\n\r\n`) but
/// `Write` boundaries are arbitrary, so the decoder tolerates a chunk
/// split across any number of `write` calls. Each complete chunk payload
/// is emitted as one [`Bytes`] frame, preserving the producer's flush
/// boundaries (one engine flush → one wire chunk downstream).
struct ChunkDecoder {
    state: ChunkState,
    size_line: Vec<u8>,
    remaining: usize,
    payload: Vec<u8>,
}

enum ChunkState {
    Size,
    Data,
    TrailingCrlf(usize),
    Done,
}

impl ChunkDecoder {
    fn new() -> Self {
        Self {
            state: ChunkState::Size,
            size_line: Vec::new(),
            remaining: 0,
            payload: Vec::new(),
        }
    }

    fn feed(&mut self, mut data: &[u8], frames: &mut Vec<Bytes>) {
        while !data.is_empty() {
            match self.state {
                ChunkState::Size => {
                    if let Some(idx) = data.iter().position(|&b| b == b'\n') {
                        self.size_line.extend_from_slice(&data[..idx]);
                        data = &data[idx + 1..];
                        let line = String::from_utf8_lossy(&self.size_line);
                        let hex = line.trim().split(';').next().unwrap_or("").trim();
                        let size = usize::from_str_radix(hex, 16).unwrap_or(0);
                        self.size_line.clear();
                        if size == 0 {
                            self.state = ChunkState::Done;
                        } else {
                            self.remaining = size;
                            self.payload.clear();
                            self.payload.reserve(size);
                            self.state = ChunkState::Data;
                        }
                    } else {
                        self.size_line.extend_from_slice(data);
                        data = &[];
                    }
                }
                ChunkState::Data => {
                    let take = self.remaining.min(data.len());
                    self.payload.extend_from_slice(&data[..take]);
                    data = &data[take..];
                    self.remaining -= take;
                    if self.remaining == 0 {
                        frames.push(Bytes::from(std::mem::take(&mut self.payload)));
                        self.state = ChunkState::TrailingCrlf(2);
                    }
                }
                ChunkState::TrailingCrlf(rem) => {
                    let take = rem.min(data.len());
                    data = &data[take..];
                    let left = rem - take;
                    self.state = if left == 0 {
                        ChunkState::Size
                    } else {
                        ChunkState::TrailingCrlf(left)
                    };
                }
                ChunkState::Done => data = &[],
            }
        }
    }
}

/// Build a multi-threaded tokio runtime for the primary HTTP listener.
/// The engine work runs on the shared `spawn_blocking` pool, so the edge
/// itself wants only enough workers to drive I/O.
pub(crate) fn build_edge_runtime() -> io::Result<tokio::runtime::Runtime> {
    tokio::runtime::Builder::new_multi_thread()
        .thread_stack_size(STATEMENT_STACK_BYTES)
        .enable_all()
        .build()
}

/// Build a lighter runtime for background / secondary listeners (admin /
/// metrics ports, the dual-server HTTP side, and test servers). A bounded
/// worker count keeps the thread footprint small when many listeners run
/// in one process; the synchronous engine still parallelises through
/// `spawn_blocking`.
pub(crate) fn build_background_edge_runtime() -> io::Result<tokio::runtime::Runtime> {
    tokio::runtime::Builder::new_multi_thread()
        .thread_stack_size(STATEMENT_STACK_BYTES)
        .worker_threads(2)
        // Buffered workers wake response tasks through the global queue.
        // Check it regularly even when both local queues stay busy, and
        // service sockets and deadlines between bursts of replies.
        .global_queue_interval(8)
        .event_interval(32)
        .enable_all()
        .build()
}

/// Convenience: convert an `Arc<rustls::ServerConfig>` into the tokio-rustls
/// acceptor the edge serves with.
pub(crate) fn tls_acceptor(config: Arc<rustls::ServerConfig>) -> tokio_rustls::TlsAcceptor {
    tokio_rustls::TlsAcceptor::from(config)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn logged_paths_hide_the_api_key_being_revoked() {
        for prefix in ["/auth/api-keys", "/v1/auth/api-keys"] {
            assert_eq!(
                loggable_path(&format!("{prefix}/rk_secret")),
                format!("{prefix}/:key")
            );
            assert_eq!(loggable_path(prefix), prefix);
        }
        assert_eq!(loggable_path("/query"), "/query");
    }

    #[test]
    fn buffered_reply_is_polled_before_the_local_backlog_drains() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::sync::mpsc;

        let runtime = build_background_edge_runtime().unwrap();
        // Keep one of the two I/O workers occupied so it cannot steal local work.
        let (started, occupied) = mpsc::channel();
        let (release, hold) = mpsc::channel::<()>();
        runtime.spawn(async move {
            started.send(()).unwrap();
            let _ = hold.recv();
        });
        occupied.recv().unwrap();

        let completed = Arc::new(AtomicUsize::new(0));
        let seen = Arc::clone(&completed);
        let (ready, listening) = mpsc::channel();
        let (send, reply) = oneshot::channel::<()>();
        let receiver = runtime.spawn(async move {
            ready.send(()).unwrap();
            reply.await.unwrap();
            seen.load(Ordering::Relaxed)
        });
        listening.recv().unwrap();

        // The only free worker has now polled the receiver. Fill its local queue
        // before notifying it from outside the runtime, as a buffered worker does.
        let (filled, queued) = mpsc::channel();
        let (resume, paused) = mpsc::channel::<()>();
        runtime.spawn(async move {
            for _ in 0..64 {
                let count = Arc::clone(&completed);
                tokio::spawn(async move {
                    count.fetch_add(1, Ordering::Relaxed);
                });
            }
            filled.send(()).unwrap();
            let _ = paused.recv();
        });
        queued.recv().unwrap();
        send.send(()).unwrap();
        resume.send(()).unwrap();
        let ahead = runtime.block_on(receiver).unwrap();
        release.send(()).unwrap();
        // Allow two global checks, independent of the worker's starting tick.
        assert!(ahead < 16, "{ahead} local tasks ran before the reply");
    }

    #[test]
    fn query_trace_correlates_waits_with_engine_time_without_sql_text() {
        #[derive(Clone, Default)]
        struct Output(Arc<std::sync::Mutex<Vec<u8>>>);
        impl Write for Output {
            fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
                self.0.lock().unwrap().write(bytes)
            }

            fn flush(&mut self) -> io::Result<()> {
                Ok(())
            }
        }

        let server = RedDBServer::new(crate::runtime::RedDBRuntime::in_memory().unwrap());
        let output = Output::default();
        let sink = output.clone();
        let subscriber = tracing_subscriber::fmt()
            .json()
            .with_env_filter("off,reddb::http::query=trace")
            .with_writer(move || sink.clone())
            .finish();
        tracing::subscriber::with_default(subscriber, || {
            let _span = query_worker_span(Duration::from_micros(37), Duration::from_micros(41));
            let reply = server.handle_query(br#"{"query":"SELECT 1 AS timing_marker"}"#.to_vec());
            assert_eq!(reply.status, 200);
        });
        let log = String::from_utf8(output.0.lock().unwrap().clone()).unwrap();
        assert_eq!(log.lines().count(), 1);
        assert!(log.contains(r#""admission_us":37"#));
        assert!(log.contains(r#""dispatch_us":41"#));
        assert!(log.contains(r#""engine_us":"#));
        assert!(!log.contains("timing_marker"));
    }

    #[tokio::test]
    async fn blocked_http_head_cannot_be_overtaken_by_a_runtime_peer() {
        use std::future::Future;
        use std::task::{Context, Waker};

        let server = RedDBServer::new(crate::runtime::RedDBRuntime::in_memory().unwrap())
            .with_http_execution_workers(1);
        let server = Arc::new(server);
        let pool = server.buffered_pool.runtime(1).as_ref().unwrap();
        let (ready, started) = oneshot::channel();
        let (release, wait) = oneshot::channel::<()>();
        pool.spawn_blocking(move || {
            ready.send(()).unwrap();
            let _ = wait.blocking_recv();
        });
        started.await.unwrap();
        let request = axum::http::Request::builder()
            .uri("/metrics")
            .body(Body::empty())
            .unwrap();
        let mut first = std::pin::pin!(server.handle_edge_request(request, HttpTransport::Http));
        let mut cx = Context::from_waker(Waker::noop());
        assert!(first.as_mut().poll(&mut cx).is_pending());
        // PostgreSQL tries immediate admission. RedWire and gRPC wait on
        // this same runtime gate. Neither may bypass the buffered request.
        let peer = server.runtime.execution_admission();
        assert_eq!((peer.active(), peer.queued()), (0, 1));
        assert!(peer.try_acquire_classified(false).is_none());
        assert!(peer.try_acquire_classified(true).is_none());
        let mut second = std::pin::pin!(peer.acquire());
        assert!(second.as_mut().poll(&mut cx).is_pending());
        assert_eq!((peer.active(), peer.queued()), (0, 2));
        release.send(()).unwrap();
        assert!(first.await.status().is_success());
        drop(second.await.unwrap());
        assert_eq!((peer.active(), peer.queued()), (0, 0));
    }

    #[tokio::test]
    async fn dropping_queued_http_unblocks_the_next_protocol_without_degrading_health() {
        use std::future::Future;
        use std::task::{Context, Waker};

        let server = RedDBServer::new(crate::runtime::RedDBRuntime::in_memory().unwrap())
            .with_http_execution_workers(1);
        let server = Arc::new(server);
        let peer = server.runtime.execution_admission();
        let busy = peer.acquire().await.unwrap();
        let request = axum::http::Request::builder()
            .uri("/metrics")
            .body(Body::empty())
            .unwrap();
        let mut http = Box::pin(server.handle_edge_request(request, HttpTransport::Http));
        let mut cx = Context::from_waker(Waker::noop());
        assert!(http.as_mut().poll(&mut cx).is_pending());
        let mut next = std::pin::pin!(peer.acquire_classified(false));
        assert!(next.as_mut().poll(&mut cx).is_pending());
        assert_eq!(peer.queued(), 2);
        drop(http);
        assert_eq!(peer.queued(), 1);
        assert!(server.runtime.execution_watchdog().is_ready());
        drop(busy);
        drop(next.await.unwrap());
        assert_eq!((peer.active(), peer.queued()), (0, 0));
    }

    #[tokio::test]
    async fn buffered_pool_reuses_the_two_occupied_workers_for_a_burst() {
        let pool = BufferedPool::default();
        let runtime = pool.runtime(2).as_ref().expect("blocking pool");
        let mut ids = Vec::new();
        let mut releases = Vec::new();
        for _ in 0..2 {
            let (ready, started) = oneshot::channel();
            let (release, wait) = oneshot::channel();
            releases.push(release);
            runtime.spawn_blocking(move || {
                ready
                    .send(std::thread::current().id())
                    .expect("report worker");
                let _ = wait.blocking_recv();
            });
            ids.push(started.await.expect("occupied worker"));
        }
        assert_ne!(ids[0], ids[1]);
        let burst: Vec<_> = (0..16)
            .map(|_| runtime.spawn_blocking(|| std::thread::current().id()))
            .collect();
        for release in releases {
            release.send(()).expect("release worker");
        }
        for task in burst {
            assert!(ids.contains(&task.await.expect("burst reply")));
        }
        // The last owner can also be an async connection task.
        drop(pool);
    }

    #[tokio::test]
    async fn buffered_pool_is_shared_by_clones_and_separate_from_health() {
        let runtime = crate::runtime::RedDBRuntime::in_memory().expect("runtime");
        let server = RedDBServer::new(runtime).with_http_execution_workers(1);
        let server = Arc::new(server);
        let peer = Arc::clone(&server);
        let request = |path: &str| {
            axum::http::Request::builder()
                .uri(path)
                .body(Body::empty())
                .expect("request")
        };
        let health = server
            .handle_edge_request(request("/health/live"), HttpTransport::Http)
            .await;
        assert!(health.status().is_success());
        assert!(server.buffered_pool.0.get().is_none());
        let metrics = peer
            .handle_edge_request(request("/metrics"), HttpTransport::Http)
            .await;
        assert!(metrics.status().is_success());
        assert!(server.buffered_pool.0.get().is_some());
        assert!(Arc::ptr_eq(&server.buffered_pool, &peer.buffered_pool));
        assert_eq!(server.http_execution_active(), 0);

        let resized = peer.as_ref().clone().with_http_execution_workers(2);
        assert!(resized.buffered_pool.0.get().is_none());
        assert_eq!(server.http_execution_workers(), 1);
        assert_eq!(resized.http_execution_workers(), 2);
    }

    fn drain(rx: &mut mpsc::Receiver<Result<Bytes, io::Error>>) -> Vec<Vec<u8>> {
        let mut out = Vec::new();
        while let Ok(item) = rx.try_recv() {
            out.push(item.expect("frame ok").to_vec());
        }
        out
    }

    async fn edge_request_from(path: &str, peer: std::net::IpAddr) -> HttpRequest {
        let mut request = axum::http::Request::builder()
            .method("POST")
            .uri(path)
            .header(http::header::CONTENT_TYPE, "application/json")
            .body(Body::from("{}"))
            .expect("request");
        request.extensions_mut().insert(peer);
        match read_edge_request(request, 1024).await {
            Ok(request) => request,
            Err(_) => panic!("edge request rejected"),
        }
    }

    #[tokio::test]
    async fn password_logins_carry_the_tcp_peer_for_the_source_bucket() {
        use super::super::handlers_auth::{login_peer, LOGIN_PEER_HEADER};
        let peer: std::net::IpAddr = "10.1.2.3".parse().expect("ip");
        for path in [
            "/auth/login",
            "/v1/auth/login",
            "/auth/browser/login",
            "/v1/auth/browser/login",
        ] {
            let request = edge_request_from(path, peer).await;
            assert_eq!(login_peer(&request.headers), Some(peer), "{path}");
        }
        let request = edge_request_from("/query", peer).await;
        assert!(!request.headers.contains_key(LOGIN_PEER_HEADER));
    }

    #[tokio::test]
    async fn b140_tokenless_http_bootstrap_needs_a_direct_loopback_peer() {
        if std::env::var_os("REDDB_BOOTSTRAP_TOKEN").is_some()
            || std::env::var_os("REDDB_BOOTSTRAP_TOKEN_FILE").is_some()
        {
            return;
        }
        for path in ["/auth/bootstrap", "/v1/auth/bootstrap"] {
            for (peer, forwarded, expected) in [
                (Some("203.0.113.9"), false, 403),
                (Some("10.1.2.3"), false, 403),
                (Some("::ffff:10.1.2.3"), false, 403),
                (None, false, 403),
                (Some("127.0.0.1"), true, 403),
                (Some("127.0.0.1"), false, 200),
                (Some("::1"), false, 200),
                (Some("::ffff:127.0.0.1"), false, 200),
            ] {
                let auth = Arc::new(crate::auth::AuthStore::new(crate::auth::AuthConfig {
                    enabled: true,
                    require_auth: true,
                    ..crate::auth::AuthConfig::default()
                }));
                let runtime = crate::runtime::RedDBRuntime::in_memory().expect("runtime");
                let server = RedDBServer::new(runtime).with_auth(Arc::clone(&auth));
                let mut request = axum::http::Request::builder()
                    .method("POST")
                    .uri(path)
                    .header("content-type", "application/json")
                    // A client-supplied claim must not stand in for the socket peer.
                    .header("login-peer", "127.0.0.1");
                if forwarded {
                    request = request.header("x-forwarded-for", "203.0.113.9");
                }
                let mut request = request
                    .body(axum::body::Body::from(
                        r#"{"username":"admin","password":"test-password"}"#,
                    ))
                    .expect("request");
                if let Some(peer) = peer {
                    let peer: std::net::IpAddr = peer.parse().expect("ip");
                    request.extensions_mut().insert(peer);
                }
                let request = match read_edge_request(request, 1024).await {
                    Ok(request) => request,
                    Err(_) => panic!("edge request rejected"),
                };
                let status = server.route(request).status;
                assert_eq!(status, expected, "{path} {peer:?} forwarded={forwarded}");
                assert_eq!(auth.needs_bootstrap(), expected != 200, "{path} {peer:?}");
            }
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn b172_http_policies_use_the_socket_address() {
        use crate::server::header_escape_guard::HeaderEscapeGuard;
        let auth = Arc::new(crate::auth::AuthStore::new(crate::auth::AuthConfig {
            enabled: true,
            require_auth: true,
            ..crate::auth::AuthConfig::default()
        }));
        let runtime = crate::runtime::RedDBRuntime::in_memory().expect("runtime");
        runtime
            .execute_query("CREATE TABLE b172 (id INT, note TEXT)")
            .expect("table");
        runtime
            .execute_query("INSERT INTO b172 (id, note) VALUES (1, 'canary')")
            .expect("row");
        auth.create_user("alice", "secret", crate::auth::Role::Write)
            .expect("user");
        auth.put_policy(
            crate::auth::policies::Policy::from_json_str(
                r#"{"id":"net","version":1,"statements":[
                {"effect":"allow","actions":["*"],"resources":["*"]},
                {"effect":"deny","actions":["select"],"resources":["table:b172"],
                 "condition":{"source_ip":["127.0.0.2"]}}]}"#,
            )
            .expect("policy"),
        )
        .expect("install policy");
        auth.attach_policy(
            crate::auth::store::PrincipalRef::User(crate::auth::UserId::platform("alice")),
            "net",
        )
        .expect("attach policy");
        runtime.set_auth_store(Arc::clone(&auth));
        let token = auth.authenticate("alice", "secret").expect("login").token;
        let server = Arc::new(RedDBServer::new(runtime).with_auth(auth));
        // The allowed address reads first, so a shared cached result would
        // reach the refused one.
        for accept in ["application/json", "application/x-ndjson"] {
            for (peer, forged, allowed) in [
                (Some("127.0.0.1"), "127.0.0.2", true),
                (Some("127.0.0.2"), "127.0.0.1", false),
                (Some("::ffff:127.0.0.2"), "127.0.0.1", false),
                (None, "127.0.0.1", false),
                (Some("127.0.0.1"), "127.0.0.2", true),
            ] {
                let bearer = HeaderEscapeGuard::header_value(&format!("Bearer {token}"));
                let forwarded = HeaderEscapeGuard::header_value(&format!("for={forged}"));
                let mut request = axum::http::Request::builder()
                    .method("POST")
                    .uri("/query")
                    .header(http::header::CONTENT_TYPE, "application/json")
                    .header(http::header::ACCEPT, accept)
                    .header(http::header::AUTHORIZATION, bearer.expect("bearer"))
                    .header("x-forwarded-for", forged)
                    .header("forwarded", forwarded.expect("forwarded"))
                    .body(Body::from(r#"{"query":"SELECT note FROM b172"}"#))
                    .expect("request");
                if let Some(peer) = peer {
                    let peer: std::net::IpAddr = peer.parse().expect("ip");
                    request.extensions_mut().insert(peer);
                }
                let response = server
                    .handle_edge_request(request, HttpTransport::Http)
                    .await;
                let body = axum::body::to_bytes(response.into_body(), 64 * 1024)
                    .await
                    .expect("body");
                let body = String::from_utf8_lossy(&body);
                assert_eq!(
                    body.contains("canary"),
                    allowed,
                    "{accept} {peer:?}: {body}"
                );
            }
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn ask_queued_past_deadline_releases_its_slot() {
        let server = Arc::new(
            RedDBServer::new(crate::runtime::RedDBRuntime::in_memory().unwrap())
                .with_http_execution_workers(1)
                .with_handler_timeout(Duration::from_millis(50)),
        );
        let gate = server.runtime.execution_admission();
        let busy = gate.acquire().await.unwrap();
        for path in ["/ai/ask", "/ai/ask/stream"] {
            let request = axum::http::Request::builder()
                .method("POST")
                .uri(path)
                .body(Body::from("{}"))
                .unwrap();
            let response = tokio::time::timeout(
                Duration::from_secs(3),
                server.handle_edge_request(request, HttpTransport::Http),
            )
            .await
            .unwrap();
            assert_eq!(response.status(), 503);
            assert_eq!((gate.active(), gate.queued()), (1, 0));
        }
        drop(busy);
        assert!(server.runtime.execution_watchdog().is_ready());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn ask_dropped_stream_cancels_provider_dispatch() {
        use crate::runtime::ai::transport::{AiHttpRequest, AiTransport, AiTransportConfig};
        let watchdog = crate::runtime::execution_watchdog::ExecutionWatchdog::default();
        let ticket = watchdog.start();
        let _completion = ticket.completion();
        let cancellation = crate::runtime::query_budget::RequestCancellation::new();
        let transport = {
            let _scope = cancellation.install();
            AiTransport::new(AiTransportConfig::default()).for_ask()
        };
        let (_events, rx) = mpsc::channel(1);
        let (_reply, reply_rx) = oneshot::channel();
        let response = ask_event_stream(
            crate::runtime::ask_progress::Progress::Stage("preparing"),
            rx,
            reply_rx,
            BufferedExecutionCancellation::new(cancellation, Some(ticket.clone())),
        );
        drop(response);
        let error = transport
            .request(AiHttpRequest::post_json(
                "stub",
                "http://127.0.0.1:0",
                "{}".into(),
            ))
            .await
            .unwrap_err();
        assert!(error.message.contains("query_cancelled"), "{error}");
        assert_eq!(error.attempt_count, 1);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn ask_deadline_only_applies_to_admission() {
        let server = Arc::new(
            RedDBServer::new(crate::runtime::RedDBRuntime::in_memory().unwrap())
                .with_http_execution_workers(1)
                .with_handler_timeout(Duration::from_millis(100)),
        );
        server.set_test_slow_inject_ms(240);
        let request = |path: &'static str| {
            axum::http::Request::builder()
                .method("POST")
                .uri(path)
                .header("content-type", "application/json")
                .body(Body::from("{}"))
                .unwrap()
        };
        for path in ["/ai/ask", "/v1/ai/ask", "/ai/ask/stream"] {
            let response = server
                .handle_edge_request(request(path), HttpTransport::Http)
                .await;
            assert_eq!(response.status(), 400, "{path}");
        }
        let other = server
            .handle_edge_request(request("/ai/prompt"), HttpTransport::Http)
            .await;
        assert_eq!(other.status(), 503);
        let body = axum::body::to_bytes(other.into_body(), 8192).await.unwrap();
        assert!(String::from_utf8_lossy(&body).contains("handler_deadline_exceeded"));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn ask_controls_are_validated_before_streaming() {
        let server = Arc::new(RedDBServer::new(
            crate::runtime::RedDBRuntime::in_memory().unwrap(),
        ));
        for controls in [
            r#""thread":"expired""#,
            r#""effort":"auto""#,
            r#""budget_usd":"1.0000001""#,
            r#""budget_usd":0.1"#,
            r#""budget_usd":"-1""#,
        ] {
            let request = axum::http::Request::builder()
                .method("POST")
                .uri("/ai/ask/stream")
                .header("content-type", "application/json")
                .body(Body::from(format!(
                    r#"{{"question":"q","provider":"openai",{controls}}}"#
                )))
                .unwrap();
            let response = server
                .handle_edge_request(request, HttpTransport::Http)
                .await;
            if controls.contains("thread") {
                assert!(response.status().is_client_error(), "{response:?}");
                continue;
            }
            assert_eq!(response.status(), 400);
            let body = axum::body::to_bytes(response.into_body(), 8192)
                .await
                .unwrap();
            let text = String::from_utf8_lossy(&body);
            assert!(
                text.contains("budget_usd") || text.contains("effort"),
                "{text}"
            );
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn aborted_http_future_cancels_worker_and_marks_readiness_unready() {
        let runtime = crate::runtime::RedDBRuntime::in_memory().expect("runtime");
        let server = RedDBServer::new(runtime)
            .with_http_execution_workers(1)
            .with_handler_timeout(Duration::from_secs(30));
        server.set_test_slow_inject_ms(u64::MAX);

        let request = axum::http::Request::builder()
            .method("POST")
            .uri("/query")
            .header(http::header::CONTENT_TYPE, "application/json")
            .body(Body::from(r#"{"query":"SELECT 1"}"#))
            .expect("request");
        let request_server = Arc::new(server.clone());
        let request_task = tokio::spawn(async move {
            request_server
                .handle_edge_request(request, HttpTransport::Http)
                .await
        });

        for _ in 0..100 {
            if server.http_execution_active() == 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(
            server.http_execution_active(),
            1,
            "query worker did not start"
        );

        request_task.abort();
        assert!(
            request_task
                .await
                .expect_err("request future must abort")
                .is_cancelled(),
            "request task must be cancelled"
        );
        let ready_while_worker_is_stuck = server.runtime.execution_watchdog().is_ready();

        server.set_test_slow_inject_ms(0);
        for _ in 0..100 {
            if server.http_execution_active() == 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(
            server.http_execution_active(),
            0,
            "query worker did not exit"
        );
        assert!(
            !ready_while_worker_is_stuck,
            "dropping the HTTP future must cancel and mark its blocking worker unready"
        );
        assert!(
            server.runtime.execution_watchdog().is_ready(),
            "readiness must recover after the worker exits"
        );
    }

    #[test]
    fn completed_worker_is_not_cancelled_when_request_future_drops_late() {
        let watchdog = crate::runtime::execution_watchdog::ExecutionWatchdog::default();
        let ticket = watchdog.start();
        drop(ticket.completion());

        let cancellation = crate::runtime::query_budget::RequestCancellation::new();
        let _cancellation_scope = cancellation.install();
        drop(BufferedExecutionCancellation::new(
            cancellation.clone(),
            Some(ticket.clone()),
        ));

        assert!(
            crate::runtime::query_budget::charge(0).is_ok(),
            "a completed worker must not be cancelled by a late future drop"
        );
        assert!(
            watchdog.is_ready(),
            "a completed worker must not degrade readiness"
        );
    }

    #[test]
    fn chunk_decoder_emits_one_frame_per_chunk() {
        let mut decoder = ChunkDecoder::new();
        let mut frames = Vec::new();
        // "a\r\n{\"row\":1}\n\r\n" = 0xa (10) byte payload.
        decoder.feed(b"a\r\n{\"row\":1}\n\r\n", &mut frames);
        decoder.feed(b"3\r\nend\r\n0\r\n\r\n", &mut frames);
        let decoded: Vec<String> = frames
            .iter()
            .map(|f| String::from_utf8_lossy(f).into_owned())
            .collect();
        assert_eq!(
            decoded,
            vec!["{\"row\":1}\n".to_string(), "end".to_string()]
        );
    }

    #[test]
    fn chunk_decoder_tolerates_split_writes() {
        let mut decoder = ChunkDecoder::new();
        let mut frames = Vec::new();
        // Same two chunks as above, but fed one byte at a time.
        let raw = b"a\r\n{\"row\":1}\n\r\n3\r\nend\r\n0\r\n\r\n";
        for byte in raw {
            decoder.feed(&[*byte], &mut frames);
        }
        let decoded: Vec<String> = frames
            .iter()
            .map(|f| String::from_utf8_lossy(f).into_owned())
            .collect();
        assert_eq!(
            decoded,
            vec!["{\"row\":1}\n".to_string(), "end".to_string()]
        );
    }

    #[test]
    fn parse_head_strips_hop_by_hop_and_detects_chunked() {
        let head = b"HTTP/1.1 200 OK\r\nContent-Type: application/x-ndjson\r\nTransfer-Encoding: chunked\r\nConnection: close\r\nAccess-Control-Allow-Origin: *";
        let (status, headers, framing) = parse_response_head(head).expect("parse");
        assert_eq!(status, 200);
        assert!(matches!(framing, HeadFraming::Chunked));
        // Connection + Transfer-Encoding stripped; CORS + Content-Type kept.
        assert!(headers
            .iter()
            .any(|(n, v)| n == "Content-Type" && v == "application/x-ndjson"));
        assert!(headers
            .iter()
            .any(|(n, _)| n == "Access-Control-Allow-Origin"));
        assert!(!headers
            .iter()
            .any(|(n, _)| n.eq_ignore_ascii_case("connection")));
        assert!(!headers
            .iter()
            .any(|(n, _)| n.eq_ignore_ascii_case("transfer-encoding")));
    }

    #[tokio::test]
    async fn sink_routes_content_length_refusal_as_buffered() {
        let (tx, rx) = oneshot::channel();
        let mut sink = StreamSink::new(tx);
        // A typical refusal: HttpResponse::to_http_bytes output shape.
        let body = b"{\"ok\":false,\"code\":\"x\"}";
        let head = format!(
            "HTTP/1.1 400 Bad Request\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            body.len()
        );
        sink.write_all(head.as_bytes()).unwrap();
        sink.write_all(body).unwrap();
        sink.finish();
        match rx.await.expect("head") {
            EdgeStreamResponse::Buffered {
                status,
                body: collected,
                ..
            } => {
                assert_eq!(status, 400);
                assert_eq!(collected, body);
            }
            EdgeStreamResponse::Streaming { .. } => {
                panic!("refusal must be buffered, not streamed")
            }
        }
    }

    #[tokio::test]
    async fn sink_streams_chunked_body_frames() {
        let (tx, rx) = oneshot::channel();
        // The sink uses `blocking_send`, which panics inside a tokio
        // worker — in production it runs on the `spawn_blocking` pool, so
        // drive it from a plain std thread here.
        let writer = std::thread::spawn(move || {
            let mut sink = StreamSink::new(tx);
            let head = "HTTP/1.1 200 OK\r\nContent-Type: application/x-ndjson\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n";
            sink.write_all(head.as_bytes()).unwrap();
            sink.write_all(b"5\r\nhello\r\n").unwrap();
            sink.write_all(b"5\r\nworld\r\n").unwrap();
            sink.write_all(b"0\r\n\r\n").unwrap();
            sink.finish();
        });
        let response = rx.await.expect("head");
        writer.join().unwrap();
        match response {
            EdgeStreamResponse::Streaming {
                status, mut body, ..
            } => {
                assert_eq!(status, 200);
                let frames = drain(&mut body);
                assert_eq!(frames, vec![b"hello".to_vec(), b"world".to_vec()]);
            }
            EdgeStreamResponse::Buffered { .. } => panic!("chunked body must stream"),
        }
    }

    #[tokio::test]
    async fn sink_streams_close_delimited_sse_body() {
        let (tx, rx) = oneshot::channel();
        let writer = std::thread::spawn(move || {
            let mut sink = StreamSink::new(tx);
            let head =
                "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\n\r\n";
            sink.write_all(head.as_bytes()).unwrap();
            sink.write_all(b"data: one\n\n").unwrap();
            sink.write_all(b"data: two\n\n").unwrap();
            sink.finish();
        });
        let response = rx.await.expect("head");
        writer.join().unwrap();
        match response {
            EdgeStreamResponse::Streaming { mut body, .. } => {
                let frames = drain(&mut body);
                let joined: Vec<u8> = frames.concat();
                assert_eq!(joined, b"data: one\n\ndata: two\n\n");
            }
            EdgeStreamResponse::Buffered { .. } => panic!("SSE must stream"),
        }
    }

    #[tokio::test]
    async fn edge_tcp_stream_enables_nodelay() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let addr = listener.local_addr().expect("local addr");
        let connect =
            tokio::spawn(
                async move { tokio::net::TcpStream::connect(addr).await.expect("connect") },
            );
        let (server_stream, _) = listener.accept().await.expect("accept");
        RedDBServer::configure_edge_tcp_stream(&server_stream);
        assert!(
            server_stream.nodelay().expect("nodelay query"),
            "HTTP/HTTPS edge sockets must enable TCP_NODELAY"
        );
        let _client_stream = connect.await.expect("join client");
    }

    fn parse_prom_u64(metrics: &str, name: &str) -> u64 {
        let prefix = format!("{name} ");
        let line = metrics
            .lines()
            .find(|line| line.starts_with(&prefix))
            .unwrap_or_else(|| panic!("missing metric `{name}` in /metrics:\n{metrics}"));
        line[prefix.len()..]
            .trim()
            .parse::<u64>()
            .unwrap_or_else(|err| panic!("invalid u64 for `{name}` in `{line}`: {err}"))
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn http_query_wires_execution_admission_gate_admin_bypass_metrics_and_rollback() {
        let server = Arc::new(RedDBServer::new(
            crate::runtime::RedDBRuntime::in_memory().unwrap(),
        ));
        // Ensure clean enabled state even if caller shell had env set.
        server.runtime.set_execution_admission_gate_disabled(false);

        let query_req = || {
            axum::http::Request::builder()
                .method("POST")
                .uri("/query")
                .header(http::header::CONTENT_TYPE, "application/json")
                .body(Body::from(r#"{"query":"SELECT 1 AS admitted_ok"}"#))
                .unwrap()
        };
        let get_req = |uri: &str| {
            axum::http::Request::builder()
                .method("GET")
                .uri(uri)
                .body(Body::empty())
                .unwrap()
        };

        // 1. Live HTTP POST /query passes through TransactionAdmissionGate and
        //    releases its permit immediately upon completion (zero idle leak).
        let resp = server
            .handle_edge_request(query_req(), HttpTransport::Http)
            .await;
        assert_eq!(resp.status(), 200);

        let metrics_resp = server
            .handle_edge_request(get_req("/metrics"), HttpTransport::Http)
            .await;
        assert_eq!(metrics_resp.status(), 200);
        let metrics_bytes = axum::body::to_bytes(metrics_resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let metrics_text = String::from_utf8(metrics_bytes.to_vec()).unwrap();
        assert_eq!(
            parse_prom_u64(&metrics_text, "reddb_execution_admission_gate_enabled"),
            1
        );
        assert!(
            parse_prom_u64(&metrics_text, "reddb_execution_admission_admitted_total") >= 1,
            "live HTTP /query must increment reddb_execution_admission_admitted_total"
        );
        assert!(
            parse_prom_u64(&metrics_text, "reddb_admission_txn_admitted_total") >= 1,
            "live HTTP /query must increment reddb_admission_txn_admitted_total"
        );
        // Zero permit held once request finishes.
        assert_eq!(
            server
                .execution_admission
                .transaction_gate()
                .snapshot()
                .active,
            0
        );

        // 2. Low cap saturation (active_max=1, queued_max=0, admin_reserve=2):
        //    hold the single tenant permit -> POST /query sheds with 503
        //    `transaction_queue_full`, while GET /health and GET /metrics still
        //    succeed via reserved admin bypass!
        server.runtime.configure_transaction_admission(1, 0, 2);
        let held_tenant = server
            .execution_admission
            .transaction_gate()
            .acquire()
            .await
            .expect("hold single tenant slot");
        assert_eq!(
            server
                .execution_admission
                .transaction_gate()
                .snapshot()
                .active,
            1
        );

        let rejected = server
            .handle_edge_request(query_req(), HttpTransport::Http)
            .await;
        assert_eq!(rejected.status(), 503);
        let rej_bytes = axum::body::to_bytes(rejected.into_body(), usize::MAX)
            .await
            .unwrap();
        let rej_text = String::from_utf8(rej_bytes.to_vec()).unwrap();
        assert!(
            rej_text.contains("transaction_queue_full"),
            "503 body must carry transaction_queue_full: {rej_text}"
        );

        let health_ok = server
            .handle_edge_request(get_req("/health"), HttpTransport::Http)
            .await;
        assert_eq!(
            health_ok.status(),
            200,
            "/health must bypass saturated tenant transaction gate via admin reserve"
        );

        let sat_metrics_resp = server
            .handle_edge_request(get_req("/metrics"), HttpTransport::Http)
            .await;
        assert_eq!(sat_metrics_resp.status(), 200);
        let sat_metrics_bytes = axum::body::to_bytes(sat_metrics_resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let sat_metrics_text = String::from_utf8(sat_metrics_bytes.to_vec()).unwrap();
        assert!(
            parse_prom_u64(&sat_metrics_text, "reddb_execution_admission_inflight") >= 1,
            "inflight must reflect held tenant permit"
        );
        assert!(
            parse_prom_u64(
                &sat_metrics_text,
                "reddb_execution_admission_rejected_total"
            ) >= 1,
            "saturated POST /query must increment reddb_execution_admission_rejected_total"
        );
        assert!(
            parse_prom_u64(&sat_metrics_text, "reddb_admission_txn_rejected_total") >= 1,
            "saturated POST /query must increment reddb_admission_txn_rejected_total"
        );

        // 3. Rollback switch bypass (`REDDB_DISABLE_EXECUTION_ADMISSION_GATE=1`):
        //    even while the single tenant permit is still held, POST /query
        //    bypasses the gate cleanly and `/metrics` reports gate_enabled=0.
        let before_admitted = server
            .execution_admission
            .transaction_gate()
            .snapshot()
            .admitted_total;
        let before_rejected = server
            .execution_admission
            .transaction_gate()
            .snapshot()
            .rejected_total;
        server.runtime.set_execution_admission_gate_disabled(true);

        let bypassed = server
            .handle_edge_request(query_req(), HttpTransport::Http)
            .await;
        assert_eq!(
            bypassed.status(),
            200,
            "rollback switch must cleanly bypass saturated transaction gate"
        );
        let after_snap = server.execution_admission.transaction_gate().snapshot();
        assert_eq!(after_snap.admitted_total, before_admitted);
        assert_eq!(after_snap.rejected_total, before_rejected);

        let bypass_metrics_resp = server
            .handle_edge_request(get_req("/metrics"), HttpTransport::Http)
            .await;
        let bypass_metrics_bytes =
            axum::body::to_bytes(bypass_metrics_resp.into_body(), usize::MAX)
                .await
                .unwrap();
        let bypass_metrics_text = String::from_utf8(bypass_metrics_bytes.to_vec()).unwrap();
        assert_eq!(
            parse_prom_u64(
                &bypass_metrics_text,
                "reddb_execution_admission_gate_enabled"
            ),
            0
        );

        drop(held_tenant);
        assert_eq!(
            server
                .execution_admission
                .transaction_gate()
                .snapshot()
                .active,
            0
        );
    }
}
