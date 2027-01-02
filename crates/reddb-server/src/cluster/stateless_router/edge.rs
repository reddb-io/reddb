use std::io::Read;
use std::sync::Arc;
use std::time::Duration;

use axum::body::{to_bytes, Body};
use axum::extract::{Path, Request, State};
use axum::http::{header, HeaderMap, HeaderValue, Method, StatusCode, Uri};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::Router;
use tokio::sync::Semaphore;

use super::{json_body, router_error_response, single_header_str, StatelessRouterError};
use crate::edge_sync::custody::validate_edge_identifier;
use crate::server::DEFAULT_HTTP_MAX_BODY_BYTES;

const ENV: &str = "REDDB_ROUTER_EDGE_UPSTREAM_URL";
const SAMPLE_BODY_MAX: usize = 2048;
const REPLY_MAX: u64 = 4 * 1024 * 1024;
const MAX_IN_FLIGHT: usize = 16;

struct Gateway {
    origin: String,
    agent: ureq::Agent,
    timeout: Duration,
    slots: Arc<Semaphore>,
}

pub(super) fn from_env(timeout: Duration) -> Result<Router, String> {
    match std::env::var(ENV) {
        Ok(raw) => routes(Some(&raw), timeout),
        Err(std::env::VarError::NotPresent) => routes(None, timeout),
        Err(_) => Err(format!("{ENV} must be UTF-8")),
    }
}

fn origin(raw: &str) -> Result<String, String> {
    let invalid =
        || format!("{ENV} must be an HTTP(S) origin without credentials, path, query or fragment");
    let raw = raw.trim();
    let uri: Uri = raw.parse().map_err(|_| invalid())?;
    let authority = uri.authority().ok_or_else(invalid)?;
    let host = authority.host();
    if !matches!(uri.scheme_str(), Some("http" | "https"))
        || raw.contains(['@', '#', '?'])
        || uri.path() != "/"
        || host.is_empty()
        || (authority.as_str() != host && !matches!(authority.port_u16(), Some(1..)))
    {
        return Err(invalid());
    }
    Ok(raw.trim_end_matches('/').to_owned())
}

fn routes(raw: Option<&str>, timeout: Duration) -> Result<Router, String> {
    let Some(raw) = raw else {
        return Ok(Router::new());
    };
    let gateway = Arc::new(Gateway {
        origin: origin(raw)?,
        agent: ureq::Agent::config_builder()
            .proxy(None)
            .timeout_global(Some(timeout))
            .http_status_as_error(false)
            .max_redirects(0)
            .max_idle_connections(0)
            .build()
            .into(),
        timeout,
        slots: Arc::new(Semaphore::new(MAX_IN_FLIGHT)),
    });
    Ok(Router::new()
        .route("/v1/edge/custody-key", get(forward))
        .route("/v1/edge/streams/{device}/{stream}/status", get(stream))
        .route(
            "/v1/edge/streams/{device}/{stream}/samples",
            get(stream).post(stream),
        )
        .route("/v1/edge/streams/{device}/{stream}/batches", post(stream))
        .route("/v1/edge/streams/{device}/{stream}/relay", post(stream))
        .with_state(gateway))
}

async fn stream(
    state: State<Arc<Gateway>>,
    Path((device, stream)): Path<(String, String)>,
    req: Request,
) -> Response {
    for (field, id) in [("device", device), ("stream", stream)] {
        if matches!(id.as_str(), "." | "..") || validate_edge_identifier(field, &id).is_err() {
            return router_error_response(StatelessRouterError::InvalidRequest(format!(
                "invalid {field}"
            )));
        }
    }
    forward(state, req).await
}

fn client_headers(source: &HeaderMap) -> Result<HeaderMap, StatelessRouterError> {
    let mut headers = HeaderMap::new();
    for name in [
        "authorization",
        "x-reddb-tenant",
        "x-reddb-read-only",
        "content-type",
        "accept",
    ] {
        if single_header_str(source, name)?.is_some() {
            headers.insert(name, source[name].clone());
        }
    }
    if let Some(token) = single_header_str(source, "x-reddb-token")? {
        if headers.contains_key(header::AUTHORIZATION) || token.trim().is_empty() {
            return Err(StatelessRouterError::Unauthorized);
        }
        let bearer = HeaderValue::from_str(&format!("Bearer {}", token.trim()))
            .map_err(|_| StatelessRouterError::Unauthorized)?;
        headers.insert(header::AUTHORIZATION, bearer);
    }
    Ok(headers)
}

async fn forward(State(gateway): State<Arc<Gateway>>, req: Request) -> Response {
    let (parts, body) = req.into_parts();
    let limit = match parts.method {
        Method::GET => 0,
        Method::POST if parts.uri.path().ends_with("/samples") => SAMPLE_BODY_MAX,
        Method::POST => DEFAULT_HTTP_MAX_BODY_BYTES,
        _ => return StatusCode::METHOD_NOT_ALLOWED.into_response(),
    };
    let headers = match client_headers(&parts.headers) {
        Ok(headers) => headers,
        Err(err) => return router_error_response(err),
    };
    let Ok(permit) = gateway.slots.clone().try_acquire_owned() else {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    };
    let bytes = match tokio::time::timeout(gateway.timeout, to_bytes(body, limit)).await {
        Ok(Ok(bytes)) => bytes,
        Ok(Err(_)) => return StatusCode::PAYLOAD_TOO_LARGE.into_response(),
        Err(_) => return StatusCode::REQUEST_TIMEOUT.into_response(),
    };
    let Some(path) = parts.uri.path_and_query() else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    let stream_samples = parts.method == Method::GET && parts.uri.path().ends_with("/samples");
    let url = format!("{}{path}", gateway.origin);
    match tokio::task::spawn_blocking(move || {
        gateway.send(
            &parts.method,
            &url,
            &headers,
            &bytes,
            stream_samples,
            permit,
        )
    })
    .await
    {
        Ok(Ok(reply)) => reply,
        Ok(Err(ureq::Error::Timeout(_))) => StatusCode::GATEWAY_TIMEOUT.into_response(),
        _ => (
            StatusCode::BAD_GATEWAY,
            json_body(::serde_json::json!({
                "error_code": "EDGE_UPSTREAM_UNAVAILABLE",
                "error": "edge gateway unavailable",
            })),
        )
            .into_response(),
    }
}

fn with_headers<B>(
    mut request: ureq::RequestBuilder<B>,
    headers: &HeaderMap,
) -> ureq::RequestBuilder<B> {
    for (name, value) in headers {
        request = request.header(name.as_str(), value.clone());
    }
    request
        .header("Connection", "close")
        .header("Accept-Encoding", "identity")
}

impl Gateway {
    fn send(
        &self,
        method: &Method,
        url: &str,
        headers: &HeaderMap,
        body: &[u8],
        stream_samples: bool,
        permit: tokio::sync::OwnedSemaphorePermit,
    ) -> Result<Response, ureq::Error> {
        let mut upstream = if method == Method::GET {
            with_headers(self.agent.get(url), headers).call()?
        } else {
            with_headers(self.agent.post(url), headers).send(body)?
        };
        let mut reply = Response::new(Body::empty());
        *reply.status_mut() = upstream.status();
        for name in [
            header::CONTENT_TYPE,
            header::RETRY_AFTER,
            header::WWW_AUTHENTICATE,
            header::CACHE_CONTROL,
        ] {
            if let Some(value) = upstream.headers().get(&name) {
                reply.headers_mut().insert(name, value.clone());
            }
        }
        *reply.body_mut() = if stream_samples && upstream.status().is_success() {
            let (tx, rx) = tokio::sync::mpsc::channel::<std::io::Result<Vec<u8>>>(2);
            tokio::task::spawn_blocking(move || {
                let _permit = permit;
                let mut reader = upstream.into_body().into_reader();
                loop {
                    let mut chunk = vec![0; 64 * 1024];
                    match reader.read(&mut chunk) {
                        Ok(0) => break,
                        Ok(n) => {
                            chunk.truncate(n);
                            if tx.blocking_send(Ok(chunk)).is_err() {
                                break;
                            }
                        }
                        Err(err) => {
                            let _ = tx.blocking_send(Err(err));
                            break;
                        }
                    }
                }
            });
            Body::from_stream(tokio_stream::wrappers::ReceiverStream::new(rx))
        } else {
            Body::from(
                upstream
                    .body_mut()
                    .with_config()
                    .limit(REPLY_MAX)
                    .read_to_vec()?,
            )
        };
        Ok(reply)
    }
}

#[cfg(test)]
mod tests;
