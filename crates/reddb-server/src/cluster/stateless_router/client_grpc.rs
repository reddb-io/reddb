use std::convert::Infallible;
use std::sync::Arc;
use std::task::{Context, Poll};

use ::serde_json::{json, Value as JsonValue};
use axum::extract::ConnectInfo;
use http::HeaderMap;
use reddb_grpc_proto::{Empty, HealthReply, ProstCodec, QueryReply, QueryRequest, QueryValue};
use tokio::net::TcpListener;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::body::Body;
use tonic::codec::CompressionEncoding;
use tonic::codegen::BoxFuture;
use tonic::server::{Grpc, NamedService};
use tonic::{Request, Response, Status};
use tower::{service_fn, Service};

use super::{
    parse_http_forward_options, router_now_epoch_ms, single_header_str, RouterForwardResult,
    StatelessRouterError, StatelessRouterNode,
};
use crate::cluster::live_coordinator::FORWARD_UNCERTAIN;
use crate::grpc::{configured_transport_builder, grpc_query_value_to_param_value, HEALTH_PROBE};
use crate::runtime::query_request::ParamValue;

impl StatelessRouterNode {
    pub(crate) async fn serve_client_grpc(
        self: Arc<Self>,
        listener: TcpListener,
    ) -> Result<(), String> {
        configured_transport_builder()
            .add_service(ClientGrpc(self))
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await
            .map_err(|error| format!("router gRPC listener failed: {error}"))
    }
}

#[derive(Clone)]
struct ClientGrpc(Arc<StatelessRouterNode>);

impl NamedService for ClientGrpc {
    const NAME: &'static str = "reddb.v1.RedDb";
}

fn grpc<T, U>() -> Grpc<ProstCodec<T, U>>
where
    T: prost::Message + Send + 'static,
    U: prost::Message + Default + Send + 'static,
{
    let limit = crate::transport::grpc_max_message_bytes();
    Grpc::new(ProstCodec::default())
        .max_decoding_message_size(limit)
        .max_encoding_message_size(limit)
        .accept_compressed(CompressionEncoding::Zstd)
        .accept_compressed(CompressionEncoding::Gzip)
        .send_compressed(CompressionEncoding::Zstd)
        .send_compressed(CompressionEncoding::Gzip)
}

impl Service<http::Request<Body>> for ClientGrpc {
    type Response = http::Response<Body>;
    type Error = Infallible;
    type Future = BoxFuture<Self::Response, Self::Error>;

    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: http::Request<Body>) -> Self::Future {
        let node = Arc::clone(&self.0);
        Box::pin(async move {
            Ok(match request.uri().path() {
                "/reddb.v1.RedDb/Health" => {
                    let service = service_fn(move |req| health(Arc::clone(&node), req));
                    grpc::<HealthReply, Empty>().unary(service, request).await
                }
                "/reddb.v1.RedDb/Query" => {
                    let service = service_fn(move |req| query(Arc::clone(&node), req));
                    grpc::<QueryReply, QueryRequest>()
                        .unary(service, request)
                        .await
                }
                _ => {
                    Status::unimplemented("RPC is unavailable on the stateless router").into_http()
                }
            })
        })
    }
}

async fn health(
    node: Arc<StatelessRouterNode>,
    request: Request<Empty>,
) -> Result<Response<HealthReply>, Status> {
    let live = request
        .metadata()
        .get(HEALTH_PROBE)
        .is_some_and(|v| v == "live");
    let healthy = live || node.is_ready();
    let state = if live {
        "alive"
    } else if healthy {
        "healthy"
    } else {
        "unhealthy"
    };
    Ok(Response::new(HealthReply {
        healthy,
        state: state.into(),
        checked_at_unix_ms: router_now_epoch_ms(),
    }))
}

fn validate_metadata(headers: &HeaderMap) -> Result<(), Status> {
    for key in headers.keys() {
        let name = key.as_str();
        if name != "authorization" && !name.starts_with("x-reddb-") {
            continue;
        }
        if !matches!(
            name,
            "authorization"
                | "x-reddb-token"
                | "x-reddb-commit-policy"
                | "x-reddb-read-only"
                | "x-reddb-max-lag-ms"
                | "x-reddb-allow-primary-fallback"
                | "x-reddb-read-preference"
                | "x-reddb-min-bookmark"
                | "x-reddb-bookmark-wait-timeout-ms"
                | "x-reddb-causal-fallback"
                | "x-reddb-operation-id"
                | "x-reddb-origin-region"
        ) {
            return Err(Status::unimplemented(format!(
                "unsupported query metadata: {name}"
            )));
        }
        if headers.get_all(key).iter().nth(1).is_some() {
            return Err(Status::invalid_argument(format!(
                "duplicate {name} metadata"
            )));
        }
    }
    Ok(())
}

fn encode_params(params: Vec<QueryValue>) -> Result<Vec<u8>, Status> {
    if params.is_empty() {
        return Ok(Vec::new());
    }
    let mut values = Vec::with_capacity(params.len());
    for param in params {
        let value = match grpc_query_value_to_param_value(param)? {
            ParamValue::Null => JsonValue::Null,
            ParamValue::Bool(value) => value.into(),
            ParamValue::Int64(value) => value.into(),
            ParamValue::Float64(value) if value.is_finite() => value.into(),
            ParamValue::Float64(_) => {
                return Err(Status::invalid_argument("non-finite query parameter"))
            }
            ParamValue::Text(value) => value.into(),
            ParamValue::Json(raw) if raw.first() == Some(&b'{') => {
                ::serde_json::from_slice(&raw)
                    .map_err(|_| Status::invalid_argument("invalid JSON object"))?
            }
            _ => {
                return Err(Status::unimplemented(
                    "query parameter type cannot be forwarded losslessly",
                ))
            }
        };
        values.push(value);
    }
    ::serde_json::to_vec(&values).map_err(|_| Status::invalid_argument("invalid query parameters"))
}

async fn query(
    node: Arc<StatelessRouterNode>,
    request: Request<QueryRequest>,
) -> Result<Response<QueryReply>, Status> {
    let peer = request.remote_addr();
    let (metadata, mut extensions, req) = request.into_parts();
    if req.query.trim().is_empty() {
        return Err(Status::invalid_argument("query field cannot be empty"));
    }
    if req.query.trim_start().starts_with("--__REDDB_INTERNAL_") {
        return Err(Status::permission_denied("internal cluster operation"));
    }
    if !req.entity_types.is_empty() || !req.capabilities.is_empty() {
        return Err(Status::unimplemented(
            "query filters are unavailable on the stateless router",
        ));
    }
    let headers = metadata.into_headers();
    validate_metadata(&headers)?;
    let policy = single_header_str(&headers, "x-reddb-commit-policy").map_err(status)?;
    let options = parse_http_forward_options(&headers, None, false).map_err(status)?;
    let params = encode_params(req.params)?;
    if let Some(peer) = peer {
        extensions.insert(ConnectInfo(peer));
    }
    let caller = node
        .http_caller(&headers, &extensions)
        .await
        .map_err(status)?;
    let result = node
        .forward_sql_structured_with_options(
            &caller, &req.query, params, policy, None, None, options,
        )
        .await
        .map_err(|error| query_error(&req.query, error))?;
    checked_reply(
        &req.query,
        result,
        crate::transport::grpc_max_message_bytes(),
    )
}

fn checked_reply(
    sql: &str,
    result: RouterForwardResult,
    limit: usize,
) -> Result<Response<QueryReply>, Status> {
    query_reply(result)
        .and_then(|reply| {
            if prost::Message::encoded_len(reply.get_ref()) > limit {
                return Err(Status::resource_exhausted(
                    "query reply exceeds the gRPC message limit",
                ));
            }
            Ok(reply)
        })
        .map_err(|error| {
            if super::is_read_only_allowed_sql(sql) {
                error
            } else {
                uncertain()
            }
        })
}

fn uncertain() -> Status {
    Status::deadline_exceeded(format!("commit_uncertain: {FORWARD_UNCERTAIN}"))
}

fn query_error(sql: &str, error: StatelessRouterError) -> Status {
    let lost_reply = match &error {
        StatelessRouterError::Unavailable(message) => {
            message.starts_with("forward_query to ")
                || message == "invalid result from cluster peer"
        }
        StatelessRouterError::Upstream(message) => {
            message.starts_with("the answer of another server is too large")
        }
        _ => false,
    };
    if lost_reply && !super::is_read_only_allowed_sql(sql) {
        return uncertain();
    }
    status(error)
}

fn status(error: StatelessRouterError) -> Status {
    use StatelessRouterError::*;
    match error {
        Unauthorized => Status::unauthenticated("authentication required"),
        InvalidRequest(message) => Status::invalid_argument(message),
        ReadOnly(message) => Status::failed_precondition(message),
        Moved(moved) => {
            crate::grpc::control_support::to_status(crate::api::RedDBError::MovedRedirect(moved))
        }
        Unavailable(_) => Status::unavailable("cluster unavailable"),
        Upstream(message) if message == FORWARD_UNCERTAIN => uncertain(),
        Upstream(message) if message.starts_with("commit_uncertain:") => {
            Status::deadline_exceeded(message)
        }
        Upstream(message) if message.starts_with("permission denied") => {
            Status::permission_denied(message)
        }
        Upstream(message) => Status::invalid_argument(message),
    }
}

fn query_reply(mut result: RouterForwardResult) -> Result<Response<QueryReply>, Status> {
    let invalid = || Status::data_loss("invalid result from cluster peer");
    for (index, key) in result.blobs {
        let field = result
            .rows
            .get_mut(index)
            .and_then(|row| row.get_mut(&key))
            .ok_or_else(invalid)?;
        let bytes = field
            .as_str()
            .and_then(|encoded| reddb_types::encoding::base64::Base64::Standard.decode(encoded))
            .ok_or_else(invalid)?;
        *field = JsonValue::String(super::encode_hex_bytes(&bytes));
    }
    let record_count = result.rows.len() as u64;
    let result_json = json!({
        "columns": result.columns,
        "record_count": record_count,
        "selection": {"scope": "any"},
        "records": result.rows,
    })
    .to_string();
    let mut reply = Response::new(QueryReply {
        ok: true,
        mode: "sql".into(),
        statement: result.statement_type,
        engine: "cluster".into(),
        columns: result.columns,
        record_count,
        result_json,
        affected_rows: result.affected,
    });
    if let Some(bookmark) = result.bookmark {
        reply
            .metadata_mut()
            .insert("x-reddb-bookmark", bookmark.parse().map_err(|_| invalid())?);
    }
    Ok(reply)
}

#[cfg(test)]
mod tests;
