use super::*;
use axum::body::Bytes;
use axum::http::Request as HttpRequest;
use reddb_wire::edge_sync::{CustodyTier, RelayEnvelope, SampleRecord, StreamIdentity, SyncBatch};
use tokio::sync::mpsc::{unbounded_channel, UnboundedReceiver};
use tower::ServiceExt;

const TIMEOUT: Duration = Duration::from_secs(5);
const STREAM: &str = "/v1/edge/streams/pump%2F7/room%20A%2B%25";

async fn gateway(
    status: StatusCode,
    reply: Bytes,
) -> (Router, UnboundedReceiver<HttpRequest<Bytes>>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let url = format!("http://{}/", listener.local_addr().expect("addr"));
    let (tx, rx) = unbounded_channel();
    let app = Router::new().fallback(move |req: Request| {
        let tx = tx.clone();
        let reply = reply.clone();
        async move {
            let (parts, body) = req.into_parts();
            let body = to_bytes(body, DEFAULT_HTTP_MAX_BODY_BYTES)
                .await
                .expect("request");
            tx.send(HttpRequest::from_parts(parts, body))
                .expect("record");
            (
                status,
                [
                    (header::CONTENT_TYPE, "application/json"),
                    (header::RETRY_AFTER, "7"),
                    (header::LOCATION, "/should-not-follow"),
                    (header::SET_COOKIE, "gateway=cookie"),
                ],
                reply,
            )
        }
    });
    tokio::spawn(async move { axum::serve(listener, app).await.expect("serve") });
    (routes(Some(&url), TIMEOUT).expect("configure"), rx)
}

async fn call(app: &Router, request: Request) -> Response {
    app.clone().oneshot(request).await.expect("dispatch")
}

#[test]
fn accepts_only_fixed_http_origins() {
    for valid in [
        "http://gateway:5000",
        "https://gateway.example/",
        "https://[::1]:443",
    ] {
        assert_eq!(origin(valid).expect("origin"), valid.trim_end_matches('/'));
    }
    for invalid in [
        "",
        "gateway:5000",
        "ftp://gateway",
        "http://",
        "http://user:secret@gateway",
        "http://gateway:0",
        "http://gateway:65536",
        "http://gateway/base",
        "http://gateway//",
        "http://gateway?foo",
        "http://gateway/#frag",
    ] {
        let err = origin(invalid).expect_err("invalid origin");
        assert!(err.contains(ENV) && !err.contains("secret"));
    }
}

#[tokio::test]
async fn gateway_crash_after_reading_an_append_never_acknowledges_or_replays() {
    use tokio::io::AsyncReadExt;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}", listener.local_addr().unwrap());
    let app = routes(Some(&origin), TIMEOUT).unwrap();
    let payload = br#"{"payload":"AA==","event_time_ns":7}"#;
    let request = HttpRequest::post(format!("{STREAM}/samples?generation=1"))
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(payload.as_slice()))
        .unwrap();
    let mut upload = tokio::spawn(async move { call(&app, request).await });
    let (mut socket, _) = tokio::time::timeout(TIMEOUT, listener.accept())
        .await
        .unwrap()
        .unwrap();
    let mut received = Vec::new();
    tokio::time::timeout(TIMEOUT, async {
        while !received.ends_with(payload) {
            assert!(socket.read_buf(&mut received).await.unwrap() > 0);
        }
    })
    .await
    .unwrap();
    drop(socket);
    let response = tokio::select! {
        biased;
        _ = listener.accept() => panic!("router repeated a sample append"),
        response = &mut upload => response.unwrap(),
    };
    assert_eq!(response.status(), StatusCode::BAD_GATEWAY);
    let body = to_bytes(response.into_body(), 4096).await.unwrap();
    let error: ::serde_json::Value = ::serde_json::from_slice(&body).unwrap();
    assert_eq!(error["error_code"], "EDGE_UPSTREAM_UNAVAILABLE");
    assert!(error.get("authorizes_eviction").is_none());
}

#[tokio::test]
async fn disabled_and_excluded_paths_never_reach_a_gateway() {
    let disabled = routes(None, TIMEOUT).expect("disabled");
    let req = HttpRequest::post(format!("{STREAM}/batches"))
        .body(Body::empty())
        .expect("batch");
    assert_eq!(call(&disabled, req).await.status(), StatusCode::NOT_FOUND);

    let (app, mut seen) = gateway(StatusCode::OK, Bytes::new()).await;
    for (method, path, status) in [
        (
            Method::POST,
            "/v1/edge/internal/streams/d/s/replicate",
            StatusCode::NOT_FOUND,
        ),
        (
            Method::GET,
            "/v1/edge/internal/streams/d/s/status",
            StatusCode::NOT_FOUND,
        ),
        (
            Method::POST,
            "/v1/edge/streams/d/s/drain",
            StatusCode::NOT_FOUND,
        ),
        (
            Method::GET,
            "/v1/edge/streams/d/s/relay",
            StatusCode::METHOD_NOT_ALLOWED,
        ),
        (
            Method::DELETE,
            "/v1/edge/streams/d/s/samples",
            StatusCode::METHOD_NOT_ALLOWED,
        ),
        (
            Method::HEAD,
            "/v1/edge/custody-key",
            StatusCode::METHOD_NOT_ALLOWED,
        ),
        (
            Method::POST,
            "/v1/edge/streams/%2e%2e/s/batches",
            StatusCode::BAD_REQUEST,
        ),
    ] {
        let req = HttpRequest::builder()
            .method(method)
            .uri(path)
            .body(Body::empty())
            .expect("build");
        assert_eq!(call(&app, req).await.status(), status, "{path}");
    }
    assert!(seen.try_recv().is_err());
}

#[tokio::test]
async fn batch_and_relay_preserve_identity_query_and_signed_receipt() {
    let stream = StreamIdentity::new("north", "pump/7", "room A+%", 3).expect("identity");
    let sample = SampleRecord::new(1, 19, vec![0, 255]).expect("sample");
    let batch = SyncBatch::new(stream.clone(), vec![sample]).expect("batch");
    let relay = RelayEnvelope::new("relay-2", 1, batch.clone()).expect("relay");
    let receipt = crate::edge_sync::CustodyAuthority::from_seed(
        "gateway",
        "key",
        CustodyTier::RedundantGateway,
        [42; 32],
    )
    .expect("authority")
    .sign_receipt(stream, 1, 2, 71)
    .expect("receipt");
    let signed = Bytes::from(
        ::serde_json::to_vec_pretty(&receipt.to_json_value().expect("receipt JSON"))
            .expect("encode"),
    );
    let (app, mut seen) = gateway(StatusCode::OK, signed.clone()).await;
    for (suffix, value) in [
        (
            "batches?receipt=required",
            batch.to_json_value().expect("batch JSON"),
        ),
        (
            "relay?receipt=required&compact=1",
            relay.to_json_value().expect("relay JSON"),
        ),
    ] {
        let path = format!("{STREAM}/{suffix}");
        let body = ::serde_json::to_vec_pretty(&value).expect("body");
        let req = HttpRequest::post(format!("http://other.invalid{path}"))
            .header("host", "other.invalid")
            .header("authorization", "Bearer device")
            .header("x-reddb-tenant", "north")
            .header("content-type", "application/json")
            .header("x-reddb-node-id", "ignored")
            .header("cookie", "ignored")
            .body(Body::from(body.clone()))
            .expect("request");
        let res = call(&app, req).await;
        assert_eq!(res.status(), StatusCode::OK);
        assert_eq!(res.headers()[header::CONTENT_TYPE], "application/json");
        assert_eq!(to_bytes(res.into_body(), 8192).await.expect("body"), signed);
        let req = seen.try_recv().expect("forwarded");
        assert_eq!(req.method(), Method::POST);
        assert_eq!(req.uri().to_string(), path);
        assert_eq!(req.body().as_ref(), body.as_slice());
        assert_eq!(req.headers()["authorization"], "Bearer device");
        assert_eq!(req.headers()["x-reddb-tenant"], "north");
        assert_eq!(req.headers()["content-type"], "application/json");
        assert_ne!(req.headers()["host"], "other.invalid");
        assert!(!req.headers().contains_key("x-reddb-node-id"));
        assert!(!req.headers().contains_key("cookie"));
        assert!(seen.try_recv().is_err());
    }
}

#[tokio::test]
async fn public_key_status_and_samples_use_only_the_callers_credentials() {
    let (app, mut seen) = gateway(StatusCode::OK, Bytes::from_static(b"{}")).await;
    let req = HttpRequest::get("/v1/edge/custody-key")
        .body(Body::empty())
        .expect("key");
    assert_eq!(call(&app, req).await.status(), StatusCode::OK);
    let req = seen.try_recv().expect("key request");
    assert!(!req.headers().contains_key("authorization"));
    assert!(!req.headers().contains_key("x-reddb-tenant"));
    for suffix in [
        "status?generation=3",
        "samples?generation=3&after_seq=8&limit=10",
    ] {
        let path = format!("{STREAM}/{suffix}");
        let req = HttpRequest::get(path.as_str())
            .header("x-reddb-token", "device")
            .header("x-reddb-read-only", "true")
            .body(Body::empty())
            .expect("get");
        assert_eq!(call(&app, req).await.status(), StatusCode::OK);
        let req = seen.try_recv().expect("get request");
        assert_eq!(req.method(), Method::GET);
        assert_eq!(req.uri().to_string(), path);
        assert_eq!(req.headers()["authorization"], "Bearer device");
        assert_eq!(req.headers()["x-reddb-read-only"], "true");
        assert!(!req.headers().contains_key("x-reddb-token"));
    }
}

#[tokio::test]
async fn append_never_replays_or_follows_redirects_and_keeps_upstream_errors() {
    let body = Bytes::from_static(br#"{"event_time_ns":7,"payload":"YWJj"}"#);
    for status in [
        StatusCode::ACCEPTED,
        StatusCode::UNAUTHORIZED,
        StatusCode::SERVICE_UNAVAILABLE,
        StatusCode::TEMPORARY_REDIRECT,
    ] {
        let reply = Bytes::from_static(b"{ \"authorizes_eviction\": false }\n");
        let (app, mut seen) = gateway(status, reply.clone()).await;
        let req = HttpRequest::post(format!("{STREAM}/samples?generation=3"))
            .body(Body::from(body.clone()))
            .expect("sample");
        let res = call(&app, req).await;
        assert_eq!(res.status(), status);
        assert_eq!(res.headers()[header::RETRY_AFTER], "7");
        assert!(!res.headers().contains_key(header::LOCATION));
        assert!(!res.headers().contains_key(header::SET_COOKIE));
        assert_eq!(to_bytes(res.into_body(), 128).await.expect("reply"), reply);
        assert_eq!(seen.try_recv().expect("one append").body(), &body);
        assert!(seen.try_recv().is_err());
    }
}

#[tokio::test]
async fn sample_pages_stream_past_the_control_reply_limit() {
    let bytes = Bytes::from(vec![42; REPLY_MAX as usize + 1]);
    let (app, mut seen) = gateway(StatusCode::OK, bytes.clone()).await;
    let req = HttpRequest::get(format!("{STREAM}/samples?generation=3&limit=4"))
        .body(Body::empty())
        .unwrap();
    let res = call(&app, req).await;
    assert_eq!(res.status(), StatusCode::OK);
    assert_eq!(to_bytes(res.into_body(), bytes.len()).await.unwrap(), bytes);
    assert!(seen.try_recv().is_ok());
}

#[tokio::test]
async fn rejects_ambiguous_identity_and_oversize_bodies() {
    let (app, mut seen) = gateway(
        StatusCode::OK,
        Bytes::from(vec![0; usize::try_from(REPLY_MAX).expect("limit") + 1]),
    )
    .await;
    for (first, second) in [
        ("authorization", "authorization"),
        ("x-reddb-tenant", "x-reddb-tenant"),
        ("authorization", "x-reddb-token"),
    ] {
        let req = HttpRequest::post(format!("{STREAM}/batches"))
            .header(first, "a")
            .header(second, "b")
            .body(Body::empty())
            .expect("headers");
        assert!(call(&app, req).await.status().is_client_error());
    }
    let req = HttpRequest::post(format!("{STREAM}/samples"))
        .body(Body::from(vec![0; SAMPLE_BODY_MAX + 1]))
        .expect("large sample");
    assert_eq!(
        call(&app, req).await.status(),
        StatusCode::PAYLOAD_TOO_LARGE
    );
    assert!(seen.try_recv().is_err());
    let req = HttpRequest::get("/v1/edge/custody-key")
        .body(Body::empty())
        .expect("key");
    assert_eq!(call(&app, req).await.status(), StatusCode::BAD_GATEWAY);
    assert!(seen.try_recv().is_ok());
}
