use super::super::tests::{build_test_router, single_owner_mtls_topology, spawn_mock_data_node};
use super::*;
use parking_lot::RwLock;
use reddb_grpc_proto::{query_value::Kind, red_db_client::RedDbClient, PayloadReply};
use tonic::Code;

async fn whoami(request: Request<Empty>) -> Result<Response<PayloadReply>, Status> {
    let metadata = request.metadata();
    if !metadata
        .get("x-reddb-router-authorization")
        .is_some_and(|v| v == "Bearer shared")
        || !metadata
            .get("authorization")
            .is_some_and(|v| v == "Bearer client")
    {
        return Err(Status::unauthenticated("invalid credentials"));
    }
    Ok(Response::new(PayloadReply {
        ok: true,
        payload: r#"{"authenticated":true,"username":"alice","tenant_id":"tenant","role":"write"}"#
            .into(),
    }))
}

fn request() -> Request<QueryRequest> {
    let mut req = Request::new(QueryRequest {
        query: "SELECT * FROM orders WHERE id = $1".into(),
        params: vec![QueryValue {
            kind: Some(Kind::IntValue(42)),
        }],
        ..Default::default()
    });
    req.metadata_mut()
        .insert("authorization", "Bearer client".parse().expect("token"));
    req
}

#[tokio::test]
async fn generated_client_routes_typed_queries_and_rejects_unsupported_calls() {
    let auth = TcpListener::bind("127.0.0.1:0").await.expect("auth");
    let seed = format!("http://{}", auth.local_addr().expect("auth address"));
    let app = axum::Router::new().route(
        "/reddb.v1.RedDb/AuthWhoAmI",
        axum::routing::post(|req: axum::extract::Request| async move {
            grpc::<PayloadReply, Empty>()
                .unary(service_fn(whoami), req)
                .await
        }),
    );
    tokio::spawn(async move { axum::serve(auth, app).await.expect("auth service") });
    let router = build_test_router("router", "auth", &seed, "shared");
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("router");
    let endpoint = format!("http://{}", listener.local_addr().expect("router address"));
    let server = tokio::spawn(router.clone().serve_client_grpc(listener));
    let mut client = RedDbClient::connect(endpoint).await.expect("connect");
    assert!(
        !client
            .health(Empty {})
            .await
            .expect("starting")
            .into_inner()
            .healthy
    );
    let mut live = Request::new(Empty {});
    live.metadata_mut()
        .insert(HEALTH_PROBE, "live".parse().expect("live"));
    assert_eq!(
        client.health(live).await.expect("live").into_inner().state,
        "alive"
    );

    let (addr, forwards) = spawn_mock_data_node(
        "owner",
        "shared",
        Arc::new(RwLock::new(Default::default())),
        None,
    )
    .await;
    router.store_topology_reply(single_owner_mtls_topology("owner", &addr));
    assert!(
        client
            .health(Empty {})
            .await
            .expect("ready")
            .into_inner()
            .healthy
    );
    let mut req = request();
    req.metadata_mut()
        .insert("x-reddb-commit-policy", "ack_n=2".parse().expect("policy"));
    req.metadata_mut()
        .insert("x-reddb-operation-id", "op-1".parse().expect("id"));
    let reply = client.query(req).await.expect("query").into_inner();
    assert!(reply.ok);
    assert_eq!(reply.record_count, 1);
    let body: JsonValue = ::serde_json::from_str(&reply.result_json).expect("records");
    assert_eq!(body["records"][0]["served_by"], "owner");
    assert_eq!(body["columns"], json!(reply.columns));
    let sent = forwards.lock()[0].clone();
    assert_eq!(sent.params_json, b"[42]");
    assert_eq!(sent.expected_range_id, 1);
    assert_eq!(sent.principal, "alice");
    assert_eq!(sent.principal_tenant, "tenant");
    assert_eq!(sent.client_ip, "127.0.0.1");
    assert_eq!(sent.operation_id, "op-1");
    assert_eq!(sent.commit_policy, "ack_n=2");

    assert_eq!(
        client.stats(Empty {}).await.expect_err("stats").code(),
        Code::Unimplemented
    );
    let mut filter = request();
    filter.get_mut().capabilities.push("search".into());
    let mut typed = request();
    typed.get_mut().params[0].kind = Some(Kind::BytesValue(vec![1]));
    let mut unknown = request();
    unknown
        .metadata_mut()
        .insert("x-reddb-inventory", "invalid".parse().expect("header"));
    let mut partial = request();
    partial
        .metadata_mut()
        .insert("x-reddb-allow-partial-regions", "true".parse().unwrap());
    for req in [filter, typed, unknown, partial] {
        assert_eq!(
            client.query(req).await.expect_err("unsupported").code(),
            Code::Unimplemented
        );
    }
    let mut denied = request();
    denied.metadata_mut().remove("authorization");
    assert_eq!(
        client.query(denied).await.expect_err("denied").code(),
        Code::Unauthenticated
    );
    assert_eq!(forwards.lock().len(), 1);
    server.abort();
}

#[test]
fn oversized_write_reply_is_uncertain_after_blob_conversion() {
    let result = || RouterForwardResult {
        statement_type: "update".into(),
        affected: 1,
        columns: vec!["payload".into()],
        rows: vec![serde_json::Map::from_iter([(
            "payload".into(),
            JsonValue::String(reddb_types::encoding::base64_encode(&[0xff; 1024])),
        )])],
        unsigned: vec![],
        blobs: vec![(0, "payload".into())],
        bookmark: None,
    };
    let sql = "UPDATE orders SET payload = $1 RETURNING payload";
    let reply = checked_reply(sql, result(), usize::MAX).unwrap();
    let size = prost::Message::encoded_len(reply.get_ref());
    assert!(reply.get_ref().result_json.contains(&"ff".repeat(1024)));
    assert!(checked_reply(sql, result(), size).is_ok());
    let error = checked_reply(sql, result(), size - 1).unwrap_err();
    assert_eq!(error.code(), Code::DeadlineExceeded);
    assert!(error.message().starts_with("commit_uncertain:"));
    assert_eq!(
        checked_reply("SELECT payload FROM orders", result(), size - 1)
            .unwrap_err()
            .code(),
        Code::ResourceExhausted
    );
}

#[test]
fn lost_write_reply_is_uncertain_but_connection_failure_is_unavailable() {
    let sql = "DELETE FROM orders WHERE id = 42";
    let lost = StatelessRouterError::Unavailable("forward_query to peer timed out".into());
    let error = query_error(sql, lost);
    assert_eq!(error.code(), Code::DeadlineExceeded);
    assert!(error.message().starts_with("commit_uncertain:"));
    assert_eq!(
        query_error(
            sql,
            StatelessRouterError::Unavailable("connect peer".into())
        )
        .code(),
        Code::Unavailable
    );
    assert_eq!(
        status(StatelessRouterError::Upstream(FORWARD_UNCERTAIN.into())).code(),
        Code::DeadlineExceeded
    );
}
