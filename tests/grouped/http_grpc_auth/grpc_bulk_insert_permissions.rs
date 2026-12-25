//! Bulk inserts over gRPC need the INSERT permission, for one row and for
//! several, and a user who has it must still be able to insert both.

use std::sync::Arc;
use std::time::Duration;

#[path = "../../support/mod.rs"]
mod support;

use reddb::auth::enforcement_mode::PolicyEnforcementMode;
use reddb::auth::policies::Policy;
use reddb::auth::store::{AuthStore, PrincipalRef};
use reddb::auth::{AuthConfig, Role, UserId};
use reddb::grpc::proto::binary_value::Kind;
use reddb::grpc::proto::red_db_client::RedDbClient;
use reddb::grpc::proto::{
    BatchInsertChunk, BinaryBulkInsertRequest, BinaryRow, BinaryValue, JsonBulkCreateRequest,
};
use reddb::{GrpcServerOptions, RedDBGrpcServer};
use tonic::transport::{Channel, Endpoint};

const PASSWORD: &str = "test-password";

pub(super) fn with_token<T>(message: T, token: &str) -> tonic::Request<T> {
    let mut request = tonic::Request::new(message);
    request.metadata_mut().insert(
        "authorization",
        format!("Bearer {token}").parse().expect("metadata"),
    );
    request
}

pub(super) async fn connect(port: u16) -> RedDbClient<Channel> {
    let endpoint = Endpoint::from_shared(format!("http://127.0.0.1:{port}"))
        .expect("endpoint")
        .timeout(Duration::from_secs(30));
    for _ in 0..500 {
        if let Ok(channel) = endpoint.connect().await {
            return RedDbClient::new(channel);
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("gRPC server never came up on port {port}");
}

#[tokio::test]
async fn grpc_bulk_inserts_need_the_insert_permission() {
    let (_db, runtime) = support::persistent_runtime("grpc-bulk-permissions");
    for statement in [
        "CREATE TABLE keyed (id INTEGER PRIMARY KEY, n INTEGER)",
        "CREATE TABLE plain (id INTEGER, n INTEGER)",
    ] {
        runtime.execute_query(statement).expect(statement);
    }

    let auth = Arc::new(AuthStore::new(AuthConfig {
        enabled: true,
        require_auth: true,
        ..AuthConfig::default()
    }));
    // As on a new server: without a policy, the role allows nothing.
    auth.set_enforcement_mode(PolicyEnforcementMode::PolicyOnly);
    // gRPC checks two rights: `write` on the command, then `insert` on the table.
    for policy in [
        r#"{"id":"may_call","version":1,"statements":[{"effect":"allow","actions":["write"],"resources":["command:*"]}]}"#,
        r#"{"id":"may_insert","version":1,"statements":[{"effect":"allow","actions":["insert","select"],"resources":["collection:*","table:*"]}]}"#,
    ] {
        auth.put_policy(Policy::from_json_str(policy).expect("policy"))
            .expect("put policy");
    }
    let users: [(&str, Role, &[&str]); 4] = [
        ("no_grant", Role::Write, &[]),
        ("reader", Role::Read, &[]),
        ("caller", Role::Write, &["may_call"]),
        ("inserter", Role::Write, &["may_call", "may_insert"]),
    ];
    for (name, role, policies) in users {
        auth.create_user(name, PASSWORD, role).expect("user");
        for policy in policies {
            auth.attach_policy(PrincipalRef::User(UserId::platform(name)), policy)
                .expect("attach policy");
        }
    }
    runtime.set_auth_store(Arc::clone(&auth));

    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind gRPC");
    let port = listener.local_addr().expect("gRPC address").port();
    let server = RedDBGrpcServer::with_options(
        runtime.clone(),
        GrpcServerOptions {
            bind_addr: format!("127.0.0.1:{port}"),
            tls: None,
        },
        Arc::clone(&auth),
    );
    let server = tokio::spawn(async move {
        server.serve_on(listener).await.expect("gRPC server");
    });
    let mut client = connect(port).await;

    let count = |table: &str| {
        runtime
            .db()
            .store()
            .get_collection(table)
            .expect("table")
            .count()
    };
    let mut next_id = 0_i64;
    let mut wrong = Vec::new();
    for (name, allowed) in [
        ("no_grant", false),
        ("reader", false),
        ("caller", false),
        ("inserter", true),
    ] {
        let token = auth.authenticate(name, PASSWORD).expect("login").token;
        for table in ["keyed", "plain"] {
            for rows in [1_usize, 2] {
                for rpc in ["BulkInsertBinary", "BulkCreateRows", "BatchInsert"] {
                    let ids: Vec<i64> = (0..rows)
                        .map(|_| {
                            next_id += 1;
                            next_id
                        })
                        .collect();
                    let objects = ids
                        .iter()
                        .map(|id| format!(r#"{{"fields":{{"id":{id},"n":1}}}}"#));
                    let before = count(table);
                    let result = match rpc {
                        "BulkInsertBinary" => {
                            let request = BinaryBulkInsertRequest {
                                collection: table.to_string(),
                                field_names: vec!["id".to_string(), "n".to_string()],
                                rows: ids
                                    .iter()
                                    .map(|id| BinaryRow {
                                        values: [*id, 1]
                                            .map(|value| BinaryValue {
                                                kind: Some(Kind::IntValue(value)),
                                            })
                                            .to_vec(),
                                    })
                                    .collect(),
                            };
                            client
                                .bulk_insert_binary(with_token(request, &token))
                                .await
                                .map(|_| ())
                        }
                        "BulkCreateRows" => client
                            .bulk_create_rows(with_token(
                                JsonBulkCreateRequest {
                                    collection: table.to_string(),
                                    payload_json: objects.collect(),
                                },
                                &token,
                            ))
                            .await
                            .map(|_| ()),
                        _ => {
                            let chunks: Vec<BatchInsertChunk> = objects
                                .map(|row_json| BatchInsertChunk {
                                    collection: table.to_string(),
                                    row_json,
                                })
                                .collect();
                            client
                                .batch_insert(with_token(tokio_stream::iter(chunks), &token))
                                .await
                                .map(|_| ())
                        }
                    };
                    let written = count(table) - before;
                    let expected = if allowed { rows } else { 0 };
                    if result.is_ok() != allowed || written != expected {
                        wrong.push(format!(
                            "{name}: {rpc} of {rows} row(s) into {table}: wrote {written}, answered {result:?}"
                        ));
                    }
                }
            }
        }
    }
    server.abort();
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}
