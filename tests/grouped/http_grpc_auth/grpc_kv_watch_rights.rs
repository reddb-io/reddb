//! An open gRPC `KvWatch` follows changes of its user's rights.

use std::sync::Arc;
use std::time::Duration;

#[path = "../../support/mod.rs"]
mod support;

use reddb::auth::enforcement_mode::PolicyEnforcementMode;
use reddb::auth::policies::Policy;
use reddb::auth::store::{AuthStore, PrincipalRef};
use reddb::auth::{AuthConfig, Role, UserId};
use reddb::grpc::proto::{KvWatchEvent, KvWatchRequest};
use reddb::{GrpcServerOptions, RedDBGrpcServer};
use tonic::{Code, Status, Streaming};

use super::grpc_bulk_insert_permissions::{connect, with_token};

const PASSWORD: &str = "test-password";

/// The next item of an open watch, as the key or the error.
async fn next(watch: &mut Streaming<KvWatchEvent>) -> Result<String, Status> {
    let item = tokio::time::timeout(Duration::from_secs(10), watch.message())
        .await
        .expect("the watch sends a change or ends");
    item.map(|event| event.expect("no silent end").key)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_open_kv_watch_follows_the_rights_of_its_user() {
    let (_db, runtime) = support::persistent_runtime("grpc-kv-watch-rights");
    let run = |sql: &str| {
        runtime.execute_query(sql).expect(sql);
    };
    run("KV PUT cache.old = 'a'");

    let auth = Arc::new(AuthStore::new(AuthConfig {
        enabled: true,
        require_auth: true,
        ..AuthConfig::default()
    }));
    auth.set_enforcement_mode(PolicyEnforcementMode::PolicyOnly);
    for policy in [
        r#"{"id":"may_call","version":1,"statements":[{"effect":"allow","actions":["select"],"resources":["command:*"]}]}"#,
        r#"{"id":"may_read","version":1,"statements":[{"effect":"allow","actions":["select"],"resources":["collection:cache"]}]}"#,
    ] {
        auth.put_policy(Policy::from_json_str(policy).expect("policy"))
            .expect("put policy");
    }
    let user = |name: &str| PrincipalRef::User(UserId::platform(name));
    for name in ["loses_right", "gets_deleted", "stays"] {
        auth.create_user(name, PASSWORD, Role::Read).expect("user");
        for policy in ["may_call", "may_read"] {
            auth.attach_policy(user(name), policy).expect("attach");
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

    let mut watches = Vec::new();
    // The first two watch one key, the others every key.
    for (name, key) in [
        ("loses_right", "open"),
        ("gets_deleted", "open"),
        ("loses_right", ".*"),
        ("stays", ".*"),
    ] {
        let token = auth.authenticate(name, PASSWORD).expect("login").token;
        let request = KvWatchRequest {
            collection: "cache".to_string(),
            key: key.to_string(),
            from_lsn: 0,
        };
        let watch = client.kv_watch(with_token(request, &token)).await;
        watches.push(watch.expect("open the watch").into_inner());
    }
    let mut stays = watches.pop().expect("watch");
    let mut loses_right_all = watches.pop().expect("watch");
    let mut gets_deleted = watches.pop().expect("watch");
    let mut loses_right_one = watches.pop().expect("watch");

    run("KV PUT cache.open = 'before'");
    for watch in [
        &mut stays,
        &mut loses_right_all,
        &mut gets_deleted,
        &mut loses_right_one,
    ] {
        assert_eq!(next(watch).await.expect("a change"), "open");
    }

    // Without the right, the watch ends and does not send the next change.
    auth.detach_policy(user("loses_right"), "may_read")
        .expect("detach");
    auth.delete_user("gets_deleted").expect("delete");
    run("KV PUT cache.open = 'after'");
    for watch in [&mut loses_right_all, &mut loses_right_one] {
        let error = next(watch).await.expect_err("no change");
        assert!(error.message().contains("denied by IAM policy"), "{error}");
    }
    let error = next(&mut gets_deleted).await.expect_err("no change");
    assert_eq!(error.code(), Code::Unauthenticated, "{error}");
    assert_eq!(next(&mut stays).await.expect("a change"), "open");

    // A new row policy hides the other keys, and the watch goes on.
    run("CREATE POLICY only_open ON cache USING (key = 'open')");
    run("ALTER TABLE cache ENABLE ROW LEVEL SECURITY");
    run("KV PUT cache.secret = 'hidden'");
    run("KV PUT cache.open = 'shown'");
    assert_eq!(next(&mut stays).await.expect("a change"), "open");

    server.abort();
}
