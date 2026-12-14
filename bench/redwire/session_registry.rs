//! Build this fixture under crates/reddb-server/src/bin in each revision with
//! cargo build --release --locked -p reddb-io-server --bin redwire_session_bench.
//! The same client executable measures both sets of workers. See run.py.
use std::io::{self, Read};
use std::net::TcpListener as StdListener;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use reddb_server::auth::browser_token::{BrowserTokenAuthority, BrowserTokenConfig};
use reddb_server::auth::{AuthConfig, AuthStore, Role};
use reddb_server::server::RedDBServer;
use reddb_server::storage::backend::LocalBackend;
use reddb_server::{RedDBOptions, RedDBRuntime, StorageDeployPreset};
use reddb_wire::redwire::{
    build_auth_response_frame, build_auth_response_oauth_jwt_payload, build_client_hello_frame,
    build_query_frame, read_frame_async, write_frame_async, Frame, MessageKind,
    MAX_KNOWN_MINOR_VERSION, REDWIRE_MAGIC,
};
use serde_json::{json, Value};
use tokio::io::AsyncWriteExt;
use tokio::net::{TcpListener, TcpStream};

async fn worker(dir: &Path, first: bool) {
    let root = dir.parent().unwrap();
    let backend = Arc::new(LocalBackend);
    let options = RedDBOptions::persistent(dir.join("db.rdb"))
        .with_storage_profile(StorageDeployPreset::Serverless.selection())
        .unwrap()
        .with_remote_backend(
            backend.clone(),
            root.join("shared/db.rdb").to_string_lossy(),
        )
        .with_atomic_remote_backend(backend);
    let runtime = RedDBRuntime::with_options(options).unwrap();
    let secret = std::env::var("REDDB_BENCH_SECRET").unwrap();
    let store = Arc::new(
        AuthStore::with_vault_passphrase(
            AuthConfig {
                enabled: true,
                require_auth: true,
                ..Default::default()
            },
            runtime.db().store().pager().unwrap().clone(),
            &secret,
        )
        .unwrap(),
    );
    if first {
        for tenant in 0..4 {
            store
                .create_user_in_tenant(Some(&format!("t{tenant}")), "reader", &secret, Role::Read)
                .unwrap();
        }
        runtime.checkpoint().unwrap();
    }
    let authority =
        BrowserTokenAuthority::new(BrowserTokenConfig::new(secret.into_bytes())).unwrap();
    let server = RedDBServer::new(runtime)
        .with_auth(store)
        .with_browser_token_authority(Arc::new(authority));
    let http = StdListener::bind("127.0.0.1:0").unwrap();
    let wire = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoints = json!({"http": http.local_addr().unwrap().to_string(), "wire": wire.local_addr().unwrap().to_string()});
    let _http = server.serve_in_background_on(http);
    std::fs::write(dir.join("ready.tmp"), endpoints.to_string()).unwrap();
    std::fs::rename(dir.join("ready.tmp"), dir.join("ready")).unwrap();
    reddb_server::wire::redwire::start_redwire_listener_on(
        wire,
        Arc::new(server.runtime().clone()),
    )
    .await
    .unwrap();
}

async fn connect(addr: &str, jwt: &str) -> TcpStream {
    let mut stream = TcpStream::connect(addr).await.unwrap();
    stream.set_nodelay(true).unwrap();
    stream
        .write_all(&[REDWIRE_MAGIC, MAX_KNOWN_MINOR_VERSION])
        .await
        .unwrap();
    let hello =
        build_client_hello_frame(1, ["oauth-jwt"], 0, Some("session-registry-bench")).unwrap();
    write_frame_async(&mut stream, &hello).await.unwrap();
    assert_eq!(
        read_frame_async(&mut stream).await.unwrap().kind,
        MessageKind::HelloAck
    );
    let auth = build_auth_response_frame(2, build_auth_response_oauth_jwt_payload(jwt)).unwrap();
    write_frame_async(&mut stream, &auth).await.unwrap();
    assert_eq!(
        read_frame_async(&mut stream).await.unwrap().kind,
        MessageKind::AuthOk
    );
    stream
}

async fn query(stream: &mut TcpStream, request: &mut Frame) {
    request.correlation_id += 1;
    write_frame_async(stream, request).await.unwrap();
    let reply = read_frame_async(stream).await.unwrap();
    assert_eq!(reply.correlation_id, request.correlation_id);
    assert_eq!(reply.kind, MessageKind::Result);
    assert!(!reply.payload.is_empty());
}

async fn measure(config: Value) -> Value {
    let endpoints = config["workers"].as_array().unwrap();
    let tokens = config["tokens"].as_array().unwrap();
    let count = config["connections"].as_u64().unwrap() as usize;
    let mut sockets = Vec::new();
    for i in 0..count {
        let worker_id = i % endpoints.len();
        let tenant = (worker_id + i / endpoints.len()) % tokens.len();
        let socket = connect(
            endpoints[worker_id].as_str().unwrap(),
            tokens[tenant].as_str().unwrap(),
        )
        .await;
        sockets.push((worker_id, socket));
    }

    let warmup = Duration::from_secs(config["warmup_s"].as_u64().unwrap());
    let duration = Duration::from_secs(config["measure_s"].as_u64().unwrap());
    let start = Instant::now() + warmup;
    let stop = start + duration;
    let mut tasks = tokio::task::JoinSet::new();
    for (worker_id, mut socket) in sockets {
        tasks.spawn(async move {
            let mut request = build_query_frame(10, "SELECT 1").unwrap();
            let mut samples = Vec::with_capacity(65536);
            let mut warmed = 0u64;
            while Instant::now() < start {
                query(&mut socket, &mut request).await;
                warmed += 1;
            }
            assert!(warmed > 0);
            let mut finished = Instant::now();
            loop {
                let sent = Instant::now();
                if sent >= stop {
                    break;
                }
                query(&mut socket, &mut request).await;
                finished = Instant::now();
                samples.push((finished - sent).as_nanos() as u64);
            }
            assert!(!samples.is_empty());
            (worker_id, finished, samples)
        });
    }
    let mut samples = Vec::new();
    let mut per_worker = vec![0; endpoints.len()];
    let mut last = start;
    while let Some(result) = tasks.join_next().await {
        let (id, finished, mut times) = result.unwrap();
        per_worker[id] += times.len();
        last = last.max(finished);
        samples.append(&mut times);
    }
    samples.sort_unstable();
    let n = samples.len();
    let seconds = (last - start).as_secs_f64();
    json!({"connections": count, "queries": n, "per_worker": per_worker, "seconds": seconds,
        "qps": n as f64 / seconds, "p95_ms": samples[(95*n).div_ceil(100)-1] as f64 / 1e6})
}

#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
async fn main() {
    let args: Vec<_> = std::env::args().collect();
    if args[1] == "worker" {
        worker(Path::new(&args[2]), args[3] == "0").await;
    } else {
        assert_eq!(args[1], "measure");
        let mut config = String::new();
        io::stdin().read_to_string(&mut config).unwrap();
        let result = measure(serde_json::from_str(&config).unwrap()).await;
        println!("{result}");
    }
}
