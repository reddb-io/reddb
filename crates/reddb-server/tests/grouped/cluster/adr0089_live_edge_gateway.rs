use std::collections::BTreeMap;
use std::io;
use std::net::{Shutdown, SocketAddr, TcpListener, TcpStream};
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use ed25519_dalek::VerifyingKey;
use reddb_file::edge_journal::{EdgeJournal, EdgeJournalConfig};
use reddb_file::{OpenMode, StdVfs, Vfs};
use reddb_server::edge_sync::{
    CustodyTrustPolicy, EdgeCustodyError, EdgeNodeRole, EdgeSyncServerConfig, HttpEdgeClient,
    EDGE_RELAY_MAX_HOPS,
};
use reddb_server::server::StoppableHttpServer;
use reddb_server::{RedDBOptions, RedDBRuntime, RedDBServer};
use reddb_types::encoding::hex;
use reddb_wire::edge_sync::{
    CustodyReceipt, CustodyTier, GapRange, RelayEnvelope, RelayStatus, SampleRecord,
    StreamIdentity, StreamStatus, SyncBatch,
};
use serde_json::{json, Value};

struct SwitchableProxy {
    addr: SocketAddr,
    target: Arc<Mutex<Option<SocketAddr>>>,
    shutdown: Arc<AtomicBool>,
    accept_thread: Option<thread::JoinHandle<()>>,
}

impl SwitchableProxy {
    fn new() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind proxy listener");
        let addr = listener.local_addr().expect("proxy local addr");
        let target = Arc::new(Mutex::new(None));
        let shutdown = Arc::new(AtomicBool::new(false));
        let target_loop = Arc::clone(&target);
        let shutdown_loop = Arc::clone(&shutdown);
        let accept_thread = thread::spawn(move || {
            for incoming in listener.incoming() {
                if shutdown_loop.load(Ordering::Acquire) {
                    break;
                }
                let Ok(client) = incoming else {
                    continue;
                };
                let backend_addr = *target_loop.lock().unwrap_or_else(|e| e.into_inner());
                let Some(backend_addr) = backend_addr else {
                    drop(client);
                    continue;
                };
                thread::spawn(move || {
                    let Ok(backend) =
                        connect_timeout_retry_eintr(backend_addr, Duration::from_secs(5))
                    else {
                        drop(client);
                        return;
                    };
                    let _ = client.set_nodelay(true);
                    let _ = backend.set_nodelay(true);
                    let (Ok(mut c_read), Ok(mut b_write)) =
                        (client.try_clone(), backend.try_clone())
                    else {
                        return;
                    };
                    let mut b_read = backend;
                    let mut c_write = client;
                    let to_backend = thread::spawn(move || {
                        let _ = io::copy(&mut c_read, &mut b_write);
                        let _ = b_write.shutdown(Shutdown::Write);
                    });
                    let _ = io::copy(&mut b_read, &mut c_write);
                    let _ = c_write.shutdown(Shutdown::Write);
                    let _ = to_backend.join();
                });
            }
        });
        Self {
            addr,
            target,
            shutdown,
            accept_thread: Some(accept_thread),
        }
    }
    fn base_url(&self) -> String {
        format!("http://{}", self.addr)
    }
    fn set_target(&self, addr: SocketAddr) {
        *self.target.lock().unwrap_or_else(|e| e.into_inner()) = Some(addr);
    }
    fn set_offline(&self) {
        *self.target.lock().unwrap_or_else(|e| e.into_inner()) = None;
    }
}

impl Drop for SwitchableProxy {
    fn drop(&mut self) {
        self.set_offline();
        self.shutdown.store(true, Ordering::Release);
        let _ = TcpStream::connect_timeout(&self.addr, Duration::from_millis(200));
        if let Some(handle) = self.accept_thread.take() {
            let _ = handle.join();
        }
    }
}

fn connect_timeout_retry_eintr(addr: SocketAddr, timeout: Duration) -> io::Result<TcpStream> {
    for tries in 0..16u8 {
        match TcpStream::connect_timeout(&addr, timeout) {
            Ok(stream) => return Ok(stream),
            Err(err) if err.kind() == io::ErrorKind::Interrupted && tries + 1 < 16 => continue,
            Err(err) => return Err(err),
        }
    }
    Err(io::Error::new(
        io::ErrorKind::Interrupted,
        "proxy connect interrupted repeatedly (EINTR)",
    ))
}

struct ManagedHttpNode {
    addr: SocketAddr,
    runtime: Option<RedDBRuntime>,
    handle: Option<StoppableHttpServer>,
}

impl ManagedHttpNode {
    fn start(db_path: &Path, config: EdgeSyncServerConfig, expect_custody_key: bool) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind ephemeral loopback listener");
        Self::start_with_listener(db_path, listener, config, expect_custody_key)
    }
    fn start_with_listener(
        db_path: &Path,
        listener: TcpListener,
        config: EdgeSyncServerConfig,
        expect_custody_key: bool,
    ) -> Self {
        let runtime = open_persistent_runtime_retry(db_path);
        let addr = listener.local_addr().expect("bound listener local addr");
        let server = RedDBServer::new(runtime.clone()).with_edge_sync_config(config);
        let handle = server.serve_in_background_stoppable_on(listener);
        drop(server);
        let node = Self {
            addr,
            runtime: Some(runtime),
            handle: Some(handle),
        };
        node.wait_ready(expect_custody_key);
        node
    }
    fn base_url(&self) -> String {
        format!("http://{}", self.addr)
    }
    fn wait_ready(&self, expect_custody_key: bool) {
        let client = HttpEdgeClient::new(3_000);
        let probe_url = if expect_custody_key {
            format!("{}/v1/edge/custody-key", self.base_url())
        } else {
            format!("{}/health/ready", self.base_url())
        };
        let deadline = Instant::now() + Duration::from_secs(20);
        while Instant::now() < deadline {
            if client
                .get_json(&probe_url, "default", None)
                .is_ok_and(|reply| reply.status == 200)
            {
                return;
            }
            thread::sleep(Duration::from_millis(20));
        }
        panic!(
            "managed edge HTTP node at {} did not become ready",
            self.addr
        );
    }
    fn kill(mut self) -> SocketAddr {
        if let Some(handle) = self.handle.take() {
            handle
                .stop()
                .expect("stoppable background HTTP server exited cleanly");
        }
        if let Some(runtime) = self.runtime.take() {
            let _ = runtime.graceful_shutdown(false);
            drop(runtime);
        }
        self.addr
    }
}

impl Drop for ManagedHttpNode {
    fn drop(&mut self) {
        if let Some(handle) = self.handle.take() {
            let _ = handle.stop();
        }
        if let Some(runtime) = self.runtime.take() {
            let _ = runtime.graceful_shutdown(false);
            drop(runtime);
        }
    }
}

fn open_persistent_runtime_retry(db_path: &Path) -> RedDBRuntime {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        match RedDBRuntime::with_options(RedDBOptions::persistent(db_path)) {
            Ok(runtime) => return runtime,
            Err(err) if Instant::now() < deadline => {
                let _ = err;
                thread::sleep(Duration::from_millis(25));
            }
            Err(err) => panic!(
                "failed to open persistent runtime at {}: {err}",
                db_path.display()
            ),
        }
    }
}

fn reserve_distinct_listeners(count: usize) -> Vec<(TcpListener, SocketAddr)> {
    let mut reserved = Vec::with_capacity(count);
    for _ in 0..count {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind ephemeral port");
        let addr = listener.local_addr().expect("ephemeral local addr");
        reserved.push((listener, addr));
    }
    reserved
}

struct CustodyKeyInfo {
    authority_id: String,
    key_id: String,
    custody_tier: String,
    verifying_key_hex: String,
    verifying_key: VerifyingKey,
}

fn fetch_custody_key(client: &HttpEdgeClient, base_url: &str) -> CustodyKeyInfo {
    let reply = client
        .get_json(&format!("{base_url}/v1/edge/custody-key"), "default", None)
        .expect("GET /v1/edge/custody-key");
    assert_eq!(
        reply.status,
        200,
        "GET custody-key failed: {}",
        String::from_utf8_lossy(&reply.body)
    );
    let json: Value = serde_json::from_slice(&reply.body).expect("custody-key JSON");
    let verifying_key_hex = json["verifying_key_hex"]
        .as_str()
        .expect("verifying_key_hex")
        .to_string();
    let mut raw = [0u8; 32];
    hex::decode_to_slice(&verifying_key_hex, &mut raw).expect("32-byte key hex");
    let verifying_key = VerifyingKey::from_bytes(&raw).expect("valid Ed25519 key");
    CustodyKeyInfo {
        authority_id: json["authority_id"]
            .as_str()
            .expect("authority_id")
            .to_string(),
        key_id: json["key_id"].as_str().expect("key_id").to_string(),
        custody_tier: json["custody_tier"]
            .as_str()
            .expect("custody_tier")
            .to_string(),
        verifying_key_hex,
        verifying_key,
    }
}

fn make_record(seq: u64, payload: &[u8]) -> SampleRecord {
    let ts = i64::try_from(1_735_500_000_000u64 + seq * 1_000).expect("timestamp fits i64");
    SampleRecord::new(seq, ts, payload.to_vec()).expect("valid SampleRecord")
}

fn post_batch(client: &HttpEdgeClient, base_url: &str, batch: &SyncBatch) -> (u16, Value) {
    let url = format!(
        "{base_url}/v1/edge/streams/{}/{}/batches",
        batch.stream.device, batch.stream.stream
    );
    let body =
        serde_json::to_vec(&batch.to_json_value().expect("batch json")).expect("serialize batch");
    let reply = client
        .post_json(&url, &batch.stream.tenant, None, &body)
        .expect("POST batch HTTP reply");
    let json: Value = serde_json::from_slice(&reply.body).expect("batch reply JSON");
    (reply.status, json)
}

fn post_drain(
    client: &HttpEdgeClient,
    base_url: &str,
    stream: &StreamIdentity,
    batch_records_max: usize,
) -> (u16, Value) {
    let url = format!(
        "{base_url}/v1/edge/streams/{}/{}/drain",
        stream.device, stream.stream
    );
    let body = serde_json::to_vec(&json!({
        "generation": stream.generation,
        "batch_records_max": batch_records_max,
    }))
    .expect("serialize drain body");
    let reply = client
        .post_json(&url, &stream.tenant, None, &body)
        .expect("POST drain HTTP reply");
    let json: Value = serde_json::from_slice(&reply.body).expect("drain reply JSON");
    (reply.status, json)
}

fn get_samples(client: &HttpEdgeClient, base_url: &str, stream: &StreamIdentity) -> (u16, Value) {
    let url = format!(
        "{base_url}/v1/edge/streams/{}/{}/samples?generation={}&after_seq=0&limit=100",
        stream.device, stream.stream, stream.generation
    );
    let reply = client
        .get_json(&url, &stream.tenant, None)
        .expect("GET samples HTTP reply");
    let json: Value = serde_json::from_slice(&reply.body).expect("samples reply JSON");
    (reply.status, json)
}

fn gateway_config(
    authority_id: &str,
    peer_url: String,
    upstream_url: Option<String>,
    cloud_key: Option<(&str, VerifyingKey)>,
) -> EdgeSyncServerConfig {
    let mut upstream_cloud_keys = BTreeMap::new();
    if let Some((key_id, key)) = cloud_key {
        upstream_cloud_keys.insert(key_id.to_string(), key);
    }
    EdgeSyncServerConfig {
        role: EdgeNodeRole::RedundantGateway,
        authority_id: Some(authority_id.to_string()),
        gateway_peers: vec![peer_url],
        gateway_min_quorum: 2,
        upstream_url,
        upstream_cloud_keys,
        peer_token: None,
        upstream_token: None,
        http_timeout_ms: 5_000,
        relay_max_buffered: 64,
    }
}

fn assert_cloud_samples_exact(
    client: &HttpEdgeClient,
    cloud_url: &str,
    stream: &StreamIdentity,
    prefix: &str,
    expected_count: usize,
) {
    let (status, json) = get_samples(client, cloud_url, stream);
    assert_eq!(status, 200);
    assert_eq!(
        json["last_contiguous_seq"].as_u64(),
        Some(u64::try_from(expected_count).expect("count fits u64"))
    );
    let samples = json["samples"].as_array().expect("samples array");
    assert_eq!(samples.len(), expected_count);
    for (idx, item) in samples.iter().enumerate() {
        let seq = u64::try_from(idx + 1).expect("idx fits u64");
        let rec = SampleRecord::from_json_value(item).expect("valid sample");
        assert_eq!(rec.sequence, seq);
        assert_eq!(rec.payload, format!("{prefix}{seq}").into_bytes());
    }
}

fn run_quorum_ooo_and_device_eviction(
    client: &HttpEdgeClient,
    gw1_url: &str,
    stream: &StreamIdentity,
    cloud_only_trust: &CustodyTrustPolicy,
    device_gw_trust: &CustodyTrustPolicy,
    journal_path: &Path,
) {
    let cfg = EdgeJournalConfig {
        total_capacity_bytes: 32 * 1024,
        reserved_percent: 20,
        segment_size_bytes: 4096,
    };
    let file = StdVfs
        .open(journal_path, OpenMode::create_keep())
        .expect("open device journal");
    let mut journal = EdgeJournal::create_or_open(file, cfg, 1).expect("create device journal");
    for seq in 1..=4u64 {
        let ts = i64::try_from(1_735_500_000_000u64 + seq * 1_000).expect("ts fits i64");
        assert_eq!(
            journal
                .append_durable(ts, format!("gw-sample-{seq}").as_bytes())
                .expect("append device sample"),
            seq
        );
    }
    assert!(journal.stats().active_segments >= 1);
    let batch_ooo = SyncBatch::new(
        stream.clone(),
        vec![
            make_record(1, b"gw-sample-1"),
            make_record(3, b"gw-sample-3"),
        ],
    )
    .expect("batch [1, 3]");
    let (st_ooo, json_ooo) = post_batch(client, gw1_url, &batch_ooo);
    assert_eq!(st_ooo, 200, "gateway [1, 3] ingest failed: {json_ooo}");
    assert_eq!(json_ooo["acked_replicas"].as_u64(), Some(2));
    assert_eq!(json_ooo["durable_replica_count"].as_u64(), Some(2));
    let receipt_ooo =
        CustodyReceipt::from_json_value(&json_ooo["receipt"]).expect("valid gw ooo receipt");
    assert_eq!(
        receipt_ooo.payload.custody_tier,
        CustodyTier::RedundantGateway
    );
    assert_eq!(receipt_ooo.payload.contiguous_seq, 1);
    assert_eq!(receipt_ooo.payload.durable_replica_count, 2);
    device_gw_trust
        .verify_for_eviction(&receipt_ooo, stream)
        .expect("gateway receipt verifies under gateway-enabled trust");
    assert!(matches!(
        cloud_only_trust.verify_for_eviction(&receipt_ooo, stream),
        Err(EdgeCustodyError::TierNotAuthorizedForEviction {
            custody_tier: CustodyTier::RedundantGateway,
        })
    ));
    let status_ooo = StreamStatus::from_json_value(&json_ooo["status"]).expect("status json");
    assert_eq!(
        status_ooo.known_gaps,
        vec![GapRange::new(2, 2).expect("gap 2..=2")]
    );
    let batch_fill = SyncBatch::new(
        stream.clone(),
        vec![
            make_record(2, b"gw-sample-2"),
            make_record(4, b"gw-sample-4"),
        ],
    )
    .expect("batch [2, 4]");
    let (st_fill, json_fill) = post_batch(client, gw1_url, &batch_fill);
    assert_eq!(st_fill, 200, "gateway [2, 4] ingest failed: {json_fill}");
    let receipt_fill =
        CustodyReceipt::from_json_value(&json_fill["receipt"]).expect("valid gw fill receipt");
    assert_eq!(receipt_fill.payload.contiguous_seq, 4);
    assert_eq!(receipt_fill.payload.durable_replica_count, 2);
    device_gw_trust
        .verify_for_eviction(&receipt_fill, stream)
        .expect("gateway fill receipt verifies");
    journal
        .apply_custody_receipt_with_tier(1, receipt_fill.payload.contiguous_seq, true, true)
        .expect("device evicts segments under verified redundant gateway receipt");
    assert_eq!(journal.stats().durable_receipt_seq, 4);
    assert!(journal.stats().receipt_custody_is_gateway);
    assert_eq!(journal.stats().active_segments, 0);
}

fn verify_degraded_gw2_refusal_and_cloud_drain(
    client: &HttpEdgeClient,
    gw2_url: &str,
    cloud_url: &str,
    stream: &StreamIdentity,
    cloud_only_trust: &CustodyTrustPolicy,
) {
    let batch_5 =
        SyncBatch::new(stream.clone(), vec![make_record(5, b"gw-sample-5")]).expect("batch [5]");
    let (st_503, json_503) = post_batch(client, gw2_url, &batch_5);
    assert_eq!(st_503, 503, "expected 503 single-node refusal: {json_503}");
    assert_eq!(
        json_503["code"].as_str(),
        Some("EDGE_GATEWAY_QUORUM_UNAVAILABLE")
    );
    assert!(json_503.get("receipt").is_none());
    let status_reply = client
        .get_json(
            &format!(
                "{gw2_url}/v1/edge/streams/{}/{}/status?generation=1",
                stream.device, stream.stream
            ),
            &stream.tenant,
            None,
        )
        .expect("GET quorum status on degraded gw-2");
    assert_eq!(status_reply.status, 503);
    let (st_drain, json_drain) = post_drain(client, gw2_url, stream, 2);
    assert_eq!(st_drain, 200, "surviving gw-2 drain failed: {json_drain}");
    assert_eq!(json_drain["forwarded_records"].as_u64(), Some(4));
    assert_eq!(json_drain["reclaimed_records"].as_u64(), Some(4));
    assert_eq!(json_drain["cloud_acked_seq"].as_u64(), Some(4));
    let cloud_receipt =
        CustodyReceipt::from_json_value(&json_drain["cloud_receipt"]).expect("cloud receipt");
    assert_eq!(cloud_receipt.payload.custody_tier, CustodyTier::Cloud);
    assert_eq!(cloud_receipt.payload.durable_replica_count, 2);
    cloud_only_trust
        .verify_for_eviction(&cloud_receipt, stream)
        .expect("drained cloud receipt verifies");
    let (st_gw2_samples, json_gw2_samples) = get_samples(client, gw2_url, stream);
    assert_eq!(st_gw2_samples, 200);
    assert_eq!(json_gw2_samples["cloud_acked_seq"].as_u64(), Some(4));
    assert_eq!(
        json_gw2_samples["samples"]
            .as_array()
            .expect("samples array")
            .len(),
        0
    );
    assert_cloud_samples_exact(client, cloud_url, stream, "gw-sample-", 4);
}

fn verify_post_reclaim_rded_and_post_rejoin_writes(
    client: &HttpEdgeClient,
    gw2_url: &str,
    cloud_url: &str,
    stream: &StreamIdentity,
) {
    let replay_batch = SyncBatch::new(
        stream.clone(),
        vec![
            make_record(1, b"gw-sample-1"),
            make_record(2, b"gw-sample-2"),
            make_record(3, b"gw-sample-3"),
            make_record(4, b"gw-sample-4"),
        ],
    )
    .expect("replay batch 1..=4");
    let (st_replay, json_replay) = post_batch(client, gw2_url, &replay_batch);
    assert_eq!(
        st_replay, 200,
        "post-reclaim RDED replay failed: {json_replay}"
    );
    assert_eq!(json_replay["accepted_count"].as_u64(), Some(0));
    assert_eq!(json_replay["deduplicated_count"].as_u64(), Some(4));
    let tampered_batch = SyncBatch::new(stream.clone(), vec![make_record(2, b"TAMPERED-SEQ-2")])
        .expect("tampered batch");
    let (st_conflict, json_conflict) = post_batch(client, gw2_url, &tampered_batch);
    assert_eq!(
        st_conflict, 409,
        "post-reclaim RDED tamper must return 409: {json_conflict}"
    );
    assert_eq!(
        json_conflict["code"].as_str(),
        Some("EDGE_PAYLOAD_CONFLICT")
    );
    let batch_5_6 = SyncBatch::new(
        stream.clone(),
        vec![
            make_record(5, b"gw-sample-5"),
            make_record(6, b"gw-sample-6"),
        ],
    )
    .expect("batch [5, 6]");
    let (st_56, json_56) = post_batch(client, gw2_url, &batch_5_6);
    assert_eq!(st_56, 200, "post-rejoin ingest failed: {json_56}");
    assert_eq!(json_56["durable_replica_count"].as_u64(), Some(2));
    let (st_drain2, json_drain2) = post_drain(client, gw2_url, stream, 4);
    assert_eq!(st_drain2, 200, "second drain failed: {json_drain2}");
    assert_eq!(json_drain2["forwarded_records"].as_u64(), Some(2));
    assert_eq!(json_drain2["reclaimed_records"].as_u64(), Some(2));
    assert_eq!(json_drain2["cloud_acked_seq"].as_u64(), Some(6));
    assert_cloud_samples_exact(client, cloud_url, stream, "gw-sample-", 6);
}

#[test]
fn live_gateway_quorum_ingest_kill_failover_cloud_drain_and_rejoin() {
    let dir = tempfile::tempdir().expect("tempdir");
    let cloud_db = dir.path().join("cloud.rdb");
    let gw1_db = dir.path().join("gw1.rdb");
    let gw2_db = dir.path().join("gw2.rdb");
    let journal_path = dir.path().join("device.rdej");
    let client = HttpEdgeClient::new(15_000);
    let replica_proxy = SwitchableProxy::new();
    let cloud = ManagedHttpNode::start(
        &cloud_db,
        EdgeSyncServerConfig {
            role: EdgeNodeRole::ReplicatedCloud,
            gateway_peers: vec![replica_proxy.base_url()],
            ..Default::default()
        },
        true,
    );
    let replica = ManagedHttpNode::start(
        &dir.path().join("replica.rdb"),
        EdgeSyncServerConfig {
            role: EdgeNodeRole::ReplicatedCloud,
            gateway_peers: vec![cloud.base_url()],
            ..Default::default()
        },
        true,
    );
    let cloud_key = fetch_custody_key(&client, &cloud.base_url());
    assert_eq!(cloud_key.custody_tier, "cloud");
    let gw1_proxy = SwitchableProxy::new();
    let (gw2_listener, gw2_addr) = reserve_distinct_listeners(1)
        .into_iter()
        .next()
        .expect("gw2 listener");
    let gw1_cfg = gateway_config(
        "gw-site-1",
        format!("http://{gw2_addr}"),
        Some(cloud.base_url()),
        Some((cloud_key.key_id.as_str(), cloud_key.verifying_key)),
    );
    let gw2_cfg = gateway_config(
        "gw-site-2",
        gw1_proxy.base_url(),
        Some(cloud.base_url()),
        Some((cloud_key.key_id.as_str(), cloud_key.verifying_key)),
    );
    let gw1 = ManagedHttpNode::start(&gw1_db, gw1_cfg.clone(), true);
    gw1_proxy.set_target(gw1.addr);
    let gw2 = ManagedHttpNode::start_with_listener(&gw2_db, gw2_listener, gw2_cfg, true);
    let gw1_key = fetch_custody_key(&client, &gw1.base_url());
    let gw2_key = fetch_custody_key(&client, &gw2.base_url());
    assert_eq!(gw1_key.custody_tier, "redundant_gateway");
    assert_eq!(gw2_key.custody_tier, "redundant_gateway");
    assert!(gw1_key.key_id.starts_with("gw-k-"));
    assert!(gw2_key.key_id.starts_with("gw-k-"));
    let cloud_only_trust = CustodyTrustPolicy::new()
        .with_cloud_key(cloud_key.key_id.as_str(), cloud_key.verifying_key)
        .expect("cloud-only trust");
    let device_gw_trust = cloud_only_trust
        .clone()
        .with_gateway_key(gw1_key.key_id.as_str(), gw1_key.verifying_key)
        .expect("pin gw1")
        .with_gateway_key(gw2_key.key_id.as_str(), gw2_key.verifying_key)
        .expect("pin gw2")
        .with_allow_gateway_custody(true);
    let stream =
        StreamIdentity::new("default", "sensor-site-01", "telemetry", 1).expect("stream id");
    run_quorum_ooo_and_device_eviction(
        &client,
        &gw1.base_url(),
        &stream,
        &cloud_only_trust,
        &device_gw_trust,
        &journal_path,
    );
    gw1_proxy.set_offline();
    gw1.kill();
    let (failed, _) = post_drain(&client, &gw2.base_url(), &stream, 4);
    assert!(matches!(failed, 502 | 503));
    let (status, retained) = get_samples(&client, &gw2.base_url(), &stream);
    assert_eq!(status, 200);
    assert_eq!(retained["cloud_acked_seq"], 0);
    assert_eq!(retained["samples"].as_array().unwrap().len(), 4);
    replica_proxy.set_target(replica.addr);
    verify_degraded_gw2_refusal_and_cloud_drain(
        &client,
        &gw2.base_url(),
        &cloud.base_url(),
        &stream,
        &cloud_only_trust,
    );
    let gw1_restarted = ManagedHttpNode::start(&gw1_db, gw1_cfg, true);
    gw1_proxy.set_target(gw1_restarted.addr);
    let gw1_key_after = fetch_custody_key(&client, &gw1_restarted.base_url());
    assert_eq!(gw1_key_after.authority_id, gw1_key.authority_id);
    assert_eq!(gw1_key_after.key_id, gw1_key.key_id);
    assert_eq!(gw1_key_after.custody_tier, gw1_key.custody_tier);
    assert_eq!(gw1_key_after.verifying_key_hex, gw1_key.verifying_key_hex);
    verify_post_reclaim_rded_and_post_rejoin_writes(
        &client,
        &gw2.base_url(),
        &cloud.base_url(),
        &stream,
    );
    gw1_restarted.kill();
    gw2.kill();
    let promoted = ManagedHttpNode::start(&gw2_db, EdgeSyncServerConfig::default(), true);
    let old = SyncBatch::new(stream.clone(), vec![make_record(1, b"gw-sample-1")]).unwrap();
    assert_eq!(post_batch(&client, &promoted.base_url(), &old).0, 503);
    promoted.kill();
    cloud.kill();
    assert_cloud_samples_exact(&client, &replica.base_url(), &stream, "gw-sample-", 6);
    replica.kill();
}

#[test]
fn live_gateway_drain_rejects_untrusted_rogue_cloud_without_reclaiming() {
    let dir = tempfile::tempdir().expect("tempdir");
    let client = HttpEdgeClient::new(15_000);
    let real_cloud = ManagedHttpNode::start(
        &dir.path().join("real_cloud.rdb"),
        EdgeSyncServerConfig::default(),
        true,
    );
    let rogue_cloud = ManagedHttpNode::start(
        &dir.path().join("rogue_cloud.rdb"),
        EdgeSyncServerConfig::default(),
        true,
    );
    let real_key = fetch_custody_key(&client, &real_cloud.base_url());
    let rogue_key = fetch_custody_key(&client, &rogue_cloud.base_url());
    assert_ne!(real_key.verifying_key_hex, rogue_key.verifying_key_hex);
    let mut listeners = reserve_distinct_listeners(2).into_iter();
    let (gw1_listener, gw1_addr) = listeners.next().expect("gw1 listener");
    let (gw2_listener, gw2_addr) = listeners.next().expect("gw2 listener");
    let gw1 = ManagedHttpNode::start_with_listener(
        &dir.path().join("gw1.rdb"),
        gw1_listener,
        gateway_config(
            "gw-rogue-test-1",
            format!("http://{gw2_addr}"),
            Some(rogue_cloud.base_url()),
            Some((real_key.key_id.as_str(), real_key.verifying_key)),
        ),
        true,
    );
    let gw2 = ManagedHttpNode::start_with_listener(
        &dir.path().join("gw2.rdb"),
        gw2_listener,
        gateway_config(
            "gw-rogue-test-2",
            format!("http://{gw1_addr}"),
            Some(rogue_cloud.base_url()),
            None,
        ),
        true,
    );
    let stream =
        StreamIdentity::new("default", "sensor-rogue-01", "telemetry", 1).expect("stream id");
    let batch = SyncBatch::new(
        stream.clone(),
        vec![make_record(1, b"rogue-1"), make_record(2, b"rogue-2")],
    )
    .expect("batch [1, 2]");
    let (st_ing, json_ing) = post_batch(&client, &gw1.base_url(), &batch);
    assert_eq!(st_ing, 200, "quorum ingest failed: {json_ing}");
    let (st_rogue, json_rogue) = post_drain(&client, &gw1.base_url(), &stream, 4);
    assert_eq!(
        st_rogue, 502,
        "expected 502 on rogue cloud receipt: {json_rogue}"
    );
    assert_eq!(
        json_rogue["code"].as_str(),
        Some("EDGE_UPSTREAM_RECEIPT_INVALID")
    );
    let (st_samples1, json_samples1) = get_samples(&client, &gw1.base_url(), &stream);
    assert_eq!(st_samples1, 200);
    assert_eq!(json_samples1["cloud_acked_seq"].as_u64(), Some(0));
    assert_eq!(
        json_samples1["samples"]
            .as_array()
            .expect("gw1 retained samples")
            .len(),
        2
    );
    let (st_unconf, json_unconf) = post_drain(&client, &gw2.base_url(), &stream, 4);
    assert_eq!(
        st_unconf, 503,
        "expected 503 on unconfigured upstream trust: {json_unconf}"
    );
    assert_eq!(
        json_unconf["code"].as_str(),
        Some("EDGE_UPSTREAM_TRUST_UNCONFIGURED")
    );
    let (st_samples2, json_samples2) = get_samples(&client, &gw2.base_url(), &stream);
    assert_eq!(st_samples2, 200);
    assert_eq!(json_samples2["cloud_acked_seq"].as_u64(), Some(0));
    assert_eq!(
        json_samples2["samples"]
            .as_array()
            .expect("gw2 retained samples")
            .len(),
        2
    );
    gw1.kill();
    gw2.kill();
    rogue_cloud.kill();
    real_cloud.kill();
}

fn assert_relay_guards(
    client: &HttpEdgeClient,
    relay_url_base: &str,
    stream: &StreamIdentity,
    env_b1_bytes: &[u8],
) {
    let key_reply = client
        .get_json(
            &format!("{relay_url_base}/v1/edge/custody-key"),
            "default",
            None,
        )
        .expect("GET relay custody-key");
    assert_eq!(key_reply.status, 404);
    let batch = SyncBatch::new(
        stream.clone(),
        vec![make_record(1, b"relay-1"), make_record(2, b"relay-2")],
    )
    .expect("batch [1, 2]");
    let (st_batch, json_batch) = post_batch(client, relay_url_base, &batch);
    assert_eq!(
        st_batch, 403,
        "peer relay must refuse /batches: {json_batch}"
    );
    assert_eq!(json_batch["code"].as_str(), Some("EDGE_RELAY_NO_CUSTODY"));
    let relay_endpoint = format!(
        "{relay_url_base}/v1/edge/streams/{}/{}/relay",
        stream.device, stream.stream
    );
    let mismatch_reply = client
        .post_json(&relay_endpoint, "tenant-b", None, env_b1_bytes)
        .expect("POST tenant mismatch");
    assert_eq!(mismatch_reply.status, 403);
    let max_hop_env = RelayEnvelope::new(
        "peer-loop",
        EDGE_RELAY_MAX_HOPS,
        SyncBatch::new(stream.clone(), vec![make_record(99, b"loop")]).expect("loop batch"),
    )
    .expect("max hop env");
    let max_hop_bytes = serde_json::to_vec(&max_hop_env.to_json_value().expect("loop json"))
        .expect("serialize loop env");
    let hop_reply = client
        .post_json(&relay_endpoint, &stream.tenant, None, &max_hop_bytes)
        .expect("POST max hop");
    assert_eq!(hop_reply.status, 400);
    let hop_json: Value = serde_json::from_slice(&hop_reply.body).expect("hop json");
    assert_eq!(
        hop_json["code"].as_str(),
        Some("EDGE_RELAY_HOP_LIMIT_EXCEEDED")
    );
}

#[test]
fn live_peer_relay_never_authorizes_eviction_buffers_offline_and_forwards_upstream() {
    let dir = tempfile::tempdir().expect("tempdir");
    let cloud_db = dir.path().join("cloud.rdb");
    let relay_db = dir.path().join("relay.rdb");
    let client = HttpEdgeClient::new(15_000);
    let cloud_proxy = SwitchableProxy::new();
    let cloud = ManagedHttpNode::start(&cloud_db, EdgeSyncServerConfig::default(), true);
    cloud_proxy.set_target(cloud.addr);
    let relay_cfg = EdgeSyncServerConfig {
        role: EdgeNodeRole::PeerRelay,
        authority_id: Some("mesh-relay-01".to_string()),
        gateway_peers: Vec::new(),
        gateway_min_quorum: 2,
        upstream_url: Some(cloud_proxy.base_url()),
        upstream_cloud_keys: BTreeMap::new(),
        peer_token: None,
        upstream_token: None,
        http_timeout_ms: 5_000,
        relay_max_buffered: 32,
    };
    let relay = ManagedHttpNode::start(&relay_db, relay_cfg, false);
    let stream =
        StreamIdentity::new("tenant-a", "mesh-sensor-01", "telemetry", 1).expect("stream id");
    let env_b1 = RelayEnvelope::new(
        "peer-0",
        1,
        SyncBatch::new(
            stream.clone(),
            vec![make_record(1, b"relay-1"), make_record(2, b"relay-2")],
        )
        .expect("batch [1, 2]"),
    )
    .expect("env b1");
    let env_b1_bytes =
        serde_json::to_vec(&env_b1.to_json_value().expect("env json")).expect("serialize env b1");
    assert_relay_guards(&client, &relay.base_url(), &stream, &env_b1_bytes);
    cloud_proxy.set_offline();
    cloud.kill();
    let relay_endpoint = format!(
        "{}/v1/edge/streams/{}/{}/relay",
        relay.base_url(),
        stream.device,
        stream.stream
    );
    let env_b2 = RelayEnvelope::new(
        "peer-0",
        1,
        SyncBatch::new(
            stream.clone(),
            vec![make_record(3, b"relay-3"), make_record(4, b"relay-4")],
        )
        .expect("batch [3, 4]"),
    )
    .expect("env b2");
    let env_b2_bytes = serde_json::to_vec(&env_b2.to_json_value().expect("env b2 json"))
        .expect("serialize env b2");
    for (expected_buf, payload) in [(1u64, &env_b1_bytes), (2u64, &env_b2_bytes)] {
        let reply = client
            .post_json(&relay_endpoint, &stream.tenant, None, payload)
            .expect("POST offline relay");
        assert_eq!(reply.status, 202);
        let json: Value = serde_json::from_slice(&reply.body).expect("relay 202 json");
        assert_eq!(
            json["status"].as_str(),
            Some(RelayStatus::ForwardedOnly.as_wire_str())
        );
        assert_eq!(json["authorizes_eviction"].as_bool(), Some(false));
        assert_eq!(json["forwarded_upstream"].as_bool(), Some(false));
        assert_eq!(json["hop_count"].as_u64(), Some(2));
        assert_eq!(json["buffered_batches"].as_u64(), Some(expected_buf));
        assert!(json.get("receipt").is_none());
    }
    let (st_offline_drain, _) = post_drain(&client, &relay.base_url(), &stream, 16);
    assert_eq!(st_offline_drain, 503);
    let cloud_restarted = ManagedHttpNode::start(&cloud_db, EdgeSyncServerConfig::default(), true);
    cloud_proxy.set_target(cloud_restarted.addr);
    let (st_online_drain, json_online_drain) = post_drain(&client, &relay.base_url(), &stream, 16);
    assert_eq!(
        st_online_drain, 200,
        "online relay drain failed: {json_online_drain}"
    );
    assert_eq!(json_online_drain["status"].as_str(), Some("forwarded_only"));
    assert_eq!(
        json_online_drain["authorizes_eviction"].as_bool(),
        Some(false)
    );
    assert_eq!(json_online_drain["forwarded_batches"].as_u64(), Some(2));
    assert_eq!(json_online_drain["remaining_buffered"].as_u64(), Some(0));
    assert!(json_online_drain.get("receipt").is_none());
    let env_b3 = RelayEnvelope::new(
        "peer-0",
        1,
        SyncBatch::new(stream.clone(), vec![make_record(5, b"relay-5")]).expect("batch [5]"),
    )
    .expect("env b3");
    let env_b3_bytes = serde_json::to_vec(&env_b3.to_json_value().expect("env b3 json"))
        .expect("serialize env b3");
    let online_reply = client
        .post_json(&relay_endpoint, &stream.tenant, None, &env_b3_bytes)
        .expect("POST online relay");
    assert_eq!(online_reply.status, 202);
    let online_json: Value = serde_json::from_slice(&online_reply.body).expect("online 202 json");
    assert_eq!(online_json["forwarded_upstream"].as_bool(), Some(true));
    assert_eq!(online_json["buffered_batches"].as_u64(), Some(0));
    assert_eq!(online_json["authorizes_eviction"].as_bool(), Some(false));
    assert!(online_json.get("receipt").is_none());
    assert_cloud_samples_exact(&client, &cloud_restarted.base_url(), &stream, "relay-", 5);
    let outer = ManagedHttpNode::start(
        &dir.path().join("outer.rdb"),
        EdgeSyncServerConfig {
            role: EdgeNodeRole::PeerRelay,
            upstream_url: Some(relay.base_url()),
            ..Default::default()
        },
        false,
    );
    let url = format!(
        "{}/v1/edge/streams/{}/{}/batches?receipt=required",
        outer.base_url(),
        stream.device,
        stream.stream
    );
    let bytes = reddb_wire::edge_sync::encode_sync_batch_json(&env_b1.batch).unwrap();
    let reply = client
        .post_json(&url, &stream.tenant, None, &bytes)
        .unwrap();
    assert_eq!(reply.status, 200, "{:?}", reply.body);
    let receipt = reddb_wire::edge_sync::decode_custody_receipt_json(&reply.body).unwrap();
    let key = fetch_custody_key(&client, &cloud_restarted.base_url());
    let trust = CustodyTrustPolicy::new()
        .with_cloud_key(key.key_id.as_str(), key.verifying_key)
        .unwrap();
    trust.verify_for_eviction(&receipt, &stream).unwrap();
    assert_eq!(receipt.payload.durable_replica_count, 1);
    for base in [relay.base_url(), cloud_restarted.base_url()] {
        let endpoint = format!(
            "{base}/v1/edge/streams/{}/{}/relay?receipt=required",
            stream.device, stream.stream
        );
        let wrapped = client
            .post_json(&endpoint, &stream.tenant, None, &env_b3_bytes)
            .unwrap();
        assert_eq!(wrapped.status, 200);
        let value: Value = serde_json::from_slice(&wrapped.body).unwrap();
        assert!(value.get("receipt").is_some());
        let compact = client
            .post_json(
                &format!("{endpoint}&compact=1"),
                &stream.tenant,
                None,
                &env_b3_bytes,
            )
            .unwrap();
        assert_eq!(compact.status, 200);
        let proof = reddb_wire::edge_sync::decode_custody_receipt_json(&compact.body).unwrap();
        trust.verify_for_eviction(&proof, &stream).unwrap();
        assert_eq!(proof.payload.contiguous_seq, 5);
    }
    assert_cloud_samples_exact(&client, &cloud_restarted.base_url(), &stream, "relay-", 5);
    cloud_proxy.set_offline();
    assert_ne!(
        client
            .post_json(&url, &stream.tenant, None, &bytes)
            .unwrap()
            .status,
        200
    );
    relay.kill();
    cloud_restarted.kill();
}
