use std::io::{self, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use ed25519_dalek::VerifyingKey;
use reddb_file::edge_journal::{
    EdgeJournal, EdgeJournalConfig, EdgeJournalError, EDGE_JOURNAL_CONTROL_REGION_BYTES,
};
use reddb_file::vfs::StdFile;
use reddb_file::{OpenMode, StdVfs, Vfs};
use reddb_server::auth::{AuthConfig, AuthStore, Role};
use reddb_server::edge_sync::{
    CustodyTrustPolicy, EdgeSyncTransport, EdgeUploadError, EdgeUploader,
};
use reddb_server::{RedDBOptions, RedDBRuntime, RedDBServer};
use reddb_types::encoding::hex;
use reddb_wire::edge_sync::{
    CustodyReceipt, CustodyTier, GapRange, RelayEnvelope, RelayStatus, SampleRecord,
    StreamIdentity, StreamStatus, SyncBatch,
};
use serde_json::Value;

const HEADER_BYTES_MAX: usize = 64 * 1024;

struct HttpReply {
    status: u16,
    body: Vec<u8>,
}

impl HttpReply {
    fn json(&self) -> Value {
        serde_json::from_slice(&self.body).expect("")
    }
}

struct LiveEdgeHttpServer {
    addr: SocketAddr,
    stream: Mutex<Option<TcpStream>>,
    join: Mutex<Option<thread::JoinHandle<io::Result<()>>>>,
    server: Mutex<Option<RedDBServer>>,
}

impl LiveEdgeHttpServer {
    fn start(server: RedDBServer) -> Arc<Self> {
        let listener = TcpListener::bind("127.0.0.1:0").expect("");
        let addr = listener.local_addr().expect("");
        let bg_server = server.clone();
        let join = thread::spawn(move || bg_server.serve_one_on(listener));
        let stream = TcpStream::connect(addr).expect("");
        stream
            .set_read_timeout(Some(Duration::from_secs(30)))
            .expect("");
        stream
            .set_write_timeout(Some(Duration::from_secs(30)))
            .expect("");
        stream.set_nodelay(true).expect("");
        Arc::new(Self {
            addr,
            stream: Mutex::new(Some(stream)),
            join: Mutex::new(Some(join)),
            server: Mutex::new(Some(server)),
        })
    }

    fn request(
        &self,
        method: &str,
        path: &str,
        bearer: Option<&str>,
        tenant_header: Option<&str>,
        body: &[u8],
    ) -> HttpReply {
        let mut guard = self.stream.lock().expect("");
        let stream = guard.as_mut().expect("");
        let mut head = format!(
            "{method} {path} HTTP/1.1\r\nHost: {}\r\nConnection: keep-alive\r\n",
            self.addr
        );
        if let Some(token) = bearer {
            head.push_str(&format!("Authorization: Bearer {token}\r\n"));
        }
        if let Some(tenant) = tenant_header {
            head.push_str(&format!("X-RedDB-Tenant: {tenant}\r\n"));
        }
        if !body.is_empty() || matches!(method, "POST" | "PUT") {
            head.push_str("Content-Type: application/json\r\n");
            head.push_str(&format!("Content-Length: {}\r\n", body.len()));
        }
        head.push_str("\r\n");
        stream.write_all(head.as_bytes()).expect("");
        if !body.is_empty() {
            stream.write_all(body).expect("");
        }
        stream.flush().expect("");
        read_http_reply(stream)
    }

    fn shutdown_and_release_db(&self) {
        let _ = self.stream.lock().expect("").take();
        if let Some(join) = self.join.lock().expect("").take() {
            join.join().expect("").expect("");
        }
        let _ = self.server.lock().expect("").take();
    }
}

impl Drop for LiveEdgeHttpServer {
    fn drop(&mut self) {
        self.shutdown_and_release_db();
    }
}

fn read_http_reply(stream: &mut TcpStream) -> HttpReply {
    let mut header_bytes = Vec::with_capacity(256);
    let mut byte = [0u8; 1];
    while !header_bytes.ends_with(b"\r\n\r\n") {
        let read = stream.read(&mut byte).expect("");
        assert!(read == 1);
        header_bytes.push(byte[0]);
        assert!(header_bytes.len() <= HEADER_BYTES_MAX);
    }

    let head_str = std::str::from_utf8(&header_bytes).expect("");
    let mut lines = head_str.split("\r\n");
    let status_line = lines.next().expect("");
    let status: u16 = status_line
        .split_whitespace()
        .nth(1)
        .and_then(|code| code.parse().ok())
        .expect("");

    let mut content_length: Option<usize> = None;
    let mut is_chunked = false;
    for line in lines {
        if let Some((name, value)) = line.split_once(':') {
            if name.eq_ignore_ascii_case("content-length") {
                content_length = Some(value.trim().parse().expect(""));
            } else if name.eq_ignore_ascii_case("transfer-encoding")
                && value.to_ascii_lowercase().contains("chunked")
            {
                is_chunked = true;
            }
        }
    }

    let body = if let Some(len) = content_length {
        let mut buf = vec![0u8; len];
        stream.read_exact(&mut buf).expect("");
        buf
    } else if is_chunked {
        read_chunked_body(stream)
    } else {
        Vec::new()
    };
    HttpReply { status, body }
}

fn read_chunked_body(stream: &mut TcpStream) -> Vec<u8> {
    let mut out = Vec::new();
    loop {
        let size_line = read_crlf_line(stream);
        let hex_part = size_line.split(';').next().unwrap_or("").trim();
        let chunk_len = usize::from_str_radix(hex_part, 16).expect("");
        if chunk_len == 0 {
            let _ = read_crlf_line(stream);
            return out;
        }
        let start = out.len();
        out.resize(start + chunk_len, 0);
        stream.read_exact(&mut out[start..]).expect("");
        let trailer = read_crlf_line(stream);
        assert!(trailer.is_empty());
    }
}

fn read_crlf_line(stream: &mut TcpStream) -> String {
    let mut bytes = Vec::new();
    let mut b = [0u8; 1];
    while !bytes.ends_with(b"\r\n") {
        let read = stream.read(&mut b).expect("");
        assert!(read == 1);
        bytes.push(b[0]);
    }
    bytes.truncate(bytes.len() - 2);
    String::from_utf8(bytes).expect("")
}

struct CustodyKeyInfo {
    authority_id: String,
    key_id: String,
    custody_tier: String,
    verifying_key_hex: String,
    verifying_key: VerifyingKey,
}

fn fetch_custody_key(server: &LiveEdgeHttpServer, bearer: Option<&str>) -> CustodyKeyInfo {
    let reply = server.request("GET", "/v1/edge/custody-key", bearer, None, &[]);
    assert_eq!(reply.status, 200);
    let json = reply.json();
    let authority_id = json["authority_id"].as_str().expect("").to_string();
    let key_id = json["key_id"].as_str().expect("").to_string();
    let custody_tier = json["custody_tier"].as_str().expect("").to_string();
    let verifying_key_hex = json["verifying_key_hex"].as_str().expect("").to_string();
    assert_eq!(custody_tier, "cloud");
    assert_eq!(verifying_key_hex.len(), 64);

    let mut key_bytes = [0u8; 32];
    hex::decode_to_slice(&verifying_key_hex, &mut key_bytes).expect("");
    let verifying_key = VerifyingKey::from_bytes(&key_bytes).expect("");
    CustodyKeyInfo {
        authority_id,
        key_id,
        custody_tier,
        verifying_key_hex,
        verifying_key,
    }
}

struct HttpEdgeSyncTransport {
    server: Arc<LiveEdgeHttpServer>,
    bearer: Option<String>,
    tenant_header: Option<String>,
}

impl HttpEdgeSyncTransport {
    fn new(
        server: Arc<LiveEdgeHttpServer>,
        bearer: Option<String>,
        tenant_header: Option<String>,
    ) -> Self {
        Self {
            server,
            bearer,
            tenant_header,
        }
    }
}

impl EdgeSyncTransport for HttpEdgeSyncTransport {
    fn fetch_status(&self, stream: &StreamIdentity) -> Result<StreamStatus, EdgeUploadError> {
        let path = format!(
            "/v1/edge/streams/{}/{}/status?generation={}",
            stream.device, stream.stream, stream.generation
        );
        let reply = self.server.request(
            "GET",
            &path,
            self.bearer.as_deref(),
            self.tenant_header.as_deref(),
            &[],
        );
        if reply.status != 200 {
            return Err(EdgeUploadError::Transport {
                reason: format!(
                    "HTTP {} on status: {}",
                    reply.status,
                    String::from_utf8_lossy(&reply.body)
                ),
            });
        }
        let json = reply.json();
        Ok(StreamStatus::from_json_value(&json)?)
    }

    fn upload_batch(&self, batch: SyncBatch) -> Result<CustodyReceipt, EdgeUploadError> {
        let path = format!(
            "/v1/edge/streams/{}/{}/batches",
            batch.stream.device, batch.stream.stream
        );
        let payload = serde_json::to_vec(&batch.to_json_value()?).map_err(|err| {
            EdgeUploadError::Transport {
                reason: format!("failed to serialize batch JSON: {err}"),
            }
        })?;
        let reply = self.server.request(
            "POST",
            &path,
            self.bearer.as_deref(),
            self.tenant_header.as_deref(),
            &payload,
        );
        if reply.status != 200 {
            return Err(EdgeUploadError::Transport {
                reason: format!(
                    "HTTP {} on batch upload: {}",
                    reply.status,
                    String::from_utf8_lossy(&reply.body)
                ),
            });
        }
        let json = reply.json();
        let receipt_val = json
            .get("receipt")
            .ok_or_else(|| EdgeUploadError::Transport {
                reason: "missing receipt field in HTTP batch response".to_string(),
            })?;
        Ok(CustodyReceipt::from_json_value(receipt_val)?)
    }
}

fn fill_bounded_disk_journal(journal_path: &Path) -> EdgeJournal<StdFile> {
    let config = EdgeJournalConfig {
        total_capacity_bytes: 64 * 1024,
        reserved_percent: 20,
        segment_size_bytes: 4096,
    };
    let file = StdVfs
        .open(journal_path, OpenMode::create_keep())
        .expect("");
    let mut journal = EdgeJournal::create_or_open(file, config, 1).expect("");
    let layout = journal.layout();
    assert_eq!(layout.data_start_offset, 16 * 1024);
    assert_eq!(layout.segment_count, 12);
    for seq in 1..=24u64 {
        let mut payload = vec![u8::try_from(seq).expect(""); 1900];
        payload[0..8].copy_from_slice(&seq.to_le_bytes());
        let ts = i64::try_from(1_735_000_000_000u64 + seq * 1_000).expect("");
        let assigned = journal.append(ts, &payload).expect("");
        assert_eq!(assigned, seq);
    }
    journal.flush().expect("");

    let overflow_payload = vec![0xee; 1900];
    for expected_drops in 1..=3u64 {
        let err = journal
            .append(1_735_000_999_000, &overflow_payload)
            .expect_err("full journal must reject appends with BufferFull");
        assert!(matches!(
            err,
            EdgeJournalError::BufferFull {
                dropped_samples_total,
                ..
            } if dropped_samples_total == expected_drops
        ));
    }
    let raw_bytes = std::fs::read(journal_path).expect("");
    let headroom_start = usize::try_from(EDGE_JOURNAL_CONTROL_REGION_BYTES).expect("");
    let headroom_end = usize::try_from(layout.data_start_offset).expect("");
    assert!(raw_bytes[headroom_start..headroom_end]
        .iter()
        .all(|&b| b == 0));
    journal
}

fn journal_sample_record(journal: &EdgeJournal<StdFile>, seq: u64) -> SampleRecord {
    let samples = journal.read_batch(seq - 1, 1, 32 * 1024).expect("");
    assert_eq!(samples.len(), 1);
    let sample = &samples[0];
    assert_eq!(sample.sequence, seq);
    SampleRecord::new(
        sample.sequence,
        sample.event_time_ns,
        sample.payload.clone(),
    )
    .expect("")
}

fn post_batch_raw(
    server: &LiveEdgeHttpServer,
    batch: &SyncBatch,
    bearer: Option<&str>,
    tenant_header: Option<&str>,
) -> HttpReply {
    let path = format!(
        "/v1/edge/streams/{}/{}/batches",
        batch.stream.device, batch.stream.stream
    );
    let body = serde_json::to_vec(&batch.to_json_value().expect("")).expect("");
    server.request("POST", &path, bearer, tenant_header, &body)
}

fn assert_cloud_samples_intact(
    server: &LiveEdgeHttpServer,
    stream: &StreamIdentity,
    expected_count: usize,
) {
    let path = format!(
        "/v1/edge/streams/{}/{}/samples?generation={}&after_seq=0&limit=100",
        stream.device, stream.stream, stream.generation
    );
    let reply = server.request("GET", &path, None, None, &[]);
    assert_eq!(reply.status, 200);
    let json = reply.json();
    assert_eq!(json["read_only"].as_bool(), Some(true));
    assert_eq!(
        json["last_contiguous_seq"].as_u64(),
        Some(u64::try_from(expected_count).expect(""))
    );
    assert_eq!(json["known_gaps"].as_array().expect("").len(), 0);

    let samples = json["samples"].as_array().expect("");
    assert_eq!(samples.len(), expected_count);
    for (idx, item) in samples.iter().enumerate() {
        let record = SampleRecord::from_json_value(item).expect("");
        let expected_seq = u64::try_from(idx + 1).expect("");
        assert_eq!(record.sequence, expected_seq);
        if expected_seq <= 24 {
            assert_eq!(record.payload.len(), 1900);
            assert_eq!(&record.payload[0..8], &expected_seq.to_le_bytes());
        } else if expected_seq == 25 {
            assert_eq!(record.payload, b"post-reclaim-sample-25");
        } else if expected_seq == 26 {
            assert_eq!(record.payload, b"post-reclaim-sample-26");
        }
    }
}

fn verify_out_of_order_and_gap_fill(
    server: &LiveEdgeHttpServer,
    stream: &StreamIdentity,
    trust: &CustodyTrustPolicy,
    rec1: &SampleRecord,
    rec2: &SampleRecord,
    rec3: &SampleRecord,
) {
    let batch_ooo = SyncBatch::new(stream.clone(), vec![rec1.clone(), rec3.clone()]).expect("");
    let reply_ooo = post_batch_raw(server, &batch_ooo, None, None);
    assert_eq!(reply_ooo.status, 200);
    let json_ooo = reply_ooo.json();
    let receipt_ooo = CustodyReceipt::from_json_value(&json_ooo["receipt"]).expect("");
    trust.verify_for_eviction(&receipt_ooo, stream).expect("");
    assert_eq!(receipt_ooo.payload.contiguous_seq, 1);
    assert_eq!(json_ooo["accepted_count"].as_u64(), Some(2));
    assert_eq!(json_ooo["deduplicated_count"].as_u64(), Some(0));
    let status_ooo = StreamStatus::from_json_value(&json_ooo["status"]).expect("");
    assert!(status_ooo.read_only);
    assert_eq!(status_ooo.known_gaps, vec![GapRange::new(2, 2).expect("")]);

    let batch_fill = SyncBatch::new(stream.clone(), vec![rec2.clone()]).expect("");
    let reply_fill = post_batch_raw(server, &batch_fill, None, None);
    assert_eq!(reply_fill.status, 200);
    let json_fill = reply_fill.json();
    let receipt_fill = CustodyReceipt::from_json_value(&json_fill["receipt"]).expect("");
    trust.verify_for_eviction(&receipt_fill, stream).expect("");
    assert_eq!(receipt_fill.payload.contiguous_seq, 3);
    let status_fill = StreamStatus::from_json_value(&json_fill["status"]).expect("");
    assert!(status_fill.known_gaps.is_empty());
}

fn verify_uploader_catchup_and_reclaim(
    server: &Arc<LiveEdgeHttpServer>,
    journal: EdgeJournal<StdFile>,
    stream: &StreamIdentity,
    trust: &CustodyTrustPolicy,
) {
    let transport = HttpEdgeSyncTransport::new(Arc::clone(server), None, None);
    let mut uploader = EdgeUploader::new(
        journal,
        stream.clone(),
        trust.clone(),
        transport,
        4,
        64 * 1024,
    )
    .expect("");
    let catchup1 = uploader.sync_until_caught_up(16).expect("");
    assert!(catchup1.caught_up);
    assert_eq!(catchup1.uploaded_records_total, 21);
    assert_eq!(uploader.journal().stats().durable_receipt_seq, 24);
    assert_eq!(uploader.journal().stats().active_segments, 0);

    assert_eq!(
        uploader
            .journal_mut()
            .append_durable(1_735_001_025_000, b"post-reclaim-sample-25")
            .expect(""),
        25
    );
    assert_eq!(
        uploader
            .journal_mut()
            .append_durable(1_735_001_026_000, b"post-reclaim-sample-26")
            .expect(""),
        26
    );
    let catchup2 = uploader.sync_until_caught_up(4).expect("");
    assert!(catchup2.caught_up);
    assert_eq!(uploader.journal().stats().durable_receipt_seq, 26);
    assert_eq!(uploader.journal().stats().active_segments, 0);
}

fn verify_post_restart_durability_and_replay(
    server2: &LiveEdgeHttpServer,
    key1: &CustodyKeyInfo,
    stream: &StreamIdentity,
    trust: &CustodyTrustPolicy,
    replay_batch: &SyncBatch,
    conflict_batch: &SyncBatch,
) {
    let key2 = fetch_custody_key(server2, None);
    assert_eq!(key2.authority_id, key1.authority_id);
    assert_eq!(key2.key_id, key1.key_id);
    assert_eq!(key2.custody_tier, key1.custody_tier);
    assert_eq!(key2.verifying_key_hex, key1.verifying_key_hex);

    let status_reply = server2.request(
        "GET",
        "/v1/edge/streams/edge-rig-01/telemetry/status?generation=1",
        None,
        None,
        &[],
    );
    assert_eq!(status_reply.status, 200);
    let status_after = StreamStatus::from_json_value(&status_reply.json()).expect("");
    assert_eq!(status_after.last_contiguous_seq, 26);
    assert!(status_after.known_gaps.is_empty());
    assert!(status_after.read_only);
    assert_cloud_samples_intact(server2, stream, 26);

    let replay_reply = post_batch_raw(server2, replay_batch, None, None);
    assert_eq!(replay_reply.status, 200);
    let replay_json = replay_reply.json();
    assert_eq!(replay_json["accepted_count"].as_u64(), Some(0));
    assert_eq!(replay_json["deduplicated_count"].as_u64(), Some(3));
    let replay_receipt = CustodyReceipt::from_json_value(&replay_json["receipt"]).expect("");
    trust
        .verify_for_eviction(&replay_receipt, stream)
        .expect("");
    assert_eq!(replay_receipt.payload.contiguous_seq, 26);
    assert_cloud_samples_intact(server2, stream, 26);

    let post_restart_conflict = post_batch_raw(server2, conflict_batch, None, None);
    assert_eq!(post_restart_conflict.status, 409);
}

#[test]
fn edge_http_offline_fill_gap_sync_conflict_reclaim_and_server_crash_restart() {
    let dir = tempfile::tempdir().expect("");
    let db_path = dir.path().join("edge_cloud.rdb");
    let journal_path = dir.path().join("device_journal.rdej");
    let stream = StreamIdentity::new("default", "edge-rig-01", "telemetry", 1).expect("");

    let runtime1 = RedDBRuntime::with_options(RedDBOptions::persistent(&db_path)).expect("");
    let server1 = LiveEdgeHttpServer::start(RedDBServer::new(runtime1));
    let key1 = fetch_custody_key(&server1, None);
    let trust = CustodyTrustPolicy::new()
        .with_cloud_key(key1.key_id.as_str(), key1.verifying_key)
        .expect("");

    let journal = fill_bounded_disk_journal(&journal_path);
    assert_eq!(journal.stats().dropped_samples_total, 3);
    assert_eq!(journal.stats().active_segments, 12);
    let rec1 = journal_sample_record(&journal, 1);
    let rec2 = journal_sample_record(&journal, 2);
    let rec3 = journal_sample_record(&journal, 3);

    verify_out_of_order_and_gap_fill(&server1, &stream, &trust, &rec1, &rec2, &rec3);
    verify_uploader_catchup_and_reclaim(&server1, journal, &stream, &trust);

    let conflicting_rec2 =
        SampleRecord::new(2, 1_735_000_002_000, b"TAMPERED-SEQ-2".to_vec()).expect("");
    let conflict_batch = SyncBatch::new(stream.clone(), vec![conflicting_rec2]).expect("");
    assert_eq!(
        post_batch_raw(&server1, &conflict_batch, None, None).status,
        409
    );

    let samples_path = format!(
        "/v1/edge/streams/{}/{}/samples",
        stream.device, stream.stream
    );
    let put_reply = server1.request("PUT", &samples_path, None, None, b"{}");
    assert_eq!(put_reply.status, 403);
    assert!(String::from_utf8_lossy(&put_reply.body).contains("read-only"));
    let del_reply = server1.request("DELETE", &samples_path, None, None, &[]);
    assert_eq!(del_reply.status, 403);
    assert!(String::from_utf8_lossy(&del_reply.body).contains("read-only"));
    server1.shutdown_and_release_db();
    drop(server1);

    let runtime2 = RedDBRuntime::with_options(RedDBOptions::persistent(&db_path)).expect("");
    let server2 = LiveEdgeHttpServer::start(RedDBServer::new(runtime2));
    let replay_batch = SyncBatch::new(stream.clone(), vec![rec1, rec2, rec3]).expect("");
    verify_post_restart_durability_and_replay(
        &server2,
        &key1,
        &stream,
        &trust,
        &replay_batch,
        &conflict_batch,
    );
    server2.shutdown_and_release_db();
}

fn setup_two_tenant_edge_server(db_path: &Path) -> (Arc<LiveEdgeHttpServer>, String, String) {
    let runtime = RedDBRuntime::with_options(RedDBOptions::persistent(db_path)).expect("");
    let auth = Arc::new(AuthStore::new(AuthConfig {
        enabled: true,
        require_auth: true,
        ..AuthConfig::default()
    }));
    auth.create_user_in_tenant(Some("tenant-a"), "edge-a", "pw", Role::Write)
        .expect("");
    auth.create_user_in_tenant(Some("tenant-b"), "edge-b", "pw", Role::Write)
        .expect("");
    let token_a = auth
        .create_api_key_in_tenant(Some("tenant-a"), "edge-a", "key-a", Role::Write)
        .expect("")
        .key;
    let token_b = auth
        .create_api_key_in_tenant(Some("tenant-b"), "edge-b", "key-b", Role::Write)
        .expect("")
        .key;
    let server = LiveEdgeHttpServer::start(RedDBServer::new(runtime).with_auth(auth));
    (server, token_a, token_b)
}

fn assert_relay_rejections(
    server: &LiveEdgeHttpServer,
    relay_path: &str,
    token_a: &str,
    token_b: &str,
    relay_body: &[u8],
) {
    assert_eq!(
        server
            .request("POST", relay_path, None, None, relay_body)
            .status,
        401
    );
    assert_eq!(
        server
            .request(
                "POST",
                relay_path,
                Some(token_b),
                Some("tenant-a"),
                relay_body,
            )
            .status,
        403
    );
    assert_eq!(
        server
            .request(
                "POST",
                "/v1/edge/streams/other-device/telemetry/relay",
                Some(token_a),
                None,
                relay_body,
            )
            .status,
        400
    );
    assert_eq!(
        server
            .request(
                "POST",
                "/v1/edge/streams/sensor-relay-01/other-stream/relay",
                Some(token_a),
                None,
                relay_body,
            )
            .status,
        400
    );
}

#[test]
fn edge_http_relay_envelope_uploads_samples_and_enforces_tenant_isolation() {
    let dir = tempfile::tempdir().expect("");
    let db_path = dir.path().join("edge_relay_tenants.rdb");
    let (server, token_a, token_b) = setup_two_tenant_edge_server(&db_path);

    let key = fetch_custody_key(&server, Some(&token_a));
    let trust = CustodyTrustPolicy::new()
        .with_cloud_key(key.key_id.as_str(), key.verifying_key)
        .expect("");

    let stream_a = StreamIdentity::new("tenant-a", "sensor-relay-01", "telemetry", 1).expect("");
    let batch = SyncBatch::new(
        stream_a.clone(),
        vec![
            SampleRecord::new(1, 1_735_100_001_000, b"relayed-1".to_vec()).expect(""),
            SampleRecord::new(2, 1_735_100_002_000, b"relayed-2".to_vec()).expect(""),
            SampleRecord::new(3, 1_735_100_003_000, b"relayed-3".to_vec()).expect(""),
        ],
    )
    .expect("");
    let envelope = RelayEnvelope::new("mesh-peer-07", 2, batch).expect("");
    assert_eq!(envelope.status, RelayStatus::ForwardedOnly);
    assert!(!envelope.authorizes_eviction());
    let relay_body = serde_json::to_vec(&envelope.to_json_value().expect("")).expect("");

    let relay_path = "/v1/edge/streams/sensor-relay-01/telemetry/relay";
    assert_relay_rejections(&server, relay_path, &token_a, &token_b, &relay_body);

    let ok_reply = server.request("POST", relay_path, Some(&token_a), None, &relay_body);
    assert_eq!(ok_reply.status, 200);
    let ok_json = ok_reply.json();
    assert_eq!(ok_json["accepted_count"].as_u64(), Some(3));
    assert_eq!(ok_json["deduplicated_count"].as_u64(), Some(0));
    assert_eq!(ok_json["relay_peer_id"].as_str(), Some("mesh-peer-07"));
    assert_eq!(ok_json["hop_count"].as_u64(), Some(2));
    let receipt = CustodyReceipt::from_json_value(&ok_json["receipt"]).expect("");
    assert_eq!(receipt.payload.custody_tier, CustodyTier::Cloud);
    assert_eq!(receipt.payload.contiguous_seq, 3);
    trust.verify_for_eviction(&receipt, &stream_a).expect("");

    let samples_path = "/v1/edge/streams/sensor-relay-01/telemetry/samples?generation=1";
    let a_json = server
        .request("GET", samples_path, Some(&token_a), None, &[])
        .json();
    assert_eq!(a_json["last_contiguous_seq"].as_u64(), Some(3));
    assert_eq!(a_json["read_only"].as_bool(), Some(true));
    assert_eq!(a_json["samples"].as_array().expect("").len(), 3);

    let b_json = server
        .request("GET", samples_path, Some(&token_b), None, &[])
        .json();
    assert_eq!(b_json["last_contiguous_seq"].as_u64(), Some(0));
    assert_eq!(b_json["samples"].as_array().expect("").len(), 0);

    server.shutdown_and_release_db();
}
