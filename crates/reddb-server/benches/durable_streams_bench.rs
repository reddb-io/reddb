//! Durable Streams Benchmark Suite (ADR 0090 / Issue #2344).
//!
//! Measures end-to-end throughput (events/s, MiB/s), latency percentiles (p50/p95/p99),
//! and exact on-disk WAL byte overhead across:
//!   - SQL `STREAM APPEND` (single & batched), SQL `INSERT INTO <stream>`, SQL `VECTOR(...)`
//!   - RedWire Express Binary TCP (`StreamAppend`, `StreamFetch`, firehose `StreamSubscribe` push)
//!   - Live producer -> subscriber end-to-end TCP push wakeup latency
//!   - Cross-collection `TABLE LEFT JOIN STREAM` anti-join latency
//!   - Persistent WAL + paged storage durability (including measured WAL bytes/event)
//!
//! Run:
//!   cargo bench --profile release-fast -p reddb-io-server --bench durable_streams_bench

use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use reddb_server::wire::redwire::start_redwire_listener_on;
use reddb_server::{RedDBOptions, RedDBRuntime};
use reddb_wire::redwire::{
    build_auth_response_anonymous_payload, build_client_hello_frame, build_request_frame,
    build_stream_frame, decode_stream_append_ok, decode_stream_event_push_batch,
    decode_stream_fetch_response, encode_stream_append, encode_stream_fetch,
    encode_stream_subscribe, read_frame_async, write_frame_async, BinaryStreamPayload, MessageKind,
    StreamAppendEntryWire, StreamAppendRequest, StreamFetchRequest, StreamStartPosition,
    StreamSubscribeRequest, FEATURE_DURABLE_STREAM, REDWIRE_MAGIC,
};
use tokio::io::AsyncWriteExt;
use tokio::net::{TcpListener, TcpStream};

struct BenchRow {
    name: &'static str,
    mode: &'static str,
    events: usize,
    payload_bytes: usize,
    elapsed: Duration,
    p50_us: f64,
    p95_us: f64,
    p99_us: f64,
    wal_bytes_per_event: Option<f64>,
}

impl BenchRow {
    fn events_per_sec(&self) -> f64 {
        let secs = self.elapsed.as_secs_f64();
        if secs <= 0.0 {
            0.0
        } else {
            self.events as f64 / secs
        }
    }

    fn payload_mib_per_sec(&self) -> f64 {
        let secs = self.elapsed.as_secs_f64();
        if secs <= 0.0 {
            0.0
        } else {
            (self.events as f64 * self.payload_bytes as f64) / (1024.0 * 1024.0) / secs
        }
    }
}

fn percentiles_us(samples: &mut [Duration]) -> (f64, f64, f64) {
    if samples.is_empty() {
        return (0.0, 0.0, 0.0);
    }
    samples.sort_unstable();
    let pick = |pct: usize| -> f64 {
        let idx = ((samples.len() * pct).div_ceil(100))
            .saturating_sub(1)
            .min(samples.len() - 1);
        samples[idx].as_secs_f64() * 1_000_000.0
    };
    (pick(50), pick(95), pick(99))
}

fn exec(rt: &RedDBRuntime, sql: &str) -> usize {
    rt.execute_query(sql)
        .unwrap_or_else(|err| panic!("SQL failed:\n  {sql}\nerror: {err}"))
        .result
        .records
        .len()
}

fn dir_disk_bytes(dir: &Path) -> u64 {
    let mut total = 0u64;
    let Ok(entries) = std::fs::read_dir(dir) else {
        return 0;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if path.is_dir() {
            total = total.saturating_add(dir_disk_bytes(&path));
        } else if let Ok(meta) = entry.metadata() {
            total = total.saturating_add(meta.len());
        }
    }
    total
}

fn json_payload_256(i: usize) -> String {
    let pad = "x".repeat(170);
    format!("{{id: {i}, service: 'checkout', region: 'us-east-1', amount: 49.95, pad: '{pad}'}}")
}

fn vector_sql_128() -> String {
    let nums: Vec<String> = (0..128)
        .map(|i| format!("{:.4}", (i as f32) * 0.01))
        .collect();
    format!("VECTOR({})", nums.join(", "))
}

fn vector_f32_128() -> Vec<f32> {
    (0..128).map(|i| (i as f32) * 0.01).collect()
}

async fn connect_redwire(addr: SocketAddr) -> TcpStream {
    let mut s = TcpStream::connect(addr).await.expect("connect");
    s.set_nodelay(true).expect("nodelay");
    s.write_all(&[REDWIRE_MAGIC, 0x01]).await.expect("magic");
    let hello =
        build_client_hello_frame(1, ["anonymous"], FEATURE_DURABLE_STREAM, None).expect("hello");
    write_frame_async(&mut s, &hello).await.expect("send hello");
    let ack = read_frame_async(&mut s).await.expect("hello ack");
    assert_eq!(ack.kind, MessageKind::HelloAck);

    let auth = build_request_frame(
        2,
        MessageKind::AuthResponse,
        build_auth_response_anonymous_payload(),
    )
    .expect("auth");
    write_frame_async(&mut s, &auth).await.expect("send auth");
    let auth_ok = read_frame_async(&mut s).await.expect("auth ok");
    assert_eq!(auth_ok.kind, MessageKind::AuthOk);
    s
}

fn bench_sql_append_single(persistent: bool, count: usize) -> BenchRow {
    let _dir_guard;
    let dir_path;
    let rt = if persistent {
        let dir = tempfile::tempdir().expect("tempdir");
        dir_path = Some(dir.path().to_path_buf());
        let db_path = dir.path().join("bench.rdb");
        _dir_guard = Some(dir);
        RedDBRuntime::with_options(RedDBOptions::persistent(&db_path)).expect("persistent rt")
    } else {
        _dir_guard = None;
        dir_path = None;
        RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("in-memory rt")
    };

    exec(&rt, "CREATE STREAM s_sql_1 PARTITIONS 4");
    let payload = json_payload_256(0);
    let payload_bytes = payload.len();
    let sql = format!("STREAM APPEND s_sql_1 KEY 'k-1' {payload}");

    // Warmup
    for _ in 0..20 {
        exec(&rt, &sql);
    }

    let before_bytes = dir_path.as_deref().map(dir_disk_bytes);
    let mut lats = Vec::with_capacity(count);
    let start = Instant::now();
    for _ in 0..count {
        let t0 = Instant::now();
        exec(&rt, &sql);
        lats.push(t0.elapsed());
    }
    let elapsed = start.elapsed();
    let wal_per_ev = before_bytes.map(|b0| {
        let b1 = dir_path.as_deref().map_or(b0, dir_disk_bytes);
        b1.saturating_sub(b0) as f64 / count as f64
    });
    let (p50_us, p95_us, p99_us) = percentiles_us(&mut lats);
    BenchRow {
        name: if persistent {
            "wal_sql_append_single_256B"
        } else {
            "mem_sql_append_single_256B"
        },
        mode: if persistent { "WAL+disk" } else { "in-mem" },
        events: count,
        payload_bytes,
        elapsed,
        p50_us,
        p95_us,
        p99_us,
        wal_bytes_per_event: wal_per_ev,
    }
}

fn bench_sql_append_batch(persistent: bool, batches: usize, batch_size: usize) -> BenchRow {
    let _dir_guard;
    let dir_path;
    let rt = if persistent {
        let dir = tempfile::tempdir().expect("tempdir");
        dir_path = Some(dir.path().to_path_buf());
        let db_path = dir.path().join("bench.rdb");
        _dir_guard = Some(dir);
        RedDBRuntime::with_options(RedDBOptions::persistent(&db_path)).expect("persistent rt")
    } else {
        _dir_guard = None;
        dir_path = None;
        RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("in-memory rt")
    };

    exec(&rt, "CREATE STREAM s_sql_b PARTITIONS 4");
    let one = json_payload_256(7);
    let payload_bytes = one.len();
    let items: Vec<String> = (0..batch_size).map(|_| one.clone()).collect();
    let sql = format!("STREAM APPEND BATCH s_sql_b ({})", items.join(", "));

    // Warmup
    exec(&rt, &sql);

    let before_bytes = dir_path.as_deref().map(dir_disk_bytes);
    let mut lats = Vec::with_capacity(batches);
    let start = Instant::now();
    for _ in 0..batches {
        let t0 = Instant::now();
        exec(&rt, &sql);
        lats.push(t0.elapsed());
    }
    let elapsed = start.elapsed();
    let total_events = batches * batch_size;
    let wal_per_ev = before_bytes.map(|b0| {
        let b1 = dir_path.as_deref().map_or(b0, dir_disk_bytes);
        b1.saturating_sub(b0) as f64 / total_events as f64
    });
    let (p50_us, p95_us, p99_us) = percentiles_us(&mut lats);
    BenchRow {
        name: if persistent {
            "wal_sql_append_batch100_256B"
        } else {
            "mem_sql_append_batch100_256B"
        },
        mode: if persistent { "WAL+disk" } else { "in-mem" },
        events: total_events,
        payload_bytes,
        elapsed,
        p50_us,
        p95_us,
        p99_us,
        wal_bytes_per_event: wal_per_ev,
    }
}

fn bench_sql_insert_rows(count: usize) -> BenchRow {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("in-memory rt");
    exec(&rt, "CREATE STREAM s_rows PARTITIONS 4");
    let pad = "r".repeat(180);
    let sql = format!(
        "INSERT INTO s_rows (key, order_id, total, region, pad) VALUES ('cust-42', 1001, 79.95, 'us-east-1', '{pad}')"
    );
    for _ in 0..20 {
        exec(&rt, &sql);
    }
    let mut lats = Vec::with_capacity(count);
    let start = Instant::now();
    for _ in 0..count {
        let t0 = Instant::now();
        exec(&rt, &sql);
        lats.push(t0.elapsed());
    }
    let elapsed = start.elapsed();
    let (p50_us, p95_us, p99_us) = percentiles_us(&mut lats);
    BenchRow {
        name: "mem_sql_insert_table_rows_256B",
        mode: "in-mem",
        events: count,
        payload_bytes: 256,
        elapsed,
        p50_us,
        p95_us,
        p99_us,
        wal_bytes_per_event: None,
    }
}

fn bench_sql_vector_stream(count: usize) -> BenchRow {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("in-memory rt");
    exec(&rt, "CREATE STREAM s_vec PARTITIONS 4");
    let vec_sql = vector_sql_128();
    let sql = format!("STREAM APPEND s_vec KEY 'doc-1' {vec_sql}");
    for _ in 0..10 {
        exec(&rt, &sql);
    }
    let mut lats = Vec::with_capacity(count);
    let start = Instant::now();
    for _ in 0..count {
        let t0 = Instant::now();
        exec(&rt, &sql);
        lats.push(t0.elapsed());
    }
    let elapsed = start.elapsed();
    let (p50_us, p95_us, p99_us) = percentiles_us(&mut lats);
    BenchRow {
        name: "mem_sql_append_vec128_512B",
        mode: "in-mem",
        events: count,
        payload_bytes: 512,
        elapsed,
        p50_us,
        p95_us,
        p99_us,
        wal_bytes_per_event: None,
    }
}

fn bench_table_left_join_stream(customers: usize, matched: usize, iters: usize) -> BenchRow {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("in-memory rt");
    exec(
        &rt,
        "CREATE TABLE bench_customers (id INT PRIMARY KEY, email TEXT)",
    );
    exec(&rt, "CREATE STREAM bench_email_stream PARTITIONS 4");

    // Seed customers in batches of 100
    for chunk_start in (0..customers).step_by(100) {
        let chunk_end = (chunk_start + 100).min(customers);
        let vals: Vec<String> = (chunk_start..chunk_end)
            .map(|i| format!("({i}, 'user{i}@example.com')"))
            .collect();
        exec(
            &rt,
            &format!(
                "INSERT INTO bench_customers (id, email) VALUES {}",
                vals.join(", ")
            ),
        );
    }
    // Seed matched stream events via structured SQL INSERT
    for chunk_start in (0..matched).step_by(100) {
        let chunk_end = (chunk_start + 100).min(matched);
        let vals: Vec<String> = (chunk_start..chunk_end)
            .map(|i| format!("({i}, 'sent')"))
            .collect();
        exec(
            &rt,
            &format!(
                "INSERT INTO bench_email_stream (customer_id, status) VALUES {}",
                vals.join(", ")
            ),
        );
    }

    let join_sql = "SELECT c.id AS id, c.email AS email FROM bench_customers c LEFT JOIN bench_email_stream e ON c.id = e.customer_id WHERE e.customer_id IS NULL";
    let expected_missing = customers - matched;
    assert_eq!(exec(&rt, join_sql), expected_missing);

    let mut lats = Vec::with_capacity(iters);
    let start = Instant::now();
    for _ in 0..iters {
        let t0 = Instant::now();
        let n = exec(&rt, join_sql);
        assert_eq!(n, expected_missing);
        lats.push(t0.elapsed());
    }
    let elapsed = start.elapsed();
    let (p50_us, p95_us, p99_us) = percentiles_us(&mut lats);
    BenchRow {
        name: "mem_sql_table_left_join_stream",
        mode: "1k x 900",
        events: iters,
        payload_bytes: 0,
        elapsed,
        p50_us,
        p95_us,
        p99_us,
        wal_bytes_per_event: None,
    }
}

#[allow(clippy::too_many_arguments)]
async fn bench_redwire_append(
    name: &'static str,
    persistent: bool,
    batches: usize,
    batch_size: usize,
    payload_bytes: usize,
    make_payload: impl Fn() -> BinaryStreamPayload,
) -> BenchRow {
    let _dir_guard;
    let dir_path;
    let rt = if persistent {
        let dir = tempfile::tempdir().expect("tempdir");
        dir_path = Some(dir.path().to_path_buf());
        let db_path = dir.path().join("rw_bench.rdb");
        _dir_guard = Some(dir);
        Arc::new(
            RedDBRuntime::with_options(RedDBOptions::persistent(&db_path)).expect("persistent rt"),
        )
    } else {
        _dir_guard = None;
        dir_path = None;
        Arc::new(RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("in-memory rt"))
    };

    exec(&rt, "CREATE STREAM rw_s PARTITIONS 4");

    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let rt_srv = Arc::clone(&rt);
    let server = tokio::spawn(async move {
        let _ = start_redwire_listener_on(listener, rt_srv).await;
    });

    let mut client = connect_redwire(addr).await;

    let entries: Vec<StreamAppendEntryWire> = (0..batch_size)
        .map(|i| StreamAppendEntryWire {
            partition: Some((i % 4) as u32),
            key: None,
            headers: None,
            dedup_key: None,
            timestamp_ms: None,
            payload: make_payload(),
        })
        .collect();
    let encoded_req = encode_stream_append(&StreamAppendRequest {
        stream: "rw_s".to_string(),
        entries,
    })
    .expect("encode append");

    // Warmup
    {
        let f =
            build_request_frame(10, MessageKind::StreamAppend, encoded_req.clone()).expect("frame");
        write_frame_async(&mut client, &f).await.expect("write");
        let r = read_frame_async(&mut client).await.expect("read");
        assert_eq!(r.kind, MessageKind::BulkOk);
    }

    let before_bytes = dir_path.as_deref().map(dir_disk_bytes);
    let mut lats = Vec::with_capacity(batches);
    let start = Instant::now();
    for i in 0..batches {
        let t0 = Instant::now();
        let f = build_request_frame(
            100 + i as u64,
            MessageKind::StreamAppend,
            encoded_req.clone(),
        )
        .expect("frame");
        write_frame_async(&mut client, &f).await.expect("write");
        let r = read_frame_async(&mut client).await.expect("read");
        assert_eq!(r.kind, MessageKind::BulkOk);
        let receipts = decode_stream_append_ok(&r.payload).expect("decode");
        assert_eq!(receipts.len(), batch_size);
        lats.push(t0.elapsed());
    }
    let elapsed = start.elapsed();
    let total_events = batches * batch_size;
    let wal_per_ev = before_bytes.map(|b0| {
        let b1 = dir_path.as_deref().map_or(b0, dir_disk_bytes);
        b1.saturating_sub(b0) as f64 / total_events as f64
    });

    server.abort();
    let (p50_us, p95_us, p99_us) = percentiles_us(&mut lats);
    BenchRow {
        name,
        mode: if persistent { "WAL+TCP" } else { "mem+TCP" },
        events: total_events,
        payload_bytes,
        elapsed,
        p50_us,
        p95_us,
        p99_us,
        wal_bytes_per_event: wal_per_ev,
    }
}

async fn bench_redwire_fetch_and_push(total_events: usize, payload_bytes: usize) -> Vec<BenchRow> {
    let rt = Arc::new(RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("in-memory rt"));
    exec(&rt, "CREATE STREAM rw_read_s PARTITIONS 1");

    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let rt_srv = Arc::clone(&rt);
    let server = tokio::spawn(async move {
        let _ = start_redwire_listener_on(listener, rt_srv).await;
    });

    let mut client = connect_redwire(addr).await;

    // Seed `total_events` in batches of 500 via Express Binary TCP
    let batch_size = 500usize;
    let raw = vec![0xABu8; payload_bytes];
    let encoded_seed = encode_stream_append(&StreamAppendRequest {
        stream: "rw_read_s".to_string(),
        entries: (0..batch_size)
            .map(|_| StreamAppendEntryWire {
                partition: Some(0),
                key: None,
                headers: None,
                dedup_key: None,
                timestamp_ms: None,
                payload: BinaryStreamPayload::Bytes(raw.clone()),
            })
            .collect(),
    })
    .expect("encode seed");
    for i in 0..(total_events / batch_size) {
        let f = build_request_frame(
            50 + i as u64,
            MessageKind::StreamAppend,
            encoded_seed.clone(),
        )
        .expect("frame");
        write_frame_async(&mut client, &f).await.expect("write");
        let r = read_frame_async(&mut client).await.expect("read");
        assert_eq!(r.kind, MessageKind::BulkOk);
    }

    // 1. Pull StreamFetch (500 events/request)
    let mut fetch_lats = Vec::new();
    let mut next_offset = 1u64;
    let mut fetched_total = 0usize;
    let fetch_start = Instant::now();
    let mut cid = 1_000u64;
    while fetched_total < total_events {
        let t0 = Instant::now();
        let req = encode_stream_fetch(&StreamFetchRequest {
            stream: "rw_read_s".to_string(),
            partition: Some(0),
            start: StreamStartPosition::Offset(next_offset),
            group: None,
            consumer: None,
            limit: batch_size as u32,
            max_bytes: None,
            wait_ms: None,
            auto_commit: false,
        })
        .expect("encode fetch");
        let f = build_request_frame(cid, MessageKind::StreamFetch, req).expect("frame");
        cid += 1;
        write_frame_async(&mut client, &f).await.expect("write");
        let r = read_frame_async(&mut client).await.expect("read");
        assert_eq!(r.kind, MessageKind::Result);
        let resp = decode_stream_fetch_response(&r.payload).expect("decode fetch");
        assert!(!resp.events.is_empty());
        next_offset = resp.events.last().expect("non-empty").offset + 1;
        fetched_total += resp.events.len();
        fetch_lats.push(t0.elapsed());
    }
    let fetch_elapsed = fetch_start.elapsed();
    let (fp50, fp95, fp99) = percentiles_us(&mut fetch_lats);

    // 2. Firehose Server-Push StreamSubscribe (prefetch_credits = 0 => unthrottled push!)
    let mut sub_client = connect_redwire(addr).await;
    let sub_req = encode_stream_subscribe(&StreamSubscribeRequest {
        stream: "rw_read_s".to_string(),
        partition: Some(0),
        start: StreamStartPosition::Offset(1),
        group: None,
        consumer: None,
        prefetch_credits: 0,
        max_batch: u16::try_from(batch_size).expect("batch size fits u16"),
        max_bytes: None,
        auto_commit: false,
    })
    .expect("encode sub");
    let sub_frame =
        build_stream_frame(2_000, 7, MessageKind::StreamSubscribe, sub_req).expect("sub frame");
    let push_start = Instant::now();
    write_frame_async(&mut sub_client, &sub_frame)
        .await
        .expect("send sub");
    let open = read_frame_async(&mut sub_client).await.expect("open ack");
    assert_eq!(open.kind, MessageKind::OpenAck);

    let mut push_batch_lats = Vec::new();
    let mut pushed_total = 0usize;
    let mut last_tick = Instant::now();
    while pushed_total < total_events {
        let frame = read_frame_async(&mut sub_client).await.expect("push frame");
        assert_eq!(frame.kind, MessageKind::StreamEventPush);
        let batch = decode_stream_event_push_batch(&frame.payload).expect("decode push");
        pushed_total += batch.events.len();
        push_batch_lats.push(last_tick.elapsed());
        last_tick = Instant::now();
    }
    let push_elapsed = push_start.elapsed();
    let (pp50, pp95, pp99) = percentiles_us(&mut push_batch_lats);

    // 3. Live end-to-end producer -> StreamEventPush wakeup latency (200 live events!)
    let live_count = 200usize;
    let live_single = encode_stream_append(&StreamAppendRequest {
        stream: "rw_read_s".to_string(),
        entries: vec![StreamAppendEntryWire {
            partition: Some(0),
            key: None,
            headers: None,
            dedup_key: None,
            timestamp_ms: None,
            payload: BinaryStreamPayload::Bytes(vec![0x42u8; 64]),
        }],
    })
    .expect("encode live");
    let mut live_lats = Vec::with_capacity(live_count);
    let live_start = Instant::now();
    for i in 0..live_count {
        let t0 = Instant::now();
        let af = build_request_frame(
            5_000 + i as u64,
            MessageKind::StreamAppend,
            live_single.clone(),
        )
        .expect("append frame");
        write_frame_async(&mut client, &af)
            .await
            .expect("send live append");
        let ar = read_frame_async(&mut client).await.expect("append ack");
        assert_eq!(ar.kind, MessageKind::BulkOk);
        let pf = tokio::time::timeout(Duration::from_secs(3), read_frame_async(&mut sub_client))
            .await
            .expect("live push timely")
            .expect("live push frame");
        assert_eq!(pf.kind, MessageKind::StreamEventPush);
        let decoded = decode_stream_event_push_batch(&pf.payload).expect("decode live push");
        assert_eq!(decoded.events.len(), 1);
        live_lats.push(t0.elapsed());
    }
    let live_elapsed = live_start.elapsed();
    let (lp50, lp95, lp99) = percentiles_us(&mut live_lats);

    let cancel =
        build_stream_frame(9_999, 7, MessageKind::StreamCancel, b"{}".to_vec()).expect("cancel");
    let _ = write_frame_async(&mut sub_client, &cancel).await;
    server.abort();

    vec![
        BenchRow {
            name: "redwire_fetch_pull_500_256B",
            mode: "mem+TCP",
            events: fetched_total,
            payload_bytes,
            elapsed: fetch_elapsed,
            p50_us: fp50,
            p95_us: fp95,
            p99_us: fp99,
            wal_bytes_per_event: None,
        },
        BenchRow {
            name: "redwire_subscribe_push_256B",
            mode: "mem+TCP",
            events: pushed_total,
            payload_bytes,
            elapsed: push_elapsed,
            p50_us: pp50,
            p95_us: pp95,
            p99_us: pp99,
            wal_bytes_per_event: None,
        },
        BenchRow {
            name: "redwire_live_e2e_wakeup_64B",
            mode: "mem+TCP",
            events: live_count,
            payload_bytes: 64,
            elapsed: live_elapsed,
            p50_us: lp50,
            p95_us: lp95,
            p99_us: lp99,
            wal_bytes_per_event: None,
        },
    ]
}

fn print_table(rows: &[BenchRow]) {
    println!("\n=== RedDB Durable Streams Benchmark Results ===");
    println!(
        "{:<34} | {:<8} | {:>7} | {:>11} | {:>8} | {:>9} | {:>9} | {:>9} | {:>10}",
        "Scenario",
        "Mode",
        "Events",
        "Events/s",
        "MiB/s",
        "p50 (us)",
        "p95 (us)",
        "p99 (us)",
        "Disk B/ev"
    );
    println!("{}", "-".repeat(126));
    for r in rows {
        let wal = r
            .wal_bytes_per_event
            .map(|b| format!("{b:.1}"))
            .unwrap_or_else(|| "-".to_string());
        println!(
            "{:<34} | {:<8} | {:>7} | {:>11.0} | {:>8.2} | {:>9.1} | {:>9.1} | {:>9.1} | {:>10}",
            r.name,
            r.mode,
            r.events,
            r.events_per_sec(),
            r.payload_mib_per_sec(),
            r.p50_us,
            r.p95_us,
            r.p99_us,
            wal
        );
    }
    println!();
}

fn main() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .expect("tokio runtime");

    let mut rows = Vec::new();

    // 1. In-memory SQL baselines
    rows.push(bench_sql_append_single(false, 2_000));
    rows.push(bench_sql_append_batch(false, 100, 100));
    rows.push(bench_sql_insert_rows(2_000));
    rows.push(bench_sql_vector_stream(1_000));
    rows.push(bench_table_left_join_stream(1_000, 900, 20));

    // 2. In-memory RedWire Express Binary TCP
    let blob_256 = vec![0x5Au8; 256];
    let blob_1024 = vec![0x5Au8; 1_024];
    let vec_128 = vector_f32_128();

    rows.push(rt.block_on(bench_redwire_append(
        "redwire_bin_append_1_256B",
        false,
        2_000,
        1,
        256,
        || BinaryStreamPayload::Bytes(blob_256.clone()),
    )));
    rows.push(rt.block_on(bench_redwire_append(
        "redwire_bin_append_100_256B",
        false,
        200,
        100,
        256,
        || BinaryStreamPayload::Bytes(blob_256.clone()),
    )));
    rows.push(rt.block_on(bench_redwire_append(
        "redwire_bin_append_100_vec128",
        false,
        100,
        100,
        512,
        || BinaryStreamPayload::Vector(vec_128.clone()),
    )));
    rows.push(rt.block_on(bench_redwire_append(
        "redwire_bin_append_100_blob1K",
        false,
        100,
        100,
        1_024,
        || BinaryStreamPayload::Bytes(blob_1024.clone()),
    )));
    rows.extend(rt.block_on(bench_redwire_fetch_and_push(20_000, 256)));

    // 3. Persistent WAL + Paged Storage (real durability + disk/WAL bytes per event)
    rows.push(bench_sql_append_single(true, 500));
    rows.push(bench_sql_append_batch(true, 50, 100));
    rows.push(rt.block_on(bench_redwire_append(
        "wal_redwire_bin_100_256B",
        true,
        100,
        100,
        256,
        || BinaryStreamPayload::Bytes(blob_256.clone()),
    )));
    rows.push(rt.block_on(bench_redwire_append(
        "wal_redwire_vec128_100_512B",
        true,
        50,
        100,
        512,
        || BinaryStreamPayload::Vector(vec_128.clone()),
    )));
    rows.push(rt.block_on(bench_redwire_append(
        "wal_redwire_blob1K_100_1KB",
        true,
        50,
        100,
        1_024,
        || BinaryStreamPayload::Bytes(blob_1024.clone()),
    )));

    print_table(&rows);
}
