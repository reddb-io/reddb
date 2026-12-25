//! Comprehensive before/after performance study benchmark for RedDB hot paths.
//! Run with: cargo bench -p reddb-io-server --bench audit_hotpaths_bench

use reddb_engine::storage::entity::{EntityData, EntityId, EntityKind, RowData, UnifiedEntity};
use reddb_engine::storage::entity_cache::EntityCache;
use reddb_engine::storage::page::{Page, PageType};
use reddb_engine::storage::page_cache::PageCache;
use reddb_engine::storage::pager::{NoWal, Pager, PagerConfig};
use reddb_engine::storage::pager_io;
use reddb_engine::storage::segment::{GrowingSegment, SegmentConfig, UnifiedSegment};
use reddb_file::{
    file_format::{
        self as ff, paged_page_id, paged_page_right_child, paged_page_type, PAGED_PAGE_SIZE,
    },
    VfsFile,
};
use reddb_server::auth::{AuthConfig, AuthStore, Role};
use reddb_server::server::{RedDBServer, ServerOptions};
use reddb_server::storage::engine::distance::DistanceMetric;
use reddb_server::storage::engine::turboquant::index::TurboQuantIndex;
use reddb_server::{RedDBOptions, RedDBRuntime, StorageDeployPreset};
use reddb_types::Value;
use std::cell::RefCell;
use std::io::{self, BufRead, BufReader, Read, SeekFrom, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::Arc;
use std::time::{Duration, Instant};

#[derive(Default)]
struct BenchMetrics {
    // Structural (deterministic, noise-free)
    value_bytes: Option<usize>,
    entity_data_bytes: Option<usize>,
    unified_entity_bytes: Option<usize>,
    turboquant_10k_128d_ram_bytes: Option<usize>,
    rdb_10k_rows_bytes_per_row: Option<f64>,
    rdb_embedded_10k_rows_bytes_per_row: Option<f64>,
    rdb_embedded_snapshot_bytes_per_row: Option<f64>,
    dwb_fsyncs_per_frame: Option<usize>,
    where_rid_in_rows_scanned: Option<u64>,
    growing_segment_should_seal: Option<bool>,
    // Latency (lower is better)
    sealed_count_no_time_filter_p50_ms: Option<f64>,
    sealed_count_with_time_filter_p50_ms: Option<f64>,
    http_select_1_p50_us: Option<f64>,
    http_select_indexed_p50_us: Option<f64>,
    http_select_indexed_p95_us: Option<f64>,
    http_select_indexed_p99_us: Option<f64>,
    where_rid_in_20k_p50_us: Option<f64>,
    insert_on_conflict_100_ops_ms: Option<f64>,
    graph_edge_insert_1k_ms: Option<f64>,
    rql_parse_multi_avg_us: Option<f64>,
    turboquant_search_10k_p50_us: Option<f64>,
    growing_segment_bulk_25k_p50_ms: Option<f64>,
    http_authed_session_p50_us: Option<f64>,
    http_authed_apikey_p50_us: Option<f64>,
    http_select_1000_rows_p50_ms: Option<f64>,
    groupby_high_card_150k_p50_ms: Option<f64>,
    hash_join_25k_p50_ms: Option<f64>,
    // Throughput (higher is better)
    entity_cache_6t_ops_per_sec: Option<f64>,
    page_cache_6t_ops_per_sec: Option<f64>,
    turboquant_6t_qps: Option<f64>,
    redwire_owned_frames_per_sec: Option<f64>,
}

impl BenchMetrics {
    fn to_json_value(&self) -> serde_json::Value {
        serde_json::json!({
            "structural": {
                "value_bytes": self.value_bytes,
                "entity_data_bytes": self.entity_data_bytes,
                "unified_entity_bytes": self.unified_entity_bytes,
                "turboquant_10k_128d_ram_bytes": self.turboquant_10k_128d_ram_bytes,
                "rdb_10k_rows_bytes_per_row": self.rdb_10k_rows_bytes_per_row,
                "rdb_embedded_10k_rows_bytes_per_row": self.rdb_embedded_10k_rows_bytes_per_row,
                "rdb_embedded_snapshot_bytes_per_row": self.rdb_embedded_snapshot_bytes_per_row,
                "dwb_fsyncs_per_frame": self.dwb_fsyncs_per_frame,
                "where_rid_in_rows_scanned": self.where_rid_in_rows_scanned,
                "growing_segment_should_seal": self.growing_segment_should_seal,
            },
            "latency": {
                "sealed_count_no_time_filter_p50_ms": self.sealed_count_no_time_filter_p50_ms,
                "sealed_count_with_time_filter_p50_ms": self.sealed_count_with_time_filter_p50_ms,
                "http_select_1_p50_us": self.http_select_1_p50_us,
                "http_select_indexed_p50_us": self.http_select_indexed_p50_us,
                "http_select_indexed_p95_us": self.http_select_indexed_p95_us,
                "http_select_indexed_p99_us": self.http_select_indexed_p99_us,
                "where_rid_in_20k_p50_us": self.where_rid_in_20k_p50_us,
                "insert_on_conflict_100_ops_ms": self.insert_on_conflict_100_ops_ms,
                "graph_edge_insert_1k_ms": self.graph_edge_insert_1k_ms,
                "rql_parse_multi_avg_us": self.rql_parse_multi_avg_us,
                "turboquant_search_10k_p50_us": self.turboquant_search_10k_p50_us,
                "growing_segment_bulk_25k_p50_ms": self.growing_segment_bulk_25k_p50_ms,
                "http_authed_session_p50_us": self.http_authed_session_p50_us,
                "http_authed_apikey_p50_us": self.http_authed_apikey_p50_us,
                "http_select_1000_rows_p50_ms": self.http_select_1000_rows_p50_ms,
                "groupby_high_card_150k_p50_ms": self.groupby_high_card_150k_p50_ms,
                "hash_join_25k_p50_ms": self.hash_join_25k_p50_ms,
            },
            "throughput": {
                "entity_cache_6t_ops_per_sec": self.entity_cache_6t_ops_per_sec,
                "page_cache_6t_ops_per_sec": self.page_cache_6t_ops_per_sec,
                "turboquant_6t_qps": self.turboquant_6t_qps,
                "redwire_owned_frames_per_sec": self.redwire_owned_frames_per_sec,
            }
        })
    }
}

fn stats_ms(samples: &mut [Duration]) -> (f64, f64, f64) {
    samples.sort_unstable();
    let p50 = samples[samples.len().div_ceil(2) - 1].as_secs_f64() * 1e3;
    let p95 = samples[(95 * samples.len()).div_ceil(100) - 1].as_secs_f64() * 1e3;
    let mean = samples.iter().map(|d| d.as_secs_f64() * 1e3).sum::<f64>() / samples.len() as f64;
    (p50, p95, mean)
}

fn stats_us(samples: &mut [Duration]) -> (f64, f64, f64) {
    let (p50, p95, mean) = stats_ms(samples);
    (p50 * 1e3, p95 * 1e3, mean * 1e3)
}

fn bench_memory_layout(metrics: &mut BenchMetrics) {
    let val_sz = std::mem::size_of::<Value>();
    let kind_sz = std::mem::size_of::<EntityKind>();
    let data_sz = std::mem::size_of::<EntityData>();
    let row_sz = std::mem::size_of::<RowData>();
    let ent_sz = std::mem::size_of::<UnifiedEntity>();
    let est_100k_rows_mb = ((ent_sz + 10 * val_sz) * 100_000) as f64 / (1024.0 * 1024.0);
    metrics.value_bytes = Some(val_sz);
    metrics.entity_data_bytes = Some(data_sz);
    metrics.unified_entity_bytes = Some(ent_sz);
    println!(
        "[01_memory_layout] Value={}B EntityKind={}B EntityData={}B RowData={}B UnifiedEntity={}B est_100k_10col_rows={:.2}MiB",
        val_sz, kind_sz, data_sz, row_sz, ent_sz, est_100k_rows_mb
    );
}

fn bench_sealed_hypertable_unfiltered(metrics: &mut BenchMetrics) {
    const HOUR_NS: u64 = 3_600_000_000_000;
    const ROWS_PER_HOUR: u64 = 10_000;
    const BATCH: u64 = 250;
    const SAMPLES: usize = 9;

    let dir = tempfile::tempdir().expect("tempdir");
    let options = RedDBOptions::persistent(dir.path().join("sealed.rdb"))
        .with_bounded_disk_residency(true)
        .with_memory_budget(64 << 20)
        .with_auto_checkpoint(0);

    {
        let rt = RedDBRuntime::with_options(options.clone()).expect("open");
        rt.execute_query("SET CONFIG runtime.result_cache.enabled = false")
            .expect("disable cache");
        rt.execute_query(
            "CREATE HYPERTABLE events TIME_COLUMN emitted CHUNK_INTERVAL '1h' NO COLUMNAR",
        )
        .expect("create hypertable");
        let body = "sensor telemetry payload reading from station alpha ".repeat(4);
        for hour in 0..2 {
            for batch in (0..ROWS_PER_HOUR).step_by(BATCH as usize) {
                let end = (batch + BATCH).min(ROWS_PER_HOUR);
                let tuples = (batch..end)
                    .map(|seq| format!("({}, {seq}, '{body}')", hour * HOUR_NS + seq))
                    .collect::<Vec<_>>()
                    .join(",");
                rt.execute_query(&format!(
                    "INSERT INTO events (emitted, seq, body) VALUES {tuples}"
                ))
                .expect("insert batch");
            }
        }
        rt.compact_append_only_history("events")
            .expect("compact sealed blocks");
        rt.checkpoint().expect("checkpoint");
    }

    let rt = RedDBRuntime::with_options(options).expect("reopen");
    rt.execute_query("SET CONFIG runtime.result_cache.enabled = false")
        .expect("disable cache");

    // Non-time-filtered COUNT(*) with WHERE on seq (no time_filter -> hits SealedBlockCache=None bug!)
    let q_seq = "SELECT COUNT(*) AS n FROM events WHERE seq >= 5000";
    // Warmup
    let warm = rt.execute_query(q_seq).expect("warmup seq count");
    assert_eq!(
        warm.result.records[0].get("n"),
        Some(&Value::Integer(10_000))
    );

    let mut samples_seq = Vec::with_capacity(SAMPLES);
    for _ in 0..SAMPLES {
        let t0 = Instant::now();
        let res = rt.execute_query(q_seq).expect("seq count");
        samples_seq.push(t0.elapsed());
        assert_eq!(
            res.result.records[0].get("n"),
            Some(&Value::Integer(10_000))
        );
    }
    let (p50, p95, mean) = stats_ms(&mut samples_seq);
    metrics.sealed_count_no_time_filter_p50_ms = Some(p50);
    println!(
        "[02a_sealed_count_no_time_filter] p50={:.3}ms p95={:.3}ms mean={:.3}ms (20k rows, WHERE seq>=5000)",
        p50, p95, mean
    );

    // Time-filtered COUNT(*) across wide window (for comparison)
    let q_time = format!(
        "SELECT COUNT(*) AS n FROM events WHERE emitted >= 1000 AND emitted <= {}",
        HOUR_NS + 9000
    );
    let _ = rt.execute_query(&q_time).expect("warmup time count");
    let mut samples_time = Vec::with_capacity(SAMPLES);
    for _ in 0..SAMPLES {
        let t0 = Instant::now();
        let res = rt.execute_query(&q_time).expect("time count");
        samples_time.push(t0.elapsed());
        assert_eq!(
            res.result.records[0].get("n"),
            Some(&Value::Integer(18_001))
        );
    }
    let (p50, p95, mean) = stats_ms(&mut samples_time);
    metrics.sealed_count_with_time_filter_p50_ms = Some(p50);
    println!(
        "[02b_sealed_count_with_time_filter] p50={:.3}ms p95={:.3}ms mean={:.3}ms (20k rows, time window)",
        p50, p95, mean
    );
}

fn send_http_post_keepalive_auth(
    stream: &mut TcpStream,
    reader: &mut BufReader<TcpStream>,
    path: &str,
    body: &str,
    bearer: Option<&str>,
) -> usize {
    let auth_hdr = match bearer {
        Some(tok) => format!("Authorization: Bearer {tok}\r\n"),
        None => String::new(),
    };
    let req = format!(
        "POST {path} HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Type: application/json\r\n{auth_hdr}Connection: keep-alive\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(req.as_bytes()).expect("write req");
    stream.flush().expect("flush req");

    let mut status_line = String::new();
    reader.read_line(&mut status_line).expect("read status");
    let mut content_len = 0usize;
    loop {
        let mut line = String::new();
        reader.read_line(&mut line).expect("read hdr");
        if line == "\r\n" || line == "\n" || line.is_empty() {
            break;
        }
        if let Some(rest) = line.to_ascii_lowercase().strip_prefix("content-length:") {
            content_len = rest.trim().parse().expect("parse content-length");
        }
    }
    let mut resp_buf = vec![0u8; content_len];
    reader.read_exact(&mut resp_buf).expect("read body");
    assert!(
        status_line.contains("200"),
        "unexpected status: {status_line} body={}",
        String::from_utf8_lossy(&resp_buf)
    );
    content_len
}

fn send_http_post_keepalive(
    stream: &mut TcpStream,
    reader: &mut BufReader<TcpStream>,
    path: &str,
    body: &str,
) -> usize {
    send_http_post_keepalive_auth(stream, reader, path, body, None)
}

fn bench_http_post_query(metrics: &mut BenchMetrics) {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("mem rt");
    rt.execute_query("SET CONFIG runtime.result_cache.enabled = false")
        .expect("disable cache");
    rt.execute_query("CREATE TABLE users (id BIGINT, name TEXT, score BIGINT)")
        .expect("create users");
    rt.execute_query("CREATE INDEX idx_users_id ON users (id)")
        .expect("create idx");
    let tuples = (0..1000)
        .map(|i| format!("({i}, 'user_{i}', {})", i * 10))
        .collect::<Vec<_>>()
        .join(",");
    rt.execute_query(&format!(
        "INSERT INTO users (id, name, score) VALUES {tuples}"
    ))
    .expect("seed users");

    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    let addr = listener.local_addr().expect("addr");
    let server = RedDBServer::with_options(rt, ServerOptions::default());
    let _handle = server.serve_in_background_on(listener);
    std::thread::sleep(Duration::from_millis(80));

    let mut stream = TcpStream::connect(addr).expect("connect");
    stream.set_nodelay(true).expect("nodelay");
    let mut reader = BufReader::new(stream.try_clone().expect("clone stream"));

    // 1. SELECT 1 (trivial scalar)
    let body_trivial = r#"{"query":"SELECT 1"}"#;
    for _ in 0..30 {
        send_http_post_keepalive(&mut stream, &mut reader, "/query", body_trivial);
    }
    let mut samples_1 = Vec::with_capacity(400);
    for _ in 0..400 {
        let t0 = Instant::now();
        let _ = send_http_post_keepalive(&mut stream, &mut reader, "/query", body_trivial);
        samples_1.push(t0.elapsed());
    }
    let (p50, p95, mean) = stats_us(&mut samples_1);
    metrics.http_select_1_p50_us = Some(p50);
    println!(
        "[03a_http_post_select_1] p50={:.1}us p95={:.1}us mean={:.1}us ops/s={:.0}",
        p50,
        p95,
        mean,
        1e6 / mean
    );

    // 2. Parameterized indexed SELECT
    let body_indexed =
        r#"{"query":"SELECT id, name, score FROM users WHERE id = $1","params":[42]}"#;
    for _ in 0..30 {
        send_http_post_keepalive(&mut stream, &mut reader, "/query", body_indexed);
    }
    let mut samples_2 = Vec::with_capacity(400);
    for _ in 0..400 {
        let t0 = Instant::now();
        let _ = send_http_post_keepalive(&mut stream, &mut reader, "/query", body_indexed);
        samples_2.push(t0.elapsed());
    }
    let (p50, p95, mean) = stats_us(&mut samples_2);
    metrics.http_select_indexed_p50_us = Some(p50);
    metrics.http_select_indexed_p95_us = Some(p95);
    // stats_us sorted these same samples. Use its nearest-rank convention.
    let p99 = samples_2[(99 * samples_2.len()).div_ceil(100) - 1];
    metrics.http_select_indexed_p99_us = Some(p99.as_secs_f64() * 1e6);
    println!(
        "[03b_http_post_select_indexed] p50={:.1}us p95={:.1}us mean={:.1}us ops/s={:.0}",
        p50,
        p95,
        mean,
        1e6 / mean
    );
}

fn bench_where_rid_in(metrics: &mut BenchMetrics) {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("mem rt");
    rt.execute_query("SET CONFIG runtime.result_cache.enabled = false")
        .expect("disable cache");
    rt.execute_query("CREATE TABLE items (code BIGINT, label TEXT)")
        .expect("create items");
    for batch in (0..20_000).step_by(500) {
        let tuples = (batch..batch + 500)
            .map(|i| format!("({i}, 'item_label_{i}')"))
            .collect::<Vec<_>>()
            .join(",");
        rt.execute_query(&format!("INSERT INTO items (code, label) VALUES {tuples}"))
            .expect("insert items");
    }
    // Grab 6 actual rids spread across the table
    let probe = rt
        .execute_query("SELECT rid FROM items WHERE code IN (10, 500, 2500, 9999, 15000, 19999)")
        .expect("probe rids");
    let rids: Vec<u64> = probe
        .result
        .records
        .iter()
        .filter_map(|r| match r.get("rid") {
            Some(Value::UnsignedInteger(v)) => Some(*v),
            Some(Value::Integer(v)) => Some(*v as u64),
            _ => None,
        })
        .collect();
    assert_eq!(rids.len(), 6);
    let rid_list = rids
        .iter()
        .map(|r| r.to_string())
        .collect::<Vec<_>>()
        .join(", ");
    let q = format!("SELECT rid, code, label FROM items WHERE rid IN ({rid_list})");

    let warm = rt.execute_query(&q).expect("warm rid in");
    assert_eq!(warm.result.records.len(), 6);
    let rows_scanned = warm.result.stats.rows_scanned;
    metrics.where_rid_in_rows_scanned = Some(rows_scanned);

    let mut samples = Vec::with_capacity(40);
    for _ in 0..40 {
        let t0 = Instant::now();
        let res = rt.execute_query(&q).expect("rid in");
        samples.push(t0.elapsed());
        assert_eq!(res.result.records.len(), 6);
    }
    let (p50, p95, mean) = stats_us(&mut samples);
    metrics.where_rid_in_20k_p50_us = Some(p50);
    println!(
        "[04_where_rid_in_20k_rows] p50={:.1}us p95={:.1}us mean={:.1}us rows_scanned={} (6 rids out of 20k)",
        p50, p95, mean, rows_scanned
    );
}

fn bench_insert_on_conflict(metrics: &mut BenchMetrics) {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("mem rt");
    rt.execute_query("CREATE TABLE accounts (id BIGINT, email TEXT, name TEXT)")
        .expect("create accounts");
    rt.execute_query("CREATE UNIQUE INDEX idx_accounts_email ON accounts (email)")
        .expect("create unique idx");
    for batch in (0..5_000).step_by(500) {
        let tuples = (batch..batch + 500)
            .map(|i| format!("({i}, 'user{i}@example.com', 'User {i}')"))
            .collect::<Vec<_>>()
            .join(",");
        rt.execute_query(&format!(
            "INSERT INTO accounts (id, email, name) VALUES {tuples}"
        ))
        .expect("seed accounts");
    }

    // 50 conflict hits + 50 fresh inserts
    let t0 = Instant::now();
    for i in 0..50 {
        let q = format!(
            "INSERT INTO accounts (id, email, name) VALUES ({}, 'user{}@example.com', 'Dup') ON CONFLICT (email) DO NOTHING",
            10_000 + i,
            i * 50
        );
        rt.execute_query(&q).expect("on conflict hit");
    }
    for i in 0..50 {
        let q = format!(
            "INSERT INTO accounts (id, email, name) VALUES ({}, 'fresh{}@example.com', 'Fresh') ON CONFLICT (email) DO NOTHING",
            20_000 + i,
            i
        );
        rt.execute_query(&q).expect("on conflict miss");
    }
    let total_ms = t0.elapsed().as_secs_f64() * 1e3;
    metrics.insert_on_conflict_100_ops_ms = Some(total_ms);
    println!(
        "[05_insert_on_conflict_5k_rows] total_100_ops={:.2}ms avg={:.3}ms/op (50 hits + 50 misses)",
        total_ms,
        total_ms / 100.0
    );
}

fn bench_graph_adjacency_index(metrics: &mut BenchMetrics) {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("mem rt");
    rt.execute_query("CREATE GRAPH social")
        .expect("create graph");
    // Insert 400 nodes first
    for i in 1..=400u64 {
        rt.execute_query(&format!(
            "INSERT INTO social NODE (label, name) VALUES ('Person', 'p_{i}')"
        ))
        .expect("insert node");
    }
    let node_ids: Vec<u64> = rt
        .execute_query("SELECT rid FROM social")
        .expect("list nodes")
        .result
        .records
        .iter()
        .filter_map(|r| match r.get("rid") {
            Some(Value::UnsignedInteger(v)) => Some(*v),
            Some(Value::Integer(v)) => Some(*v as u64),
            _ => None,
        })
        .collect();
    assert_eq!(node_ids.len(), 400);

    let t0 = Instant::now();
    for e in 0..1_000usize {
        let src = node_ids[e % 400];
        let dst = node_ids[(e * 7 + 13) % 400];
        rt.execute_query(&format!(
            "INSERT INTO social EDGE (label, from_rid, to_rid) VALUES ('FOLLOWS', {src}, {dst})"
        ))
        .expect("insert edge");
    }
    let elapsed_ms = t0.elapsed().as_secs_f64() * 1e3;
    metrics.graph_edge_insert_1k_ms = Some(elapsed_ms);
    println!(
        "[06_graph_edge_insert_1k] total={:.2}ms avg={:.2}us/edge (400 nodes, 1k edges)",
        elapsed_ms,
        elapsed_ms * 1e3 / 1000.0
    );
}

fn bench_entity_cache(metrics: &mut BenchMetrics) {
    let cache = Arc::new(EntityCache::new());
    let schema = Arc::new(vec!["id".to_string(), "name".to_string()]);
    for i in 1..=10_000u64 {
        let mut row = RowData::new(vec![Value::Integer(i as i64), Value::text("alice")]);
        row.schema = Some(Arc::clone(&schema));
        let ent = UnifiedEntity::new(
            EntityId::new(i),
            EntityKind::TableRow {
                table: Arc::from("users"),
                row_id: i,
            },
            EntityData::Row(row),
        );
        cache.insert(i, ("users".to_string(), ent));
    }

    // 1-thread
    let t0 = Instant::now();
    let mut hits = 0usize;
    for i in 0..50_000u64 {
        if cache.get((i % 9_000) + 1).is_some() {
            hits += 1;
        }
    }
    let st_ms = t0.elapsed().as_secs_f64() * 1e3;
    assert!(hits > 40_000);

    // 6-thread concurrent hits
    let t1 = Instant::now();
    let handles: Vec<_> = (0..6u64)
        .map(|tid| {
            let c = Arc::clone(&cache);
            std::thread::spawn(move || {
                let mut h = 0usize;
                for i in 0..50_000u64 {
                    if c.get(((i + tid * 131) % 9_000) + 1).is_some() {
                        h += 1;
                    }
                }
                h
            })
        })
        .collect();
    let total_hits: usize = handles.into_iter().map(|h| h.join().expect("join")).sum();
    let mt_ms = t1.elapsed().as_secs_f64() * 1e3;
    assert!(total_hits > 200_000);
    let mt_ops = 300_000.0 / (mt_ms / 1e3);
    metrics.entity_cache_6t_ops_per_sec = Some(mt_ops);
    println!(
        "[07_entity_cache_hits] 1t_50k={:.2}ms ({:.0} ops/s) | 6t_300k={:.2}ms ({:.0} ops/s)",
        st_ms,
        50_000.0 / (st_ms / 1e3),
        mt_ms,
        mt_ops
    );
}

fn bench_page_cache(metrics: &mut BenchMetrics) {
    let cache = Arc::new(PageCache::new(1024));
    for pid in 1..=1024u32 {
        let mut p = Page::new(PageType::BTreeLeaf, pid);
        p.as_bytes_mut()[32] = (pid & 0xff) as u8;
        let _ = cache.insert(pid, p);
    }

    // 1-thread
    let t0 = Instant::now();
    let mut acc = 0u64;
    for i in 0..50_000u32 {
        let pid = (i % 1024) + 1;
        if let Some(p) = cache.get(pid) {
            acc += p.as_bytes()[32] as u64;
        }
    }
    let st_ms = t0.elapsed().as_secs_f64() * 1e3;

    // 6-thread concurrent hits
    let t1 = Instant::now();
    let handles: Vec<_> = (0..6u32)
        .map(|tid| {
            let c = Arc::clone(&cache);
            std::thread::spawn(move || {
                let mut a = 0u64;
                for i in 0..50_000u32 {
                    let pid = ((i + tid * 17) % 1024) + 1;
                    if let Some(p) = c.get(pid) {
                        a += p.as_bytes()[32] as u64;
                    }
                }
                a
            })
        })
        .collect();
    for h in handles {
        acc += h.join().expect("join");
    }
    let mt_ms = t1.elapsed().as_secs_f64() * 1e3;
    std::hint::black_box(acc);
    let mt_ops = 300_000.0 / (mt_ms / 1e3);
    metrics.page_cache_6t_ops_per_sec = Some(mt_ops);
    println!(
        "[08_page_cache_hits] 1t_50k={:.2}ms ({:.0} ops/s) | 6t_300k={:.2}ms ({:.0} ops/s)",
        st_ms,
        50_000.0 / (st_ms / 1e3),
        mt_ms,
        mt_ops
    );
}

fn bench_rql_lexer_parse(metrics: &mut BenchMetrics) {
    let query = "SELECT organization_account_identifier, primary_contact_email_address, \
        subscription_billing_tier_name, monthly_recurring_revenue_cents, \
        active_workspace_member_count, last_authenticated_session_timestamp, \
        feature_flag_configuration_snapshot, compliance_audit_retention_days \
        FROM enterprise_customer_organizations \
        WHERE subscription_billing_tier_name = 'enterprise_cloud' \
          AND monthly_recurring_revenue_cents >= 50000 \
          AND active_workspace_member_count > 10 \
        ORDER BY last_authenticated_session_timestamp DESC LIMIT 100";

    for _ in 0..200 {
        let _ = reddb_rql::modes::parse_multi(query).expect("warm parse");
    }
    let t0 = Instant::now();
    for _ in 0..5_000 {
        let expr = reddb_rql::modes::parse_multi(query).expect("parse");
        std::hint::black_box(expr);
    }
    let elapsed_ms = t0.elapsed().as_secs_f64() * 1e3;
    let avg_us = elapsed_ms * 1e3 / 5000.0;
    metrics.rql_parse_multi_avg_us = Some(avg_us);
    println!(
        "[09_rql_parse_multi_5k] total={:.2}ms avg={:.2}us/parse ops/s={:.0}",
        elapsed_ms,
        avg_us,
        5000.0 / (elapsed_ms / 1e3)
    );
}

fn bench_turboquant_search(metrics: &mut BenchMetrics) {
    const DIM: usize = 128;
    const N: usize = 10_000;
    let mut index = TurboQuantIndex::new(DIM, 42);
    for i in 0..N {
        let mut v = Vec::with_capacity(DIM);
        for d in 0..DIM {
            let x = ((i * 31 + d * 17) % 997) as f32 / 997.0 - 0.5;
            v.push(x);
        }
        index.insert(EntityId::new(i as u64 + 1), v);
    }
    let query: Vec<f32> = (0..DIM)
        .map(|d| ((d * 13) % 997) as f32 / 997.0 - 0.5)
        .collect();

    // Single-threaded search
    let _ = index.search(&query, 10, DistanceMetric::Cosine);
    let mut samples = Vec::with_capacity(30);
    for _ in 0..30 {
        let t0 = Instant::now();
        let res = index.search(&query, 10, DistanceMetric::Cosine);
        samples.push(t0.elapsed());
        assert_eq!(res.len(), 10);
    }
    let (p50, p95, mean) = stats_us(&mut samples);
    let ram_bytes = index.estimated_memory_bytes();
    let raw_fp32_bytes = N * DIM * std::mem::size_of::<f32>();
    metrics.turboquant_search_10k_p50_us = Some(p50);
    metrics.turboquant_10k_128d_ram_bytes = Some(ram_bytes);
    println!(
        "[10_turboquant_search_10k_128d] p50={:.1}us p95={:.1}us mean={:.1}us (k=10)",
        p50, p95, mean
    );
    println!(
        "[17_turboquant_ram_10k_128d] resident={}KiB ({}B) vs raw_fp32={}KiB ratio={:.3}x",
        ram_bytes / 1024,
        ram_bytes,
        raw_fp32_bytes / 1024,
        ram_bytes as f64 / raw_fp32_bytes as f64
    );
}

fn bench_growing_segment_bulk_insert(metrics: &mut BenchMetrics) {
    const N: usize = 25_000;
    let schema = Arc::new(vec![
        "id".to_string(),
        "name".to_string(),
        "category".to_string(),
        "score".to_string(),
    ]);
    let template: Vec<UnifiedEntity> = (0..N)
        .map(|i| {
            let mut row = RowData::new(vec![
                Value::Integer(i as i64),
                Value::text(format!("event_payload_{i}")),
                Value::text(format!("cat_{}", i % 16)),
                Value::Float(i as f64 * 0.25),
            ]);
            row.schema = Some(Arc::clone(&schema));
            UnifiedEntity::new(
                EntityId::new(i as u64 + 1),
                EntityKind::TableRow {
                    table: Arc::from("events"),
                    row_id: i as u64 + 1,
                },
                EntityData::Row(row),
            )
        })
        .collect();

    let mut samples = Vec::with_capacity(5);
    let mut flat_should_seal = false;
    for _ in 0..5 {
        let batch = template.clone();
        let mut seg = GrowingSegment::new(1, "events");
        let t0 = Instant::now();
        let _ = seg.bulk_insert(batch);
        samples.push(t0.elapsed());
        let cfg = SegmentConfig {
            max_entities: 10_000,
            ..SegmentConfig::default()
        };
        flat_should_seal = seg.should_seal(&cfg);
    }
    let (p50, p95, mean) = stats_ms(&mut samples);
    metrics.growing_segment_bulk_25k_p50_ms = Some(p50);
    metrics.growing_segment_should_seal = Some(flat_should_seal);
    println!(
        "[11_growing_segment_bulk_25k] p50={:.2}ms p95={:.2}ms mean={:.2}ms should_seal_at_10k={}",
        p50, p95, mean, flat_should_seal
    );
}

fn bench_http_post_query_authed(metrics: &mut BenchMetrics) {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("mem rt");
    rt.execute_query("SET CONFIG runtime.result_cache.enabled = false")
        .expect("disable cache");
    rt.execute_query("CREATE TABLE users (id BIGINT, name TEXT, score BIGINT)")
        .expect("create users");
    rt.execute_query("CREATE INDEX idx_users_id ON users (id)")
        .expect("create idx");
    let tuples = (0..1000)
        .map(|i| format!("({i}, 'user_{i}', {})", i * 10))
        .collect::<Vec<_>>()
        .join(",");
    rt.execute_query(&format!(
        "INSERT INTO users (id, name, score) VALUES {tuples}"
    ))
    .expect("seed users");

    let auth = Arc::new(AuthStore::new(AuthConfig {
        enabled: true,
        require_auth: true,
        ..AuthConfig::default()
    }));
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    let addr = listener.local_addr().expect("addr");
    let server =
        RedDBServer::with_options(rt, ServerOptions::default()).with_auth(Arc::clone(&auth));
    auth.create_user("bench_admin", "bench-password-123", Role::Admin)
        .expect("create auth user");
    let session = auth
        .authenticate("bench_admin", "bench-password-123")
        .expect("authenticate");
    let api_key = auth
        .create_api_key("bench_admin", "bench_key", Role::Admin)
        .expect("create api key");
    // Sleep past the 50 ms CredentialRegistry mtime freshness guard so 12a
    // reflects steady-state active sessions rather than a <1 ms old login.
    std::thread::sleep(Duration::from_millis(65));
    assert!(
        auth.validate_token_full(&session.token).is_some(),
        "session token invalid: ttl={} created={} expires={} enabled={} tok_prefix={:?}",
        auth.session_ttl_secs(),
        session.created_at,
        session.expires_at,
        auth.is_enabled(),
        &session.token[..session.token.len().min(8)]
    );
    assert!(
        auth.validate_token_full(&api_key.key).is_some(),
        "api key invalid: tok_prefix={:?}",
        &api_key.key[..api_key.key.len().min(8)]
    );
    let _handle = server.serve_in_background_on(listener);
    std::thread::sleep(Duration::from_millis(80));

    let mut stream = TcpStream::connect(addr).expect("connect");
    stream.set_nodelay(true).expect("nodelay");
    let mut reader = BufReader::new(stream.try_clone().expect("clone stream"));

    let body_trivial = r#"{"query":"SELECT 1"}"#;
    for _ in 0..30 {
        send_http_post_keepalive_auth(
            &mut stream,
            &mut reader,
            "/query",
            body_trivial,
            Some(&session.token),
        );
    }
    let mut samples_jwt = Vec::with_capacity(400);
    for _ in 0..400 {
        let t0 = Instant::now();
        let _ = send_http_post_keepalive_auth(
            &mut stream,
            &mut reader,
            "/query",
            body_trivial,
            Some(&session.token),
        );
        samples_jwt.push(t0.elapsed());
    }
    let (p50, p95, mean) = stats_us(&mut samples_jwt);
    metrics.http_authed_session_p50_us = Some(p50);
    println!(
        "[12a_http_authed_session_select_1] p50={:.1}us p95={:.1}us mean={:.1}us ops/s={:.0}",
        p50,
        p95,
        mean,
        1e6 / mean
    );

    let body_indexed =
        r#"{"query":"SELECT id, name, score FROM users WHERE id = $1","params":[42]}"#;
    for _ in 0..30 {
        send_http_post_keepalive_auth(
            &mut stream,
            &mut reader,
            "/query",
            body_indexed,
            Some(&api_key.key),
        );
    }
    let mut samples_key = Vec::with_capacity(400);
    for _ in 0..400 {
        let t0 = Instant::now();
        let _ = send_http_post_keepalive_auth(
            &mut stream,
            &mut reader,
            "/query",
            body_indexed,
            Some(&api_key.key),
        );
        samples_key.push(t0.elapsed());
    }
    let (p50, p95, mean) = stats_us(&mut samples_key);
    metrics.http_authed_apikey_p50_us = Some(p50);
    println!(
        "[12b_http_authed_apikey_indexed] p50={:.1}us p95={:.1}us mean={:.1}us ops/s={:.0}",
        p50,
        p95,
        mean,
        1e6 / mean
    );
}

fn bench_turboquant_concurrent_6t(metrics: &mut BenchMetrics) {
    const DIM: usize = 128;
    const N: usize = 10_000;
    const QUERIES_PER_THREAD: usize = 80;
    let mut index = TurboQuantIndex::new(DIM, 42);
    for i in 0..N {
        let mut v = Vec::with_capacity(DIM);
        for d in 0..DIM {
            v.push(((i * 31 + d * 17) % 997) as f32 / 997.0 - 0.5);
        }
        index.insert(EntityId::new(i as u64 + 1), v);
    }
    let query: Arc<Vec<f32>> = Arc::new(
        (0..DIM)
            .map(|d| ((d * 13) % 997) as f32 / 997.0 - 0.5)
            .collect(),
    );

    // Compare serialized Mutex (old) vs shared RwLock (Phase 2) under 6 reader threads
    let rw = Arc::new(parking_lot::RwLock::new(index));
    let t0 = Instant::now();
    let mut handles = Vec::with_capacity(6);
    for _ in 0..6 {
        let idx = Arc::clone(&rw);
        let q = Arc::clone(&query);
        handles.push(std::thread::spawn(move || {
            let mut sum = 0usize;
            for _ in 0..QUERIES_PER_THREAD {
                let guard = idx.read();
                sum += guard.search(&q, 10, DistanceMetric::Cosine).len();
            }
            sum
        }));
    }
    let mut total = 0usize;
    for h in handles {
        total += h.join().expect("join rw");
    }
    let rw_ms = t0.elapsed().as_secs_f64() * 1e3;

    let inner = Arc::try_unwrap(rw).ok().expect("unwrap rw").into_inner();
    let mtx = Arc::new(std::sync::Mutex::new(inner));
    let t1 = Instant::now();
    let mut mhandles = Vec::with_capacity(6);
    for _ in 0..6 {
        let idx = Arc::clone(&mtx);
        let q = Arc::clone(&query);
        mhandles.push(std::thread::spawn(move || {
            let mut sum = 0usize;
            for _ in 0..QUERIES_PER_THREAD {
                let guard = idx.lock().expect("lock mtx");
                sum += guard.search(&q, 10, DistanceMetric::Cosine).len();
            }
            sum
        }));
    }
    for h in mhandles {
        total += h.join().expect("join mtx");
    }
    let mtx_ms = t1.elapsed().as_secs_f64() * 1e3;
    std::hint::black_box(total);
    let total_q = (6 * QUERIES_PER_THREAD) as f64;
    let rw_qps = total_q / (rw_ms / 1e3);
    metrics.turboquant_6t_qps = Some(rw_qps);
    println!(
        "[13_turboquant_concurrent_6t] rwlock={:.2}ms ({:.0} q/s) vs mutex={:.2}ms ({:.0} q/s) speedup={:.2}x",
        rw_ms,
        rw_qps,
        mtx_ms,
        total_q / (mtx_ms / 1e3),
        mtx_ms / rw_ms
    );
}

fn bench_redwire_frame_decode(metrics: &mut BenchMetrics) {
    use reddb_wire::redwire::{
        decode_frame_parts, decode_frame_parts_owned, encode_frame, Frame, MessageKind,
        FRAME_HEADER_SIZE,
    };

    const PAYLOAD_BYTES: usize = 4096;
    const ITERS: usize = 100_000;
    let payload = vec![0x5Au8; PAYLOAD_BYTES];
    let frame = Frame::new(MessageKind::Query, 42, payload);
    let wire = encode_frame(&frame);
    let header: [u8; FRAME_HEADER_SIZE] =
        wire[..FRAME_HEADER_SIZE].try_into().expect("header slice");
    let body = &wire[FRAME_HEADER_SIZE..];

    // Old path: allocate read buffer (as read_frame_async does), then decode_frame_parts clones it
    let t0 = Instant::now();
    let mut acc = 0usize;
    for _ in 0..ITERS {
        let read_buf = body.to_vec();
        let decoded = decode_frame_parts(&header, &read_buf).expect("decode copy");
        acc += decoded.payload.len();
    }
    let copy_ms = t0.elapsed().as_secs_f64() * 1e3;

    // New Phase 2 path: move read buffer directly into decode_frame_parts_owned
    let t1 = Instant::now();
    for _ in 0..ITERS {
        let read_buf = body.to_vec();
        let decoded = decode_frame_parts_owned(&header, read_buf).expect("decode owned");
        acc += decoded.payload.len();
    }
    let owned_ms = t1.elapsed().as_secs_f64() * 1e3;
    std::hint::black_box(acc);
    let owned_fps = ITERS as f64 / (owned_ms / 1e3);
    metrics.redwire_owned_frames_per_sec = Some(owned_fps);
    println!(
        "[14_redwire_frame_decode_4k_100k] copy={:.2}ms ({:.0} frames/s) | owned={:.2}ms ({:.0} frames/s) speedup={:.2}x",
        copy_ms,
        ITERS as f64 / (copy_ms / 1e3),
        owned_ms,
        owned_fps,
        copy_ms / owned_ms
    );
}

fn bench_http_select_1000_rows(metrics: &mut BenchMetrics) {
    let rt = RedDBRuntime::with_options(RedDBOptions::memory_only()).expect("mem rt");
    rt.execute_query("SET CONFIG runtime.result_cache.enabled = false")
        .expect("disable cache");
    rt.execute_query(
        "CREATE TABLE catalog_items (id BIGINT, sku TEXT, title TEXT, category TEXT, price DOUBLE, active BOOLEAN)",
    )
    .expect("create catalog_items");
    for batch in (0..1_000).step_by(250) {
        let tuples = (batch..batch + 250)
            .map(|i| {
                format!(
                    "({i}, 'SKU-{i:06}', 'Product item number {i} with \"quoted\" spec', 'cat_{}', {:.2}, {})",
                    i % 12,
                    19.95 + (i as f64) * 0.5,
                    if i % 2 == 0 { "true" } else { "false" }
                )
            })
            .collect::<Vec<_>>()
            .join(",");
        rt.execute_query(&format!(
            "INSERT INTO catalog_items (id, sku, title, category, price, active) VALUES {tuples}"
        ))
        .expect("seed catalog_items");
    }

    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    let addr = listener.local_addr().expect("addr");
    let server = RedDBServer::with_options(rt, ServerOptions::default());
    let _handle = server.serve_in_background_on(listener);
    std::thread::sleep(Duration::from_millis(80));

    let mut stream = TcpStream::connect(addr).expect("connect");
    stream.set_nodelay(true).expect("nodelay");
    let mut reader = BufReader::new(stream.try_clone().expect("clone stream"));

    let body = r#"{"query":"SELECT id, sku, title, category, price, active FROM catalog_items LIMIT 1000"}"#;
    let mut payload_bytes = 0usize;
    for _ in 0..5 {
        payload_bytes = send_http_post_keepalive(&mut stream, &mut reader, "/query", body);
    }
    let mut samples = Vec::with_capacity(40);
    for _ in 0..40 {
        let t0 = Instant::now();
        payload_bytes = send_http_post_keepalive(&mut stream, &mut reader, "/query", body);
        samples.push(t0.elapsed());
    }
    let (p50, p95, mean) = stats_ms(&mut samples);
    metrics.http_select_1000_rows_p50_ms = Some(p50);
    println!(
        "[15_http_select_1000_rows] p50={:.3}ms p95={:.3}ms mean={:.3}ms body={}KiB",
        p50,
        p95,
        mean,
        payload_bytes / 1024
    );
}

fn bench_disk_space_10k_rows(metrics: &mut BenchMetrics) {
    const N: usize = 10_000;
    const BATCH: usize = 250;
    let regions = ["us-east-1", "us-west-2", "eu-west-1", "sa-east-1"];
    let plans = ["free", "pro", "team", "enterprise"];
    let statuses = ["paid", "pending", "refunded"];

    let run_profile = |paged: bool| -> (u64, f64, usize, usize) {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("orders.rdb");
        let opts = if paged {
            RedDBOptions::persistent(&path)
                .with_storage_profile(StorageDeployPreset::PrimaryReplicaDev.selection())
                .expect("paged profile")
        } else {
            RedDBOptions::embedded_single_file(&path).expect("one-file profile")
        };
        let opts = opts.with_auto_checkpoint(0);
        {
            let rt = RedDBRuntime::with_options(opts).expect("open");
            rt.execute_query(
                "CREATE TABLE orders (id BIGINT, customer_id BIGINT, tenant_id BIGINT, \
                 status TEXT, region TEXT, plan TEXT, amount_cents BIGINT, currency TEXT, \
                 email TEXT, created_at BIGINT)",
            )
            .expect("create orders");
            for batch in (0..N).step_by(BATCH) {
                let end = (batch + BATCH).min(N);
                let tuples = (batch..end)
                    .map(|i| {
                        format!(
                            "({i}, {}, {}, '{}', '{}', '{}', {}, 'USD', 'user{i}@acme.io', {})",
                            (i % 2000) + 1,
                            (i % 50) + 1,
                            statuses[i % statuses.len()],
                            regions[i % regions.len()],
                            plans[i % plans.len()],
                            1_999 + (i % 500) * 100,
                            1_700_000_000 + i
                        )
                    })
                    .collect::<Vec<_>>()
                    .join(",");
                rt.execute_query(&format!(
                    "INSERT INTO orders (id, customer_id, tenant_id, status, region, plan, \
                     amount_cents, currency, email, created_at) VALUES {tuples}"
                ))
                .expect("insert batch");
            }
            rt.checkpoint().expect("checkpoint");
        }
        let file_bytes = std::fs::metadata(&path).expect("metadata").len();
        let bpr = file_bytes as f64 / N as f64;
        let (shared, snap_bytes) = if paged {
            let image = std::fs::read(&path).expect("read rdb");
            let dicts = image
                .chunks_exact(PAGED_PAGE_SIZE)
                .enumerate()
                .filter(|(id, bytes)| {
                    let page: &[u8; PAGED_PAGE_SIZE] = (*bytes).try_into().expect("page");
                    paged_page_id(page) as usize == *id
                        && paged_page_type(page) == PageType::BTreeLeaf as u8
                        && paged_page_right_child(page) != 0
                })
                .count();
            (dicts, 0usize)
        } else {
            let artifact = reddb_file::EmbeddedRdbArtifact::open(&path).expect("artifact");
            let snap = reddb_file::EmbeddedRdbArtifact::read_snapshot(&artifact)
                .expect("snap")
                .expect("present");
            let ver = reddb_file::decode_native_store_header(&snap).expect("snap header");
            let decoded =
                reddb_file::native_store_payload_decoded(&snap, ver).expect("decode snap");
            let rer3 = decoded.windows(4).filter(|w| *w == b"RER3").count();
            (rer3, snap.len())
        };
        (file_bytes, bpr, shared, snap_bytes)
    };

    let (paged_bytes, paged_bpr, paged_dict_pages, _) = run_profile(true);
    let (emb_bytes, emb_bpr, emb_rer3, emb_snap_bytes) = run_profile(false);
    let emb_snap_bpr = emb_snap_bytes as f64 / N as f64;
    // Compute exact legacy V14 single-record size (before Phase 4 interning &
    // varint integers) on the identical 10-column row shape for honest comparison.
    let sample_cols = vec![
        ("id", Value::BigInt(4242)),
        ("customer_id", Value::BigInt(243)),
        ("tenant_id", Value::BigInt(43)),
        ("status", Value::text("paid")),
        ("region", Value::text("us-east-1")),
        ("plan", Value::text("pro")),
        ("amount_cents", Value::BigInt(26_199)),
        ("currency", Value::text("USD")),
        ("email", Value::text("user4242@acme.io")),
        ("created_at", Value::BigInt(1_700_004_242)),
    ];
    let sample_names: Vec<String> = sample_cols.iter().map(|(k, _)| (*k).to_string()).collect();
    let sample_vals: Vec<Value> = sample_cols.into_iter().map(|(_, v)| v).collect();
    let sample_ent = UnifiedEntity::new(
        EntityId::new(4242),
        EntityKind::TableRow {
            table: Arc::from("orders"),
            row_id: 4242,
        },
        EntityData::Row(RowData::with_names(sample_vals, sample_names)),
    );
    let legacy_row_bytes = reddb_engine::storage::metadata_codec::serialize_entity_record(
        &sample_ent,
        None,
        reddb_file::STORE_VERSION_CURRENT,
    )
    .len();
    let compact_row_bytes = reddb_engine::storage::metadata_codec::serialize_paged_entity_record(
        &sample_ent,
        None,
        reddb_file::STORE_VERSION_CURRENT,
    )
    .len();
    metrics.rdb_10k_rows_bytes_per_row = Some(paged_bpr);
    metrics.rdb_embedded_10k_rows_bytes_per_row = Some(emb_bpr);
    metrics.rdb_embedded_snapshot_bytes_per_row = Some(emb_snap_bpr);
    println!(
        "[16_disk_space_10k_rows] legacy_raw_row={}B | compact_row={}B | paged={}KiB ({:.1} B/row, dict_leaves={}) | embedded={}KiB ({:.1} B/row, snap={:.1} B/row, rer3_rows={})",
        legacy_row_bytes,
        compact_row_bytes,
        paged_bytes / 1024,
        paged_bpr,
        paged_dict_pages,
        emb_bytes / 1024,
        emb_bpr,
        emb_snap_bpr,
        emb_rer3
    );
}

#[derive(Default)]
struct CountingMemVfs {
    bytes: RefCell<Vec<u8>>,
    durable: RefCell<Vec<u8>>,
    position: u64,
    sync_count: RefCell<usize>,
}

impl CountingMemVfs {
    fn from_bytes(bytes: Vec<u8>) -> Self {
        Self {
            durable: RefCell::new(bytes.clone()),
            bytes: RefCell::new(bytes),
            ..Self::default()
        }
    }
}

impl VfsFile for CountingMemVfs {
    fn try_clone(&self) -> io::Result<Self> {
        Err(io::ErrorKind::Unsupported.into())
    }
    fn file_len(&self) -> io::Result<u64> {
        Ok(self.bytes.borrow().len() as u64)
    }
    fn set_len(&self, len: u64) -> io::Result<()> {
        let len = usize::try_from(len).map_err(|_| io::ErrorKind::InvalidInput)?;
        self.bytes.borrow_mut().resize(len, 0);
        Ok(())
    }
    fn write_all(&mut self, buffer: &[u8]) -> io::Result<()> {
        let start = usize::try_from(self.position).map_err(|_| io::ErrorKind::InvalidInput)?;
        let mut bytes = self.bytes.borrow_mut();
        if bytes.len() < start + buffer.len() {
            bytes.resize(start + buffer.len(), 0);
        }
        bytes[start..start + buffer.len()].copy_from_slice(buffer);
        self.position += buffer.len() as u64;
        Ok(())
    }
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        let start = usize::try_from(self.position).map_err(|_| io::ErrorKind::InvalidInput)?;
        let bytes = self.bytes.borrow();
        let avail = bytes.len().saturating_sub(start).min(buffer.len());
        if avail > 0 {
            buffer[..avail].copy_from_slice(&bytes[start..start + avail]);
        }
        self.position += avail as u64;
        Ok(avail)
    }
    fn seek(&mut self, position: SeekFrom) -> io::Result<u64> {
        self.position = match position {
            SeekFrom::Start(offset) => Some(offset),
            SeekFrom::Current(offset) => self.position.checked_add_signed(offset),
            SeekFrom::End(offset) => self.file_len()?.checked_add_signed(offset),
        }
        .ok_or(io::ErrorKind::InvalidInput)?;
        Ok(self.position)
    }
    fn sync_all(&self) -> io::Result<()> {
        *self.sync_count.borrow_mut() += 1;
        *self.durable.borrow_mut() = self.bytes.borrow().clone();
        Ok(())
    }
}

fn bench_dwb_checkpoint_fsyncs(metrics: &mut BenchMetrics) {
    let home = pager_io::FIRST_ALLOCATABLE_PAGE;
    let pager = Pager::open_owned(
        CountingMemVfs::default(),
        "bench-dwb.rdb".into(),
        PagerConfig::default(),
        NoWal,
        true,
    )
    .expect("pager");
    pager
        .fence_required_capabilities(ff::FILE_CAPABILITY_DWB_PUBLICATION)
        .expect("fence DWB");
    let _ = pager.allocate_page(PageType::BTreeLeaf).expect("alloc");
    let mut p0 = Page::new(PageType::BTreeLeaf, home);
    p0.insert_cell(b"k", b"before").expect("cell");
    p0.update_checksum();
    pager.write_page(home, p0).expect("write");
    pager.sync().expect("sync");
    let baseline = pager
        .with_file(|f| f.durable.borrow().clone())
        .expect("baseline");
    drop(pager);

    let mut p1 = Page::new(PageType::BTreeLeaf, home);
    p1.insert_cell(b"k", b"after").expect("cell");
    p1.update_checksum();
    let mut file = CountingMemVfs::from_bytes(baseline);
    pager_io::write_pages(&mut file, &[(home, p1)], true).expect("guarded write");
    let fsyncs = *file.sync_count.borrow();
    metrics.dwb_fsyncs_per_frame = Some(fsyncs);
    println!("[18_dwb_checkpoint_fsyncs] guarded_dwb_fsyncs_per_frame={fsyncs}");
}

fn bench_groupby_high_cardinality(metrics: &mut BenchMetrics) {
    // Maor Kern L1/L2 cache-locality workload: 150k rows across 50k distinct
    // user_ids (3 rows per group, pseudorandom order so a monolithic HashMap
    // spills L1/L2 into DRAM).
    const ROWS: usize = 150_000;
    const GROUPS: usize = 50_000;
    const BATCH: usize = 500;
    let rt = RedDBRuntime::with_options(RedDBOptions::memory_only()).expect("mem rt");
    rt.execute_query("SET CONFIG runtime.result_cache.enabled = false")
        .expect("disable cache");
    rt.execute_query("CREATE TABLE events (user_id BIGINT, amount BIGINT)")
        .expect("create events");
    let mut x = 0x9e37_79b9_7f4a_7c15u64;
    for batch in (0..ROWS).step_by(BATCH) {
        let end = (batch + BATCH).min(ROWS);
        let mut sql = String::with_capacity((end - batch) * 20 + 64);
        sql.push_str("INSERT INTO events (user_id, amount) VALUES ");
        for i in batch..end {
            if i > batch {
                sql.push(',');
            }
            // Deterministic bijective permutation across 50k groups × 3 repeats
            x = x
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            let uid = if i < GROUPS {
                ((i.wrapping_mul(2654435761)) % GROUPS) as u64
            } else {
                (x >> 16) % (GROUPS as u64)
            };
            let amt = (uid % 500) + 1;
            use std::fmt::Write;
            let _ = write!(sql, "({uid},{amt})");
        }
        rt.execute_query(&sql).expect("insert events batch");
    }

    let query =
        "SELECT user_id, COUNT(*) AS cnt, SUM(amount) AS total FROM events GROUP BY user_id";
    // Warmup + exact correctness check (sum of all cnt == ROWS!)
    let warm = rt.execute_query(query).expect("warm group by");
    let total_rows: i64 = warm
        .result
        .records
        .iter()
        .filter_map(|r| match r.get("cnt").or_else(|| r.get("COUNT(*)")) {
            Some(Value::Integer(n)) | Some(Value::BigInt(n)) => Some(*n),
            Some(Value::UnsignedInteger(n)) => Some(*n as i64),
            _ => None,
        })
        .sum();
    assert_eq!(
        total_rows as usize,
        ROWS,
        "GROUP BY total row sum mismatch (sample={:?})",
        warm.result.records.first()
    );
    let group_count = warm.result.records.len();
    assert_eq!(group_count, GROUPS, "expected all 50k distinct groups");

    let mut samples = Vec::with_capacity(7);
    for _ in 0..7 {
        let t0 = Instant::now();
        let res = rt.execute_query(query).expect("group by");
        assert_eq!(res.result.records.len(), GROUPS);
        samples.push(t0.elapsed());
    }
    let (p50, p95, mean) = stats_ms(&mut samples);
    metrics.groupby_high_card_150k_p50_ms = Some(p50);
    println!(
        "[19_groupby_high_card_150k] p50={p50:.2}ms p95={p95:.2}ms mean={mean:.2}ms (rows={ROWS}, groups={group_count})"
    );
}

fn bench_hash_join_25k(metrics: &mut BenchMetrics) {
    // Cache-locality hash join workload: 25,000 orders INNER JOIN 25,000 users
    // on BIGINT user_id (unindexed so the runtime hash-join operator runs!).
    const USERS: usize = 25_000;
    const ORDERS: usize = 25_000;
    const BATCH: usize = 500;
    let rt = RedDBRuntime::with_options(RedDBOptions::memory_only()).expect("mem rt");
    rt.execute_query("SET CONFIG runtime.result_cache.enabled = false")
        .expect("disable cache");
    rt.execute_query("CREATE TABLE j_users (id BIGINT, tier TEXT)")
        .expect("create j_users");
    rt.execute_query("CREATE TABLE j_orders (oid BIGINT, user_id BIGINT, amount BIGINT)")
        .expect("create j_orders");

    let tiers = ["free", "pro", "team", "enterprise"];
    for batch in (0..USERS).step_by(BATCH) {
        let end = (batch + BATCH).min(USERS);
        let mut sql = String::with_capacity((end - batch) * 24 + 64);
        sql.push_str("INSERT INTO j_users (id, tier) VALUES ");
        for i in batch..end {
            if i > batch {
                sql.push(',');
            }
            use std::fmt::Write;
            let _ = write!(sql, "({i},'{}')", tiers[i % tiers.len()]);
        }
        rt.execute_query(&sql).expect("insert j_users");
    }
    for batch in (0..ORDERS).step_by(BATCH) {
        let end = (batch + BATCH).min(ORDERS);
        let mut sql = String::with_capacity((end - batch) * 28 + 64);
        sql.push_str("INSERT INTO j_orders (oid, user_id, amount) VALUES ");
        for i in batch..end {
            if i > batch {
                sql.push(',');
            }
            let uid = (i.wrapping_mul(2654435761)) % USERS;
            use std::fmt::Write;
            let _ = write!(sql, "({i},{uid},{})", (i % 1000) + 10);
        }
        rt.execute_query(&sql).expect("insert j_orders");
    }

    let query = "SELECT j_orders.oid, j_orders.amount, j_users.tier \
                 FROM j_orders INNER JOIN j_users ON j_orders.user_id = j_users.id";
    let warm = rt.execute_query(query).expect("warm join");
    assert_eq!(warm.result.records.len(), ORDERS, "join row count mismatch");

    let mut samples = Vec::with_capacity(5);
    for _ in 0..5 {
        let t0 = Instant::now();
        let res = rt.execute_query(query).expect("hash join");
        assert_eq!(res.result.records.len(), ORDERS);
        samples.push(t0.elapsed());
    }
    let (p50, p95, mean) = stats_ms(&mut samples);
    metrics.hash_join_25k_p50_ms = Some(p50);
    println!(
        "[20_hash_join_25k] p50={p50:.2}ms p95={p95:.2}ms mean={mean:.2}ms (orders={ORDERS} x users={USERS})"
    );
}

fn main() {
    let filter = std::env::var("REDDB_BENCH_FILTER").ok();
    let mut json_out = std::env::var("REDDB_BENCH_JSON").ok();
    let args: Vec<String> = std::env::args().collect();
    if let Some(pos) = args.iter().position(|a| a == "--json") {
        if let Some(path) = args.get(pos + 1) {
            json_out = Some(path.clone());
        }
    }
    let want = |name: &str| filter.as_deref().map_or(true, |f| name.contains(f));
    let mut metrics = BenchMetrics::default();
    println!("=== RedDB Hot-Path Performance Study ===");
    if want("01") {
        bench_memory_layout(&mut metrics);
    }
    if want("02") {
        bench_sealed_hypertable_unfiltered(&mut metrics);
    }
    if want("03") {
        bench_http_post_query(&mut metrics);
    }
    if want("04") {
        bench_where_rid_in(&mut metrics);
    }
    if want("05") {
        bench_insert_on_conflict(&mut metrics);
    }
    if want("06") {
        bench_graph_adjacency_index(&mut metrics);
    }
    if want("07") {
        bench_entity_cache(&mut metrics);
    }
    if want("08") {
        bench_page_cache(&mut metrics);
    }
    if want("09") {
        bench_rql_lexer_parse(&mut metrics);
    }
    if want("10") || want("17") {
        bench_turboquant_search(&mut metrics);
    }
    if want("11") {
        bench_growing_segment_bulk_insert(&mut metrics);
    }
    if want("12") {
        bench_http_post_query_authed(&mut metrics);
    }
    if want("13") {
        bench_turboquant_concurrent_6t(&mut metrics);
    }
    if want("14") {
        bench_redwire_frame_decode(&mut metrics);
    }
    if want("15") {
        bench_http_select_1000_rows(&mut metrics);
    }
    if want("16") {
        bench_disk_space_10k_rows(&mut metrics);
    }
    if want("18") {
        bench_dwb_checkpoint_fsyncs(&mut metrics);
    }
    if want("19") {
        bench_groupby_high_cardinality(&mut metrics);
    }
    if want("20") {
        bench_hash_join_25k(&mut metrics);
    }
    if let Some(path) = json_out {
        let payload = serde_json::to_string_pretty(&metrics.to_json_value())
            .expect("serialize benchmark json");
        std::fs::write(&path, payload).expect("write benchmark json");
        println!("[json] wrote metrics to {path}");
    }
    println!("=== Done ===");
}
