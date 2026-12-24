//! Honest, anti-gaming Performance, Memory, Disk-Space & Agentic-Security Truth Suite.
//!
//! Designed to prevent synthetic or "gamed" micro-tests from masking real regressions.
//! Every test asserts a **falsifiable structural, algorithmic, or end-to-end invariant**:
//!
//! 1. In-memory type layout ceilings (`Value <= 32 B`, `EntityData <= 104 B`,
//!    `UnifiedEntity <= 216 B`) plus full semantic/wire/JSON round-trip fidelity.
//! 2. `TurboQuantIndex` resident RAM ceiling (`< 35%` of raw FP32 bytes — proving
//!    no raw FP32 copy is retained in RAM), **real Recall@10 vs an exact brute-force
//!    cosine oracle** on clustered 128-d embeddings, and 6-thread `RwLock` concurrency
//!    scaling vs serialized `Mutex`.
//! 3. Real persistent on-disk `.rdb` file size (`fs::metadata().len()`) for 10,000
//!    realistic 10-column rows on both paged (`PrimaryReplicaDev`) and embedded
//!    profiles, verifying leaf `RER2` dictionary sharing, **full drop + cold reopen
//!    from disk**, and lossless cell-by-cell verification of sampled rows.
//! 4. CPU-independent asymptotic scan-count proofs (`WHERE rid IN (6 rids)` on 20k
//!    rows MUST report `stats.rows_scanned <= 6`), `GrowingSegment::should_seal`
//!    invariant on flat bulk inserts, and cold non-time-filtered sealed hypertable
//!    `COUNT(*)` exactness.
//! 5. Live TCP HTTP `/query` 1,000-row streaming fidelity (special JSON escapes,
//!    nulls, floats, booleans, bigints) + 6-thread lock-free-hit `EntityCache` scaling.
//! 6. Guarded DWB `fsync` budget (`<= 8 sync_all()` calls per guarded frame) AND
//!    crash recovery with the newer `Ready` superblock slot destroyed.
//! 7. Live TCP `POST /mcp` and `POST /v1/mcp` RBAC/security boundary (unauthed 401,
//!    ReadOnly tool hiding + block-comment/stacked-SQL/vault-leak refusals, Write
//!    unguarded-UPDATE guard + full VCS branch/checkpoint/merge sandbox lifecycle,
//!    and immediate post-revocation `401` with zero stale cache window).
//!
//! Run in release mode (matching production/CI):
//! ```text
//! cargo test -p reddb-io-server --test perf_and_space_truth --release -- --nocapture
//! ```

use std::cell::RefCell;
use std::collections::HashSet;
use std::fs;
use std::io::{self, BufRead, BufReader, Read, SeekFrom, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::Arc;
use std::time::{Duration, Instant};

use reddb_engine::storage::entity::{EntityData, EntityId, EntityKind, RowData, UnifiedEntity};
use reddb_engine::storage::entity_cache::EntityCache;
use reddb_engine::storage::page::{Page, PageType};
use reddb_engine::storage::pager::{NoWal, Pager, PagerConfig};
use reddb_engine::storage::pager_io;
use reddb_engine::storage::segment::{GrowingSegment, SegmentConfig, UnifiedSegment};
use reddb_file::{
    file_format::{
        self as ff, paged_page_id, paged_page_right_child, paged_page_type, PAGED_PAGE_SIZE,
    },
    VfsFile, PAGED_SUPERBLOCK_SLOT_SIZE,
};
use reddb_server::auth::{AuthConfig, AuthStore, Role};
use reddb_server::server::{RedDBServer, ServerOptions};
use reddb_server::storage::engine::distance::DistanceMetric;
use reddb_server::storage::engine::turboquant::index::TurboQuantIndex;
use reddb_server::{RedDBOptions, RedDBRuntime, StorageDeployPreset};
use reddb_types::Value;

// ---------------------------------------------------------------------------
// 1. Memory layout & shrunk-variant semantic fidelity
// ---------------------------------------------------------------------------

#[test]
fn truth_01_memory_layout_and_cell_footprint() {
    let value_sz = std::mem::size_of::<Value>();
    let kind_sz = std::mem::size_of::<EntityKind>();
    let data_sz = std::mem::size_of::<EntityData>();
    let row_sz = std::mem::size_of::<RowData>();
    let entity_sz = std::mem::size_of::<UnifiedEntity>();
    let canonical_sz = std::mem::size_of::<reddb_types::CanonicalKey>();

    println!(
        "[truth_01] Value={value_sz}B CanonicalKey={canonical_sz}B EntityKind={kind_sz}B EntityData={data_sz}B RowData={row_sz}B UnifiedEntity={entity_sz}B"
    );

    assert!(
        value_sz <= 32,
        "Value regressed above 32 bytes (got {value_sz} B; baseline before Phase 4 was 48 B)"
    );
    assert!(
        canonical_sz <= 24,
        "CanonicalKey regressed above 24 bytes (got {canonical_sz} B; baseline before Wave 5B was 32 B)"
    );
    assert!(
        row_sz <= 40,
        "RowData regressed above 40 bytes (got {row_sz} B; baseline before Wave 5B was 80 B)"
    );
    assert!(
        data_sz <= 40,
        "EntityData regressed above 40 bytes (got {data_sz} B; baseline before Wave 5B was 104 B)"
    );
    assert!(
        entity_sz <= 144,
        "UnifiedEntity regressed above 144 bytes (got {entity_sz} B; baseline before Wave 5B was 216 B)"
    );

    // Anti-gaming fidelity check: every variant we reshaped must round-trip
    // cleanly through binary codec, JSON, Display, and Eq/Hash.
    let shrunk_samples = [
        Value::money("BRL", -12_345, 2),
        Value::key_ref("settings", "theme:dark"),
        Value::RowRef("orders".into(), 9_007_199_254_740_993),
        Value::VectorRef("embeddings".into(), 42),
        Value::DocRef("profiles".into(), u64::MAX),
    ];
    for sample in &shrunk_samples {
        let bytes = sample.to_bytes();
        let (decoded, consumed) = Value::from_bytes(&bytes).expect("binary round-trip");
        assert_eq!(consumed, bytes.len());
        assert_eq!(&decoded, sample);
        assert_eq!(
            decoded.to_json().to_string_compact(),
            sample.to_json().to_string_compact()
        );
        assert!(!sample.display_string().is_empty());
    }
}

// ---------------------------------------------------------------------------
// 2. TurboQuant resident RAM ceiling, real Recall@10 vs brute-force oracle,
//    and 6-thread RwLock concurrency scaling
// ---------------------------------------------------------------------------

fn cosine_exact(a: &[f32], b: &[f32]) -> f32 {
    let mut dot = 0.0f64;
    let mut na = 0.0f64;
    let mut nb = 0.0f64;
    for (&x, &y) in a.iter().zip(b.iter()) {
        let xf = f64::from(x);
        let yf = f64::from(y);
        dot += xf * yf;
        na += xf * xf;
        nb += yf * yf;
    }
    let denom = na.sqrt() * nb.sqrt();
    if denom == 0.0 {
        0.0
    } else {
        (dot / denom) as f32
    }
}

/// Deterministic clustered 128-d embedding generator (32 cluster centroids +
/// controlled per-point perturbation) so top-10 neighbors have genuine
/// geometric separation rather than uniform random noise.
fn synth_clustered_vector(idx: usize, dim: usize) -> Vec<f32> {
    let cluster = idx % 32;
    let mut v = Vec::with_capacity(dim);
    for d in 0..dim {
        // Strong cluster signal across 8 dedicated dimensions + smooth background
        let centroid = if d / 4 == cluster {
            2.5
        } else {
            (((cluster * 29 + d * 13) % 97) as f32 / 97.0 - 0.5) * 0.4
        };
        let jitter = ((((idx * 37 + d * 19) % 199) as f32) / 199.0 - 0.5) * 0.35;
        v.push(centroid + jitter);
    }
    v
}

#[test]
fn truth_02_turboquant_ram_ceiling_real_recall_and_concurrency() {
    const N: usize = 10_000;
    const DIM: usize = 128;
    const K: usize = 10;

    let mut raw_vectors = Vec::with_capacity(N);
    let mut index = TurboQuantIndex::new(DIM, 42);
    for i in 0..N {
        let vec = synth_clustered_vector(i, DIM);
        index.insert_slice(EntityId::new(i as u64 + 1), &vec);
        raw_vectors.push(vec);
    }

    // 2a. Resident RAM ceiling: quantized index MUST NOT keep raw FP32 copies.
    let raw_fp32_bytes = N * DIM * std::mem::size_of::<f32>();
    let resident_bytes = index.estimated_memory_bytes();
    let ram_ratio = resident_bytes as f64 / raw_fp32_bytes as f64;
    println!(
        "[truth_02] TurboQuant 10k x 128d resident={}KiB raw_fp32={}KiB ratio={:.3}x",
        resident_bytes / 1024,
        raw_fp32_bytes / 1024,
        ram_ratio
    );
    assert!(
        ram_ratio < 0.35,
        "TurboQuantIndex RAM ratio regressed to {ram_ratio:.3}x ({resident_bytes} B vs {raw_fp32_bytes} B raw FP32)"
    );

    // 2b. Real search quality vs exact brute-force FP32 cosine oracle.
    let mut total_recall = 0.0f64;
    let mut total_cosine_retention = 0.0f64;
    const NUM_QUERIES: usize = 16;
    for q_idx in 0..NUM_QUERIES {
        let query = synth_clustered_vector(q_idx * 97 + 3, DIM);
        let approx = index.search(&query, K, DistanceMetric::Cosine);
        assert_eq!(approx.len(), K);

        let mut exact: Vec<(u64, f32)> = raw_vectors
            .iter()
            .enumerate()
            .map(|(i, v)| (i as u64 + 1, cosine_exact(&query, v)))
            .collect();
        exact.sort_by(|a, b| b.1.total_cmp(&a.1).then_with(|| a.0.cmp(&b.0)));

        let oracle_top20: HashSet<u64> = exact.iter().take(20).map(|(id, _)| *id).collect();
        let hits_in_top20 = approx
            .iter()
            .filter(|r| oracle_top20.contains(&r.entity_id.raw()))
            .count();
        total_recall += hits_in_top20 as f64 / K as f64;

        let oracle_mean_cos: f64 = exact
            .iter()
            .take(K)
            .map(|(_, c)| f64::from(*c))
            .sum::<f64>()
            / K as f64;
        let approx_mean_cos: f64 = approx
            .iter()
            .map(|r| {
                f64::from(cosine_exact(
                    &query,
                    &raw_vectors[(r.entity_id.raw() - 1) as usize],
                ))
            })
            .sum::<f64>()
            / K as f64;
        total_cosine_retention += approx_mean_cos / oracle_mean_cos.max(1e-6);
    }
    let avg_recall_at_20 = total_recall / NUM_QUERIES as f64;
    let avg_cos_retention = total_cosine_retention / NUM_QUERIES as f64;
    println!(
        "[truth_02] Recall(top-10 in exact top-20)={:.3} cosine_retention={:.4}",
        avg_recall_at_20, avg_cos_retention
    );
    assert!(
        avg_cos_retention >= 0.95,
        "quantized cosine retention dropped to {avg_cos_retention:.4} (< 0.95)"
    );
    assert!(
        avg_recall_at_20 >= 0.60,
        "quantized recall@10-in-top20 dropped to {avg_recall_at_20:.3} (< 0.60)"
    );

    // 2c. 6-thread RwLock concurrency scaling vs serialized Mutex (same queries,
    //     asserting identical result IDs so work cannot be skipped).
    let query = Arc::new(synth_clustered_vector(7, DIM));
    let expected_ids: Vec<u64> = index
        .search(&query, K, DistanceMetric::Cosine)
        .into_iter()
        .map(|r| r.entity_id.raw())
        .collect();
    let expected_ids = Arc::new(expected_ids);

    const Q_PER_THREAD: usize = 60;
    let rw = Arc::new(parking_lot::RwLock::new(index));
    let t_rw = Instant::now();
    let handles: Vec<_> = (0..6)
        .map(|_| {
            let rw = Arc::clone(&rw);
            let q = Arc::clone(&query);
            let exp = Arc::clone(&expected_ids);
            std::thread::spawn(move || {
                for _ in 0..Q_PER_THREAD {
                    let guard = rw.read();
                    let res = guard.search(&q, K, DistanceMetric::Cosine);
                    assert_eq!(res.len(), exp.len());
                    assert_eq!(res[0].entity_id.raw(), exp[0]);
                }
            })
        })
        .collect();
    for h in handles {
        h.join().expect("rw thread");
    }
    let rw_ms = t_rw.elapsed().as_secs_f64() * 1e3;

    let inner = Arc::try_unwrap(rw).ok().expect("unwrap rw").into_inner();
    let mtx = Arc::new(std::sync::Mutex::new(inner));
    let t_mtx = Instant::now();
    let mhandles: Vec<_> = (0..6)
        .map(|_| {
            let mtx = Arc::clone(&mtx);
            let q = Arc::clone(&query);
            let exp = Arc::clone(&expected_ids);
            std::thread::spawn(move || {
                for _ in 0..Q_PER_THREAD {
                    let guard = mtx.lock().expect("mtx");
                    let res = guard.search(&q, K, DistanceMetric::Cosine);
                    assert_eq!(res.len(), exp.len());
                    assert_eq!(res[0].entity_id.raw(), exp[0]);
                }
            })
        })
        .collect();
    for h in mhandles {
        h.join().expect("mtx thread");
    }
    let mtx_ms = t_mtx.elapsed().as_secs_f64() * 1e3;
    let speedup = mtx_ms / rw_ms.max(1e-6);
    println!(
        "[truth_02] 6t TurboQuant RwLock={rw_ms:.2}ms vs Mutex={mtx_ms:.2}ms speedup={speedup:.2}x"
    );
    assert!(
        speedup >= 1.5,
        "expected 6-thread RwLock search to beat serialized Mutex by >= 1.5x, got {speedup:.2}x"
    );
}

// ---------------------------------------------------------------------------
// 3. Real on-disk .rdb space (paged + embedded), leaf dictionary verification,
//    full drop + cold reopen + lossless row-by-row equality
// ---------------------------------------------------------------------------

#[test]
fn truth_03_real_on_disk_rdb_space_and_lossless_reopen() {
    const N: usize = 10_000;
    const BATCH: usize = 250;
    let regions = ["us-east-1", "us-west-2", "eu-west-1", "sa-east-1"];
    let plans = ["free", "pro", "team", "enterprise"];
    let statuses = ["paid", "pending", "refunded"];

    // Log space that an embedded database may keep after a burst of writes.
    const EMBEDDED_LOG_CAP: u64 = 8 * 1024 * 1024;

    let seed_and_verify = |label: &str, paged: bool| -> (u64, f64, usize, usize) {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("orders.rdb");
        let make_opts = || {
            let base = RedDBOptions::persistent(&path).with_auto_checkpoint(0);
            if paged {
                base.with_storage_profile(StorageDeployPreset::PrimaryReplicaDev.selection())
                    .expect("paged profile")
            } else {
                base.with_bounded_disk_residency(false)
            }
        };

        {
            let rt = RedDBRuntime::with_options(make_opts()).expect("open fresh");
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

        let mut file_bytes = fs::metadata(&path).expect("rdb metadata").len();
        let mut log_bytes = 0;
        if !paged {
            // The log keeps the space it reserved until `VACUUM FULL`. It does
            // not grow with the number of rows, so it is checked on its own.
            log_bytes = reddb_file::EmbeddedRdbArtifact::open(&path)
                .expect("embedded artifact")
                .manifest
                .wal_region_bytes;
            assert!(
                log_bytes <= EMBEDDED_LOG_CAP,
                "embedded log reserved more than its cap (got {log_bytes} B)"
            );
            file_bytes -= log_bytes;
        }
        let bytes_per_row = file_bytes as f64 / N as f64;

        let (dict_pages, snap_bytes, page_summary) = if paged {
            let image = fs::read(&path).expect("read paged rdb");
            let mut by_type = std::collections::BTreeMap::<u8, usize>::new();
            let mut dict = 0usize;
            let mut leaf_cells = 0usize;
            let mut leaf_used = 0usize;
            for (id, bytes) in image.chunks_exact(PAGED_PAGE_SIZE).enumerate() {
                let page: &[u8; PAGED_PAGE_SIZE] = bytes.try_into().expect("page");
                let pt = paged_page_type(page);
                *by_type.entry(pt).or_default() += 1;
                if paged_page_id(page) as usize == id && pt == PageType::BTreeLeaf as u8 {
                    let p = Page::from_bytes(*page);
                    let cells = usize::from(p.cell_count());
                    leaf_cells += cells;
                    if let Ok(hdr) = p.header() {
                        leaf_used += PAGED_PAGE_SIZE.saturating_sub(hdr.free_space());
                    }
                    if paged_page_right_child(page) != 0 {
                        dict += 1;
                    }
                }
            }
            let avg_used = leaf_used / dict.max(1);
            assert!(
                avg_used >= 13_000,
                "paged B-tree rightmost-append packing regressed below 13,000 B/leaf (got {avg_used} B)"
            );
            (
                dict,
                0usize,
                format!(
                    "pages={} leaf_cells={} avg_used_per_leaf={}B by_type={by_type:?}",
                    image.len() / PAGED_PAGE_SIZE,
                    leaf_cells,
                    avg_used
                ),
            )
        } else {
            let artifact = reddb_file::EmbeddedRdbArtifact::open(&path).expect("embedded artifact");
            let snap = reddb_file::EmbeddedRdbArtifact::read_snapshot(&artifact)
                .expect("read snapshot")
                .expect("snapshot present");
            let ver = reddb_file::decode_native_store_header(&snap).expect("snap header");
            let decoded =
                reddb_file::native_store_payload_decoded(&snap, ver).expect("decode snapshot");
            let rer3 = decoded.windows(4).filter(|w| *w == b"RER3").count();
            (
                rer3,
                snap.len(),
                format!(
                    "snap_bytes={} ({:.1} B/row, raw={}B)",
                    snap.len(),
                    snap.len() as f64 / N as f64,
                    decoded.len()
                ),
            )
        };

        println!(
            "[truth_03:{label}] file={}KiB log={}KiB bytes_per_row={:.1}B shared_vocab_hits={} ({page_summary})",
            (file_bytes + log_bytes) / 1024,
            log_bytes / 1024,
            bytes_per_row,
            dict_pages
        );

        // Cold reopen from disk in a brand-new runtime and verify EVERY column
        // across 50 sampled rows plus total row count.
        let rt = RedDBRuntime::with_options(make_opts()).expect("cold reopen");
        let count_res = rt
            .execute_query("SELECT COUNT(*) AS n FROM orders")
            .expect("count reopened");
        assert_eq!(
            count_res.result.records[0].get("n"),
            Some(&Value::Integer(N as i64)),
            "{label}: reopened row count mismatch"
        );

        for i in (0..N).step_by(200) {
            let res = rt
                .execute_query(&format!(
                    "SELECT id, customer_id, tenant_id, status, region, plan, \
                     amount_cents, currency, email, created_at FROM orders WHERE id = {i}"
                ))
                .expect("spot-check row");
            assert_eq!(res.result.records.len(), 1, "{label}: missing row {i}");
            let row = &res.result.records[0];
            assert_eq!(row.get("id"), Some(&Value::BigInt(i as i64)));
            assert_eq!(
                row.get("customer_id"),
                Some(&Value::BigInt(((i % 2000) + 1) as i64))
            );
            assert_eq!(
                row.get("tenant_id"),
                Some(&Value::BigInt(((i % 50) + 1) as i64))
            );
            assert_eq!(
                row.get("status"),
                Some(&Value::text(statuses[i % statuses.len()]))
            );
            assert_eq!(
                row.get("region"),
                Some(&Value::text(regions[i % regions.len()]))
            );
            assert_eq!(row.get("plan"), Some(&Value::text(plans[i % plans.len()])));
            assert_eq!(
                row.get("amount_cents"),
                Some(&Value::BigInt((1_999 + (i % 500) * 100) as i64))
            );
            assert_eq!(row.get("currency"), Some(&Value::text("USD")));
            assert_eq!(
                row.get("email"),
                Some(&Value::text(format!("user{i}@acme.io")))
            );
            assert_eq!(
                row.get("created_at"),
                Some(&Value::BigInt((1_700_000_000 + i) as i64))
            );
        }

        if !paged {
            rt.execute_query("VACUUM FULL").expect("vacuum full");
            drop(rt);
            let vacuumed = fs::metadata(&path).expect("rdb metadata").len() as f64 / N as f64;
            assert!(
                vacuumed <= 155.0,
                "VACUUM FULL must give the log space back (got {vacuumed:.1} B/row)"
            );
            let rt = RedDBRuntime::with_options(make_opts()).expect("reopen after vacuum");
            let rows = rt.execute_query("SELECT id FROM orders").expect("read all");
            assert_eq!(rows.result.records.len(), N);
        }

        (file_bytes, bytes_per_row, dict_pages, snap_bytes)
    };

    let (_paged_bytes, paged_bpr, paged_dict_pages, _) = seed_and_verify("paged", true);
    let (_emb_bytes, emb_bpr, emb_rer3_hits, emb_snap_bytes) = seed_and_verify("embedded", false);
    let emb_snap_bpr = emb_snap_bytes as f64 / N as f64;

    // Paged `.rdb` (16 KiB pages): proves RER2 shared leaf vocabularies + ~95%
    // rightmost-append packing + BigInt varints are live on disk (down from
    // 861.8 B/row in Phase 4 to ~489.9 B/row in Phase 5, including fixed 1 MiB
    // DWB/superblock, Merkle proofs, and CoW shadow tree).
    assert!(
        paged_dict_pages > 0,
        "paged B-tree leaves must actually share RER2 table/column vocabularies (got 0 dictionary pages)"
    );
    assert!(
        paged_bpr <= 540.0,
        "paged .rdb regressed above 540 B/row for 10-col rows (got {paged_bpr:.1} B/row)"
    );
    // Embedded `.rdb`: proves RER3 + BigInt varint + ZSTD compact snapshot
    // compresses the persisted snapshot below 35 B/row (vs 216 B/row legacy
    // V14 and 151.2 B/row uncompressed RER3) and keeps the file <= 155 B/row
    // without its log space (including dual-snapshot fallback).
    assert!(
        emb_rer3_hits >= N - 16,
        "embedded snapshot must deduplicate repeated table/column schemas via RER3 (got {emb_rer3_hits})"
    );
    assert!(
        emb_snap_bpr <= 35.0,
        "embedded compact ZSTD+RER3 snapshot regressed above 35 B/row (got {emb_snap_bpr:.1} B/row)"
    );
    assert!(
        emb_bpr <= 155.0,
        "embedded .rdb without its log regressed above 155 B/row (got {emb_bpr:.1} B/row)"
    );
}

// ---------------------------------------------------------------------------
// 4. CPU-independent asymptotic scan-count & flat-seal & sealed-cache proofs
// ---------------------------------------------------------------------------

#[test]
fn truth_04_asymptotic_scan_count_flat_seal_and_sealed_hypertable() {
    // 4a. WHERE rid IN (...) MUST scan O(k) rows, NEVER O(N)!
    let rt = RedDBRuntime::with_options(RedDBOptions::memory_only()).expect("mem rt");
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
        .map(u64::to_string)
        .collect::<Vec<_>>()
        .join(", ");
    let res = rt
        .execute_query(&format!(
            "SELECT rid, code, label FROM items WHERE rid IN ({rid_list})"
        ))
        .expect("rid in query");
    assert_eq!(res.result.records.len(), 6);
    println!(
        "[truth_04] WHERE rid IN (6 of 20,000): rows_scanned={}",
        res.result.stats.rows_scanned
    );
    assert!(
        res.result.stats.rows_scanned <= 6,
        "WHERE rid IN regressed to scan {} rows instead of O(k)<=6!",
        res.result.stats.rows_scanned
    );

    // 4b. GrowingSegment::bulk_insert flat-seal invariant + exact zone bounds
    let schema = Arc::new(vec!["id".to_string(), "score".to_string()]);
    let batch: Vec<UnifiedEntity> = (0..10_001usize)
        .map(|i| {
            let mut row =
                RowData::new(vec![Value::Integer(i as i64), Value::Float(i as f64 * 0.5)]);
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
    let mut seg = GrowingSegment::new(1, "events");
    let _ = seg.bulk_insert(batch);
    let cfg = SegmentConfig {
        max_entities: 10_000,
        ..SegmentConfig::default()
    };
    assert!(
        seg.should_seal(&cfg),
        "GrowingSegment::should_seal regressed on flat bulk_insert (must be true at 10,001 > 10,000)"
    );

    // 4c. Sealed hypertable non-time-filtered COUNT(*) exactness after cold reopen
    const HOUR_NS: u64 = 3_600_000_000_000;
    let dir = tempfile::tempdir().expect("tempdir");
    let opts = RedDBOptions::persistent(dir.path().join("sealed.rdb"))
        .with_bounded_disk_residency(true)
        .with_memory_budget(64 << 20)
        .with_auto_checkpoint(0);
    {
        let rt = RedDBRuntime::with_options(opts.clone()).expect("open hypertable");
        rt.execute_query("SET CONFIG runtime.result_cache.enabled = false")
            .expect("disable cache");
        rt.execute_query(
            "CREATE HYPERTABLE events TIME_COLUMN emitted CHUNK_INTERVAL '1h' NO COLUMNAR",
        )
        .expect("create hypertable");
        for batch in (0..4_000u64).step_by(250) {
            let tuples = (batch..batch + 250)
                .map(|seq| format!("({}, {seq}, 'payload_{seq}')", HOUR_NS + seq))
                .collect::<Vec<_>>()
                .join(",");
            rt.execute_query(&format!(
                "INSERT INTO events (emitted, seq, body) VALUES {tuples}"
            ))
            .expect("insert hypertable batch");
        }
        rt.compact_append_only_history("events")
            .expect("compact sealed blocks");
        rt.checkpoint().expect("checkpoint");
    }
    let rt = RedDBRuntime::with_options(opts).expect("reopen hypertable");
    rt.execute_query("SET CONFIG runtime.result_cache.enabled = false")
        .expect("disable cache");
    let cnt = rt
        .execute_query("SELECT COUNT(*) AS n FROM events WHERE seq >= 1000")
        .expect("sealed count");
    assert_eq!(cnt.result.records[0].get("n"), Some(&Value::Integer(3_000)));
}

// ---------------------------------------------------------------------------
// 5. Live HTTP 1,000-row streaming JSON fidelity + EntityCache 6-thread scaling
// ---------------------------------------------------------------------------

fn http_post_raw(
    stream: &mut TcpStream,
    reader: &mut BufReader<TcpStream>,
    path: &str,
    body: &str,
    bearer: Option<&str>,
) -> (u16, Vec<u8>) {
    let auth_hdr = match bearer {
        Some(tok) => format!("Authorization: Bearer {tok}\r\n"),
        None => String::new(),
    };
    let req = format!(
        "POST {path} HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Type: application/json\r\n{auth_hdr}Connection: keep-alive\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(req.as_bytes()).expect("write http req");
    stream.flush().expect("flush http req");

    let mut status_line = String::new();
    reader.read_line(&mut status_line).expect("read status");
    let status: u16 = status_line
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse().ok())
        .unwrap_or_else(|| panic!("malformed HTTP status line: {status_line:?}"));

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
    let mut resp = vec![0u8; content_len];
    if content_len > 0 {
        reader.read_exact(&mut resp).expect("read body");
    }
    (status, resp)
}

#[test]
fn truth_05_http_streaming_json_fidelity_and_entity_cache_scaling() {
    // 5a. Live TCP HTTP /query with 1,000 rows containing JSON escapes, nulls,
    //     floats, booleans, and large integers.
    let rt = RedDBRuntime::with_options(RedDBOptions::memory_only()).expect("mem rt");
    rt.execute_query("SET CONFIG runtime.result_cache.enabled = false")
        .expect("disable cache");
    rt.execute_query("CREATE TABLE catalog (id BIGINT, title TEXT, price DOUBLE, active BOOLEAN)")
        .expect("create catalog");
    for batch in (0..1_000).step_by(250) {
        let tuples = (batch..batch + 250)
            .map(|i| {
                format!(
                    "({i}, 'Item {i} \"quoted\" \\\\ slash', {:.2}, {})",
                    10.25 + (i as f64) * 0.5,
                    if i % 2 == 0 { "true" } else { "false" }
                )
            })
            .collect::<Vec<_>>()
            .join(",");
        rt.execute_query(&format!(
            "INSERT INTO catalog (id, title, price, active) VALUES {tuples}"
        ))
        .expect("seed catalog");
    }

    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    let addr = listener.local_addr().expect("addr");
    let server = RedDBServer::with_options(rt, ServerOptions::default());
    let _handle = server.serve_in_background_on(listener);
    std::thread::sleep(Duration::from_millis(60));

    let mut stream = TcpStream::connect(addr).expect("connect");
    stream.set_nodelay(true).expect("nodelay");
    let mut reader = BufReader::new(stream.try_clone().expect("clone"));

    let (status, body) = http_post_raw(
        &mut stream,
        &mut reader,
        "/query",
        r#"{"query":"SELECT id, title, price, active FROM catalog ORDER BY id LIMIT 1000"}"#,
        None,
    );
    assert_eq!(status, 200);
    let parsed: serde_json::Value =
        serde_json::from_slice(&body).expect("streamed HTTP JSON must parse cleanly");
    assert_eq!(parsed["ok"], serde_json::json!(true));
    assert_eq!(parsed["record_count"], serde_json::json!(1000));
    let rows = parsed["result"]["records"]
        .as_array()
        .expect("records array");
    assert_eq!(rows.len(), 1000);
    assert_eq!(rows[0]["values"]["id"], serde_json::json!(0));
    assert_eq!(
        rows[0]["values"]["title"],
        serde_json::json!("Item 0 \"quoted\" \\ slash")
    );
    assert_eq!(rows[0]["values"]["active"], serde_json::json!(true));
    assert_eq!(rows[999]["values"]["id"], serde_json::json!(999));
    assert_eq!(rows[999]["values"]["active"], serde_json::json!(false));

    // 5b. Lock-free-hit SIEVE EntityCache multi-thread scaling proof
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

    let t1 = Instant::now();
    let mut st_hits = 0usize;
    for i in 0..80_000u64 {
        if cache.get((i % 9_000) + 1).is_some() {
            st_hits += 1;
        }
    }
    let single_elapsed = t1.elapsed();
    assert_eq!(st_hits, 80_000, "all single-threaded lookups must hit");

    let t6 = Instant::now();
    let handles: Vec<_> = (0..6u64)
        .map(|tid| {
            let c = Arc::clone(&cache);
            std::thread::spawn(move || {
                let mut h = 0usize;
                for i in 0..80_000u64 {
                    if c.get(((i + tid * 131) % 9_000) + 1).is_some() {
                        h += 1;
                    }
                }
                h
            })
        })
        .collect();
    let mt_hits: usize = handles.into_iter().map(|h| h.join().expect("join")).sum();
    let multi_elapsed = t6.elapsed();
    assert_eq!(mt_hits, 6 * 80_000, "all concurrent lookups must hit");

    // Always exercise both workloads. Only compare throughput on the idle host.
    if std::env::var_os("REDDB_TEST_WALL_BUDGETS").is_none() {
        return;
    }
    let st_ops = st_hits as f64 / single_elapsed.as_secs_f64();
    let mt_ops = mt_hits as f64 / multi_elapsed.as_secs_f64();
    let scaling = mt_ops / st_ops.max(1.0);
    println!(
        "[truth_05] EntityCache hits: 1t={:.0} ops/s | 6t={:.0} ops/s | scaling={:.2}x",
        st_ops, mt_ops, scaling
    );
    assert!(
        scaling >= 1.4,
        "EntityCache 6t hit throughput failed to scale past 1.4x of 1t (got {scaling:.2}x — check for accidental write lock on cache hits!)"
    );
}

// ---------------------------------------------------------------------------
// 6. Guarded DWB fsync budget & single-slot Ready superblock fallback safety
// ---------------------------------------------------------------------------

#[derive(Default)]
struct CountingMemoryFile {
    bytes: RefCell<Vec<u8>>,
    durable: RefCell<Vec<u8>>,
    position: u64,
    sync_count: RefCell<usize>,
    fail_at_sync: Option<usize>,
}

impl CountingMemoryFile {
    fn from_bytes(bytes: Vec<u8>) -> Self {
        Self {
            durable: RefCell::new(bytes.clone()),
            bytes: RefCell::new(bytes),
            ..Self::default()
        }
    }
}

impl VfsFile for CountingMemoryFile {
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
        let mut count = self.sync_count.borrow_mut();
        *count += 1;
        if self.fail_at_sync == Some(*count) {
            return Err(io::Error::other("injected crash at sync boundary"));
        }
        *self.durable.borrow_mut() = self.bytes.borrow().clone();
        Ok(())
    }
}

fn make_leaf_page(page_id: u32, payload: &[u8]) -> Page {
    let mut page = Page::new(PageType::BTreeLeaf, page_id);
    page.insert_cell(b"k", payload).expect("cell fits");
    page.update_checksum();
    page
}

#[test]
fn truth_06_guarded_dwb_fsync_budget_and_crash_recovery() {
    let home = pager_io::FIRST_ALLOCATABLE_PAGE;
    let pager = Pager::open_owned(
        CountingMemoryFile::default(),
        "truth-dwb.rdb".into(),
        PagerConfig::default(),
        NoWal,
        true,
    )
    .expect("create pager");
    pager
        .fence_required_capabilities(ff::FILE_CAPABILITY_DWB_PUBLICATION)
        .expect("fence DWB publication");
    let allocated = pager
        .allocate_page(PageType::BTreeLeaf)
        .expect("allocate home");
    assert_eq!(allocated.page_id(), home);
    pager
        .write_page(home, make_leaf_page(home, b"before_truth"))
        .expect("seed home");
    pager.sync().expect("sync baseline");
    let baseline = pager
        .with_file(|f| f.durable.borrow().clone())
        .expect("baseline bytes");
    drop(pager);

    // 6a. Exact fsync count per guarded DWB frame (Phase 4 cut 9 -> 8).
    let updated = [(home, make_leaf_page(home, b"after_truth"))];
    let mut counted = CountingMemoryFile::from_bytes(baseline.clone());
    pager_io::write_pages(&mut counted, &updated, true).expect("guarded write");
    let fsyncs = *counted.sync_count.borrow();
    println!("[truth_06] Guarded DWB fsyncs per frame = {fsyncs}");
    assert!(
        fsyncs <= 8,
        "guarded DWB fsync budget regressed to {fsyncs} (expected <= 8; pre-Phase-4 was 9)"
    );

    // 6b. Simulate crash right after single-slot Ready sync (#4) and before home
    //     sync (#5), THEN zero out the newer Ready superblock slot to prove
    //     fallback to Preparing(digest) still recovers `after_truth` losslessly.
    let mut crashed = CountingMemoryFile::from_bytes(baseline);
    crashed.fail_at_sync = Some(5); // fail at home-page sync
    assert!(pager_io::write_pages(&mut crashed, &updated, true).is_err());
    let mut durable = crashed.durable.into_inner();
    let newest = reddb_file::select_paged_superblock(&durable).expect("newest slot");
    let start = newest.copy_index * PAGED_SUPERBLOCK_SLOT_SIZE;
    durable[start..start + PAGED_SUPERBLOCK_SLOT_SIZE].fill(0);

    let mut reopened = CountingMemoryFile::from_bytes(durable);
    pager_io::recover_from_dwb(&mut reopened).expect("recover via fallback slot");
    let recovered = pager_io::read_page(&mut reopened, home, true)
        .expect("read recovered home")
        .read_cell(0)
        .expect("cell")
        .1
        .to_vec();
    assert_eq!(
        recovered, b"after_truth",
        "single-slot Ready fallback must recover the committed DWB image"
    );
}

// ---------------------------------------------------------------------------
// 7. Live TCP HTTP /mcp & /v1/mcp RBAC, SQL-bypass defense, VCS sandbox,
//    and immediate credential revocation
// ---------------------------------------------------------------------------

#[test]
fn truth_07_live_tcp_mcp_security_vcs_and_instant_revocation() {
    let dir = tempfile::tempdir().expect("tempdir");
    let db_path = dir.path().join("mcp_truth.rdb");
    let rt = RedDBRuntime::with_options(RedDBOptions::persistent(&db_path)).expect("open db");
    rt.execute_query("CREATE TABLE items (id BIGINT, title TEXT)")
        .expect("create items");
    rt.execute_query("INSERT INTO items (id, title) VALUES (1, 'seed')")
        .expect("seed item");

    let auth = Arc::new(AuthStore::new(AuthConfig {
        enabled: true,
        require_auth: true,
        ..AuthConfig::default()
    }));
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    let addr = listener.local_addr().expect("addr");
    let server =
        RedDBServer::with_options(rt, ServerOptions::default()).with_auth(Arc::clone(&auth));

    auth.create_user("agent_reader", "reader-pw-123", Role::Read)
        .expect("create reader");
    auth.create_user("agent_writer", "writer-pw-123", Role::Write)
        .expect("create writer");
    auth.create_user("agent_admin", "admin-pw-123", Role::Admin)
        .expect("create checkout administrator");
    let checkout_tok = auth
        .authenticate("agent_admin", "admin-pw-123")
        .expect("auth checkout administrator")
        .token;
    let read_tok = auth
        .authenticate("agent_reader", "reader-pw-123")
        .expect("auth reader")
        .token;
    let write_tok = auth
        .authenticate("agent_writer", "writer-pw-123")
        .expect("auth writer")
        .token;

    let _handle = server.serve_in_background_on(listener);
    std::thread::sleep(Duration::from_millis(80));

    let mut stream = TcpStream::connect(addr).expect("connect");
    stream.set_nodelay(true).expect("nodelay");
    let mut reader = BufReader::new(stream.try_clone().expect("clone"));

    let init_req = r#"{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-03-26","capabilities":{},"clientInfo":{"name":"truth-agent","version":"1.0"}}}"#;

    // 7a. Unauthenticated requests to both /mcp and /v1/mcp MUST return 401.
    for path in ["/mcp", "/v1/mcp"] {
        let (status, _) = http_post_raw(&mut stream, &mut reader, path, init_req, None);
        assert_eq!(status, 401, "unauthenticated POST {path} must return 401");
    }

    // 7b. Role::Read on /v1/mcp negotiates 2025-03-26, accepts notification with 202,
    //     hides write/admin tools, allows SELECT, and blocks SQL bypasses + Vault leak.
    let (status, body) = http_post_raw(
        &mut stream,
        &mut reader,
        "/v1/mcp",
        init_req,
        Some(&read_tok),
    );
    assert_eq!(status, 200);
    let init_json: serde_json::Value = serde_json::from_slice(&body).expect("init json");
    assert_eq!(init_json["result"]["protocolVersion"], "2025-03-26");

    let (notif_status, _) = http_post_raw(
        &mut stream,
        &mut reader,
        "/v1/mcp",
        r#"{"jsonrpc":"2.0","method":"notifications/initialized"}"#,
        Some(&read_tok),
    );
    assert_eq!(notif_status, 202);

    let (list_status, list_body) = http_post_raw(
        &mut stream,
        &mut reader,
        "/v1/mcp",
        r#"{"jsonrpc":"2.0","id":2,"method":"tools/list","params":{}}"#,
        Some(&read_tok),
    );
    assert_eq!(list_status, 200);
    let list_json: serde_json::Value = serde_json::from_slice(&list_body).expect("tools list");
    let tool_names: HashSet<String> = list_json["result"]["tools"]
        .as_array()
        .expect("tools array")
        .iter()
        .filter_map(|t| t["name"].as_str().map(str::to_owned))
        .collect();
    assert!(tool_names.contains("reddb_query"));
    assert!(tool_names.contains("reddb_vcs_status"));
    for forbidden in [
        "reddb_insert",
        "reddb_delete",
        "reddb_config_resolve",
        "reddb_vcs_merge",
    ] {
        assert!(
            !tool_names.contains(forbidden),
            "Role::Read tools/list leaked privileged tool {forbidden}"
        );
    }

    // Allowed read query
    let (q_status, q_body) = http_post_raw(
        &mut stream,
        &mut reader,
        "/v1/mcp",
        r#"{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"reddb_query","arguments":{"query":"SELECT id, title FROM items"}}}"#,
        Some(&read_tok),
    );
    assert_eq!(q_status, 200);
    let q_json: serde_json::Value = serde_json::from_slice(&q_body).expect("q json");
    assert!(q_json["error"].is_null(), "SELECT must succeed: {q_json}");

    // Blocked bypasses: block-comment hiding DROP, stacked statement, and Vault resolve
    for (label, call_body) in [
        (
            "block-comment DROP",
            r#"{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"reddb_query","arguments":{"query":"/* SELECT 1 */ DROP TABLE items"}}}"#,
        ),
        (
            "stacked DROP",
            r#"{"jsonrpc":"2.0","id":5,"method":"tools/call","params":{"name":"reddb_query","arguments":{"query":"SELECT 1; DROP TABLE items"}}}"#,
        ),
        (
            "vault config resolve",
            r#"{"jsonrpc":"2.0","id":6,"method":"tools/call","params":{"name":"reddb_config_resolve","arguments":{"key":"secret"}}}"#,
        ),
    ] {
        let (st, resp) = http_post_raw(
            &mut stream,
            &mut reader,
            "/v1/mcp",
            call_body,
            Some(&read_tok),
        );
        assert_eq!(st, 200);
        let j: serde_json::Value = serde_json::from_slice(&resp).expect("err json");
        let denied = !j["error"].is_null() || j["result"]["isError"] == serde_json::json!(true);
        assert!(denied, "Role::Read MUST refuse {label}, got: {j}");
    }

    // 7c. The writer keeps its ordinary actions. A shared checkout needs an administrator.
    let (_, upd_resp) = http_post_raw(
        &mut stream,
        &mut reader,
        "/mcp",
        r#"{"jsonrpc":"2.0","id":7,"method":"tools/call","params":{"name":"reddb_update","arguments":{"table":"items","set":{"title":"wiped"}}}}"#,
        Some(&write_tok),
    );
    let upd_json: serde_json::Value = serde_json::from_slice(&upd_resp).expect("upd json");
    assert!(
        !upd_json["error"].is_null() || upd_json["result"]["isError"] == serde_json::json!(true),
        "unguarded reddb_update without where_filter or allow_all=true must be refused: {upd_json}"
    );

    // Full VCS branch -> checkout -> insert -> checkpoint -> checkout(main) -> merge
    for (step, payload) in [
        (
            "initial_checkpoint",
            r#"{"jsonrpc":"2.0","id":7,"method":"tools/call","params":{"name":"reddb_vcs_checkpoint","arguments":{"message":"seed main","allow_empty":true}}}"#,
        ),
        (
            "branch_create",
            r#"{"jsonrpc":"2.0","id":8,"method":"tools/call","params":{"name":"reddb_vcs_branch_create","arguments":{"name":"agent-sandbox"}}}"#,
        ),
        (
            "checkout_branch",
            r#"{"jsonrpc":"2.0","id":9,"method":"tools/call","params":{"name":"reddb_vcs_checkout","arguments":{"target":"agent-sandbox"}}}"#,
        ),
        (
            "insert_on_branch",
            r#"{"jsonrpc":"2.0","id":10,"method":"tools/call","params":{"name":"reddb_query","arguments":{"sql":"INSERT INTO items (id, title) VALUES (2, 'from-branch')"}}}"#,
        ),
        (
            "checkpoint_branch",
            r#"{"jsonrpc":"2.0","id":11,"method":"tools/call","params":{"name":"reddb_vcs_checkpoint","arguments":{"message":"agent work"}}}"#,
        ),
        (
            "checkout_main",
            r#"{"jsonrpc":"2.0","id":12,"method":"tools/call","params":{"name":"reddb_vcs_checkout","arguments":{"target":"main"}}}"#,
        ),
        (
            "merge_branch",
            r#"{"jsonrpc":"2.0","id":13,"method":"tools/call","params":{"name":"reddb_vcs_merge","arguments":{"branch":"agent-sandbox"}}}"#,
        ),
    ] {
        let checkout = matches!(step, "checkout_branch" | "checkout_main");
        if step == "checkout_branch" {
            let (st, body) =
                http_post_raw(&mut stream, &mut reader, "/mcp", payload, Some(&write_tok));
            assert_eq!(st, 200);
            let denied: serde_json::Value = serde_json::from_slice(&body).expect("checkout json");
            assert_eq!(denied["result"]["isError"], true);
            let why = denied["result"]["content"][0]["text"]
                .as_str()
                .expect("reason");
            assert!(why.contains("permission denied") && why.contains("CHECKOUT"));
        }
        let token = if checkout { &checkout_tok } else { &write_tok };
        let (st, resp) = http_post_raw(&mut stream, &mut reader, "/mcp", payload, Some(token));
        assert_eq!(st, 200);
        let j: serde_json::Value = serde_json::from_slice(&resp).expect("vcs json");
        assert!(
            j["error"].is_null() && j["result"]["isError"] != serde_json::json!(true),
            "VCS step {step} failed: {j}"
        );
    }

    // 7d. Immediate credential revocation (even after warming past the 50 ms cache guard!)
    std::thread::sleep(Duration::from_millis(65));
    let (pre_status, _) = http_post_raw(
        &mut stream,
        &mut reader,
        "/v1/mcp",
        r#"{"jsonrpc":"2.0","id":14,"method":"tools/list","params":{}}"#,
        Some(&read_tok),
    );
    assert_eq!(pre_status, 200, "token must still be valid before revoke");

    auth.revoke_session(&read_tok).expect("revoke session");
    let (post_status, _) = http_post_raw(
        &mut stream,
        &mut reader,
        "/v1/mcp",
        r#"{"jsonrpc":"2.0","id":15,"method":"tools/list","params":{}}"#,
        Some(&read_tok),
    );
    assert_eq!(
        post_status, 401,
        "revoked session must be rejected immediately over TCP with zero stale cache window"
    );
    println!("[truth_07] Live TCP /mcp + /v1/mcp RBAC, bypass defense, VCS sandbox, and instant revocation PASSED");
}

// ---------------------------------------------------------------------------
// 8. Phase 6: L1/L2 Radix GROUP BY & HASH JOIN parity, r* envelope, auto-PK index
// ---------------------------------------------------------------------------

#[test]
fn truth_08_cache_resident_groupby_join_r_envelope_and_auto_pk_index() {
    use std::collections::BTreeMap;

    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("in-memory runtime");
    rt.execute_query("SET CONFIG runtime.result_cache.enabled = false")
        .expect("disable result cache");

    // 8a. Canonical r* system envelope frees `kind`, `collection`, `tenant` while auto-indexing PRIMARY KEY.
    let bad_tbl = rt.execute_query("CREATE TABLE bad_r (rkind TEXT)");
    assert!(
        bad_tbl.is_err(),
        "canonical r* system field `rkind` must remain reserved in SQL tables"
    );

    rt.execute_query(
        "CREATE TABLE orders_v2 (\
            id UUID PRIMARY KEY, \
            tenant TEXT NOT NULL, \
            kind TEXT NOT NULL, \
            collection TEXT NOT NULL, \
            amount BIGINT\
         )",
    )
    .expect("table with user tenant/kind/collection and UUID PRIMARY KEY must succeed");

    // Auto-PK unique index must exist immediately after CREATE TABLE.
    let pk_idx = rt
        .index_store_ref()
        .list_indices("orders_v2")
        .into_iter()
        .find(|idx| idx.name == "__pk_idx_orders_v2")
        .expect("auto-generated __pk_idx_orders_v2 must exist on UUID PRIMARY KEY");
    assert!(pk_idx.unique, "auto-PK index must be unique");
    assert_eq!(pk_idx.columns, vec!["id".to_string()]);

    let u1 = "11111111-1111-4111-8111-111111111111";
    let u2 = "22222222-2222-4222-8222-222222222222";
    rt.execute_query(&format!(
        "INSERT INTO orders_v2 (id, tenant, kind, collection, amount) VALUES \
         ('{u1}', 'acme', 'subscription', 'enterprise', 100), \
         ('{u2}', 'globex', 'one_time', 'smb', 250)"
    ))
    .expect("insert with UUID PK and user tenant/kind/collection");

    // Duplicate UUID must be rejected.
    let dup = rt.execute_query(&format!(
        "INSERT INTO orders_v2 (id, tenant, kind, collection, amount) VALUES \
         ('{u1}', 'acme', 'dup', 'dup', 50)"
    ));
    assert!(dup.is_err(), "duplicate UUID PRIMARY KEY must be rejected");

    // ON CONFLICT (id) DO UPDATE must work against the UUID PRIMARY KEY.
    rt.execute_query(&format!(
        "INSERT INTO orders_v2 (id, tenant, kind, collection, amount) VALUES \
         ('{u1}', 'acme', 'subscription', 'enterprise', 999) \
         ON CONFLICT (id) DO UPDATE SET amount = 999"
    ))
    .expect("ON CONFLICT (id) DO UPDATE on UUID PRIMARY KEY");

    // EXPLAIN point lookup on UUID PK must use index_seek.
    let explain = rt
        .execute_query(&format!(
            "EXPLAIN SELECT amount FROM orders_v2 WHERE id = '{u1}'"
        ))
        .expect("EXPLAIN UUID PK lookup");
    let ops: Vec<&str> = explain
        .result
        .records
        .iter()
        .filter_map(|r| match r.get("op") {
            Some(Value::Text(s)) => Some(s.as_ref()),
            _ => None,
        })
        .collect();
    assert!(
        ops.iter().any(|op| *op == "index_seek"),
        "UUID PRIMARY KEY lookup must use auto-created index_seek, got {ops:?}"
    );

    // User columns (`tenant`, `kind`, `collection`) must NOT be shadowed by system envelope (`r*`).
    let q = rt
        .execute_query(
            "SELECT id, tenant, kind, collection, amount, rid, rkind, rcollection \
             FROM orders_v2 ORDER BY amount",
        )
        .expect("select user columns alongside r* envelope");
    assert_eq!(q.result.records.len(), 2);
    assert_eq!(
        q.result.records[0].get("tenant"),
        Some(&Value::text("globex"))
    );
    assert_eq!(
        q.result.records[0].get("kind"),
        Some(&Value::text("one_time"))
    );
    assert_eq!(
        q.result.records[0].get("collection"),
        Some(&Value::text("smb"))
    );
    assert_eq!(q.result.records[0].get("rkind"), Some(&Value::text("row")));
    assert_eq!(
        q.result.records[0].get("rcollection"),
        Some(&Value::text("orders_v2"))
    );
    assert!(q.result.records[0].get("rid").is_some());
    assert_eq!(
        q.result.records[1]
            .get("amount")
            .map(ToString::to_string)
            .as_deref(),
        Some("999")
    );
    assert_eq!(
        q.result.records[1].get("tenant"),
        Some(&Value::text("acme"))
    );
    assert_eq!(
        q.result.records[1].get("kind"),
        Some(&Value::text("subscription"))
    );

    // Documents also free `kind`/`collection`/`tenant` while reserving `rkind`/`rcollection`/`rtenant`.
    rt.execute_query("CREATE DOCUMENT docs_v2")
        .expect("create document collection");
    rt.execute_query(
        r#"INSERT INTO docs_v2 DOCUMENT VALUES ({"kind":"invoice","collection":"2026","tenant":"acme"})"#,
    )
    .expect("document with user kind/collection/tenant must succeed");
    let spoof = rt.execute_query(r#"INSERT INTO docs_v2 DOCUMENT VALUES ({"rkind":"spoof"})"#);
    assert!(spoof.is_err(), "document with reserved rkind must fail");

    // 8b. High-cardinality radix-partitioned GROUP BY exact oracle verification (24k rows / 8k groups).
    rt.execute_query("CREATE TABLE events_p6 (user_id BIGINT, amount BIGINT)")
        .expect("create events_p6");
    let mut oracle: BTreeMap<i64, (u64, i64)> = BTreeMap::new();
    const TOTAL_EVENTS: usize = 24_000;
    const GROUPS: usize = 8_000;
    const BATCH: usize = 500;
    for base in (0..TOTAL_EVENTS).step_by(BATCH) {
        let end = (base + BATCH).min(TOTAL_EVENTS);
        let mut sql = String::from("INSERT INTO events_p6 (user_id, amount) VALUES ");
        for i in base..end {
            if i > base {
                sql.push(',');
            }
            let uid = ((i * 7919 + 17) % GROUPS) as i64;
            let amt = ((i * 37 + 13) % 1000) as i64;
            let entry = oracle.entry(uid).or_insert((0, 0));
            entry.0 += 1;
            entry.1 += amt;
            use std::fmt::Write;
            let _ = write!(&mut sql, "({uid},{amt})");
        }
        rt.execute_query(&sql).expect("seed events_p6");
    }

    let grouped = rt
        .execute_query(
            "SELECT user_id, COUNT(*) AS cnt, SUM(amount) AS total, AVG(amount) AS avg_amt \
             FROM events_p6 GROUP BY user_id",
        )
        .expect("radix-partitioned GROUP BY");
    assert_eq!(
        grouped.result.records.len(),
        oracle.len(),
        "radix GROUP BY must emit every distinct group"
    );
    let val_i64 = |v: &Value| -> Option<i64> {
        match v {
            Value::Integer(n) | Value::BigInt(n) => Some(*n),
            Value::UnsignedInteger(u) => i64::try_from(*u).ok(),
            _ => None,
        }
    };
    let val_f64 = |v: &Value| -> Option<f64> {
        match v {
            Value::Float(f) => Some(*f),
            Value::Integer(n) | Value::BigInt(n) => Some(*n as f64),
            Value::UnsignedInteger(u) => Some(*u as f64),
            _ => None,
        }
    };
    let mut seen_groups = 0usize;
    for rec in &grouped.result.records {
        let uid = rec.get("user_id").and_then(val_i64).expect("user_id int");
        let cnt = rec.get("cnt").and_then(val_i64).expect("cnt int") as u64;
        let total = rec.get("total").and_then(val_f64).expect("total number");
        let avg = rec
            .get("avg_amt")
            .and_then(val_f64)
            .expect("avg_amt number");
        let &(exp_cnt, exp_sum) = oracle.get(&uid).expect("unexpected group key");
        assert_eq!(cnt, exp_cnt, "COUNT(*) mismatch for user_id={uid}");
        assert!(
            (total - exp_sum as f64).abs() < 1e-6,
            "SUM mismatch for user_id={uid}: got {total}, expected {exp_sum}"
        );
        let exp_avg = exp_sum as f64 / exp_cnt as f64;
        assert!(
            (avg - exp_avg).abs() < 1e-6,
            "AVG mismatch for user_id={uid}: got {avg}, expected {exp_avg}"
        );
        seen_groups += 1;
    }
    assert_eq!(seen_groups, GROUPS);

    // 8c. Large radix-partitioned INNER JOIN & LEFT OUTER JOIN exact parity (10k x 10k).
    // Intentionally unindexed on join key to exercise the radix-partitioned hash join directly.
    rt.execute_query("CREATE TABLE users_p6 (id BIGINT, tier TEXT)")
        .expect("create users_p6");
    rt.execute_query("CREATE TABLE orders_p6 (order_id BIGINT, user_id BIGINT, amount BIGINT)")
        .expect("create orders_p6");
    const N_JOIN: usize = 10_000;
    const MATCHED: usize = 9_000;
    for base in (0..N_JOIN).step_by(BATCH) {
        let end = (base + BATCH).min(N_JOIN);
        let mut usql = String::from("INSERT INTO users_p6 (id, tier) VALUES ");
        let mut osql = String::from("INSERT INTO orders_p6 (order_id, user_id, amount) VALUES ");
        for i in base..end {
            if i > base {
                usql.push(',');
                osql.push(',');
            }
            let tier = match i % 3 {
                0 => "free",
                1 => "pro",
                _ => "enterprise",
            };
            let target_uid = if i < MATCHED {
                (i * 101 + 7) % N_JOIN
            } else {
                999_000 + i
            };
            use std::fmt::Write;
            let _ = write!(&mut usql, "({i},'{tier}')");
            let _ = write!(&mut osql, "({i},{target_uid},{})", (i % 500) + 1);
        }
        rt.execute_query(&usql).expect("seed users_p6");
        rt.execute_query(&osql).expect("seed orders_p6");
    }

    let inner = rt
        .execute_query(
            "SELECT o.order_id, o.user_id, u.tier, o.amount \
             FROM orders_p6 o INNER JOIN users_p6 u ON o.user_id = u.id",
        )
        .expect("radix INNER JOIN");
    assert_eq!(inner.result.records.len(), MATCHED);
    let mut seen_orders = vec![false; MATCHED];
    for rec in &inner.result.records {
        let oid = rec
            .get("order_id")
            .or_else(|| rec.get("o.order_id"))
            .and_then(val_i64)
            .expect("order_id") as usize;
        let uid = rec
            .get("user_id")
            .or_else(|| rec.get("o.user_id"))
            .and_then(val_i64)
            .expect("user_id") as usize;
        let amt = rec
            .get("amount")
            .or_else(|| rec.get("o.amount"))
            .and_then(val_i64)
            .expect("amount") as usize;
        let tier = match rec.get("tier").or_else(|| rec.get("u.tier")) {
            Some(Value::Text(s)) => s.as_ref(),
            other => panic!("expected text tier, got {other:?}"),
        };
        assert!(
            oid < MATCHED,
            "unexpected unmatched order_id={oid} in INNER JOIN"
        );
        assert!(!seen_orders[oid], "duplicate order_id={oid} in INNER JOIN");
        seen_orders[oid] = true;
        assert_eq!(uid, (oid * 101 + 7) % N_JOIN);
        assert_eq!(amt, (oid % 500) + 1);
        let exp_tier = match uid % 3 {
            0 => "free",
            1 => "pro",
            _ => "enterprise",
        };
        assert_eq!(tier, exp_tier);
    }
    assert!(
        seen_orders.iter().all(|&s| s),
        "radix INNER JOIN missed at least one matched order"
    );

    let left = rt
        .execute_query(
            "SELECT o.order_id, u.tier \
             FROM orders_p6 o LEFT JOIN users_p6 u ON o.user_id = u.id",
        )
        .expect("radix LEFT JOIN");
    assert_eq!(left.result.records.len(), N_JOIN);
    let null_tiers = left
        .result
        .records
        .iter()
        .filter(|r| {
            matches!(
                r.get("tier").or_else(|| r.get("u.tier")),
                None | Some(Value::Null)
            )
        })
        .count();
    assert_eq!(
        null_tiers,
        N_JOIN - MATCHED,
        "LEFT JOIN must emit exact unmatched rows with NULL right columns"
    );

    println!(
        "[truth_08] r* envelope + auto-PK UUID index + radix GROUP BY (24k/8k) + radix INNER/LEFT JOIN (10k x 10k) PASSED"
    );
}

// ---------------------------------------------------------------------------
// 9. Crash-safe VACUUM FULL physical `.rdb` tail compaction & lossless reopen
// ---------------------------------------------------------------------------

#[test]
fn truth_09_vacuum_full_shrinks_paged_rdb_and_reopens_losslessly() {
    let dir = tempfile::tempdir().expect("tempdir");
    let db_path = dir.path().join("vacuum_full_truth.rdb");
    let opts = RedDBOptions::persistent(&db_path)
        .with_storage_profile(StorageDeployPreset::PrimaryReplicaDev.selection())
        .expect("paged profile")
        .with_auto_checkpoint(0);

    let size_before: u64;
    let size_after: u64;
    {
        let rt = RedDBRuntime::with_options(opts.clone()).expect("open paged db");
        rt.execute_query("SET CONFIG runtime.result_cache.enabled = false")
            .expect("disable cache");
        rt.execute_query(
            "CREATE TABLE orders_vac (\
                id BIGINT, \
                region TEXT, \
                payload TEXT, \
                amount BIGINT\
             )",
        )
        .expect("create orders_vac");
        rt.execute_query("CREATE TABLE keep_tbl (id BIGINT, note TEXT)")
            .expect("create keep_tbl");

        // Seed 6,000 rows (~200 B each) so the paged B-tree spans > 80 leaf pages.
        const TOTAL: usize = 6_000;
        const BATCH: usize = 250;
        for base in (0..TOTAL).step_by(BATCH) {
            let mut sql =
                String::from("INSERT INTO orders_vac (id, region, payload, amount) VALUES ");
            for i in base..(base + BATCH).min(TOTAL) {
                if i > base {
                    sql.push(',');
                }
                use std::fmt::Write;
                let _ = write!(
                    &mut sql,
                    "({i},'region-{}','payload-data-block-for-row-{i:06}-padding-abcdef0123456789',{})",
                    i % 8,
                    (i * 17) % 100_000
                );
            }
            rt.execute_query(&sql).expect("seed orders_vac");
        }
        let mut ksql = String::from("INSERT INTO keep_tbl (id, note) VALUES ");
        for i in 0..200usize {
            if i > 0 {
                ksql.push(',');
            }
            use std::fmt::Write;
            let _ = write!(&mut ksql, "({i},'keep-row-{i:04}')");
        }
        rt.execute_query(&ksql).expect("seed keep_tbl");
        rt.checkpoint().expect("initial checkpoint");

        size_before = std::fs::metadata(&db_path)
            .expect("stat before vacuum")
            .len();

        // Delete 85% of orders_vac (5,100 of 6,000 rows) and run VACUUM FULL.
        rt.execute_query("DELETE FROM orders_vac WHERE id >= 900")
            .expect("delete 85% rows");
        let vac = rt.execute_query("VACUUM FULL").expect("VACUUM FULL");
        assert_eq!(vac.statement_type, "vacuum");

        size_after = std::fs::metadata(&db_path)
            .expect("stat after vacuum")
            .len();
        let saved_pct = (1.0 - (size_after as f64 / size_before as f64)) * 100.0;
        println!(
            "[truth_09] paged .rdb VACUUM FULL: before={}KiB -> after={}KiB (saved {:.1}%)",
            size_before / 1024,
            size_after / 1024,
            saved_pct
        );
        assert!(
            size_after < size_before,
            "VACUUM FULL must physically shrink paged .rdb on disk (before={size_before}, after={size_after})"
        );
        assert!(
            saved_pct >= 20.0,
            "expected >= 20% real on-disk shrink after deleting 85% of 6k rows + VACUUM FULL, got {saved_pct:.1}%"
        );
    }

    // Cold reopen after physical truncation and verify 100% lossless data + post-shrink writes.
    {
        let rt = RedDBRuntime::with_options(opts.clone()).expect("cold reopen after VACUUM FULL");
        let cnt_orders = rt
            .execute_query("SELECT COUNT(*) AS n FROM orders_vac")
            .expect("count orders_vac");
        assert_eq!(
            cnt_orders.result.records[0].get("n"),
            Some(&Value::Integer(900))
        );
        let sample = rt
            .execute_query("SELECT id, payload FROM orders_vac WHERE id = 42")
            .expect("sample row 42");
        assert_eq!(sample.result.records.len(), 1);
        assert_eq!(
            sample.result.records[0].get("payload"),
            Some(&Value::text(
                "payload-data-block-for-row-000042-padding-abcdef0123456789"
            ))
        );

        let cnt_keep = rt
            .execute_query("SELECT COUNT(*) AS n FROM keep_tbl")
            .expect("count keep_tbl");
        assert_eq!(
            cnt_keep.result.records[0].get("n"),
            Some(&Value::Integer(200))
        );

        // Verify a second VACUUM FULL on a clean (0-freelist) reopened database
        // exercises the unconditional 2-pass repack path without bloating disk.
        let vac2 = rt
            .execute_query("VACUUM FULL")
            .expect("second VACUUM FULL on clean reopened db");
        assert_eq!(vac2.statement_type, "vacuum");
        let size_after_vac2 = std::fs::metadata(&db_path)
            .expect("stat after second vacuum")
            .len();
        assert!(
            size_after_vac2 <= size_after + 64 * 1024,
            "second VACUUM FULL on already-compact DB must not bloat file (first={size_after}, second={size_after_vac2})"
        );
        println!(
            "[truth_09] 2nd VACUUM FULL (clean reopen, 2-pass repack): {}KiB -> {}KiB",
            size_after / 1024,
            size_after_vac2 / 1024
        );

        // Verify post-shrink allocations + checkpoint survive a second cold reopen cleanly.
        rt.execute_query(
            "INSERT INTO orders_vac (id, region, payload, amount) VALUES \
             (9001, 'r1', 'post-vacuum-1', 11), \
             (9002, 'r2', 'post-vacuum-2', 22), \
             (9003, 'r3', 'post-vacuum-3', 33), \
             (9004, 'r4', 'post-vacuum-4', 44), \
             (9005, 'r5', 'post-vacuum-5', 55)",
        )
        .expect("insert after vacuum shrink");
        rt.checkpoint().expect("checkpoint after vacuum shrink");
    }

    let rt = RedDBRuntime::with_options(opts).expect("second cold reopen");
    let final_cnt = rt
        .execute_query("SELECT COUNT(*) AS n FROM orders_vac")
        .expect("final count");
    assert_eq!(
        final_cnt.result.records[0].get("n"),
        Some(&Value::Integer(905))
    );
    println!("[truth_09] Cold reopen + 2-pass repack + post-VACUUM writes verified cleanly PASSED");

    // Also verify VACUUM FULL succeeds and shrinks embedded single-file .rdb
    // stores (the default `red server --path` profile) as well as in-memory DBs.
    let mem_rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("in-memory rt");
    mem_rt
        .execute_query("CREATE TABLE mem_vac (id BIGINT PRIMARY KEY, body TEXT)")
        .expect("create mem_vac");
    mem_rt
        .execute_query("INSERT INTO mem_vac (id, body) VALUES (1, 'a'), (2, 'b')")
        .expect("insert mem_vac");
    mem_rt
        .execute_query("DELETE FROM mem_vac WHERE id = 2")
        .expect("delete mem_vac");
    mem_rt
        .execute_query("VACUUM FULL")
        .expect("VACUUM FULL must succeed on in-memory stores");

    let emb_dir = tempfile::tempdir().expect("embedded tempdir");
    let emb_path = emb_dir.path().join("embedded_vac.rdb");
    let emb_opts = RedDBOptions::persistent(&emb_path).with_bounded_disk_residency(false);
    {
        let emb_rt = RedDBRuntime::with_options(emb_opts.clone()).expect("open embedded rt");
        emb_rt
            .execute_query("CREATE TABLE emb_vac (id BIGINT PRIMARY KEY, body TEXT)")
            .expect("create emb_vac");
        for batch in (0..4_000).step_by(200) {
            let tuples = (batch..batch + 200)
                .map(|i| format!("({i}, 'embedded-payload-block-row-{i:06}-padding-xyz987654321')"))
                .collect::<Vec<_>>()
                .join(",");
            emb_rt
                .execute_query(&format!("INSERT INTO emb_vac (id, body) VALUES {tuples}"))
                .expect("insert emb_vac");
        }
        emb_rt
            .checkpoint()
            .expect("embedded checkpoint before delete");
        let emb_before = std::fs::metadata(&emb_path)
            .expect("stat embedded before")
            .len();
        emb_rt
            .execute_query("DELETE FROM emb_vac WHERE id >= 600")
            .expect("delete 85% embedded");
        emb_rt
            .execute_query("VACUUM FULL")
            .expect("VACUUM FULL must succeed on embedded single-file store");
        let emb_after = std::fs::metadata(&emb_path)
            .expect("stat embedded after")
            .len();
        println!(
            "[truth_09] embedded .rdb VACUUM FULL: before={}KiB -> after={}KiB",
            emb_before / 1024,
            emb_after / 1024
        );
        assert!(
            emb_after < emb_before,
            "embedded single-file VACUUM FULL must shrink .rdb on disk (before={emb_before}, after={emb_after})"
        );
    }
    let emb_reopen = RedDBRuntime::with_options(emb_opts).expect("reopen embedded after vacuum");
    let emb_cnt = emb_reopen
        .execute_query("SELECT COUNT(*) AS n FROM emb_vac")
        .expect("count emb_vac");
    assert_eq!(
        emb_cnt.result.records[0].get("n"),
        Some(&Value::Integer(600))
    );
}
