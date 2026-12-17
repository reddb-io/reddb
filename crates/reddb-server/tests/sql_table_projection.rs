use reddb_server::{RedDBOptions, RedDBRuntime};
use reddb_types::Value;
use std::time::Instant;

fn seed(rt: &RedDBRuntime, rows: usize) {
    rt.execute_query("CREATE TABLE vendas (id BIGINT PRIMARY KEY, dia INTEGER, loja INTEGER, total BIGINT, nota TEXT)").unwrap();
    let start = Instant::now();
    for base in (0..rows).step_by(500) {
        let values = (base..rows.min(base + 500))
            .map(|i| format!("({i},{i},{},{},'pedido')", i % 100, i % 1009))
            .collect::<Vec<_>>()
            .join(",");
        rt.execute_query(&format!(
            "INSERT INTO vendas (id,dia,loja,total,nota) VALUES {values}"
        ))
        .unwrap();
        if (base + 500) % 100000 == 0 {
            println!("progress {} {:?}", base + 500, start.elapsed());
        }
    }
    println!("insert {:?}", start.elapsed());
}

#[test]
#[ignore = "one million persisted rows, release only"]
fn sql_table_latency() {
    let rows = std::env::var("REDDB_BENCH_ROWS").map_or(1_000_000, |n| n.parse::<usize>().unwrap());
    let Some(path) = std::env::var_os("REDDB_SQL_TABLE_BENCH_CHILD") else {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("vendas.rdb");
        for phase in ["checkpoint", "restart"] {
            let status = std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--ignored", "--exact", "sql_table_latency", "--nocapture"])
                .env("REDDB_SQL_TABLE_BENCH_CHILD", &path)
                .env("REDDB_SQL_TABLE_PHASE", phase)
                .status()
                .unwrap();
            assert!(status.success());
        }
        return;
    };
    let phase = std::env::var("REDDB_SQL_TABLE_PHASE").unwrap();
    let path = std::path::PathBuf::from(path);
    assert_eq!(path.exists(), phase == "restart");
    let start = Instant::now();
    let rt = RedDBRuntime::with_options(RedDBOptions::persistent(&path)).unwrap();
    println!(
        "open {phase} {:?} pid={}",
        start.elapsed(),
        std::process::id()
    );
    rt.execute_query("SET CONFIG runtime.result_cache.enabled = false")
        .unwrap();
    if phase == "checkpoint" {
        seed(&rt, rows);
        let start = Instant::now();
        rt.checkpoint().unwrap();
        println!("checkpoint {:?}", start.elapsed());
    }
    println!("data_bytes {}", path.metadata().unwrap().len());
    let hits = rt.result_cache_metrics().0;
    for (label, lo, hi) in [
        ("wide", rows / 10, rows * 9 / 10 - 1),
        ("narrow", 1000, 1099),
        ("miss", rows, rows + 1),
    ] {
        let count = (lo..=hi).filter(|i| *i < rows).count();
        let total = if count == 0 {
            Value::Null
        } else {
            Value::Integer((lo..=hi).map(|i| (i % 1009) as i64).sum())
        };
        let sql = format!(
            "SELECT COUNT(*) AS n, SUM(total) AS s FROM vendas WHERE dia BETWEEN {lo} AND {hi}"
        );
        for _ in 0..3 {
            let start = Instant::now();
            let (result, m) = reddb_engine::storage::scan_metrics::capture(|| {
                rt.execute_query(&sql).unwrap().result
            });
            println!(
                "query {phase} {label} {}us logical={} file={}",
                start.elapsed().as_micros(),
                m.logical_page_reads,
                m.file_page_reads
            );
            assert_eq!(result.records.len(), 1);
            assert_eq!(
                result.records[0].get("n"),
                Some(&Value::Integer(count as i64))
            );
            assert_eq!(result.records[0].get("s"), Some(&total));
        }
    }
    let mut times = Vec::new();
    for i in 0..100 {
        let sql = format!("SELECT * FROM vendas WHERE id = {}", i * 9973 % rows);
        let start = Instant::now();
        let result = rt.execute_query(&sql).unwrap().result;
        assert_eq!(result.records.len(), 1);
        times.push(start.elapsed().as_micros());
    }
    times.sort_unstable();
    println!("point_us p50={} p95={}", times[49], times[94]);
    assert_eq!(rt.result_cache_metrics().0, hits);
    // Keep diagnostics outside both the first read and timed samples.
    if std::env::var_os("REDDB_BENCH_VERIFY_PROJECTION").is_some() {
        for (lo, hi) in [
            (rows / 10, rows * 9 / 10 - 1),
            (1000, 1099),
            (rows, rows + 1),
        ] {
            let sql = format!(
                "SELECT COUNT(*) AS n, SUM(total) AS s FROM vendas WHERE dia BETWEEN {lo} AND {hi}"
            );
            assert_eq!(plan(&rt, &sql), "columnar");
        }
    }
}

fn plan(rt: &RedDBRuntime, sql: &str) -> String {
    let result = rt
        .execute_query(&format!("EXPLAIN ANALYZE {sql}"))
        .unwrap()
        .result;
    let record = &result.records[0];
    println!("plan {record:?}");
    let Some(Value::Text(scan)) = record.get("table_scan") else {
        panic!("missing plan")
    };
    scan.to_string()
}

#[test]
fn clean_image_tracks_mutation_and_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("table.rdb");
    let query = "SELECT COUNT(*) AS n, COUNT(total) AS valid, SUM(total) AS s \
                 FROM vendas WHERE dia BETWEEN 10 AND 20";
    let rt = RedDBRuntime::with_options(RedDBOptions::persistent(&path)).unwrap();
    rt.execute_query("SET CONFIG runtime.result_cache.enabled = false")
        .unwrap();
    seed(&rt, 5000);
    let rows = rt.execute_query(query).unwrap().result;
    rt.checkpoint().unwrap();
    assert_eq!(plan(&rt, query), "columnar");
    let compare = |rt: &RedDBRuntime| {
        let projected = rt.execute_query(query).unwrap().result;
        for col in ["n", "valid", "s"] {
            assert_eq!(rows.records[0].get(col), projected.records[0].get(col));
        }
    };
    compare(&rt);
    drop(rt);
    let rt = RedDBRuntime::with_options(RedDBOptions::persistent(&path)).unwrap();
    rt.execute_query("SET CONFIG runtime.result_cache.enabled = false")
        .unwrap();
    assert_eq!(plan(&rt, query), "columnar");
    compare(&rt);
    rt.execute_query("UPDATE vendas SET total=100 WHERE id=10")
        .unwrap();
    assert_eq!(plan(&rt, query), "rows");
    assert_eq!(
        rt.execute_query(query).unwrap().result.records[0].get("s"),
        Some(&Value::Integer(255))
    );
}

#[test]
fn nulls_aliases_and_fallback() {
    let dir = tempfile::tempdir().unwrap();
    let rt = RedDBRuntime::with_options(RedDBOptions::persistent(dir.path().join("nullable.rdb")))
        .unwrap();
    rt.execute_query("SET CONFIG runtime.result_cache.enabled = false")
        .unwrap();
    rt.execute_query("CREATE TABLE parc (dia INTEGER, total BIGINT, grande BIGINT)")
        .unwrap();
    for base in (0..4100).step_by(100) {
        let values = (base..base + 100)
            .map(|n| {
                format!(
                    "({n},{},9007199254740993)",
                    if n % 2 == 0 { "NULL" } else { "-3" }
                )
            })
            .collect::<Vec<_>>()
            .join(",");
        rt.execute_query(&format!(
            "INSERT INTO parc (dia,total,grande) VALUES {values}"
        ))
        .unwrap();
    }
    rt.checkpoint().unwrap();
    let sql = "SELECT COUNT(*) AS n, COUNT(p.total) AS c, SUM(p.total) AS s \
               FROM parc p WHERE p.dia BETWEEN 2047 AND 2049";
    assert_eq!(plan(&rt, sql), "columnar");
    let result = rt.execute_query(sql).unwrap().result;
    for (col, n) in [("n", 3), ("c", 2), ("s", -6)] {
        assert_eq!(result.records[0].get(col), Some(&Value::Integer(n)));
    }
    assert_eq!(plan(&rt, "SELECT SUM(grande) FROM parc"), "rows");
    assert_eq!(
        plan(&rt, "SELECT SUM(total) FROM parc WHERE NOT (dia=2)"),
        "rows"
    );
    for n in [0, 1, 2047, 2048, 2049] {
        let sql = format!("SELECT SUM(total) AS s FROM parc WHERE dia < {n}");
        let expected = if n < 2 {
            Value::Null
        } else {
            Value::Integer(-3 * (n / 2))
        };
        assert_eq!(
            rt.execute_query(&sql).unwrap().result.records[0].get("s"),
            Some(&expected)
        );
    }
}

#[test]
fn independent_frames_on_a_wide_table() {
    let dir = tempfile::tempdir().unwrap();
    let rt =
        RedDBRuntime::with_options(RedDBOptions::persistent(dir.path().join("wide.rdb"))).unwrap();
    rt.execute_query("SET CONFIG runtime.result_cache.enabled = false")
        .unwrap();
    let fields = (0..50).map(|i| format!("number{i}")).collect::<Vec<_>>();
    let ddl = fields
        .iter()
        .map(|name| format!("{name} INTEGER"))
        .collect::<Vec<_>>()
        .join(",");
    rt.execute_query(&format!("CREATE TABLE wide ({ddl}, note TEXT)"))
        .unwrap();
    for base in (0..4100).step_by(50) {
        let values = (base..base + 50)
            .map(|i| {
                let cells = (0..50)
                    .map(|k| (i + k).to_string())
                    .collect::<Vec<_>>()
                    .join(",");
                format!("({cells},'{}')", "a".repeat(512))
            })
            .collect::<Vec<_>>()
            .join(",");
        rt.execute_query(&format!(
            "INSERT INTO wide ({},note) VALUES {values}",
            fields.join(",")
        ))
        .unwrap();
    }
    rt.checkpoint().unwrap();
    for width in [1, 3, 50] {
        let sums = fields[..width]
            .iter()
            .map(|name| format!("SUM({name}) AS s{name}"))
            .collect::<Vec<_>>()
            .join(",");
        let sql = format!("SELECT {sums} FROM wide");
        let explain = rt
            .execute_query(&format!("EXPLAIN ANALYZE {sql}"))
            .unwrap()
            .result;
        let record = &explain.records[0];
        assert_eq!(
            record.get("table_scan"),
            Some(&Value::text("columnar")),
            "{record:?}"
        );
        let Some(Value::Text(io)) = record.get("column_pages_bytes") else {
            panic!("missing IO")
        };
        let io: std::collections::BTreeMap<String, (usize, usize)> =
            serde_json::from_str(io).unwrap();
        assert_eq!(io.len(), width);
        assert!(fields[..width].iter().all(|f| io.contains_key(f)));
        println!(
            "width={width} pages={} bytes={}",
            io.values().map(|v| v.0).sum::<usize>(),
            io.values().map(|v| v.1).sum::<usize>()
        );
        let result = rt.execute_query(&sql).unwrap().result;
        for i in 0..width {
            assert_eq!(
                result.records[0].get(&format!("snumber{i}")),
                Some(&Value::Integer(4099 * 2050 + i as i64 * 4100))
            );
        }
    }
}

#[test]
fn damaged_frame_discards_the_partial_sum() {
    let dir = tempfile::tempdir().unwrap();
    let rt =
        RedDBRuntime::with_options(RedDBOptions::persistent(dir.path().join("bad.rdb"))).unwrap();
    rt.execute_query("SET CONFIG runtime.result_cache.enabled = false")
        .unwrap();
    seed(&rt, 5000);
    rt.checkpoint().unwrap();
    let query = "SELECT SUM(total) AS s FROM vendas";
    assert_eq!(plan(&rt, query), "columnar");
    let store = rt.db().store();
    let key = format!("table.rdcc.v1.{}", blake3::hash(b"vendas").to_hex());
    let Some(Value::Text(record)) = store.try_get_storage_metadata(&key).unwrap() else {
        panic!("missing manifest")
    };
    let json: serde_json::Value = serde_json::from_str(record.split_once(':').unwrap().1).unwrap();
    let col = json["columns"]
        .as_array()
        .unwrap()
        .iter()
        .find(|c| c["name"] == "total")
        .unwrap();
    let page_id = u32::try_from(col["frames"][1]["page"].as_u64().unwrap()).unwrap();
    let pager = store.pager().unwrap();
    let mut page = pager.read_page_decrypted(page_id).unwrap();
    page.content_mut()[0] ^= 1;
    pager.write_page_encrypted(page_id, page).unwrap();
    assert_eq!(plan(&rt, query), "rows");
    let expected = (0..5000).map(|i| i % 1009).sum::<i64>();
    assert_eq!(
        rt.execute_query(query).unwrap().result.records[0].get("s"),
        Some(&Value::Integer(expected))
    );
}

#[test]
fn non_standalone_roles_keep_the_row_path() {
    use reddb_server::ReplicationRole;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("roles.rdb");
    let sql = "SELECT SUM(total) AS s FROM vendas WHERE dia BETWEEN 10 AND 20";
    for role in [
        ReplicationRole::Primary,
        ReplicationRole::Replica {
            primary_addr: "http://127.0.0.1:1".into(),
        },
    ] {
        let mut options = RedDBOptions::persistent(&path);
        let primary = matches!(role, ReplicationRole::Primary);
        options.replication.role = role;
        let rt = RedDBRuntime::with_options(options).unwrap();
        if primary {
            seed(&rt, 5000);
            rt.checkpoint().unwrap();
        }
        let key = format!("table.rdcc.v1.{}", blake3::hash(b"vendas").to_hex());
        assert!(rt
            .db()
            .store()
            .try_get_storage_metadata(&key)
            .unwrap()
            .is_none());
        assert_eq!(plan(&rt, sql), "rows");
        assert_eq!(
            rt.execute_query(sql).unwrap().result.records[0].get("s"),
            Some(&Value::Integer(165))
        );
    }
}

#[test]
fn policies_hide_projection_and_io() {
    let dir = tempfile::tempdir().unwrap();
    let rt = RedDBRuntime::with_options(RedDBOptions::persistent(dir.path().join("policy.rdb")))
        .unwrap();
    seed(&rt, 5000);
    rt.checkpoint().unwrap();
    rt.execute_query("CREATE POLICY visible ON vendas FOR SELECT USING (dia = 1)")
        .unwrap();
    rt.execute_query("ALTER TABLE vendas ENABLE ROW LEVEL SECURITY")
        .unwrap();
    let r = rt
        .execute_query("EXPLAIN ANALYZE SELECT COUNT(*) FROM vendas WHERE dia = 1")
        .unwrap()
        .result;
    for field in [
        "table_scan",
        "column_pages_bytes",
        "fallback_reason",
        "columnar_batches",
        "columnar_rows",
        "columnar_groups_skipped",
    ] {
        assert_eq!(r.records[0].get(field), Some(&Value::Null));
    }
}

#[test]
fn insert_delete_and_schema_changes_invalidate_the_directory() {
    let dir = tempfile::tempdir().unwrap();
    let sql = "SELECT COUNT(*) AS n, SUM(total) AS s FROM vendas WHERE dia BETWEEN 10 AND 20";
    for (i, change, expected) in [
        (
            "insert",
            "INSERT INTO vendas (id,dia,loja,total,nota) VALUES (6000,11,0,7,'novo')",
            172,
        ),
        ("delete", "DELETE FROM vendas WHERE id=10", 155),
        ("ddl", "ALTER TABLE vendas ADD COLUMN extra INTEGER", 165),
    ] {
        let rt = RedDBRuntime::with_options(RedDBOptions::persistent(
            dir.path().join(format!("{i}.rdb")),
        ))
        .unwrap();
        rt.execute_query("SET CONFIG runtime.result_cache.enabled = false")
            .unwrap();
        seed(&rt, 5000);
        rt.checkpoint().unwrap();
        assert_eq!(plan(&rt, sql), "columnar");
        rt.execute_query(change).unwrap();
        assert_eq!(plan(&rt, sql), "rows", "{change}");
        let result = rt.execute_query(sql).unwrap().result;
        assert_eq!(result.records[0].get("s"), Some(&Value::Integer(expected)));
    }
}

#[test]
fn no_partial_projection_when_budget_is_exhausted() {
    let dir = tempfile::tempdir().unwrap();
    let options = RedDBOptions::persistent(dir.path().join("budget.rdb"))
        .with_checkpoint_columnar_emission_budget_chunks(1);
    let rt = RedDBRuntime::with_options(options).unwrap();
    seed(&rt, 5000);
    rt.checkpoint().unwrap();
    assert_eq!(plan(&rt, "SELECT SUM(total) FROM vendas"), "rows");
    let key = format!("table.rdcc.v1.{}", blake3::hash(b"vendas").to_hex());
    assert!(rt
        .db()
        .store()
        .try_get_storage_metadata(&key)
        .unwrap()
        .is_none());
}
