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
    measure_sql(&rt, &path, &phase, rows);
}

fn measure_sql(rt: &RedDBRuntime, path: &std::path::Path, phase: &str, rows: usize) {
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
            assert_eq!(plan(rt, &sql), "columnar");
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
fn operational_checkpoint_only_projects_the_current_image() {
    use reddb_server::storage::StoragePackaging;
    let dir = tempfile::tempdir().unwrap();
    let mut options = RedDBOptions::persistent(dir.path().join("operational.rdb"));
    options.storage_profile.packaging = StoragePackaging::OperationalDirectory;
    let sql = "SELECT SUM(total) AS s FROM vendas WHERE dia BETWEEN 10 AND 20";
    let open = || RedDBRuntime::with_options(options.clone()).unwrap();
    {
        let rt = open();
        seed(&rt, 5000);
        rt.checkpoint().unwrap();
        assert_eq!(plan(&rt, sql), "columnar");
        rt.execute_query("UPDATE vendas SET total=0 WHERE id=10")
            .unwrap();
        assert_eq!(plan(&rt, sql), "rows");
        rt.checkpoint().unwrap();
        assert_eq!(
            rt.execute_query(sql).unwrap().result.records[0].get("s"),
            Some(&Value::Integer(155))
        );
    }
    let rt = open();
    assert_eq!(
        rt.execute_query(sql).unwrap().result.records[0].get("s"),
        Some(&Value::Integer(155))
    );
}

#[test]
fn replica_projects_its_local_checkpoint_without_enabling_primary_reads() {
    use reddb_server::replication::{
        cdc::{change_record_from_entity, ChangeOperation},
        logical::{ApplyMode, LogicalChangeApplier},
    };
    use reddb_server::storage::{EntityData, EntityId, EntityKind, RowData, UnifiedEntity};
    use reddb_server::{
        storage::{DeployProfile, StoragePackaging},
        ReplicationRole,
    };
    let dir = tempfile::tempdir().unwrap();
    let sql = "SELECT SUM(total) AS s FROM vendas WHERE dia BETWEEN 10 AND 20";
    for packaging in [
        StoragePackaging::SingleFile,
        StoragePackaging::OperationalDirectory,
    ] {
        let mut options = RedDBOptions::persistent(dir.path().join(format!("{packaging:?}.rdb")));
        options.storage_profile.deploy_profile = DeployProfile::PrimaryReplica;
        options.storage_profile.packaging = packaging;
        options.replication.role = ReplicationRole::Primary;
        {
            let primary = RedDBRuntime::with_options(options.clone()).unwrap();
            seed(&primary, 5000);
            primary.checkpoint().unwrap();
            assert_eq!(plan(&primary, sql), "rows");
        }
        let mut replica = options.clone();
        replica.replication.role = ReplicationRole::Replica {
            primary_addr: "http://127.0.0.1:1".into(),
        };
        {
            let rt = RedDBRuntime::with_options(replica.clone()).unwrap();
            assert_eq!(plan(&rt, sql), "rows");
            rt.checkpoint().unwrap();
            assert_eq!(plan(&rt, sql), "columnar");
            assert!(rt
                .execute_query("INSERT INTO vendas (id, dia) VALUES (6000, 10)")
                .is_err());
            let db = rt.db();
            let row = UnifiedEntity::new(
                EntityId::new(6001),
                EntityKind::TableRow {
                    table: "vendas".into(),
                    row_id: 6001,
                },
                EntityData::Row(RowData::with_names(
                    vec![
                        Value::Integer(6001),
                        Value::Integer(10),
                        Value::Integer(1),
                        Value::Integer(42),
                        Value::text("pedido"),
                    ],
                    ["id", "dia", "loja", "total", "nota"]
                        .map(String::from)
                        .to_vec(),
                )),
            );
            let record = change_record_from_entity(
                1,
                1,
                ChangeOperation::Insert,
                "vendas",
                "row",
                &row,
                db.store().format_version(),
                None,
            );
            let applier = LogicalChangeApplier::new(0);
            applier.apply(&db, &record, ApplyMode::Replica).unwrap();
            assert_eq!(plan(&rt, sql), "rows");
            assert_eq!(
                rt.execute_query(sql).unwrap().result.records[0].get("s"),
                Some(&Value::Integer(207))
            );
            rt.checkpoint().unwrap();
            assert_eq!(applier.last_applied_lsn(), 1);
            assert_eq!(plan(&rt, sql), "columnar");
        }
        {
            let rt = RedDBRuntime::with_options(replica).unwrap();
            assert_eq!(plan(&rt, sql), "columnar");
            assert_eq!(
                rt.execute_query(sql).unwrap().result.records[0].get("s"),
                Some(&Value::Integer(207))
            );
        }
        let primary = RedDBRuntime::with_options(options).unwrap();
        assert_eq!(plan(&primary, sql), "rows");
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

// Run this identical harness against both revisions. Prepare the input once,
// then clone the closed database (including WAL) for each independent arm.
#[test]
#[ignore = "controlled file-backed checkpoint and OLTP benchmark"]
fn checkpoint_oltp() {
    let path = std::path::PathBuf::from(std::env::var_os("REDDB_SQL_TABLE_BENCH_CHILD").unwrap());
    let phase = std::env::var("REDDB_SQL_TABLE_PHASE").unwrap();
    let rows = std::env::var("REDDB_BENCH_ROWS").map_or(1_000_000, |n| n.parse::<usize>().unwrap());
    let initial = rows - 3000;
    assert_eq!(path.exists(), phase != "seed");
    let mut opts = RedDBOptions::persistent(&path);
    let projected = std::env::var_os("REDDB_BENCH_ROW_ONLY").is_none();
    if !projected {
        opts = opts.with_checkpoint_columnar_emission_budget_chunks(0);
    }
    let now = Instant::now();
    let rt = RedDBRuntime::with_options(opts).unwrap();
    println!(
        "open {phase} {}us pid={}",
        now.elapsed().as_micros(),
        std::process::id()
    );
    rt.execute_query("SET CONFIG runtime.result_cache.enabled = false")
        .unwrap();
    let checkpoint = |name: &str| {
        let old = frame_pages(&rt);
        let start = Instant::now();
        let (_, metrics) =
            reddb_engine::storage::scan_metrics::capture(|| rt.checkpoint().unwrap());
        println!(
            "cp {name} {}us file={} logical={} bytes={}",
            start.elapsed().as_micros(),
            metrics.file_page_reads,
            metrics.logical_page_reads,
            path.metadata().unwrap().len()
        );
        let new = frame_pages(&rt);
        let reused = old
            .iter()
            .zip(&new)
            .map(|(a, b)| a.iter().zip(b).filter(|(a, b)| a == b).count())
            .sum::<usize>();
        let frames = new.iter().map(Vec::len).sum::<usize>();
        println!(
            "frames {name} total={frames} same_page={reused} decoded={} scanned={}",
            metrics.projection_rows_checked, metrics.projection_rows_scanned
        );
    };
    if phase == "seed" {
        seed(&rt, initial);
        checkpoint("seed");
        return;
    }
    let record = |name: &str, mut times: Vec<u128>| {
        times.sort_unstable();
        let n = times.len();
        println!(
            "oltp {name} n={n} p50={} p95={} p99={} total_us={}",
            times[n / 2 - 1],
            times[(95 * n).div_ceil(100) - 1],
            times[(99 * n).div_ceil(100) - 1],
            times.iter().sum::<u128>()
        );
    };
    let points = |label: &str, n: usize| {
        let mut times = Vec::new();
        for i in 0..1000 {
            let id = i * 9973 % n;
            let sql = format!("SELECT * FROM vendas WHERE id = {id}");
            let start = Instant::now();
            let result = rt.execute_query(&sql).unwrap().result;
            times.push(start.elapsed().as_micros());
            assert_eq!(result.records.len(), 1);
        }
        record(label, times);
    };
    if phase == "append" {
        checkpoint("first");
        points("point_before", initial);
        let mut times = Vec::new();
        for round in 0..3 {
            for i in initial + round * 1000..initial + (round + 1) * 1000 {
                let sql = format!(
                    "INSERT INTO vendas (id,dia,loja,total,nota) VALUES ({i},{i},{},{},'pedido')",
                    i % 100,
                    i % 1009
                );
                let start = Instant::now();
                rt.execute_query(&sql).unwrap();
                times.push(start.elapsed().as_micros());
            }
            checkpoint("append");
        }
        record("insert", times);
        checkpoint("idle");
        measure_sql(&rt, &path, "checkpoint", rows);
        points("point_after", rows);
        return;
    }
    if phase == "restart" {
        measure_sql(&rt, &path, "restart", rows);
        return;
    }
    assert_eq!(phase, "write");
    points("point_reopen", rows);
    for (name, template) in [
        ("update", "UPDATE vendas SET total = 10000 WHERE id = "),
        ("delete", "DELETE FROM vendas WHERE id = "),
    ] {
        let mut times = Vec::new();
        for i in 0..100 {
            let sql = format!("{template}{}", i * 9973 % rows);
            let start = Instant::now();
            rt.execute_query(&sql).unwrap();
            times.push(start.elapsed().as_micros());
        }
        record(name, times);
        checkpoint(name);
        let query = "SELECT COUNT(*) AS n, SUM(total) AS s FROM vendas";
        let expected_count = rows - if name == "delete" { 100 } else { 0 };
        let expected_sum = (0..rows).map(|i| i % 1009).sum::<usize>()
            - (0..100).map(|i| (i * 9973 % rows) % 1009).sum::<usize>()
            + if name == "update" { 1_000_000 } else { 0 };
        let result = rt.execute_query(query).unwrap().result;
        assert_eq!(
            result.records[0].get("n"),
            Some(&Value::Integer(expected_count as i64))
        );
        assert_eq!(
            result.records[0].get("s"),
            Some(&Value::Integer(expected_sum as i64))
        );
        println!("write_plan {name} {}", plan(&rt, query));
    }
}

fn frame_pages(rt: &RedDBRuntime) -> Vec<Vec<u64>> {
    let store = rt.db().store();
    let key = format!("table.rdcc.v1.{}", blake3::hash(b"vendas").to_hex());
    let Some(Value::Text(record)) = store.try_get_storage_metadata(&key).unwrap() else {
        return Vec::new();
    };
    if record.is_empty() {
        return Vec::new();
    }
    let manifest: serde_json::Value =
        serde_json::from_str(record.split_once(':').unwrap().1).unwrap();
    manifest["columns"]
        .as_array()
        .unwrap()
        .iter()
        .map(|col| {
            col["frames"]
                .as_array()
                .unwrap()
                .iter()
                .map(|frame| frame["page"].as_u64().unwrap())
                .collect()
        })
        .collect()
}

#[test]
fn offline_scrub_and_compaction_account_for_projection_frames() {
    use reddb_server::storage::compact::{compact_paged, scrub_paged};

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("source.rdb");
    let destination = dir.path().join("compact");
    let copy = destination.join("source.rdb");
    {
        let rt = RedDBRuntime::with_options(RedDBOptions::persistent(&path)).unwrap();
        seed(&rt, 5000);
        rt.checkpoint().unwrap();
        let pages = frame_pages(&rt);
        assert_eq!(pages.len(), 4);
        assert!(pages.iter().all(|column| column.len() == 3));
        rt.graceful_shutdown(false).unwrap();
    }
    let verify = |path: &std::path::Path| {
        let report = scrub_paged(path).unwrap();
        assert!(report.trees.findings.is_empty());
        assert!(report.assets_verified);
        assert_eq!(report.unclassified_pages, 0);
    };
    verify(&path);
    let before = std::fs::read(&path).unwrap();
    compact_paged(&path, &destination).unwrap();
    assert_eq!(std::fs::read(&path).unwrap(), before);
    verify(&copy);
    {
        let rt = RedDBRuntime::with_options(RedDBOptions::persistent(&copy)).unwrap();
        rt.execute_query("SET CONFIG runtime.result_cache.enabled = false")
            .unwrap();
        let query = "SELECT SUM(total) AS s FROM vendas";
        let sum = Value::Integer((0..5000).map(|i| i % 1009).sum());
        assert!(frame_pages(&rt).is_empty());
        assert_eq!(
            rt.execute_query(query).unwrap().result.records[0].get("s"),
            Some(&sum)
        );
        rt.checkpoint().unwrap();
        assert_eq!(plan(&rt, query), "columnar");
        assert_eq!(
            rt.execute_query(query).unwrap().result.records[0].get("s"),
            Some(&sum)
        );
        rt.graceful_shutdown(false).unwrap();
    }
    verify(&copy);
}

// B-982: the blocks are written in groups of 64, into pages a dropped table
// gave back.
#[test]
fn blocks_written_in_groups_into_freed_pages_answer_and_scrub_clean() {
    use reddb_server::storage::compact::scrub_paged;

    const ROWS: usize = 40_000;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("groups.rdb");
    let sum = Value::Integer((0..ROWS as i64).map(|i| i % 1009).sum());
    let query = "SELECT SUM(total) AS s FROM vendas";
    {
        let rt = RedDBRuntime::with_options(RedDBOptions::persistent(&path)).unwrap();
        rt.execute_query("SET CONFIG runtime.result_cache.enabled = false")
            .unwrap();
        seed(&rt, ROWS);
        rt.checkpoint().unwrap();
        rt.execute_query("DROP TABLE vendas").unwrap();
        rt.checkpoint().unwrap();
        rt.checkpoint().unwrap();
        let free = rt.db().store().pager().unwrap().free_page_count().unwrap();
        assert!(free > 80, "only {free} free pages");
        seed(&rt, ROWS);
        rt.checkpoint().unwrap();
        let pages = frame_pages(&rt);
        assert_eq!(pages.len(), 4);
        assert!(pages
            .iter()
            .all(|column| column.len() == ROWS.div_ceil(2048)));
        let mut all: Vec<u64> = pages.into_iter().flatten().collect();
        assert!(all.iter().all(|page| *page != 0));
        let blocks = all.len();
        all.sort_unstable();
        all.dedup();
        assert_eq!(all.len(), blocks, "two blocks share a page");
        assert_eq!(plan(&rt, query), "columnar");
        assert_eq!(
            rt.execute_query(query).unwrap().result.records[0].get("s"),
            Some(&sum)
        );
        rt.graceful_shutdown(false).unwrap();
    }
    let report = scrub_paged(&path).unwrap();
    assert!(
        report.trees.findings.is_empty(),
        "{:?}",
        report.trees.findings
    );
    assert!(report.assets_verified);
    assert_eq!(report.unclassified_pages, 0);
    let rt = RedDBRuntime::with_options(RedDBOptions::persistent(&path)).unwrap();
    assert_eq!(plan(&rt, query), "columnar");
    assert_eq!(
        rt.execute_query(query).unwrap().result.records[0].get("s"),
        Some(&sum)
    );
}

#[test]
fn offline_scrub_rejects_invalid_or_overlapping_projection_ownership() {
    use reddb_server::storage::compact::scrub_paged;

    for case in ["orphan", "seal", "shared", "digest"] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("scrub.rdb");
        {
            let rt = RedDBRuntime::with_options(RedDBOptions::persistent(&path)).unwrap();
            seed(&rt, 5000);
            rt.checkpoint().unwrap();
            let store = rt.db().store();
            let key = format!("table.rdcc.v1.{}", blake3::hash(b"vendas").to_hex());
            let Some(Value::Text(record)) = store.try_get_storage_metadata(&key).unwrap() else {
                panic!("missing manifest")
            };
            let json = record.split_once(':').unwrap().1;
            let replacement = match case {
                "orphan" => String::new(),
                "seal" => format!("invalid:{json}"),
                "shared" | "digest" => {
                    let mut manifest: serde_json::Value = serde_json::from_str(json).unwrap();
                    let frames = &mut manifest["columns"][0]["frames"];
                    if case == "shared" {
                        frames[1] = frames[0].clone();
                    } else {
                        frames[0]["hash"] = serde_json::Value::String("0".repeat(64));
                    }
                    let json = manifest.to_string();
                    format!("{}:{json}", blake3::hash(json.as_bytes()).to_hex())
                }
                _ => unreachable!(),
            };
            store
                .try_set_storage_metadata(
                    &key,
                    &reddb_server::serde_json::Value::String(replacement),
                )
                .unwrap();
            rt.graceful_shutdown(false).unwrap();
        }
        let report = scrub_paged(&path);
        if case == "orphan" {
            assert_eq!(report.unwrap().unclassified_pages, 12);
        } else {
            let error = report.unwrap_err().to_string();
            let expected = match case {
                "seal" => "invalid SQL projection manifest",
                "shared" => "overlaps",
                "digest" => "invalid SQL projection frame",
                _ => unreachable!(),
            };
            assert!(error.contains(expected), "{case}: {error}");
        }
    }
}

#[test]
fn append_reuses_complete_groups_across_restart_with_only_tail_budget() {
    use reddb_engine::storage::scan_metrics::capture;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("append.rdb");
    let sql = "SELECT SUM(total) AS s FROM vendas";
    let open = |budget| {
        RedDBRuntime::with_options(
            RedDBOptions::persistent(&path).with_checkpoint_columnar_emission_budget_chunks(budget),
        )
        .unwrap()
    };
    let rt = open(20);
    seed(&rt, 5000);
    let (_, initial) = capture(|| rt.checkpoint().unwrap());
    assert_eq!(initial.projection_rows_checked, 5000);
    assert_eq!(initial.projection_rows_scanned, 5000);
    let old = frame_pages(&rt);
    assert_eq!(old.len(), 4);
    drop(rt);
    let rt = open(4);
    rt.execute_query("INSERT INTO vendas (id,dia,loja,total,nota) VALUES (5000,5000,0,42,'extra')")
        .unwrap();
    assert_eq!(plan(&rt, sql), "rows");
    let (_, work) = capture(|| rt.checkpoint().unwrap());
    assert_eq!(work.projection_rows_checked, 5001 - 4096);
    assert_eq!(work.projection_rows_scanned, 5001 - 4096);
    let new = frame_pages(&rt);
    for (a, b) in old.iter().zip(&new) {
        assert_eq!(&a[..2], &b[..2]);
        assert_ne!(a[2], b[2]);
    }
    let (_, idle) = capture(|| rt.checkpoint().unwrap());
    assert_eq!(idle.projection_rows_checked, 0);
    assert_eq!(idle.projection_rows_scanned, 0);
    assert_eq!(new, frame_pages(&rt));
    drop(rt);
    let rt = open(4);
    assert_eq!(plan(&rt, sql), "columnar");
    let sum = (0..5000).map(|i| i % 1009).sum::<i64>() + 42;
    assert_eq!(
        rt.execute_query(sql).unwrap().result.records[0].get("s"),
        Some(&Value::Integer(sum))
    );
}

#[test]
fn aligned_append_seeks_past_sealed_groups_with_gaps_in_physical_ids() {
    use reddb_engine::storage::scan_metrics::capture;
    let dir = tempfile::tempdir().unwrap();
    let rt =
        RedDBRuntime::with_options(RedDBOptions::persistent(dir.path().join("seek.rdb"))).unwrap();
    seed(&rt, 4096);
    rt.execute_query("CREATE TABLE other (id BIGINT PRIMARY KEY)")
        .unwrap();
    rt.execute_query("INSERT INTO other (id) VALUES (1),(2),(3)")
        .unwrap();
    rt.checkpoint().unwrap();
    let old = frame_pages(&rt);
    rt.execute_query(
        "INSERT INTO vendas (id,dia,loja,total,nota) VALUES (6000,6000,1,9999,'extra')",
    )
    .unwrap();
    let (_, work) = capture(|| rt.checkpoint().unwrap());
    assert_eq!(work.projection_rows_scanned, 1);
    assert_eq!(work.projection_rows_checked, 1);
    let new = frame_pages(&rt);
    assert_eq!(new.len(), 4);
    for (before, after) in old.iter().zip(&new) {
        assert_eq!(before, &after[..2]);
    }
    let sql = "SELECT SUM(total) AS s FROM vendas WHERE dia BETWEEN 6000 AND 6001";
    assert_eq!(plan(&rt, sql), "columnar");
    assert_eq!(
        rt.execute_query(sql).unwrap().result.records[0].get("s"),
        Some(&Value::Integer(9999))
    );
}

#[test]
fn maintenance_checkpoints_keep_changes_until_the_next_projection() {
    use reddb_engine::storage::scan_metrics::capture;
    let dir = tempfile::tempdir().unwrap();
    let rt = RedDBRuntime::with_options(RedDBOptions::persistent(dir.path().join("deltas.rdb")))
        .unwrap();
    seed(&rt, 5000);
    rt.checkpoint().unwrap();
    for i in 5000..5002 {
        rt.execute_query(&format!(
            "INSERT INTO vendas (id,dia,loja,total,nota) VALUES ({i},{i},1,42,'extra')"
        ))
        .unwrap();
        assert!(rt
            .checkpoint_deferring_read_collections()
            .unwrap()
            .is_some());
    }
    let sql = "SELECT SUM(total) AS s FROM vendas WHERE dia BETWEEN 5000 AND 5001";
    assert_eq!(plan(&rt, sql), "rows");
    let (_, work) = capture(|| rt.checkpoint().unwrap());
    assert_eq!(work.projection_rows_scanned, 5002 - 4096);
    assert_eq!(plan(&rt, sql), "columnar");
    assert_eq!(
        rt.execute_query(sql).unwrap().result.records[0].get("s"),
        Some(&Value::Integer(84))
    );
}

#[test]
fn abandoned_incremental_build_keeps_borrowed_pages_live() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("abort.rdb");
    let open = |budget| {
        RedDBRuntime::with_options(
            RedDBOptions::persistent(&path).with_checkpoint_columnar_emission_budget_chunks(budget),
        )
        .unwrap()
    };
    let rt = open(20);
    seed(&rt, 6000);
    rt.checkpoint().unwrap();
    let original = frame_pages(&rt);
    drop(rt);
    let rt = open(4);
    let values = (6000..6300)
        .map(|i| format!("({i},{i},0,42,'new')"))
        .collect::<Vec<_>>()
        .join(",");
    rt.execute_query(&format!(
        "INSERT INTO vendas (id,dia,loja,total,nota) VALUES {values}"
    ))
    .unwrap();
    rt.checkpoint().unwrap();
    assert_eq!(frame_pages(&rt), original);
    let sql = "SELECT SUM(total) AS s FROM vendas";
    assert_eq!(plan(&rt, sql), "rows");
    drop(rt);
    let rt = open(8);
    // The old directory spans a generation no longer in memory. Recheck
    // fingerprints rather than treating the missed append as unchanged.
    let (_, retry) = reddb_engine::storage::scan_metrics::capture(|| rt.checkpoint().unwrap());
    assert_eq!(retry.projection_rows_scanned, 6300);
    assert_eq!(plan(&rt, sql), "columnar");
    assert_eq!(frame_pages(&rt)[0][..2], original[0][..2]);
    assert_eq!(
        rt.execute_query(sql).unwrap().result.records[0].get("s"),
        Some(&Value::Integer(
            (0..6000).map(|i| i % 1009).sum::<i64>() + 300 * 42
        ))
    );
}

// Run seed once with projection disabled. Clone the closed directory, including
// the WAL, for each run. Run verify in a fresh process on that same clone.
#[test]
#[ignore = "file-backed concurrent SQL latency benchmark"]
fn concurrent_checkpoint_latency() {
    let path = std::path::PathBuf::from(std::env::var_os("REDDB_P99_PATH").unwrap());
    let phase = std::env::var("REDDB_P99_PHASE").unwrap();
    let rows = std::env::var("REDDB_BENCH_ROWS").map_or(1_000_000, |v| v.parse::<usize>().unwrap());
    let writes = 16_000;
    assert!(rows >= writes + 4096);
    assert_eq!(path.exists(), phase != "seed");
    let projected = phase != "seed" && std::env::var_os("REDDB_BENCH_ROW_ONLY").is_none();
    let mut options = RedDBOptions::persistent(&path);
    if !projected {
        options = options.with_checkpoint_columnar_emission_budget_chunks(0);
    }
    let rt = RedDBRuntime::with_options(options).unwrap();
    rt.execute_query("SET CONFIG runtime.result_cache.enabled = false")
        .unwrap();
    if phase == "seed" {
        seed(&rt, rows - writes);
        rt.checkpoint().unwrap();
        return;
    }
    let query = "SELECT COUNT(*) AS n, SUM(total) AS s FROM vendas";
    if phase == "run" {
        let writers = std::env::var("REDDB_P99_WRITERS")
            .unwrap()
            .parse::<usize>()
            .unwrap();
        assert!(matches!(writers, 4 | 8));
        rt.checkpoint().unwrap();
        assert_eq!(
            plan(&rt, query),
            if projected { "columnar" } else { "rows" }
        );
        concurrent_inserts(&rt, rows - writes, rows, writers);
        // Reconcile any dirty tail after writers stop, outside timed windows.
        rt.checkpoint().unwrap();
    } else {
        assert_eq!(phase, "verify");
    }
    for (lo, sql) in [
        (0, query.to_string()),
        (
            rows - writes,
            format!(
                "{query} WHERE dia BETWEEN {} AND {}",
                rows - writes,
                rows - 1
            ),
        ),
    ] {
        let result = rt.execute_query(&sql).unwrap().result;
        let sum = (lo..rows).map(|i| (i % 1009) as i64).sum::<i64>();
        assert_eq!(
            result.records[0].get("n"),
            Some(&Value::Integer((rows - lo) as i64))
        );
        assert_eq!(result.records[0].get("s"), Some(&Value::Integer(sum)));
    }
    let scan = plan(&rt, query);
    assert_eq!(scan, if projected { "columnar" } else { "rows" });
    println!("verified {phase} rows={rows} plan={scan}");
}

fn concurrent_inserts(rt: &RedDBRuntime, first: usize, end: usize, writers: usize) {
    use reddb_server::runtime::mvcc::{clear_current_connection_id, set_current_connection_id};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{mpsc, Barrier};

    let ready = Barrier::new(writers + 1);
    let completed = AtomicUsize::new(0);
    let (signal, requests) = mpsc::sync_channel(0);
    let mut windows = Vec::new();
    let mut frames = frame_pages(rt);
    let inserts = std::thread::scope(|scope| {
        let mut handles = Vec::new();
        for worker in 0..writers {
            let lease = rt.acquire().unwrap();
            let (ready, completed, signal) = (&ready, &completed, signal.clone());
            handles.push(scope.spawn(move || {
                set_current_connection_id(lease.id());
                let mut samples = Vec::with_capacity((end - first) / writers);
                ready.wait();
                for i in (first + worker..end).step_by(writers) {
                    let sql = format!(
                        "INSERT INTO vendas (id,dia,loja,total,nota) VALUES ({i},{i},{},{},'pedido')",
                        i % 100, i % 1009
                    );
                    let start = Instant::now();
                    rt.execute_query(&sql).unwrap();
                    samples.push((start, Instant::now()));
                    // Drop requests during an active checkpoint. Never queue
                    // checkpoints or stall an INSERT on the benchmark driver.
                    if (completed.fetch_add(1, Ordering::Relaxed) + 1) % 400 == 200 {
                        let _ = signal.try_send(());
                    }
                }
                clear_current_connection_id();
                drop(lease);
                samples
            }));
        }
        drop(signal);
        ready.wait();
        for () in requests {
            let start = Instant::now();
            let (_, work) =
                reddb_engine::storage::scan_metrics::capture(|| rt.checkpoint().unwrap());
            let stop = Instant::now();
            let decoded = work.projection_rows_checked;
            let mut published = false;
            if decoded != 0 {
                let next = frame_pages(rt);
                published = next != frames;
                frames = next;
            }
            windows.push((start, stop, decoded, published));
        }
        handles
            .into_iter()
            .flat_map(|h| h.join().unwrap())
            .collect::<Vec<_>>()
    });
    assert_eq!(inserts.len(), end - first);
    assert!(!windows.is_empty());
    let mut during = Vec::new();
    let mut outside = Vec::new();
    for (start, stop) in inserts {
        // Include operations blocked across either edge, even if they started
        // before the checkpoint and only returned after its completion.
        let overlaps = windows.iter().any(|&(a, b, _, _)| start < b && stop > a);
        let elapsed = (stop - start).as_nanos();
        if overlaps {
            during.push(elapsed);
        } else {
            outside.push(elapsed);
        }
    }
    for (a, b, decoded, published) in windows {
        println!(
            "window ns={} decoded={decoded} published={published}",
            (b - a).as_nanos()
        );
    }
    for (label, mut times) in [("during", during), ("outside", outside)] {
        assert!(!times.is_empty());
        times.sort_unstable();
        let p99 = times[(times.len() * 99).div_ceil(100) - 1];
        println!(
            "latency {label} n={} p99_ns={p99} max_ns={}",
            times.len(),
            times.last().unwrap()
        );
        // Exact samples allow a pooled percentile across independent runs.
        println!("samples {label} {times:?}");
    }
}
