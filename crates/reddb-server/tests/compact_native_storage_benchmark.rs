use reddb_server::{RedDBOptions, RedDBRuntime, StorageDeployPreset};
use reddb_types::Value;
use std::{env, fs, path::Path, time::Instant};
fn open(p: &Path) -> RedDBRuntime {
    if env::var_os("BENCH_EMBEDDED").is_some() {
        return RedDBRuntime::with_options(
            RedDBOptions::persistent(p).with_bounded_disk_residency(false),
        )
        .expect("embedded open");
    }
    RedDBRuntime::with_options(
        RedDBOptions::persistent(p)
            .with_storage_profile(StorageDeployPreset::PrimaryReplicaDev.selection())
            .expect("profile"),
    )
    .expect("open")
}
#[test]
#[ignore = "explicit disk and latency comparison with the same machine and build profile"]
fn compact_native_storage_benchmark() {
    let ty = env::var("BENCH_TYPE").expect("BENCH_TYPE");
    let high = env::var("BENCH_HIGH").expect("BENCH_HIGH") == "1";
    let n = 4096usize;
    let collections =
        env::var("BENCH_COLLECTIONS").map_or(32, |s| s.parse::<usize>().expect("collection count"));
    assert!(collections > 0 && collections <= n);
    let dir = tempfile::tempdir().expect("temporary database");
    let p = dir.path().join("data.rdb");
    let db = open(&p);
    let query =
        |db: &RedDBRuntime, s: &str| db.execute_query(s).unwrap_or_else(|e| panic!("{s}: {e}"));
    let as_text = env::var_os("BENCH_AS_TEXT").is_some();
    let column_type = if as_text { "TEXT" } else { &ty };
    query(&db, &format!("CREATE TABLE items (v {column_type})"));
    let value = |j: usize| {
        let id = if high {
            u64::MAX - j as u64
        } else {
            j as u64 + 1
        };
        let name = format!("collection_{:016x}", j % collections);
        let typed = match ty.as_str() {
            "ROWREF" => Value::RowRef(name.into(), id),
            "VECTORREF" => Value::VectorRef(name.into(), id),
            "DOCREF" => Value::DocRef(name.into(), id),
            "ARRAY" => Value::Array(
                (0..3)
                    .map(|offset| {
                        Value::Integer(if high {
                            i64::MAX - (j + offset) as i64
                        } else {
                            ((j + offset) % 64) as i64
                        })
                    })
                    .collect(),
            ),
            _ => panic!("unknown type"),
        };
        if !as_text {
            return typed;
        }
        match typed {
            Value::RowRef(n, id) | Value::VectorRef(n, id) | Value::DocRef(n, id) => {
                Value::text(format!("{n}#{id}"))
            }
            Value::Array(items) => {
                let numbers: Vec<_> = items
                    .iter()
                    .map(|v| match v {
                        Value::Integer(i) => *i,
                        _ => unreachable!(),
                    })
                    .collect();
                Value::text(serde_json::to_string(&numbers).unwrap())
            }
            _ => unreachable!(),
        }
    };
    let start = Instant::now();
    for i in (0..n).step_by(256) {
        let vals = (i..i + 256).map(&value).collect::<Vec<_>>();
        let args = (1..=256)
            .map(|x| format!("(${x})"))
            .collect::<Vec<_>>()
            .join(",");
        db.execute_query_with_params(&format!("INSERT INTO items (v) VALUES {args}"), &vals)
            .expect("insert batch");
    }
    db.checkpoint().expect("flush");
    drop(db);
    let write = start.elapsed().as_micros();
    let bytes = fs::metadata(&p).expect("data file").len();
    // Inspect the closed file. Both versions reopen with a warm OS file cache.
    let wal_bytes = fs::metadata(reddb_file::unified_wal_path(&p)).map_or(0, |m| m.len());
    let image = fs::read(&p).expect("page image");
    let snapshot = if env::var_os("BENCH_EMBEDDED").is_some() {
        let artifact = reddb_file::EmbeddedRdbArtifact::open(&p).expect("embedded artifact");
        reddb_file::EmbeddedRdbArtifact::read_snapshot(&artifact).expect("read checkpoint")
    } else {
        None
    };
    let snapshot_bytes = snapshot.as_deref().map_or(0, <[u8]>::len);
    let snapshot_version = snapshot
        .as_deref()
        .map(|s| reddb_file::decode_native_store_header(s).unwrap());
    use reddb_file::file_format::{paged_page_right_child, paged_page_type, PAGED_PAGE_SIZE};
    let dictionary_pages = image
        .chunks_exact(PAGED_PAGE_SIZE)
        .enumerate()
        .filter(|(id, bytes)| {
            let page: &[u8; PAGED_PAGE_SIZE] = (*bytes).try_into().expect("one page");
            reddb_file::file_format::paged_page_id(page) as usize == *id
                && paged_page_type(page) == reddb_engine::storage::page::PageType::BTreeLeaf as u8
                && paged_page_right_child(page) != 0
        })
        .count();
    let start = Instant::now();
    let db = open(&p);
    let reopen = start.elapsed().as_micros();
    let start = Instant::now();
    let rows = query(&db, "SELECT v FROM items").result.records;
    assert_eq!(rows.len(), n);
    let cold_scan = start.elapsed().as_micros();
    let mut expected = (0..n)
        .map(|i| format!("{:?}", value(i)))
        .collect::<Vec<_>>();
    expected.sort_unstable();
    let mut read = rows
        .iter()
        .map(|r| format!("{:?}", r.get("v").expect("v")))
        .collect::<Vec<_>>();
    read.sort_unstable();
    assert_eq!(expected, read);
    let mut scans = vec![];
    let mut filters = vec![];
    for j in 0..9 {
        let start = Instant::now();
        assert_eq!(query(&db, "SELECT v FROM items").result.records.len(), n);
        scans.push(start.elapsed().as_micros());
        let needle = value(j);
        let start = Instant::now();
        let hits = db
            .execute_query_with_params(
                "SELECT v FROM items WHERE v = $1",
                std::slice::from_ref(&needle),
            )
            .expect("filter")
            .result
            .records;
        filters.push(start.elapsed().as_micros());
        assert_eq!(hits.len(), if ty == "ARRAY" && !high { 64 } else { 1 });
        assert!(hits.iter().all(|r| r.get("v") == Some(&needle)));
    }
    let mut joins = vec![];
    if ty != "ARRAY" {
        query(&db, &format!("CREATE TABLE probes (p {column_type})"));
        let params = (1..=16)
            .map(|j| format!("(${j})"))
            .collect::<Vec<_>>()
            .join(",");
        let needles = (0..16).map(&value).collect::<Vec<_>>();
        db.execute_query_with_params(&format!("INSERT INTO probes (p) VALUES {params}"), &needles)
            .expect("probe rows");
        for _ in 0..5 {
            let start = Instant::now();
            let joined = query(
                &db,
                "SELECT items.v FROM items INNER JOIN probes ON items.v = probes.p",
            );
            joins.push(start.elapsed().as_micros());
            assert_eq!(joined.result.records.len(), needles.len());
        }
    }
    let start = Instant::now();
    query(&db, "DELETE FROM items");
    db.checkpoint().expect("checkpoint deletes");
    let delete_checkpoint = start.elapsed().as_micros();
    drop(db);
    let db = open(&p);
    assert!(query(&db, "SELECT v FROM items").result.records.is_empty());
    let output = serde_json::json!({"rows":n,"collections":collections,"type":ty,"column_type":column_type,"high":high,"bytes":bytes,"wal_bytes":wal_bytes,"dictionary_pages":dictionary_pages,"snapshot_bytes":snapshot_bytes,"snapshot_version":snapshot_version,"write_us":write,"open_us":reopen,"first_scan_us":cold_scan,"scans_us":scans,"filters_us":filters,"joins_us":joins,"delete_checkpoint_us":delete_checkpoint});
    fs::write(
        env::var("BENCH_OUT").expect("BENCH_OUT"),
        output.to_string(),
    )
    .expect("benchmark output");
}

#[test]
fn embedded_checkpoint_restores_shared_names_and_large_integers() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("embedded.rdb");
    let open = || {
        RedDBRuntime::with_options(
            RedDBOptions::persistent(&path).with_bounded_disk_residency(false),
        )
        .unwrap()
    };
    let db = open();
    db.execute_query("CREATE TABLE links (r ROWREF,v VECTORREF,d DOCREF,a ARRAY)")
        .unwrap();
    let refs = [
        Value::RowRef("users".into(), 1),
        Value::VectorRef("vectors".into(), u64::MAX),
        Value::DocRef("docs".into(), 127),
        Value::Array(vec![Value::Integer(i64::MIN), Value::Integer(1)]),
    ];
    for _ in 0..8 {
        db.execute_query_with_params("INSERT INTO links (r,v,d,a) VALUES ($1,$2,$3,$4)", &refs)
            .unwrap();
    }
    db.checkpoint().unwrap();
    drop(db);
    let artifact = reddb_file::EmbeddedRdbArtifact::open(&path).unwrap();
    let bytes = reddb_file::EmbeddedRdbArtifact::read_snapshot(&artifact)
        .unwrap()
        .unwrap();
    assert_eq!(
        reddb_file::decode_native_store_header(&bytes).unwrap(),
        reddb_file::native_store::COMPACT_SNAPSHOT_VERSION
    );
    assert!(bytes.windows(4).filter(|w| *w == b"RER3").count() >= 7);
    let rows = open()
        .execute_query("SELECT * FROM links")
        .unwrap()
        .result
        .records;
    assert_eq!(rows.len(), 8);
    for row in rows {
        for (col, value) in ["r", "v", "d", "a"].iter().zip(&refs) {
            assert_eq!(row.get(*col), Some(value));
        }
    }
}

#[test]
fn commit_and_rollback_reference_names_after_recovery() {
    use reddb_server::runtime::mvcc::{clear_current_connection_id, set_current_connection_id};
    const CHILD: &str = "REDDB_COMPACT_REF_CRASH_CHILD";
    if let Some(path) = env::var_os(CHILD) {
        let db = open(Path::new(&path));
        let sql = |s: &str| db.execute_query(s).expect("transaction statement");
        sql("CREATE TABLE links (r ROWREF,v VECTORREF,d DOCREF,a ARRAY)");
        db.checkpoint().expect("base schema");
        set_current_connection_id(7301);
        sql("BEGIN");
        sql("INSERT INTO links (r,v,d,a) VALUES ('kept#1','kept#18446744073709551615','other#3',[1,2,3])");
        sql("COMMIT");
        sql("BEGIN");
        sql("INSERT INTO links (r,v,d,a) VALUES ('undone#1','undone#2','undone#3',[3,2,1])");
        sql("ROLLBACK");
        sql("BEGIN");
        sql("INSERT INTO links (r,v,d,a) VALUES ('pending#1','pending#2','pending#3',[4,5,6])");
        clear_current_connection_id();
        std::process::exit(23); // Skip destructors: recover the committed logical WAL.
    }
    let dir = tempfile::tempdir().expect("isolated crash fixture");
    let path = dir.path().join("crash.rdb");
    let status = std::process::Command::new(env::current_exe().expect("test binary"))
        .args([
            "--exact",
            "commit_and_rollback_reference_names_after_recovery",
            "--nocapture",
        ])
        .env(CHILD, &path)
        .status()
        .expect("crash child");
    assert_eq!(status.code(), Some(23));
    for _ in 0..2 {
        let image = fs::read(&path).expect("header image");
        for slot in image
            .chunks_exact(reddb_file::PAGED_SUPERBLOCK_SLOT_SIZE)
            .take(2)
        {
            let header =
                reddb_file::decode_published_database_header(slot).expect("published header");
            assert_ne!(
                header.required_capabilities & reddb_file::FILE_CAPABILITY_COMPACT_VALUES,
                0
            );
        }
        let db = open(&path);
        let rows = db
            .execute_query("SELECT * FROM links")
            .expect("recover")
            .result
            .records;
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].get("r"), Some(&Value::RowRef("kept".into(), 1)));
        assert_eq!(
            rows[0].get("v"),
            Some(&Value::VectorRef("kept".into(), u64::MAX))
        );
        assert_eq!(rows[0].get("d"), Some(&Value::DocRef("other".into(), 3)));
        assert_eq!(
            rows[0].get("a"),
            Some(&Value::Array(vec![
                Value::Integer(1),
                Value::Integer(2),
                Value::Integer(3)
            ]))
        );
        db.checkpoint().expect("checkpoint recovered pages");
    }
}
