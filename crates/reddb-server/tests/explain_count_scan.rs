use reddb_server::{RedDBOptions, RedDBRuntime};
use reddb_types::Value;

fn metric(result: &reddb_server::RuntimeQueryResult, name: &str) -> u64 {
    match result.result.records[0].get(name) {
        Some(Value::UnsignedInteger(count)) => *count,
        other => panic!("{name}: {other:?}"),
    }
}

#[test]
fn concurrent_counts_report_only_their_own_scan() {
    let runtime = RedDBRuntime::memory_only().expect("runtime");
    for (table, n) in [("short_scan", 35), ("long_scan", 149)] {
        runtime
            .execute_query(&format!("CREATE TABLE {table} (bucket INT)"))
            .expect("create");
        let values: Vec<_> = (0..n).map(|i| format!("({})", i % 3)).collect();
        runtime
            .execute_query(&format!(
                "INSERT INTO {table} (bucket) VALUES {}",
                values.join(",")
            ))
            .expect("insert");
    }
    let barrier = std::sync::Barrier::new(2);
    std::thread::scope(|scope| {
        for (table, n) in [("short_scan", 35_u64), ("long_scan", 149_u64)] {
            let runtime = &runtime;
            let barrier = &barrier;
            scope.spawn(move || {
                barrier.wait();
                for k in [0, 1, 2, 3, 0] {
                    let sql =
                        format!("EXPLAIN ANALYZE SELECT COUNT(*) FROM {table} WHERE bucket = {k}");
                    let r = runtime.execute_query(&sql).expect("analyze");
                    assert_eq!(metric(&r, "rows_examined"), n);
                    assert_eq!(
                        metric(&r, "rows_matched"),
                        if k < 3 { (n + 2 - k) / 3 } else { 0 }
                    );
                    assert_eq!(metric(&r, "resident_rows"), n);
                    assert_eq!(metric(&r, "decoded_rows"), 0);
                    assert_eq!(metric(&r, "actual_rows"), 1);
                    assert_eq!(metric(&r, "logical_page_reads"), 0);
                    assert_eq!(metric(&r, "page_cache_hits"), 0);
                    assert_eq!(metric(&r, "file_page_reads"), 0);
                }
            });
        }
    });
}

#[test]
fn row_security_hides_physical_scan_counts() {
    let runtime = RedDBRuntime::memory_only().expect("runtime");
    for sql in [
        "CREATE TABLE scoped_rows (bucket INT)",
        "INSERT INTO scoped_rows (bucket) VALUES (1),(2),(2)",
        "CREATE POLICY visible ON scoped_rows FOR SELECT USING (bucket = 1)",
        "ALTER TABLE scoped_rows ENABLE ROW LEVEL SECURITY",
    ] {
        runtime.execute_query(sql).expect(sql);
    }
    let r = runtime
        .execute_query("EXPLAIN ANALYZE SELECT COUNT(*) FROM scoped_rows WHERE bucket = 1")
        .expect("analyze");
    assert_eq!(metric(&r, "actual_rows"), 1);
    for name in [
        "rows_examined",
        "rows_matched",
        "resident_rows",
        "decoded_rows",
        "logical_page_reads",
        "page_cache_hits",
        "file_page_reads",
    ] {
        assert_eq!(r.result.records[0].get(name), Some(&Value::Null), "{name}");
    }
}

#[test]
fn filtered_count_rechecks_expiry_after_insert_and_reopen() {
    let directory = tempfile::tempdir().expect("temporary directory");
    for paged in [false, true] {
        let options = RedDBOptions::persistent(directory.path().join(format!("ttl-{paged}.rdb")))
            .with_bounded_disk_residency(paged);
        let count = |rt: &RedDBRuntime| {
            let result = rt
                .execute_query("EXPLAIN ANALYZE SELECT COUNT(*) FROM events WHERE bucket=7")
                .expect("count");
            metric(&result, "rows_matched")
        };
        {
            let rt = RedDBRuntime::with_options(options.clone()).expect("create");
            rt.execute_query("CREATE TABLE events (bucket INT)")
                .expect("table");
            rt.execute_query("INSERT INTO events (bucket) VALUES (7),(8)")
                .expect("rows");
            assert_eq!(count(&rt), 1);
            rt.execute_query(
                "INSERT INTO events (bucket, _expires_at) VALUES (7,1),(7,4102444800000)",
            )
            .expect("expired and live rows");
            assert_eq!(count(&rt), 2);
            rt.flush().expect("flush");
        }
        let rt = RedDBRuntime::with_options(options).expect("reopen");
        assert_eq!(count(&rt), 2);
    }
}

#[test]
fn indexed_count_skips_expired_candidates() {
    let rt = RedDBRuntime::memory_only().expect("runtime");
    for stmt in [
        "CREATE TABLE events (id INT PRIMARY KEY, bucket INT)",
        "INSERT INTO events (id,bucket) VALUES (1,7)",
        "INSERT INTO events (id,bucket,_expires_at) VALUES (2,7,1)",
    ] {
        rt.execute_query(stmt).expect(stmt);
    }
    for (id, expected) in [(1, 1), (2, 0)] {
        let result = rt
            .execute_query(&format!(
                "SELECT COUNT(*) AS n FROM events WHERE id={id} AND bucket=7"
            ))
            .expect("indexed count");
        assert_eq!(
            result.result.records[0].get("n"),
            Some(&Value::Integer(expected))
        );
    }
}

#[test]
fn reopened_paged_count_reports_decodes_even_on_cache_hits() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let options = RedDBOptions::persistent(directory.path().join("paged.rdb"))
        .with_bounded_disk_residency(true)
        .with_memory_budget(64 << 20);
    {
        let runtime = RedDBRuntime::with_options(options.clone()).expect("create");
        runtime
            .execute_query("CREATE TABLE counts (bucket INT)")
            .expect("table");
        runtime
            .execute_query("INSERT INTO counts (bucket) VALUES (1),(2),(1),(NULL)")
            .expect("rows");
        runtime.flush().expect("checkpoint");
    }
    let runtime = RedDBRuntime::with_options(options).expect("reopen");
    for attempt in 0..2 {
        let r = runtime
            .execute_query("EXPLAIN ANALYZE SELECT COUNT(*) FROM counts WHERE bucket = 1")
            .expect("analyze");
        assert_eq!(metric(&r, "rows_examined"), 4);
        assert_eq!(metric(&r, "decoded_rows"), 4);
        assert_eq!(metric(&r, "resident_rows"), 0);
        assert_eq!(metric(&r, "rows_matched"), 2);
        assert_eq!(
            metric(&r, "page_size_bytes"),
            reddb_file::PAGED_PAGE_SIZE as u64
        );
        assert!(metric(&r, "logical_page_reads") > 0);
        if attempt == 1 {
            assert!(metric(&r, "page_cache_hits") > 0);
        }
        assert!(metric(&r, "page_cache_hits") + metric(&r, "file_page_reads") > 0);
    }
}

#[test]
fn pager_attributes_one_file_read_and_one_cache_hit_to_separate_scopes() {
    use reddb_engine::storage::scan_metrics::capture;
    use reddb_server::storage::engine::{pager::Pager, PageType};

    let directory = tempfile::tempdir().expect("temporary directory");
    let file = directory.path().join("pages.rdb");
    let id = {
        let pager = Pager::open_default(&file).expect("create pager");
        let page = pager
            .allocate_page(PageType::BTreeLeaf)
            .expect("allocate leaf");
        let id = page.page_id();
        pager.write_page(id, page).expect("initialize leaf");
        pager.flush().expect("flush new page");
        id
    };
    // The list of recently used pages, which would be loaded on open.
    std::fs::remove_file(directory.path().join("pages.rdb.warmup")).expect("remove warmup list");
    let pager = Pager::open_default(&file).expect("reopen pager with a new cache");
    let (warm, cold) = capture(|| {
        pager.read_page(id).expect("cold leaf");
        let (_, inner) = capture(|| pager.read_page(id).expect("cached leaf"));
        inner
    });
    assert_eq!(
        (
            cold.logical_page_reads,
            cold.page_cache_hits,
            cold.file_page_reads
        ),
        (1, 0, 1)
    );
    assert_eq!(
        (
            warm.logical_page_reads,
            warm.page_cache_hits,
            warm.file_page_reads
        ),
        (1, 1, 0)
    );
}

#[cfg(not(target_arch = "wasm32"))]
#[test]
fn sealed_counts_keep_sql_visibility_and_fallback() {
    let rt = RedDBRuntime::memory_only().expect("runtime");
    rt.execute_query("CREATE TABLE events (id INT, bucket INT)")
        .unwrap();
    let manager = rt.db().store().get_collection("events").unwrap();
    for start in [0, 3] {
        rt.execute_query(&format!(
            "INSERT INTO events (id,bucket) VALUES ({start},7),({},8),({},7)",
            start + 1,
            start + 2
        ))
        .unwrap();
        manager.seal_current().unwrap();
    }
    rt.execute_query("INSERT INTO events (id,bucket) VALUES (6,7)")
        .unwrap();
    let count = |expected| {
        let r = rt
            .execute_query("SELECT COUNT(*) AS n FROM events WHERE bucket=7")
            .unwrap();
        assert_eq!(
            r.result.records[0].get("n"),
            Some(&Value::Integer(expected))
        );
        let r = rt
            .execute_query("EXPLAIN ANALYZE SELECT COUNT(*) FROM events WHERE bucket=7")
            .unwrap();
        assert_eq!(metric(&r, "rows_matched"), expected as u64);
    };
    count(5);
    rt.execute_query("BEGIN").unwrap();
    rt.execute_query("UPDATE events SET bucket=7 WHERE id=1")
        .unwrap();
    count(6);
    rt.execute_query("ROLLBACK").unwrap();
    count(5);
    rt.execute_query("INSERT INTO events (id,bucket) VALUES (7,NULL)")
        .unwrap();
    count(5);
    rt.execute_query("INSERT INTO events (id,bucket,_expires_at) VALUES (8,7,1)")
        .unwrap();
    count(5);
}

#[cfg(not(target_arch = "wasm32"))]
#[test]
fn parallel_count_captures_growing_and_sealed_together() {
    use std::sync::{mpsc, Barrier};
    if rayon::current_num_threads() < 2 {
        return;
    }
    let rt = RedDBRuntime::memory_only().unwrap();
    rt.execute_query("CREATE TABLE events (bucket INT)")
        .unwrap();
    let manager = rt.db().store().get_collection("events").unwrap();
    let mut first_id = None;
    for i in 0..3 {
        rt.execute_query(&format!("INSERT INTO events (bucket) VALUES ({i})"))
            .unwrap();
        if i == 0 {
            manager.for_each_entity(|row| {
                first_id = Some(row.id);
                false
            });
        }
        if i < 2 {
            manager.seal_current().unwrap();
        }
    }
    // Only pause a row in the first sealed segment, so sealing the growing
    // segment can proceed while the worker holds that row's read lock.
    let first_id = first_id.unwrap();
    let (entered, waiting) = mpsc::channel();
    let resumed = Barrier::new(2);
    std::thread::scope(|scope| {
        let scan = scope.spawn(|| {
            manager.try_parallel_resident_count(|| {
                |row| {
                    if row.id == first_id {
                        entered.send(()).unwrap();
                        resumed.wait();
                    }
                    Some(true)
                }
            })
        });
        waiting
            .recv_timeout(std::time::Duration::from_secs(10))
            .unwrap();
        let sealed = manager.seal_current();
        resumed.wait();
        sealed.unwrap();
        let (counts, complete) = scan.join().unwrap().unwrap();
        assert!(complete);
        assert_eq!((counts.resident, counts.matched), (3, 3));
    });
}
