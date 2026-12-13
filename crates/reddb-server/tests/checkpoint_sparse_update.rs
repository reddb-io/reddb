//! A small committed update must not reread an entire unchanged payload history.
use reddb_server::runtime::mvcc::set_current_connection_id;
use reddb_server::{RedDBOptions, RedDBRuntime, StorageDeployPreset};
use std::path::Path;

fn paged_options(path: &Path) -> RedDBOptions {
    RedDBOptions::persistent(path)
        .with_storage_profile(StorageDeployPreset::Serverless.selection())
        .expect("paged profile")
}

fn open_paged(path: &Path) -> RedDBRuntime {
    RedDBRuntime::with_options(paged_options(path)).expect("runtime")
}

fn exec(rt: &RedDBRuntime, sql: &str) {
    rt.execute_query(sql).expect(sql);
}

fn seed_payload_table(rt: &RedDBRuntime, table: &str, unique_idx: Option<&str>, fill: &str) {
    exec(rt, "SET CONFIG runtime.mvcc.autovacuum.enabled = false");
    exec(
        rt,
        &format!("CREATE TABLE {table} (id INT, n INT, payload TEXT)"),
    );
    if let Some(idx) = unique_idx {
        exec(rt, &format!("CREATE UNIQUE INDEX {idx} ON {table} (id)"));
    }
    let payload = fill.repeat(4096);
    for batch in 0..10 {
        let rows = (batch * 100..(batch + 1) * 100)
            .map(|id| format!("({id},0,'{payload}')"))
            .collect::<Vec<_>>()
            .join(",");
        exec(
            rt,
            &format!("INSERT INTO {table} (id,n,payload) VALUES {rows}"),
        );
    }
}

fn collection_root(rt: &RedDBRuntime, name: &str) -> u32 {
    let page = rt
        .db()
        .store()
        .pager()
        .unwrap()
        .read_manifest_page()
        .unwrap();
    let data = &page.as_bytes()[reddb_server::storage::engine::HEADER_SIZE..];
    let header = reddb_file::decode_native_paged_metadata_header(data)
        .unwrap()
        .unwrap();
    let mut pos = reddb_file::METADATA_HEADER_BYTES;
    for _ in 0..header.collection_count {
        let entry = reddb_file::decode_native_paged_collection_root(data, &mut pos).unwrap();
        if entry.collection == name {
            return entry.root_page;
        }
    }
    panic!("collection {name} missing from published catalog");
}

fn checkpoint_reads(rt: &RedDBRuntime, phase: &str) -> (u64, u64) {
    let pager = rt.db().store().pager().unwrap().clone();
    let before = pager.cache_stats();
    rt.checkpoint().expect(phase);
    let after = pager.cache_stats();
    (
        after.hits + after.misses - before.hits - before.misses,
        after.misses - before.misses,
    )
}

fn assert_n(rt: &RedDBRuntime, sql: &str, expected: &str) {
    let res = rt.execute_query(sql).expect(sql);
    assert_eq!(res.result.records.len(), 1);
    assert_eq!(
        res.result.records[0].get("n").expect("n").to_string(),
        expected
    );
}

fn assert_index_seek(rt: &RedDBRuntime, sql: &str) {
    let plan = rt.execute_query(sql).expect(sql);
    assert!(plan
        .result
        .records
        .iter()
        .any(|r| r.get("op") == Some(&reddb_types::Value::text("index_seek"))));
}

#[test]
fn unrelated_wal_cache_pressure_does_not_disable_later_sparse_updates() {
    qualify_wal_cache_pressure_order(true);
}

#[test]
fn later_unrelated_wal_pressure_preserves_earlier_sparse_updates() {
    qualify_wal_cache_pressure_order(false);
}

fn qualify_wal_cache_pressure_order(pressure_before_payload: bool) {
    let dir = tempfile::tempdir().expect("temporary database");
    let path = dir.path().join("pressure.rdb");
    let rt = open_paged(&path);
    seed_payload_table(&rt, "pressure_payload", Some("pressure_payload_id"), "p");
    exec(&rt, "CREATE TABLE pressure_noise (id INT, n INT)");
    let noise = (0..1100)
        .map(|id| format!("({id},0)"))
        .collect::<Vec<_>>()
        .join(",");
    exec(
        &rt,
        &format!("INSERT INTO pressure_noise (id,n) VALUES {noise}"),
    );
    rt.checkpoint().expect("baseline");

    let root_before = collection_root(&rt, "pressure_payload");
    let updates = if pressure_before_payload {
        [
            "UPDATE pressure_noise SET n=1",
            "UPDATE pressure_payload SET n=1256 WHERE id=2",
        ]
    } else {
        [
            "UPDATE pressure_payload SET n=1256 WHERE id=2",
            "UPDATE pressure_noise SET n=1",
        ]
    };
    for q in updates {
        exec(&rt, q);
    }
    let (reads, _) = checkpoint_reads(&rt, "checkpoint under pressure");
    assert_eq!(
        collection_root(&rt, "pressure_payload"),
        root_before,
        "unrelated WAL pressure rebuilt payload tree ({reads} reads)"
    );
    drop(rt);
    let recovered = open_paged(&path);
    assert_n(
        &recovered,
        "SELECT n FROM pressure_payload WHERE id=2",
        "1256",
    );
    assert_n(
        &recovered,
        "SELECT n FROM pressure_noise WHERE id=1099",
        "1",
    );
}

#[test]
fn sparse_checkpoint_with_pending_writer_survives_process_exit() {
    const CHILD_PATH: &str = "REDDB_TEST_PENDING_SPARSE_CHECKPOINT_PATH";
    if let Some(path) = std::env::var_os(CHILD_PATH) {
        let rt = open_paged(Path::new(&path));
        seed_payload_table(&rt, "crash_payload", Some("crash_payload_id"), "c");
        rt.checkpoint().expect("baseline");
        set_current_connection_id(401);
        exec(&rt, "BEGIN");
        exec(&rt, "UPDATE crash_payload SET n=9999 WHERE id=1");
        set_current_connection_id(402);
        exec(&rt, "UPDATE crash_payload SET n=1255 WHERE id=2");
        assert!(checkpoint_reads(&rt, "durable projection").0 < 128);
        std::process::exit(73);
    }
    let dir = tempfile::tempdir().expect("crash fixture");
    let path = dir.path().join("crash.rdb");
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "sparse_checkpoint_with_pending_writer_survives_process_exit",
            "--nocapture",
        ])
        .env(CHILD_PATH, &path)
        .output()
        .expect("crash child");
    assert_eq!(
        output.status.code(),
        Some(73),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let rt = open_paged(&path);
    assert_n(&rt, "SELECT n FROM crash_payload WHERE id=1", "0");
    assert_n(&rt, "SELECT n FROM crash_payload WHERE id=2", "1255");
    assert_index_seek(&rt, "EXPLAIN SELECT * FROM crash_payload WHERE id=2");
}

#[test]
fn sparse_checkpoint_tracks_pending_commit_and_rollback_without_scanning_history() {
    struct ClearConnection;
    impl Drop for ClearConnection {
        fn drop(&mut self) {
            reddb_server::runtime::mvcc::clear_current_connection_id();
        }
    }
    let _guard = ClearConnection;
    let dir = tempfile::tempdir().expect("temporary database");
    let path = dir.path().join("pending.rdb");
    {
        let rt = open_paged(&path);
        seed_payload_table(&rt, "pending_payload", Some("pending_payload_id"), "p");
        rt.checkpoint().expect("baseline");
    }
    let rt = open_paged(&path);
    exec(&rt, "SET CONFIG runtime.mvcc.autovacuum.enabled = false");
    let bounded = |phase: &str, limit: u64| {
        let (reads, misses) = checkpoint_reads(&rt, phase);
        eprintln!("{phase}: {reads} page reads, {misses} cache misses");
        assert!(
            reads < limit,
            "{phase} scanned unchanged history: {reads} page reads"
        );
    };

    set_current_connection_id(101);
    exec(&rt, "BEGIN");
    exec(&rt, "UPDATE pending_payload SET n=9 WHERE id=1");
    set_current_connection_id(202);
    exec(&rt, "UPDATE pending_payload SET n=2 WHERE id=2");
    bounded("committed row beside pending row", 320);
    set_current_connection_id(101);
    exec(&rt, "ROLLBACK");
    set_current_connection_id(202);
    bounded("rollback visibility", 128);

    set_current_connection_id(303);
    exec(&rt, "BEGIN");
    exec(&rt, "UPDATE pending_payload SET n=3 WHERE id=3");
    set_current_connection_id(202);
    bounded("second pending row", 128);
    set_current_connection_id(303);
    exec(&rt, "COMMIT");
    set_current_connection_id(202);
    bounded("committed visibility without a new row mutation", 128);
    drop(rt);
    reddb_server::runtime::mvcc::clear_current_connection_id();

    let recovered = open_paged(&path);
    for (id, expected) in [(1, "0"), (2, "2"), (3, "3")] {
        assert_n(
            &recovered,
            &format!("SELECT n FROM pending_payload WHERE id={id}"),
            expected,
        );
    }
    assert_index_seek(
        &recovered,
        "EXPLAIN SELECT * FROM pending_payload WHERE id=2",
    );
}

#[test]
fn one_committed_update_checkpoints_a_bounded_set_of_pages() {
    let dir = tempfile::tempdir().expect("temporary database");
    let path = dir.path().join("data.rdb");
    let payload = "x".repeat(4096);
    {
        let rt = open_paged(&path);
        seed_payload_table(&rt, "checkpoint_payload", None, "x");
        rt.checkpoint().expect("initial checkpoint");
        exec(&rt, "UPDATE checkpoint_payload SET n = 1 WHERE id = 1");
        let (reads, _) = checkpoint_reads(&rt, "updated checkpoint");
        assert!(reads < 128, "one updated row caused {reads} page reads");
        eprintln!("single committed update checkpoint page reads: {reads}");
    }
    let recovered = open_paged(&path);
    let read = recovered
        .execute_query("SELECT n, payload FROM checkpoint_payload WHERE id = 1")
        .expect("recovered row");
    assert_eq!(read.result.records.len(), 1);
    assert_eq!(read.result.records[0].get("n").unwrap().to_string(), "1");
    assert_eq!(
        read.result.records[0].get("payload").unwrap(),
        &reddb_types::Value::text(payload)
    );
}

#[test]
fn open_and_rolled_back_changes_stay_out_of_the_durable_projection() {
    let dir = tempfile::tempdir().expect("temporary database");
    let path = dir.path().join("data.rdb");
    let rt = open_paged(&path);
    for q in [
        "SET CONFIG runtime.mvcc.autovacuum.enabled = false",
        "CREATE TABLE checkpoint_payload (id INT, n INT, payload TEXT)",
        "INSERT INTO checkpoint_payload (id, n, payload) VALUES (1, 0, 'original')",
    ] {
        exec(&rt, q);
    }
    rt.checkpoint().unwrap();
    exec(&rt, "BEGIN");
    exec(&rt, "UPDATE checkpoint_payload SET n = 1 WHERE id = 1");
    rt.checkpoint().unwrap();
    exec(&rt, "ROLLBACK");
    rt.checkpoint().unwrap();
    assert_n(&rt, "SELECT n FROM checkpoint_payload WHERE id = 1", "0");
    exec(&rt, "BEGIN");
    exec(&rt, "UPDATE checkpoint_payload SET n = 2 WHERE id = 1");
    exec(&rt, "COMMIT");
    rt.checkpoint().unwrap();
    drop(rt);
    assert_n(
        &open_paged(&path),
        "SELECT n FROM checkpoint_payload WHERE id = 1",
        "2",
    );
}

#[cfg(debug_assertions)]
#[test]
fn sparse_root_crash_worker() {
    use reddb_server::storage::engine::PageType;
    let Some(path) = std::env::var_os("REDDB_SPARSE_ROOT_CRASH_PATH") else {
        return;
    };
    let path = std::path::PathBuf::from(path);
    let rt = open_paged(&path);
    exec(&rt, "SET CONFIG runtime.mvcc.autovacuum.enabled = false");
    exec(
        &rt,
        "CREATE TABLE checkpoint_payload (id INT, n INT, payload TEXT)",
    );
    let mut count = 0;
    for id in 1..500 {
        exec(
            &rt,
            &format!(
                "INSERT INTO checkpoint_payload (id, n, payload) VALUES ({id}, 0, 'retained-row')"
            ),
        );
        rt.checkpoint().unwrap();
        let page = rt
            .db()
            .store()
            .pager()
            .unwrap()
            .read_page(collection_root(&rt, "checkpoint_payload"))
            .unwrap();
        assert_eq!(page.page_type().unwrap(), PageType::BTreeLeaf);
        if page.header().unwrap().free_space() < 512 {
            count = id;
            break;
        }
    }
    assert!(count > 1, "no near-full leaf found");
    std::fs::write(path.with_extension("rows"), count.to_string()).unwrap();
    const CRASH: &str = "REDDB_TEST_CHECKPOINT_EXIT_AFTER_SPARSE_ROOT_CHANGE";
    for revision in 1..50 {
        exec(
            &rt,
            &format!("UPDATE checkpoint_payload SET n = {revision} WHERE id = 1"),
        );
        std::fs::write(path.with_extension("expected"), revision.to_string()).unwrap();
        std::env::set_var(CRASH, "checkpoint_payload");
        rt.checkpoint().unwrap();
        std::env::remove_var(CRASH);
    }
    panic!("sparse projection did not reach the root-change crash point");
}

#[cfg(debug_assertions)]
#[test]
fn interrupted_sparse_root_publication_preserves_all_acknowledged_rows() {
    let dir = tempfile::tempdir().expect("temporary database");
    let path = dir.path().join("data.rdb");
    let status = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "sparse_root_crash_worker", "--nocapture"])
        .env("REDDB_SPARSE_ROOT_CRASH_PATH", &path)
        .status()
        .expect("crash worker");
    assert_eq!(
        status.code(),
        Some(176),
        "root-change crash point was not reached"
    );
    let expected = std::fs::read_to_string(path.with_extension("expected")).unwrap();
    let count = std::fs::read_to_string(path.with_extension("rows")).unwrap();
    let recovered = open_paged(&path);
    assert_n(
        &recovered,
        "SELECT n FROM checkpoint_payload WHERE id = 1",
        &expected,
    );
    let rows = recovered
        .execute_query("SELECT COUNT(*) AS total FROM checkpoint_payload")
        .unwrap();
    assert_eq!(
        rows.result.records[0].get("total").unwrap().to_string(),
        count
    );
}

#[test]
fn exhausted_tracking_falls_back_then_resumes_after_publication() {
    let dir = tempfile::tempdir().expect("temporary database");
    let rt = open_paged(&dir.path().join("data.rdb"));
    seed_payload_table(&rt, "checkpoint_payload", None, "x");
    rt.checkpoint().unwrap();
    for revision in 1..=260 {
        exec(
            &rt,
            &format!("UPDATE checkpoint_payload SET n = {revision} WHERE id = 1"),
        );
    }
    rt.checkpoint().expect("conservative checkpoint");
    exec(&rt, "UPDATE checkpoint_payload SET n = 261 WHERE id = 1");
    let (reads, _) = checkpoint_reads(&rt, "sparse tracking resumed");
    assert!(reads < 128, "tracking did not resume: {reads} reads");
    assert_n(&rt, "SELECT n FROM checkpoint_payload WHERE id = 1", "261");
}

#[test]
fn same_collection_pending_pressure_keeps_checkpoint_incremental() {
    let dir = tempfile::tempdir().expect("temporary database");
    let path = dir.path().join("same-collection.rdb");
    let rt = open_paged(&path);
    exec(&rt, "SET CONFIG runtime.mvcc.autovacuum.enabled = false");
    exec(
        &rt,
        "CREATE TABLE retained_payload (id INT, n INT, payload TEXT)",
    );
    exec(
        &rt,
        "CREATE UNIQUE INDEX retained_payload_id ON retained_payload (id)",
    );
    let mut seed = 0x7b3d_5961_a902_4c85_u64;
    let alphabet = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789.-";
    for batch in 0..40 {
        let values = (batch * 100..(batch + 1) * 100)
            .map(|id| {
                let payload: String = (0..4096)
                    .map(|_| {
                        seed ^= seed << 13;
                        seed ^= seed >> 7;
                        seed ^= seed << 17;
                        char::from(alphabet[(seed & 63) as usize])
                    })
                    .collect();
                format!("({id},0,'{payload}')")
            })
            .collect::<Vec<_>>()
            .join(",");
        exec(
            &rt,
            &format!("INSERT INTO retained_payload (id,n,payload) VALUES {values}"),
        );
    }
    rt.checkpoint().expect("baseline checkpoint");
    let pages = || {
        reddb_server::storage::engine::BTree::with_root(
            rt.db().store().pager().unwrap().clone(),
            collection_root(&rt, "retained_payload"),
        )
        .retired_pages()
        .expect("walk retained_payload tree")
    };
    let root_before = collection_root(&rt, "retained_payload");
    let before = pages();
    set_current_connection_id(941);
    exec(&rt, "BEGIN");
    exec(&rt, "UPDATE retained_payload SET n=9999 WHERE id=3999");
    set_current_connection_id(942);
    let changed = rt
        .execute_query("UPDATE retained_payload SET n=1258 WHERE id<1100")
        .unwrap();
    assert_eq!(changed.affected_rows, 1100);
    rt.checkpoint().expect("checkpoint with pending writer");
    // An incremental batch may split the root. The previous root must remain
    // reachable and the unchanged majority of the tree must stay in place.
    let after: std::collections::HashSet<_> = pages().into_iter().collect();
    let reused = before.iter().filter(|id| after.contains(id)).count();
    assert!(
        after.contains(&root_before),
        "lost root {root_before}, reused {reused}/{}",
        before.len()
    );
    assert!(
        reused > before.len() / 2,
        "reused {reused}/{} pages",
        before.len()
    );
    set_current_connection_id(941);
    exec(&rt, "ROLLBACK");
    set_current_connection_id(0);
    drop(rt);
    let recovered = open_paged(&path);
    assert_n(
        &recovered,
        "SELECT n FROM retained_payload WHERE id=1099",
        "1258",
    );
    assert_n(
        &recovered,
        "SELECT n FROM retained_payload WHERE id=3999",
        "0",
    );
}

#[test]
fn deferred_rows_of_an_open_transaction_survive_process_exit() {
    use std::collections::BTreeMap;
    const CHILD_PATH: &str = "REDDB_TEST_DEFERRED_ROWS_PATH";
    const CHILD_COMMITS: &str = "REDDB_TEST_DEFERRED_ROWS_COMMIT";
    let bounded_open = |path: &Path| {
        RedDBRuntime::with_options(
            RedDBOptions::persistent(path)
                .with_memory_budget(256 * 1024 * 1024)
                .with_bounded_disk_residency(true),
        )
        .expect("runtime")
    };
    if let Some(path) = std::env::var_os(CHILD_PATH) {
        let commits = std::env::var_os(CHILD_COMMITS).is_some();
        let rt = bounded_open(Path::new(&path));
        exec(
            &rt,
            "CREATE TABLE deferred (id INTEGER PRIMARY KEY, grp INTEGER)",
        );
        exec(&rt, "CREATE INDEX deferred_grp ON deferred (grp)");
        for start in (0..3_000).step_by(500) {
            let values = (start..start + 500)
                .map(|id| format!("({id}, {})", id % 5))
                .collect::<Vec<_>>()
                .join(",");
            exec(
                &rt,
                &format!("INSERT INTO deferred (id, grp) VALUES {values}"),
            );
        }
        rt.checkpoint().unwrap();
        set_current_connection_id(61);
        exec(&rt, "BEGIN");
        exec(&rt, "UPDATE deferred SET grp = 7 WHERE id < 40");
        exec(&rt, "DELETE FROM deferred WHERE id >= 100 AND id < 110");
        set_current_connection_id(62);
        exec(
            &rt,
            "UPDATE deferred SET grp = 3 WHERE id >= 200 AND id < 220",
        );
        rt.checkpoint().unwrap();
        exec(&rt, "UPDATE deferred SET grp = 4 WHERE id = 300");
        rt.checkpoint().unwrap();
        if commits {
            set_current_connection_id(61);
            exec(&rt, "COMMIT");
        }
        std::process::exit(73);
    }
    for commits in [false, true] {
        let dir = tempfile::tempdir().expect("crash fixture");
        let path = dir.path().join("deferred.rdb");
        let mut child = std::process::Command::new(std::env::current_exe().unwrap());
        child
            .args([
                "--exact",
                "deferred_rows_of_an_open_transaction_survive_process_exit",
                "--nocapture",
            ])
            .env(CHILD_PATH, &path);
        if commits {
            child.env(CHILD_COMMITS, "1");
        }
        let output = child.output().expect("crash child");
        assert_eq!(
            output.status.code(),
            Some(73),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );

        let mut model: BTreeMap<i64, i64> = (0..3_000).map(|id| (id, id % 5)).collect();
        for id in 200..220 {
            model.insert(id, 3);
        }
        model.insert(300, 4);
        if commits {
            for id in 0..40 {
                model.insert(id, 7);
            }
            for id in 100..110 {
                model.remove(&id);
            }
        }
        let integer = |v: Option<&reddb_types::Value>| match v {
            Some(reddb_types::Value::Integer(n)) => *n,
            Some(reddb_types::Value::UnsignedInteger(n)) => *n as i64,
            other => panic!("expected an integer, got {other:?}"),
        };
        let check = |rt: &RedDBRuntime, phase: &str| {
            let walked: BTreeMap<_, _> = rt
                .execute_query("SELECT id, grp FROM deferred")
                .unwrap()
                .result
                .records
                .iter()
                .map(|r| (integer(r.get("id")), integer(r.get("grp"))))
                .collect();
            assert_eq!(walked, model, "commit={commits} {phase}");
            for grp in [0, 1, 2, 3, 4, 7] {
                let mut indexed: Vec<_> = rt
                    .execute_query(&format!("SELECT id FROM deferred WHERE grp = {grp}"))
                    .unwrap()
                    .result
                    .records
                    .iter()
                    .map(|r| integer(r.get("id")))
                    .collect();
                indexed.sort_unstable();
                let expected: Vec<_> = model
                    .iter()
                    .filter(|(_, g)| **g == grp)
                    .map(|(id, _)| *id)
                    .collect();
                assert_eq!(indexed, expected, "commit={commits} {phase}: grp={grp}");
            }
            for id in [5, 105, 205, 300] {
                let found = rt
                    .execute_query(&format!("SELECT grp FROM deferred WHERE id = {id}"))
                    .unwrap()
                    .result
                    .records
                    .first()
                    .map(|r| integer(r.get("grp")));
                assert_eq!(
                    found,
                    model.get(&id).copied(),
                    "commit={commits} {phase}: id={id}"
                );
            }
        };
        let recovered = bounded_open(&path);
        check(&recovered, "after recovery");
        recovered.checkpoint().unwrap();
        check(&recovered, "after the first checkpoint");
        drop(recovered);
        check(&bounded_open(&path), "after a clean reopen");
    }
}
