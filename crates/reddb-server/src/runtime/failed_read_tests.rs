//! One read that the disk does not answer fails its statement and nothing after
//! it, not even another read of the same page (B-970).
use crate::storage::engine::pager::with_failed_pager_reads;
use crate::{RedDBOptions, RedDBRuntime};
use reddb_types::Value;

const ROWS: i64 = 20_000;

fn number(runtime: &RedDBRuntime, sql: &str) -> Result<Option<i64>, String> {
    let answer = runtime.execute_query(sql).map_err(|e| e.to_string())?;
    let record = answer.result.records.first();
    Ok(record.map(|record| match record.get("n") {
        Some(Value::Integer(n)) | Some(Value::BigInt(n)) => *n,
        Some(Value::UnsignedInteger(n)) => *n as i64,
        other => panic!("{sql}: {other:?}"),
    }))
}

#[test]
fn a_failed_read_fails_one_statement_only() {
    let directory = tempfile::tempdir().expect("directory");
    let path = directory.path().join("reads.rdb");
    let options = RedDBOptions::persistent(&path)
        .with_memory_budget(1024 * 1024 * 1024)
        .with_bounded_disk_residency(true);
    let runtime = RedDBRuntime::with_options(options.clone()).expect("open");
    runtime
        .execute_query("CREATE TABLE numbers (id INTEGER PRIMARY KEY, n INTEGER, note TEXT)")
        .expect("table");
    let note = "x".repeat(200);
    for start in (0..ROWS).step_by(1_000) {
        let rows: Vec<_> = (start..start + 1_000)
            .map(|id| format!("({id}, {}, '{note}')", id * 3))
            .collect();
        let sql = format!(
            "INSERT INTO numbers (id, n, note) VALUES {}",
            rows.join(", ")
        );
        runtime.execute_query(&sql).expect("rows");
    }
    runtime.checkpoint().expect("checkpoint");
    drop(runtime);
    // Without the list of recently used pages, none is loaded at the start.
    let _ = std::fs::remove_file(crate::storage::engine::pager_warmup::warmup_manifest_path(
        &path,
    ));
    let mut runtime = RedDBRuntime::with_options(options).expect("reopen");
    runtime.stop_background_tasks_for_test();

    let mut failed = 0;
    for id in (0..ROWS).step_by(397) {
        let sql = format!("SELECT n FROM numbers WHERE id = {id}");
        let (first, failed_read) = with_failed_pager_reads(0, 1, || number(&runtime, &sql));
        failed += usize::from(failed_read);
        match first {
            // The page was in memory, or another way to the row had it.
            Ok(n) => assert_eq!(n, Some(id * 3), "{sql}"),
            Err(error) => assert!(error.contains("injected failed read"), "{sql}: {error}"),
        }
        assert_eq!(number(&runtime, &sql), Ok(Some(id * 3)), "again: {sql}");
    }
    assert!(failed > 0, "no statement needed the disk");

    // The whole table. Another thread may read it.
    let count = "SELECT COUNT(*) AS n FROM numbers WHERE n >= 0";
    let (first, _) = with_failed_pager_reads(0, 1, || number(&runtime, count));
    if let Ok(n) = first {
        assert_eq!(n, Some(ROWS));
    }
    assert_eq!(number(&runtime, count), Ok(Some(ROWS)));

    for id in (100..ROWS).step_by(1_999) {
        let update = format!("UPDATE numbers SET n = -1 WHERE id = {id}");
        let read = format!("SELECT n FROM numbers WHERE id = {id}");
        let (first, _) = with_failed_pager_reads(0, 1, || runtime.execute_query(&update));
        let expected = if first.is_ok() { -1 } else { id * 3 };
        assert_eq!(number(&runtime, &read), Ok(Some(expected)), "{update}");
        runtime.execute_query(&update).expect("again");
        assert_eq!(number(&runtime, &read), Ok(Some(-1)));
    }
    runtime
        .checkpoint()
        .expect("checkpoint after the failed reads");
    assert_eq!(
        number(&runtime, "SELECT n FROM numbers WHERE id = 99"),
        Ok(Some(297))
    );
}

/// A checkpoint changes pages in place. When the disk does not answer one read
/// before the first change, the checkpoint fails and the next one works. After
/// it, the checkpoint asks again. When the disk stays silent, no answer may be
/// wrong, and a restart repairs everything.
#[test]
fn a_failed_read_does_not_stop_the_checkpoints() {
    let directory = tempfile::tempdir().expect("directory");
    let first = directory.path().join("first");
    std::fs::create_dir(&first).expect("folder");
    let open = |folder: &std::path::Path| {
        let options = RedDBOptions::persistent(folder.join("reads.rdb"))
            .with_memory_budget(1024 * 1024 * 1024)
            .with_bounded_disk_residency(true);
        let mut runtime = RedDBRuntime::with_options(options).expect("open");
        runtime.stop_background_tasks_for_test();
        runtime
    };
    let runtime = open(&first);
    for sql in [
        "CREATE TABLE numbers (id INTEGER PRIMARY KEY, n INTEGER, note TEXT)",
        "CREATE INDEX numbers_n ON numbers (n) USING BTREE",
    ] {
        runtime.execute_query(sql).expect(sql);
    }
    let insert = |runtime: &RedDBRuntime, ids: std::ops::Range<i64>| {
        let rows: Vec<_> = ids
            .map(|id| format!("({id}, {}, '{}')", id * 7_919 % ROWS, "x".repeat(200)))
            .collect();
        let sql = format!(
            "INSERT INTO numbers (id, n, note) VALUES {}",
            rows.join(", ")
        );
        runtime.execute_query(&sql).expect("rows");
    };
    for start in (0..ROWS).step_by(1_000) {
        insert(&runtime, start..start + 1_000);
    }
    runtime.checkpoint().expect("checkpoint");
    drop(runtime);
    // Without the list of recently used pages, none is loaded at the start.
    let _ = std::fs::remove_file(crate::storage::engine::pager_warmup::warmup_manifest_path(
        &first.join("reads.rdb"),
    ));

    let check = |runtime: &RedDBRuntime, may_fail: bool, step: &str| {
        for (condition, expected) in [
            ("id >= 0", ROWS + 50),
            ("note = 'new'", 10),
            ("n = -5", 10),
            ("id >= 0 AND id < 100", 50),
        ] {
            let sql = format!("SELECT COUNT(*) AS n FROM numbers WHERE {condition}");
            match number(runtime, &sql) {
                Ok(n) => assert_eq!(n, Some(expected), "{step}: {sql}"),
                Err(error) => assert!(may_fail, "{step}: {sql}: {error}"),
            }
        }
    };
    let (mut survived, mut refused, mut stopped) = (0, 0, 0);
    let mut last = false;
    for before in (0..8).chain((8..).step_by(31)) {
        for times in [1, 4] {
            let step = format!("{times} failed after {before} reads");
            let folder = directory.path().join("copy");
            std::fs::create_dir(&folder).expect("folder");
            for file in std::fs::read_dir(&first).expect("files") {
                let file = file.expect("file");
                if file.file_type().expect("type").is_file() {
                    std::fs::copy(file.path(), folder.join(file.file_name())).expect("copy");
                }
            }
            let runtime = open(&folder);
            insert(&runtime, ROWS..ROWS + 100);
            for sql in [
                "DELETE FROM numbers WHERE id < 100 AND id % 2 = 0",
                "UPDATE numbers SET n = -5, note = 'new' WHERE id IN \
                 (101, 2001, 4001, 6001, 8001, 10001, 12001, 14001, 16001, 18001)",
            ] {
                runtime.execute_query(sql).expect(sql);
            }
            let (result, failed) = with_failed_pager_reads(before, times, || runtime.checkpoint());
            last |= !failed;
            eprintln!("STEP {step}: failed {failed}, {result:?}");
            if times == 1 || !failed {
                match result {
                    Ok(()) => survived += usize::from(failed),
                    Err(error) => {
                        assert!(failed, "{step}: {error}");
                        refused += 1;
                    }
                }
                check(&runtime, false, &step);
                insert(&runtime, ROWS + 100..ROWS + 101);
                runtime
                    .execute_query(&format!("DELETE FROM numbers WHERE id = {}", ROWS + 100))
                    .expect("delete");
                runtime
                    .checkpoint()
                    .unwrap_or_else(|error| panic!("{step}, the next checkpoint: {error}"));
                check(&runtime, false, &step);
            } else {
                stopped += usize::from(result.is_err());
                check(&runtime, result.is_err(), &step);
            }
            drop(runtime);
            check(&open(&folder), false, &format!("{step}, reopened"));
            std::fs::remove_dir_all(&folder).expect("remove");
        }
        if last {
            break;
        }
    }
    let seen = format!("{survived} went on, {refused} failed before a change, {stopped} stopped");
    println!("checkpoints: {seen}");
    assert!(survived > 0 && stopped > 0, "{seen}");
}
