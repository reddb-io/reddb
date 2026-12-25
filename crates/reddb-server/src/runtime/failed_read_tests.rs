//! One read that the disk does not answer fails its statement and nothing after
//! it, not even another read of the same page (B-970).
use crate::storage::engine::pager::with_one_failed_pager_read;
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
        let (first, failed_read) = with_one_failed_pager_read(|| number(&runtime, &sql));
        failed += usize::from(failed_read);
        match first {
            // The page was in memory, or another way to the row had it.
            Ok(n) => assert_eq!(n, Some(id * 3), "{sql}"),
            Err(error) => assert!(error.contains("injected failed read"), "{sql}: {error}"),
        }
        assert_eq!(number(&runtime, &sql), Ok(Some(id * 3)), "again: {sql}");
    }
    assert!(failed > 0, "no statement needed the disk");

    // The rest of the table, whose pages are not in memory yet.
    let count = "SELECT COUNT(*) AS n FROM numbers WHERE n >= 0";
    let (first, failed_read) = with_one_failed_pager_read(|| number(&runtime, count));
    assert!(failed_read, "the count did not need the disk");
    if let Ok(n) = first {
        assert_eq!(n, Some(ROWS));
    }
    assert_eq!(number(&runtime, count), Ok(Some(ROWS)));

    for id in (100..ROWS).step_by(1_999) {
        let update = format!("UPDATE numbers SET n = -1 WHERE id = {id}");
        let read = format!("SELECT n FROM numbers WHERE id = {id}");
        let (first, _) = with_one_failed_pager_read(|| runtime.execute_query(&update));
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
