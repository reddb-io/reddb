//! A row the checkpoint leaves out, because its transaction is open or rolled
//! back, does not turn a delta into a copy of the collection (B-169). Neither
//! does a row that is published as it is (B-538). A committed row without a WAL
//! proof still does.

use std::io::Write;
use std::sync::{Mutex, MutexGuard};

use reddb_server::api::DurabilityMode;
use reddb_server::runtime::mvcc::set_current_connection_id;
use reddb_server::storage::compact::scrub_paged;
use reddb_server::{RedDBOptions, RedDBRuntime};
use reddb_types::Value;

const PUBLISHED: u64 = 2_048;
/// More than one checkpoint batch, so the delta is prepared ahead.
const CHANGED: u64 = 1_024;

static LOG: Mutex<Vec<u8>> = Mutex::new(Vec::new());
static ONE_AT_A_TIME: Mutex<()> = Mutex::new(());

struct Capture;
impl Write for Capture {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        LOG.lock().expect("checkpoint log").extend_from_slice(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// The log is shared by the process: tests in this file take turns.
fn captured() -> MutexGuard<'static, ()> {
    let turn = ONE_AT_A_TIME
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    static START: std::sync::Once = std::sync::Once::new();
    START.call_once(|| {
        tracing_subscriber::fmt()
            .with_ansi(false)
            .with_max_level(tracing::Level::INFO)
            .with_writer(|| Capture)
            .init();
    });
    turn
}

fn open(path: &std::path::Path) -> RedDBRuntime {
    RedDBRuntime::with_options(
        RedDBOptions::persistent(path)
            .with_bounded_disk_residency(true)
            .with_memory_budget(1024 * 1024 * 1024)
            .with_durability_mode(DurabilityMode::Strict),
    )
    .expect("open")
}

fn run(runtime: &RedDBRuntime, connection: u64, sql: &str) {
    set_current_connection_id(connection);
    runtime
        .execute_query(sql)
        .unwrap_or_else(|error| panic!("{error}: {}", &sql[..sql.len().min(120)]));
}

fn notes(runtime: &RedDBRuntime, connection: u64, sql: &str) -> Vec<String> {
    set_current_connection_id(connection);
    let mut found: Vec<String> = runtime
        .execute_query(sql)
        .expect("read visible rows")
        .result
        .records
        .iter()
        .map(|record| match record.get("content") {
            Some(Value::Text(text)) => text.to_string(),
            other => panic!("content: {other:?}"),
        })
        .collect();
    found.sort();
    found
}

fn insert_rows(runtime: &RedDBRuntime, connection: u64, ids: std::ops::Range<u64>) {
    let rows: Vec<String> = ids.map(|id| format!("({id}, 'n_{id}')")).collect();
    run(
        runtime,
        connection,
        &format!("INSERT INTO c (id, content) VALUES {}", rows.join(",")),
    );
}

fn insert_samples(runtime: &RedDBRuntime, ids: std::ops::Range<u64>) {
    let rows: Vec<String> = ids
        .map(|id| format!("('idle', {id}, {})", 1_000 + id))
        .collect();
    run(
        runtime,
        1,
        &format!(
            "INSERT INTO c (metric, value, timestamp) VALUES {}",
            rows.join(",")
        ),
    );
}

/// Checkpoint, and return the log lines that report a copy of all of `c`.
fn whole_copies(runtime: &RedDBRuntime) -> Vec<String> {
    LOG.lock().expect("checkpoint log").clear();
    set_current_connection_id(1);
    runtime.checkpoint().expect("checkpoint");
    String::from_utf8_lossy(&LOG.lock().expect("checkpoint log"))
        .lines()
        .filter(|line| line.contains("collection=c ") && line.contains("whole collection"))
        .map(str::to_owned)
        .collect()
}

/// Close the store and check the trees, indexes and row counts it wrote.
fn close_and_scrub(runtime: RedDBRuntime, path: &std::path::Path) {
    let report = runtime.graceful_shutdown(false).expect("shutdown");
    assert!(report.final_checkpoint, "the last checkpoint did not run");
    drop(runtime);
    let scrub = scrub_paged(path).expect("scrub");
    assert!(
        scrub.trees.findings.is_empty(),
        "{:?}",
        scrub.trees.findings
    );
    assert!(scrub.assets_verified);
}

fn published_table(path: &std::path::Path) -> RedDBRuntime {
    let runtime = open(path);
    run(&runtime, 1, "CREATE TABLE c (id INTEGER, content TEXT)");
    for batch in 0..PUBLISHED / 256 {
        insert_rows(&runtime, 1, batch * 256..batch * 256 + 256);
    }
    whole_copies(&runtime);
    for batch in 0..CHANGED / 256 {
        let first = PUBLISHED + batch * 256;
        insert_rows(&runtime, 1, first..first + 256);
    }
    runtime
}

#[test]
fn one_row_of_an_open_transaction_does_not_copy_the_collection() {
    let _turn = captured();
    let dir = tempfile::tempdir().expect("fixture directory");
    let path = dir.path().join("open.rdb");
    let runtime = published_table(&path);
    run(&runtime, 2, "BEGIN");
    insert_rows(&runtime, 2, 900_000..900_001);
    let all = "SELECT content FROM c";
    let (committed, writer) = (notes(&runtime, 1, all), notes(&runtime, 2, all));
    assert_eq!(committed.len() as u64, PUBLISHED + CHANGED);
    let mut expected_writer = committed.clone();
    expected_writer.push("n_900000".into());
    expected_writer.sort();
    assert_eq!(writer, expected_writer);

    assert_eq!(whole_copies(&runtime), Vec::<String>::new());
    assert_eq!(notes(&runtime, 1, all), committed);
    assert_eq!(notes(&runtime, 2, all), writer);

    // The row left out must reach the next delta once it is committed.
    run(&runtime, 2, "COMMIT");
    assert_eq!(notes(&runtime, 1, all), writer);
    assert_eq!(whole_copies(&runtime), Vec::<String>::new());
    close_and_scrub(runtime, &path);
    assert_eq!(notes(&open(&path), 1, all), writer);
}

/// Closed with the transaction still open: its row must leave no trace.
#[test]
fn a_store_closed_with_the_transaction_open_scrubs_clean() {
    let _turn = captured();
    let dir = tempfile::tempdir().expect("fixture directory");
    let path = dir.path().join("left-open.rdb");
    let runtime = published_table(&path);
    let all = "SELECT content FROM c";
    let committed = notes(&runtime, 1, all);
    run(&runtime, 2, "BEGIN");
    insert_rows(&runtime, 2, 900_000..900_001);

    assert_eq!(whole_copies(&runtime), Vec::<String>::new());
    close_and_scrub(runtime, &path);
    assert_eq!(notes(&open(&path), 1, all), committed);
}

#[test]
fn a_rolled_back_row_does_not_copy_the_collection() {
    let _turn = captured();
    let dir = tempfile::tempdir().expect("fixture directory");
    let path = dir.path().join("rolled-back.rdb");
    let runtime = published_table(&path);
    let all = "SELECT content FROM c";
    let committed = notes(&runtime, 1, all);
    run(&runtime, 2, "BEGIN");
    insert_rows(&runtime, 2, 900_000..900_001);
    assert!(notes(&runtime, 2, all)
        .iter()
        .any(|note| note == "n_900000"));
    run(&runtime, 2, "ROLLBACK");

    assert_eq!(whole_copies(&runtime), Vec::<String>::new());
    assert_eq!(notes(&runtime, 1, all), committed);
    close_and_scrub(runtime, &path);
    assert_eq!(notes(&open(&path), 1, all), committed);
}

/// The old version of a row that an open transaction replaces is still
/// published as it was (B-538).
#[test]
fn one_row_replaced_by_an_open_transaction_does_not_copy_the_collection() {
    let _turn = captured();
    let dir = tempfile::tempdir().expect("fixture directory");
    let path = dir.path().join("replaced.rdb");
    let runtime = published_table(&path);
    let all = "SELECT content FROM c";
    let committed = notes(&runtime, 1, all);
    run(&runtime, 2, "BEGIN");
    run(
        &runtime,
        2,
        "UPDATE c SET content = 'replaced' WHERE id = 5",
    );
    let writer = notes(&runtime, 2, all);
    assert!(writer.iter().any(|note| note == "replaced"));

    assert_eq!(whole_copies(&runtime), Vec::<String>::new());
    assert_eq!(notes(&runtime, 1, all), committed);
    assert_eq!(notes(&runtime, 2, all), writer);

    // Both versions must reach the next delta once the change is committed.
    run(&runtime, 2, "COMMIT");
    assert_eq!(notes(&runtime, 1, all), writer);
    assert_eq!(whole_copies(&runtime), Vec::<String>::new());
    close_and_scrub(runtime, &path);
    assert_eq!(notes(&open(&path), 1, all), writer);
}

/// Maintenance loads a row from disk to remove it, and leaves it alone when a
/// statement is reading the collection. Nothing about the row changed (B-538).
#[test]
fn a_row_maintenance_could_not_remove_does_not_copy_the_collection() {
    let _turn = captured();
    let dir = tempfile::tempdir().expect("fixture directory");
    let path = dir.path().join("walked.rdb");
    let runtime = published_table(&path);
    let all = "SELECT content FROM c";
    let committed = notes(&runtime, 1, all);
    let manager = runtime
        .db()
        .store()
        .get_collection("c")
        .expect("collection");
    let mut ids = Vec::new();
    manager
        .try_for_each_entity(usize::MAX, |entity| {
            ids.push(entity.id);
            true
        })
        .expect("row ids");
    let on_disk = ids.into_iter().min().expect("a published row");
    assert!(manager.get_with(on_disk, |_| ()).is_none(), "not on disk");

    let mut asked = false;
    manager
        .try_for_each_entity(usize::MAX, |_| {
            // Part-way through the walk, on another thread as maintenance is.
            if !std::mem::replace(&mut asked, true) {
                let wait = std::time::Duration::from_millis(5);
                let removed = std::thread::scope(|scope| {
                    scope
                        .spawn(|| manager.delete_batch_between_walks(&[on_disk], wait))
                        .join()
                        .expect("maintenance")
                });
                assert!(removed.expect("removal").is_empty(), "nothing was walking");
            }
            true
        })
        .expect("walk");
    assert!(asked);
    assert!(manager.get_with(on_disk, |_| ()).is_some(), "not loaded");
    // The rows on disk are read through this reference, so it keeps the file open.
    drop(manager);

    assert_eq!(whole_copies(&runtime), Vec::<String>::new());
    assert_eq!(notes(&runtime, 1, all), committed);
    close_and_scrub(runtime, &path);
    assert_eq!(notes(&open(&path), 1, all), committed);
}

/// The list of changed rows has no room for one very large commit. It then
/// forgets the rows of that table, but not those of the others (B-1126).
#[test]
fn a_large_commit_does_not_copy_the_other_changed_tables() {
    let _turn = captured();
    let dir = tempfile::tempdir().expect("fixture directory");
    let path = dir.path().join("beside.rdb");
    let runtime = published_table(&path);
    // Long rows, so that their WAL records are not all kept in memory.
    let mut noise = 7u64;
    for first in (PUBLISHED + CHANGED..PUBLISHED + 2 * CHANGED).step_by(128) {
        let rows: Vec<String> = (first..first + 128)
            .map(|id| {
                let text: String = (0..400)
                    .map(|_| {
                        noise ^= noise << 13;
                        noise ^= noise >> 7;
                        noise ^= noise << 17;
                        format!("{noise:016x}")
                    })
                    .collect();
                format!("({id}, '{text}')")
            })
            .collect();
        run(
            &runtime,
            1,
            &format!("INSERT INTO c (id, content) VALUES {}", rows.join(",")),
        );
    }
    run(&runtime, 1, "CREATE TABLE large (id INTEGER, n INTEGER)");
    let rows: Vec<String> = (0..20_000).map(|id| format!("({id}, 1)")).collect();
    run(
        &runtime,
        1,
        &format!("INSERT INTO large (id, n) VALUES {}", rows.join(",")),
    );

    assert_eq!(whole_copies(&runtime), Vec::<String>::new());
    let all = "SELECT content FROM c";
    let committed = notes(&runtime, 1, all);
    assert_eq!(committed.len() as u64, PUBLISHED + 2 * CHANGED);
    close_and_scrub(runtime, &path);
    assert_eq!(notes(&open(&path), 1, all), committed);
}

fn published_points(path: &std::path::Path) -> RedDBRuntime {
    let runtime = open(path);
    run(&runtime, 1, "CREATE TIMESERIES c");
    for batch in 0..PUBLISHED / 256 {
        insert_samples(&runtime, batch * 256..batch * 256 + 256);
    }
    whole_copies(&runtime);
    for batch in 0..CHANGED / 256 {
        let first = PUBLISHED + batch * 256;
        insert_samples(&runtime, first..first + 256);
    }
    runtime
}

#[test]
fn proven_points_append_without_copying_the_collection() {
    let _turn = captured();
    let dir = tempfile::tempdir().expect("fixture directory");
    let path = dir.path().join("appended.rdb");
    let runtime = published_points(&path);
    assert_eq!(whole_copies(&runtime), Vec::<String>::new());
    close_and_scrub(runtime, &path);
    let rows = open(&path)
        .execute_query("SELECT value FROM c ORDER BY timestamp")
        .expect("read appended points")
        .result
        .records;
    assert_eq!(rows.len() as u64, PUBLISHED + CHANGED);
    for (i, row) in rows.iter().enumerate() {
        assert_eq!(row.get("value"), Some(&Value::Float(i as f64)));
    }
}

#[test]
fn deleting_a_published_point_stages_the_copy_before_publication() {
    let _turn = captured();
    let dir = tempfile::tempdir().expect("fixture directory");
    let path = dir.path().join("removed.rdb");
    let runtime = published_points(&path);
    run(&runtime, 1, "ALTER TABLE c SET APPEND_ONLY = false");
    run(&runtime, 1, "DELETE FROM c WHERE value = 0.0");
    let copies = whole_copies(&runtime);
    assert!(
        copies.iter().any(|line| line.contains("copied ahead")),
        "{copies:?}"
    );
    close_and_scrub(runtime, &path);
    let result = open(&path)
        .execute_query("SELECT value FROM c ORDER BY timestamp")
        .expect("read points after deletion")
        .result;
    assert_eq!(result.records.len() as u64, PUBLISHED + CHANGED - 1);
    assert_eq!(result.records[0].get("value"), Some(&Value::Float(1.0)));
}

#[test]
fn committed_rows_without_a_proof_still_copy_the_collection() {
    let _turn = captured();
    let dir = tempfile::tempdir().expect("fixture directory");
    let path = dir.path().join("unproven.rdb");
    let runtime = published_points(&path);
    {
        let store = runtime.db().store();
        let manager = store.get_collection("c").expect("points");
        let mut point = manager.query_all(|_| true).pop().expect("committed point");
        point.id = store.next_entity_id();
        point.set_logical_id(point.id);
        manager.insert(point).expect("point without a WAL proof");
    }
    let copies = whole_copies(&runtime);
    assert!(
        copies
            .iter()
            .any(|line| line.contains("copied ahead") && line.contains("no retained WAL record")),
        "an unproven committed row passed for a delta: {copies:?}"
    );
    close_and_scrub(runtime, &path);
}
