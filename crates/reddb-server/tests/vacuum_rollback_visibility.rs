#[path = "support/runtime_ext.rs"]
mod runtime_ext;
use reddb_server::{RedDBOptions, RedDBRuntime};
use runtime_ext::RuntimeTestExt;

fn fixture() -> RedDBRuntime {
    fixture_with_options(RedDBOptions::in_memory())
}

fn fixture_with_options(options: RedDBOptions) -> RedDBRuntime {
    let runtime = RedDBRuntime::with_options(options).unwrap();
    for sql in [
        "CREATE TABLE target_rows (id TEXT, n INTEGER)",
        "CREATE TABLE other_rows (id TEXT, n INTEGER)",
        "INSERT INTO target_rows (id, n) VALUES ('committed', 1)",
        "BEGIN",
        "INSERT INTO target_rows (id, n) VALUES ('aborted', 2)",
        "INSERT INTO other_rows (id, n) VALUES ('aborted', 3)",
        "ROLLBACK",
    ] {
        runtime.exec(sql);
    }
    assert_visible(&runtime);
    runtime
}

fn assert_visible(runtime: &RedDBRuntime) {
    let target = runtime.exec("SELECT id, n FROM target_rows");
    assert_eq!(
        target.result.records.len(),
        1,
        "aborted target row became visible"
    );
    assert!(
        runtime
            .exec("SELECT id, n FROM other_rows")
            .result
            .records
            .is_empty(),
        "vacuum exposed an aborted row in another collection"
    );
}

#[test]
fn targeted_vacuum_preserves_rollback_visibility() {
    let runtime = fixture();
    runtime.exec("VACUUM target_rows");
    assert_visible(&runtime);
}

#[test]
fn vacuum_of_an_unrelated_table_preserves_rollback_visibility() {
    let runtime = fixture();
    runtime.exec("CREATE TABLE unrelated_rows (id TEXT)");
    runtime.exec("VACUUM unrelated_rows");
    assert_visible(&runtime);
}

#[test]
fn repeated_full_vacuum_preserves_rollback_visibility() {
    let runtime = fixture();
    for _ in 0..3 {
        runtime.exec("VACUUM");
        assert_visible(&runtime);
    }
}

#[test]
fn vacuum_checkpoint_and_reopen_do_not_publish_aborted_inserts() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("fixture.rdb");
    drop(reddb_server::storage::UnifiedStore::open(&path).unwrap());
    {
        let runtime = fixture_with_options(RedDBOptions::persistent(&path));
        runtime.exec("VACUUM target_rows");
        assert_visible(&runtime);
        runtime.checkpoint().unwrap();
        assert_visible(&runtime);
    }
    let restored = RedDBRuntime::with_options(RedDBOptions::persistent(&path)).unwrap();
    assert_visible(&restored);
}
