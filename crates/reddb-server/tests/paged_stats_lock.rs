#[path = "support/runtime_ext.rs"]
mod runtime_ext;
use reddb_server::storage::{UnifiedStore, UnifiedStoreConfig};
use reddb_server::{RedDBOptions, RedDBRuntime};
use runtime_ext::RuntimeTestExt;
use std::sync::mpsc;
use std::time::Duration;

#[test]
fn embedded_options_on_a_paged_store_keep_stats_available() {
    let directory = tempfile::tempdir().expect("");
    let path = directory.path().join("data.rdb");
    {
        let store = UnifiedStore::open_with_config(&path, UnifiedStoreConfig::default()).expect("");
        store.create_collection("stats_probe").expect("");
        store.persist().expect("");
    }
    let runtime = RedDBRuntime::with_options(RedDBOptions::persistent(&path)).expect("");
    assert!(runtime.db().is_paged());
    assert_eq!(
        runtime.db().store().config().resident_memory_bytes_max,
        None
    );
    let (sender, receiver) = mpsc::channel();
    let worker = std::thread::spawn(move || {
        let pending = runtime.db().embedded_pending_wal_records();
        let stats = runtime.execute_query("SHOW STATS stats_probe");
        sender.send((pending, stats.is_ok())).expect("");
    });
    let (pending, stats_ok) = receiver.recv_timeout(Duration::from_secs(3)).expect("");
    worker.join().expect("");
    assert_eq!(pending, None);
    assert!(stats_ok);
}

#[test]
fn native_embedded_stats_still_report_the_embedded_wal() {
    let directory = tempfile::tempdir().expect("");
    let path = directory.path().join("data.rdb");
    let runtime = RedDBRuntime::with_options(
        RedDBOptions::persistent(&path).with_bounded_disk_residency(false),
    )
    .expect("");
    assert!(!runtime.db().is_paged());
    assert!(runtime.db().embedded_pending_wal_records().is_some());
    runtime.exec("CREATE TABLE stats_probe (n INT)");
    runtime.exec("INSERT INTO stats_probe (n) VALUES (1)");
    runtime.exec("SHOW STATS stats_probe");
    runtime.checkpoint().expect("");
    assert_eq!(runtime.db().embedded_pending_wal_records(), Some(0));
}
