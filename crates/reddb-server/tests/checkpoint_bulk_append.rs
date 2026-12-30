#[path = "support/runtime_ext.rs"]
mod runtime_ext;
use reddb_server::runtime::mvcc::set_current_connection_id;
use reddb_server::{RedDBOptions, RedDBRuntime, StorageDeployPreset};
use runtime_ext::RuntimeTestExt;

#[test]
fn small_bulk_append_with_pending_writer_keeps_checkpoint_bounded() {
    let directory = tempfile::tempdir().expect("temporary database");
    let path = directory.path().join("bulk-append.rdb");
    let options = || {
        RedDBOptions::persistent(&path)
            .with_storage_profile(StorageDeployPreset::Serverless.selection())
            .expect("paged profile")
    };
    let runtime = RedDBRuntime::with_options(options()).expect("runtime");
    for query in [
        "SET CONFIG runtime.mvcc.autovacuum.enabled = false",
        "CREATE TABLE ingest_payload (id INT, n INT, payload TEXT)",
    ] {
        runtime.exec(query);
    }
    let mut seed = 0x7b3d_5961_a902_4c85_u64;
    let alphabet = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789.-";
    for batch in 0..20 {
        let rows = (batch * 100..(batch + 1) * 100)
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
        runtime.exec(&format!(
            "INSERT INTO ingest_payload (id,n,payload) VALUES {rows}"
        ));
    }
    runtime.checkpoint().expect("baseline");
    runtime.checkpoint().expect("retire baseline generation");
    set_current_connection_id(9364);
    runtime.exec("BEGIN");
    runtime.exec("UPDATE ingest_payload SET n=999 WHERE id=1999");
    set_current_connection_id(9365);
    runtime.exec("INSERT INTO ingest_payload (id,n,payload) VALUES (2000,7,'new'),(2001,8,'new')");
    let pager = runtime.db().store().pager().expect("pager").clone();
    let before = pager.cache_stats();
    runtime
        .db()
        .store()
        .persist()
        .expect("checkpoint beside writer");
    let after = pager.cache_stats();
    let reads = after.hits + after.misses - before.hits - before.misses;
    eprintln!("small bulk append checkpoint page reads: {reads}");
    runtime.checkpoint().expect("publish runtime metadata");
    set_current_connection_id(9364);
    runtime.exec("ROLLBACK");
    set_current_connection_id(0);
    drop(pager);
    drop(runtime);
    let recovered = RedDBRuntime::with_options(options()).expect("cold reopen");
    for (id, expected) in [(1999, "0"), (2000, "7"), (2001, "8")] {
        let result = recovered.exec(&format!("SELECT n FROM ingest_payload WHERE id={id}"));
        assert_eq!(result.result.records.len(), 1);
        assert_eq!(
            result.result.records[0].get("n").expect("n").to_string(),
            expected
        );
    }
    assert!(reads < 512, "small append scanned payload history: {reads}");
}
